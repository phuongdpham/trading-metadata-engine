package com.tme.book;

import com.tme.config.AeronChannels;
import com.tme.sbe.AddOrderDecoder;
import com.tme.sbe.BookUpdateL2Encoder;
import com.tme.sbe.CancelOrderDecoder;
import com.tme.sbe.ExecuteOrderDecoder;
import com.tme.sbe.MessageHeaderDecoder;
import com.tme.sbe.MessageHeaderEncoder;
import com.tme.sbe.ModifyOrderDecoder;
import com.tme.sbe.Side;
import com.tme.sbe.TopOfBookL1Encoder;
import io.aeron.Aeron;
import io.aeron.Counter;
import io.aeron.ExclusivePublication;
import io.aeron.FragmentAssembler;
import io.aeron.Image;
import io.aeron.Subscription;
import io.aeron.archive.client.AeronArchive;
import io.aeron.archive.client.PersistentSubscription;
import io.aeron.archive.client.PersistentSubscriptionListener;
import io.aeron.archive.client.ReplayMerge;
import io.aeron.logbuffer.BufferClaim;
import io.aeron.logbuffer.Header;
import org.agrona.DirectBuffer;
import org.agrona.concurrent.Agent;
import org.agrona.concurrent.SystemEpochClock;
import org.agrona.concurrent.UnsafeBuffer;

import java.nio.ByteBuffer;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Zero-allocation L3 Order Book builder supporting official Aeron Archive ReplayMerge
 * recovery and normalized L1/L2 SBE publishing to Stream 2001.
 */
public final class BookBuilderAgent implements Agent {
    private static final int FRAGMENT_LIMIT = 64;
    private static final int TOP_OF_BOOK_FRAME_LEN =
        MessageHeaderEncoder.ENCODED_LENGTH + TopOfBookL1Encoder.BLOCK_LENGTH;
    private static final long REPLAY_MERGE_TIMEOUT_MS = 10_000L;

    private final Subscription subscription;
    private final boolean ownsSubscription;
    private final ReplayMerge replayMerge;
    private final PersistentSubscription persistentSubscription;
    private final Counter[] ownedCounters;
    private final AtomicLong psLiveJoinedEvents;
    private final AtomicLong psLiveLeftEvents;
    private final ExclusivePublication bookOutPublication;
    private final UnsafeBuffer offerFallbackBuffer = new UnsafeBuffer(ByteBuffer.allocateDirect(4096));
    private final FragmentAssembler fragmentAssembler;

    private final OrderSlab slab;
    private final SymbolBook[] books;
    private final BookCheckpoint checkpoint;
    private final long checkpointIntervalEvents;

    private final MessageHeaderDecoder headerDecoder = new MessageHeaderDecoder();
    private final AddOrderDecoder addDecoder = new AddOrderDecoder();
    private final ModifyOrderDecoder modifyDecoder = new ModifyOrderDecoder();
    private final CancelOrderDecoder cancelDecoder = new CancelOrderDecoder();
    private final ExecuteOrderDecoder executeDecoder = new ExecuteOrderDecoder();

    private final BufferClaim bufferClaim = new BufferClaim();
    private final MessageHeaderEncoder headerEncoder = new MessageHeaderEncoder();
    private final TopOfBookL1Encoder l1Encoder = new TopOfBookL1Encoder();
    private final BookUpdateL2Encoder l2Encoder = new BookUpdateL2Encoder();

    private Image liveImage = null;
    private volatile boolean merged;
    private volatile boolean mergeFailed = false;

    private long bookSeqNum = 0L;
    private long lastArchivePosition = 0L;
    private long lastSeqNum = 0L;
    private long processedEvents = 0L;
    private long publishedL2Count = 0L;
    private long publishedL1Count = 0L;
    private volatile long outBackpressureCount = 0L;
    private volatile long outAdminActionCount = 0L;
    private long checkpointsWritten = 0L;
    private long resumeStartPosition = 0L;

    private BookBuilderAgent(
        final Subscription subscription,
        final boolean ownsSubscription,
        final ReplayMerge replayMerge,
        final PersistentSubscription persistentSubscription,
        final Counter[] ownedCounters,
        final AtomicLong psLiveJoinedEvents,
        final AtomicLong psLiveLeftEvents,
        final ExclusivePublication bookOutPublication,
        final OrderSlab slab,
        final SymbolBook[] books,
        final BookCheckpoint checkpoint,
        final long checkpointIntervalEvents,
        final long initialArchivePosition,
        final long initialBookSeqNum,
        final long initialLastSeqNum) {
        this.subscription = subscription;
        this.ownsSubscription = ownsSubscription;
        this.replayMerge = replayMerge;
        this.persistentSubscription = persistentSubscription;
        this.ownedCounters = ownedCounters;
        this.psLiveJoinedEvents = psLiveJoinedEvents != null ? psLiveJoinedEvents : new AtomicLong(0L);
        this.psLiveLeftEvents = psLiveLeftEvents != null ? psLiveLeftEvents : new AtomicLong(0L);
        this.bookOutPublication = bookOutPublication;
        this.slab = slab;
        this.books = books;
        this.checkpoint = checkpoint;
        this.checkpointIntervalEvents = checkpointIntervalEvents;
        this.lastArchivePosition = initialArchivePosition;
        this.resumeStartPosition = initialArchivePosition;
        this.bookSeqNum = initialBookSeqNum;
        this.lastSeqNum = initialLastSeqNum;
        this.merged = (replayMerge == null && persistentSubscription == null);
        this.fragmentAssembler = new FragmentAssembler(this::onFragment);
    }

    /**
     * Connects BookBuilderAgent via official Aeron Archive ReplayMerge with pinned session-id.
     */
    public static BookBuilderAgent withReplayMerge(
        final Aeron aeron,
        final AeronArchive archive,
        final long recordingId,
        final int recordingSessionId,
        final ExclusivePublication bookOutPublication,
        final int symbolCount,
        final int maxOrders,
        final BookCheckpoint checkpoint,
        final long checkpointIntervalEvents) {
        final OrderSlab slab = new OrderSlab(maxOrders);
        final SymbolBook[] books = createSymbolBooks(symbolCount);

        long startPos = 0L;
        long initBookSeq = 0L;
        long initLastSeq = 0L;
        if (checkpoint != null && checkpoint.exists()) {
            final BookCheckpoint.LoadedMetadata meta = checkpoint.loadInto(slab, books);
            startPos = meta.archivePosition();
            initBookSeq = meta.bookSeqNum();
            initLastSeq = meta.lastSeqNum();
        }

        final Subscription manualSub = aeron.addSubscription(
            AeronChannels.L3_MANUAL_SUB_CHANNEL,
            AeronChannels.L3_MDC_STREAM_ID);

        final ReplayMerge merge = new ReplayMerge(
            manualSub,
            archive,
            AeronChannels.replayChannelForSession(recordingSessionId),
            "aeron:udp?endpoint=localhost:0",
            AeronChannels.L3_MDC_LIVE_DESTINATION,
            recordingId,
            startPos,
            SystemEpochClock.INSTANCE,
            REPLAY_MERGE_TIMEOUT_MS);

        return new BookBuilderAgent(
            manualSub,
            true,
            merge,
            null,
            null,
            null,
            null,
            bookOutPublication,
            slab,
            books,
            checkpoint,
            checkpointIntervalEvents,
            startPos,
            initBookSeq,
            initLastSeq);
    }

    /**
     * Connects BookBuilderAgent via Aeron 1.51+ official PersistentSubscription with CnC Counters
     * and PersistentSubscriptionListener (supports aeron:ipc and untethered slow-consumer fallback).
     */
    public static BookBuilderAgent withPersistentSubscription(
        final Aeron aeron,
        final AeronArchive.Context archiveContext,
        final long recordingId,
        final String liveChannel,
        final int liveStreamId,
        final String replayChannel,
        final int replayStreamId,
        final ExclusivePublication bookOutPublication,
        final int symbolCount,
        final int maxOrders,
        final BookCheckpoint checkpoint,
        final long checkpointIntervalEvents) {
        final OrderSlab slab = new OrderSlab(maxOrders);
        final SymbolBook[] books = createSymbolBooks(symbolCount);

        long startPos = PersistentSubscription.FROM_START;
        long initBookSeq = 0L;
        long initLastSeq = 0L;
        if (checkpoint != null && checkpoint.exists()) {
            final BookCheckpoint.LoadedMetadata meta = checkpoint.loadInto(slab, books);
            startPos = meta.archivePosition();
            initBookSeq = meta.bookSeqNum();
            initLastSeq = meta.lastSeqNum();
        }

        final String suffix = "rec=" + recordingId + ":stream=" + replayStreamId;
        final Counter stateCounter = aeron.addCounter(AeronChannels.COUNTER_TYPE_PS_STATE, "ps-state:" + suffix);
        final Counter liveJoinedCounter = aeron.addCounter(AeronChannels.COUNTER_TYPE_PS_LIVE_JOINED, "ps-live-joined:" + suffix);
        final Counter liveLeftCounter = aeron.addCounter(AeronChannels.COUNTER_TYPE_PS_LIVE_LEFT, "ps-live-left:" + suffix);
        final Counter joinDiffCounter = aeron.addCounter(AeronChannels.COUNTER_TYPE_PS_JOIN_DIFF, "ps-join-diff:" + suffix);
        final Counter[] counters = new Counter[]{stateCounter, liveJoinedCounter, liveLeftCounter, joinDiffCounter};

        final AtomicLong joinedRef = new AtomicLong(0L);
        final AtomicLong leftRef = new AtomicLong(0L);

        final PersistentSubscription ps = PersistentSubscription.create(
            new PersistentSubscription.Context()
                .aeron(aeron)
                .ownsAeronClient(false)
                .recordingId(recordingId)
                .startPosition(startPos)
                .liveChannel(liveChannel)
                .liveStreamId(liveStreamId)
                .replayChannel(replayChannel)
                .replayStreamId(replayStreamId)
                .aeronArchiveContext(archiveContext)
                .stateCounter(stateCounter)
                .liveJoinedCounter(liveJoinedCounter)
                .liveLeftCounter(liveLeftCounter)
                .joinDifferenceCounter(joinDiffCounter)
                .listener(new PersistentSubscriptionListener() {
                    @Override
                    public void onLiveJoined() {
                        joinedRef.incrementAndGet();
                    }

                    @Override
                    public void onLiveLeft() {
                        leftRef.incrementAndGet();
                    }

                    @Override
                    public void onError(final Exception ex) {
                        // Non-blocking error callback; terminal failure checked via persistentSubscription.hasFailed()
                    }
                }));

        return new BookBuilderAgent(
            null,
            false,
            null,
            ps,
            counters,
            joinedRef,
            leftRef,
            bookOutPublication,
            slab,
            books,
            checkpoint,
            checkpointIntervalEvents,
            startPos == PersistentSubscription.FROM_START ? 0L : startPos,
            initBookSeq,
            initLastSeq);
    }

    /**
     * Connects BookBuilderAgent directly to an existing Aeron Subscription (e.g., IPC or live test stream).
     */
    public static BookBuilderAgent directSubscription(
        final Subscription subscription,
        final ExclusivePublication bookOutPublication,
        final int symbolCount,
        final int maxOrders) {
        return new BookBuilderAgent(
            subscription,
            false,
            null,
            null,
            null,
            null,
            null,
            bookOutPublication,
            new OrderSlab(maxOrders),
            createSymbolBooks(symbolCount),
            null,
            0L,
            0L,
            0L,
            0L);
    }

    private static SymbolBook[] createSymbolBooks(final int symbolCount) {
        final SymbolBook[] arr = new SymbolBook[symbolCount];
        for (int i = 0; i < symbolCount; i++) {
            arr[i] = new SymbolBook(i);
        }
        return arr;
    }

    @Override
    public int doWork() {
        if (persistentSubscription != null) {
            // PersistentSubscription assembles fragments internally; pass raw handler without FragmentAssembler
            final int fragments = persistentSubscription.poll(this::onFragment, FRAGMENT_LIMIT);
            if (persistentSubscription.hasFailed()) {
                mergeFailed = true;
                throw new IllegalStateException("PersistentSubscription failed", persistentSubscription.failureReason());
            }
            if (persistentSubscription.isLive()) {
                merged = true;
            }
            return fragments;
        }

        if (!merged) {
            final int fragments = replayMerge.poll(fragmentAssembler, FRAGMENT_LIMIT);
            if (replayMerge.hasFailed()) {
                mergeFailed = true;
                throw new IllegalStateException("ReplayMerge failed before reaching MERGED state");
            }
            if (replayMerge.isMerged()) {
                liveImage = replayMerge.image();
                merged = true;
            }
            return fragments;
        }

        if (liveImage != null && !liveImage.isClosed()) {
            return liveImage.poll(fragmentAssembler, FRAGMENT_LIMIT);
        }
        return subscription.poll(fragmentAssembler, FRAGMENT_LIMIT);
    }

    private void onFragment(final DirectBuffer buffer, final int offset, final int length, final Header header) {
        headerDecoder.wrap(buffer, offset);
        final int templateId = headerDecoder.templateId();
        final int blockLength = headerDecoder.blockLength();
        final int actingVersion = headerDecoder.version();
        final int bodyOffset = offset + MessageHeaderDecoder.ENCODED_LENGTH;

        final long pos = header.position();
        int touchedSymbol = -1;
        long ingestTsNs = 0L;
        long seqNum = lastSeqNum;
        short flags = 0;

        switch (templateId) {
            case AddOrderDecoder.TEMPLATE_ID -> {
                addDecoder.wrap(buffer, bodyOffset, blockLength, actingVersion);
                seqNum = addDecoder.seqNum();
                ingestTsNs = addDecoder.ingestTsNs();
                final int sym = (int) addDecoder.symbolId();
                final byte side = addDecoder.side() == Side.BID ? (byte) 0 : (byte) 1;
                final long oid = addDecoder.orderId();
                final long px = addDecoder.priceTicks();
                final long qty = addDecoder.qty();
                if (sym >= 0 && sym < books.length) {
                    slab.add(oid, sym, side, px, qty);
                    books[sym].addOrder(side, px, qty);
                    touchedSymbol = sym;
                }
            }
            case ModifyOrderDecoder.TEMPLATE_ID -> {
                modifyDecoder.wrap(buffer, bodyOffset, blockLength, actingVersion);
                seqNum = modifyDecoder.seqNum();
                ingestTsNs = modifyDecoder.ingestTsNs();
                final long oid = modifyDecoder.orderId();
                final int slot = slab.findSlot(oid);
                if (slot != OrderSlab.NULL_SLOT) {
                    final int sym = slab.symbolId(slot);
                    final byte side = slab.side(slot);
                    final long oldPx = slab.priceTicks(slot);
                    final long oldQty = slab.qty(slot);
                    final long newPx = modifyDecoder.newPriceTicks();
                    final long newQty = modifyDecoder.newQty();
                    if (newQty <= 0L) {
                        slab.removeSlot(slot);
                        books[sym].reduceOrder(side, oldPx, oldQty, true);
                    } else {
                        slab.update(slot, newPx, newQty);
                        books[sym].modifyOrder(side, oldPx, oldQty, newPx, newQty);
                    }
                    touchedSymbol = sym;
                }
            }
            case CancelOrderDecoder.TEMPLATE_ID -> {
                cancelDecoder.wrap(buffer, bodyOffset, blockLength, actingVersion);
                seqNum = cancelDecoder.seqNum();
                ingestTsNs = cancelDecoder.ingestTsNs();
                final long oid = cancelDecoder.orderId();
                final long cancelQty = cancelDecoder.cancelQty();
                if (oid == 0L && cancelQty == 0L) {
                    // Snapshot BOOK_RESET sentinel from FeedHandlerAgent large-gap recovery
                    slab.clear();
                    for (int i = 0; i < books.length; i++) {
                        books[i].clear();
                    }
                    lastArchivePosition = pos;
                    lastSeqNum = seqNum;
                    processedEvents++;
                    return;
                }
                final int slot = slab.findSlot(oid);
                if (slot != OrderSlab.NULL_SLOT) {
                    final int sym = slab.symbolId(slot);
                    final byte side = slab.side(slot);
                    final long px = slab.priceTicks(slot);
                    final long rem = slab.reduceQty(slot, cancelQty);
                    books[sym].reduceOrder(side, px, cancelQty, rem == 0L);
                    touchedSymbol = sym;
                }
            }
            case ExecuteOrderDecoder.TEMPLATE_ID -> {
                executeDecoder.wrap(buffer, bodyOffset, blockLength, actingVersion);
                seqNum = executeDecoder.seqNum();
                ingestTsNs = executeDecoder.ingestTsNs();
                final long oid = executeDecoder.orderId();
                final long execPx = executeDecoder.execPriceTicks();
                final long execQty = executeDecoder.execQty();
                final long exchTs = executeDecoder.exchangeTsNs();
                final int slot = slab.findSlot(oid);
                if (slot != OrderSlab.NULL_SLOT) {
                    final int sym = slab.symbolId(slot);
                    final byte side = slab.side(slot);
                    final long px = slab.priceTicks(slot);
                    final long rem = slab.reduceQty(slot, execQty);
                    books[sym].reduceOrder(side, px, execQty, rem == 0L);
                    books[sym].recordTrade(execPx, execQty, exchTs);
                    touchedSymbol = sym;
                    flags = 1;
                }
            }
            default -> {
                return;
            }
        }

        lastArchivePosition = pos;
        lastSeqNum = seqNum;
        processedEvents++;

        if (touchedSymbol >= 0) {
            bookSeqNum++;
            if (bookOutPublication != null) {
                final long pubTsNs = System.nanoTime();
                publishTopOfBookL1(books[touchedSymbol], bookSeqNum, pos, ingestTsNs, pubTsNs);
                publishBookUpdateL2(books[touchedSymbol], bookSeqNum, pos, ingestTsNs, pubTsNs, flags);
            }
        }

        if (checkpoint != null && checkpointIntervalEvents > 0L && (processedEvents % checkpointIntervalEvents) == 0L) {
            checkpoint.save(lastArchivePosition, bookSeqNum, lastSeqNum, slab, books);
            checkpointsWritten++;
        }
    }

    private void publishTopOfBookL1(
        final SymbolBook book,
        final long seq,
        final long archivePos,
        final long ingestTsNs,
        final long pubTsNs) {
        long result;
        while ((result = bookOutPublication.tryClaim(TOP_OF_BOOK_FRAME_LEN, bufferClaim)) <= 0L) {
            if (result == ExclusivePublication.ADMIN_ACTION) {
                outAdminActionCount++;
            } else if (result == ExclusivePublication.BACK_PRESSURED) {
                outBackpressureCount++;
            } else if (result == ExclusivePublication.CLOSED || result == ExclusivePublication.MAX_POSITION_EXCEEDED) {
                return;
            }
            if (Thread.currentThread().isInterrupted()) {
                return;
            }
            Thread.onSpinWait();
        }
        try {
            l1Encoder.wrapAndApplyHeader(bufferClaim.buffer(), bufferClaim.offset(), headerEncoder);
            book.encodeTopOfBook(l1Encoder, seq, archivePos, ingestTsNs, pubTsNs);
            bufferClaim.commit();
            publishedL1Count++;
        } catch (final RuntimeException ex) {
            bufferClaim.abort();
            throw ex;
        }
    }

    private void publishBookUpdateL2(
        final SymbolBook book,
        final long seq,
        final long archivePos,
        final long ingestTsNs,
        final long pubTsNs,
        final short flags) {
        final int frameLen = MessageHeaderEncoder.ENCODED_LENGTH + book.encodedL2PayloadLength();
        if (frameLen > bookOutPublication.maxPayloadLength()) {
            // Fallback to fragmented offer() if payload ever exceeds single-frame MTU
            l2Encoder.wrapAndApplyHeader(offerFallbackBuffer, 0, headerEncoder);
            book.encodeBookUpdateL2(l2Encoder, seq, archivePos, ingestTsNs, pubTsNs, flags);
            long res;
            while ((res = bookOutPublication.offer(offerFallbackBuffer, 0, frameLen)) <= 0L) {
                if (res == ExclusivePublication.ADMIN_ACTION) {
                    outAdminActionCount++;
                } else if (res == ExclusivePublication.BACK_PRESSURED) {
                    outBackpressureCount++;
                } else if (res == ExclusivePublication.CLOSED || res == ExclusivePublication.MAX_POSITION_EXCEEDED) {
                    return;
                }
                if (Thread.currentThread().isInterrupted()) {
                    return;
                }
                Thread.onSpinWait();
            }
            publishedL2Count++;
            return;
        }

        long result;
        while ((result = bookOutPublication.tryClaim(frameLen, bufferClaim)) <= 0L) {
            if (result == ExclusivePublication.ADMIN_ACTION) {
                outAdminActionCount++;
            } else if (result == ExclusivePublication.BACK_PRESSURED) {
                outBackpressureCount++;
            } else if (result == ExclusivePublication.CLOSED || result == ExclusivePublication.MAX_POSITION_EXCEEDED) {
                return;
            }
            if (Thread.currentThread().isInterrupted()) {
                return;
            }
            Thread.onSpinWait();
        }
        try {
            l2Encoder.wrapAndApplyHeader(bufferClaim.buffer(), bufferClaim.offset(), headerEncoder);
            book.encodeBookUpdateL2(l2Encoder, seq, archivePos, ingestTsNs, pubTsNs, flags);
            bufferClaim.commit();
            publishedL2Count++;
        } catch (final RuntimeException ex) {
            bufferClaim.abort();
            throw ex;
        }
    }

    public boolean isMerged() {
        return merged;
    }

    public boolean isLive() {
        return persistentSubscription != null ? persistentSubscription.isLive() : merged;
    }

    public boolean isReplaying() {
        return persistentSubscription != null && persistentSubscription.isReplaying();
    }

    public long persistentLiveJoinedCount() {
        return ownedCounters != null && ownedCounters.length > 1 ? ownedCounters[1].get() : 0L;
    }

    public long persistentLiveLeftCount() {
        return ownedCounters != null && ownedCounters.length > 2 ? ownedCounters[2].get() : 0L;
    }

    public long listenerLiveJoinedCount() {
        return psLiveJoinedEvents.get();
    }

    public long listenerLiveLeftCount() {
        return psLiveLeftEvents.get();
    }

    public long outAdminActionCount() {
        return outAdminActionCount;
    }

    public boolean isMergeFailed() {
        return mergeFailed;
    }

    public long processedEvents() {
        return processedEvents;
    }

    public long bookSeqNum() {
        return bookSeqNum;
    }

    public long lastSeqNum() {
        return lastSeqNum;
    }

    public long lastArchivePosition() {
        return lastArchivePosition;
    }

    public long resumeStartPosition() {
        return resumeStartPosition;
    }

    public long publishedL1Count() {
        return publishedL1Count;
    }

    public long publishedL2Count() {
        return publishedL2Count;
    }

    public long outBackpressureCount() {
        return outBackpressureCount;
    }

    public long checkpointsWritten() {
        return checkpointsWritten;
    }

    public int activeOrderCount() {
        return slab.activeCount();
    }

    public long computeDepthHash() {
        long h = 0xcbf29ce484222325L;
        for (int i = 0; i < books.length; i++) {
            h ^= books[i].computeDepthHash();
            h *= 0x100000001b3L;
        }
        return h;
    }

    public long computeFullHash() {
        long h = 0xcbf29ce484222325L;
        for (int i = 0; i < books.length; i++) {
            h ^= books[i].computeFullHash();
            h *= 0x100000001b3L;
        }
        return h;
    }

    @Override
    public void onClose() {
        if (persistentSubscription != null) {
            persistentSubscription.close();
        }
        if (ownedCounters != null) {
            for (final Counter c : ownedCounters) {
                if (c != null && !c.isClosed()) {
                    c.close();
                }
            }
        }
        if (replayMerge != null) {
            replayMerge.close();
        }
        if (ownsSubscription && subscription != null && !subscription.isClosed()) {
            subscription.close();
        }
    }

    @Override
    public String roleName() {
        return "book-builder";
    }
}
