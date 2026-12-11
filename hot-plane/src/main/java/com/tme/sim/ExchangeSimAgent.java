package com.tme.sim;

import com.tme.book.OrderSlab;
import com.tme.book.SymbolBook;
import com.tme.protocol.MoldUdp64Codec;
import com.tme.protocol.SnapshotProtocol;
import org.agrona.concurrent.Agent;
import org.agrona.concurrent.UnsafeBuffer;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.InetSocketAddress;
import java.net.SocketAddress;
import java.net.StandardSocketOptions;
import java.nio.ByteBuffer;
import java.nio.channels.DatagramChannel;
import java.nio.channels.ServerSocketChannel;
import java.nio.channels.SocketChannel;

/**
 * Simulated exchange generating MoldUDP64 L3 ITCH events with fault injection,
 * unicast NAK retransmit responder, and non-blocking TCP L3 snapshot server.
 */
public final class ExchangeSimAgent implements Agent {
    private static final int MAX_UDP_PACKET_BYTES = 1400;
    private static final int HISTORY_CAPACITY = 8192;
    private static final int HISTORY_MASK = HISTORY_CAPACITY - 1;
    private static final int MAX_REORDER_QUEUE = 64;
    private static final int TARGET_RESTING_ORDERS = 400;

    public static final class FaultConfig {
        public static final FaultConfig NONE = new FaultConfig(new long[0], -1L, -1L, new long[0], 0);

        final long[] dropSeqs;
        final long dropRangeStart;
        final long dropRangeEnd;
        final long[] reorderSeqs;
        final int reorderDelay;

        public FaultConfig(
            final long[] dropSeqs,
            final long dropRangeStart,
            final long dropRangeEnd,
            final long[] reorderSeqs,
            final int reorderDelay) {
            this.dropSeqs = dropSeqs != null ? dropSeqs.clone() : new long[0];
            this.dropRangeStart = dropRangeStart;
            this.dropRangeEnd = dropRangeEnd;
            this.reorderSeqs = reorderSeqs != null ? reorderSeqs.clone() : new long[0];
            this.reorderDelay = reorderDelay;
        }

        boolean shouldDrop(final long seq) {
            if (dropRangeStart > 0L && seq >= dropRangeStart && seq <= dropRangeEnd) {
                return true;
            }
            for (int i = 0; i < dropSeqs.length; i++) {
                if (dropSeqs[i] == seq) {
                    return true;
                }
            }
            return false;
        }

        boolean shouldReorder(final long seq) {
            for (int i = 0; i < reorderSeqs.length; i++) {
                if (reorderSeqs[i] == seq) {
                    return true;
                }
            }
            return false;
        }
    }

    private final DatagramChannel feedChannel;
    private final DatagramChannel nakChannel;
    private final ServerSocketChannel snapshotServer;

    private final ByteBuffer sendByteBuffer = ByteBuffer.allocateDirect(MAX_UDP_PACKET_BYTES);
    private final UnsafeBuffer sendView = new UnsafeBuffer(sendByteBuffer);

    private final ByteBuffer nakRecvBuffer = ByteBuffer.allocateDirect(64);
    private final UnsafeBuffer nakRecvView = new UnsafeBuffer(nakRecvBuffer);
    private final ByteBuffer nakSendBuffer = ByteBuffer.allocateDirect(MAX_UDP_PACKET_BYTES);
    private final UnsafeBuffer nakSendView = new UnsafeBuffer(nakSendBuffer);

    private final ByteBuffer snapReqBuffer = ByteBuffer.allocateDirect(SnapshotProtocol.SNAPSHOT_REQ_LENGTH);
    private final UnsafeBuffer snapReqView = new UnsafeBuffer(snapReqBuffer);
    private final ByteBuffer snapRespBuffer;
    private final UnsafeBuffer snapRespView;

    private final long targetMessages;
    private final int messagesPerPacket;
    private final int symbolCount;
    private final long packetIntervalNs;
    private final FaultConfig faultConfig;
    private final boolean trackBookState;

    // Ground-truth L3 slab & L2 books for snapshot serving and reference hash verification
    private final OrderSlab slab;
    private final SymbolBook[] refBooks;
    private final long[] liveOrderRing;
    private int liveRingHead = 0;
    private int liveRingTail = 0;

    // Bounded history ring for unicast NAK retransmits
    private final long[] histSeq = new long[HISTORY_CAPACITY];
    private final byte[] histType = new byte[HISTORY_CAPACITY];
    private final int[] histSym = new int[HISTORY_CAPACITY];
    private final byte[] histSide = new byte[HISTORY_CAPACITY];
    private final long[] histOrderId = new long[HISTORY_CAPACITY];
    private final long[] histPrice = new long[HISTORY_CAPACITY];
    private final long[] histQty = new long[HISTORY_CAPACITY];
    private final long[] histTs = new long[HISTORY_CAPACITY];

    // Delayed reorder send queue
    private final long[] delayedSeq = new long[MAX_REORDER_QUEUE];
    private final long[] delayedReleaseAtSeq = new long[MAX_REORDER_QUEUE];
    private final boolean[] delayedOccupied = new boolean[MAX_REORDER_QUEUE];

    private SocketChannel activeSnapClient = null;
    private boolean snapReqReceived = false;

    private long nextSeqNum = 1L;
    private long nextOrderId = 1_000_000L;
    private long nextSendTimeNs = 0L;
    private long nakRequestsServed = 0L;
    private long snapshotsServed = 0L;
    private volatile boolean completed = false;

    public ExchangeSimAgent(
        final InetSocketAddress bindAddress,
        final InetSocketAddress destination,
        final long targetMessages,
        final int messagesPerPacket,
        final int symbolCount,
        final long packetIntervalNs) {
        this(bindAddress, destination, null, null, targetMessages, messagesPerPacket, symbolCount, packetIntervalNs,
            FaultConfig.NONE, false);
    }

    public ExchangeSimAgent(
        final InetSocketAddress bindAddress,
        final InetSocketAddress destination,
        final InetSocketAddress nakBindAddress,
        final InetSocketAddress snapshotBindAddress,
        final long targetMessages,
        final int messagesPerPacket,
        final int symbolCount,
        final long packetIntervalNs,
        final FaultConfig faultConfig,
        final boolean trackBookState) {
        this.targetMessages = targetMessages;
        this.messagesPerPacket = Math.max(1, Math.min(messagesPerPacket, 30));
        this.symbolCount = Math.max(1, symbolCount);
        this.packetIntervalNs = packetIntervalNs;
        this.faultConfig = faultConfig != null ? faultConfig : FaultConfig.NONE;
        this.trackBookState = trackBookState;

        if (trackBookState) {
            final int maxOrders = 8192;
            this.slab = new OrderSlab(maxOrders);
            this.refBooks = new SymbolBook[this.symbolCount];
            for (int i = 0; i < this.symbolCount; i++) {
                this.refBooks[i] = new SymbolBook(i);
            }
            this.liveOrderRing = new long[maxOrders];
            this.snapRespBuffer = ByteBuffer.allocateDirect(
                SnapshotProtocol.SNAPSHOT_HEADER_LENGTH + (maxOrders * SnapshotProtocol.SNAPSHOT_ORDER_LENGTH));
            this.snapRespView = new UnsafeBuffer(snapRespBuffer);
        } else {
            this.slab = null;
            this.refBooks = null;
            this.liveOrderRing = null;
            this.snapRespBuffer = ByteBuffer.allocateDirect(64);
            this.snapRespView = new UnsafeBuffer(snapRespBuffer);
        }

        try {
            this.feedChannel = DatagramChannel.open();
            this.feedChannel.setOption(StandardSocketOptions.SO_SNDBUF, 8 * 1024 * 1024);
            this.feedChannel.configureBlocking(false);
            if (bindAddress != null) {
                this.feedChannel.bind(bindAddress);
            }
            this.feedChannel.connect(destination);

            if (nakBindAddress != null) {
                this.nakChannel = DatagramChannel.open();
                this.nakChannel.setOption(StandardSocketOptions.SO_SNDBUF, 4 * 1024 * 1024);
                this.nakChannel.configureBlocking(false);
                this.nakChannel.bind(nakBindAddress);
            } else {
                this.nakChannel = null;
            }

            if (snapshotBindAddress != null) {
                this.snapshotServer = ServerSocketChannel.open();
                this.snapshotServer.setOption(StandardSocketOptions.SO_REUSEADDR, true);
                this.snapshotServer.configureBlocking(false);
                this.snapshotServer.bind(snapshotBindAddress);
            } else {
                this.snapshotServer = null;
            }
        } catch (final IOException ex) {
            throw new UncheckedIOException("Failed to initialize ExchangeSimAgent sockets", ex);
        }
    }

    public InetSocketAddress localAddress() {
        try {
            return (InetSocketAddress) feedChannel.getLocalAddress();
        } catch (final IOException ex) {
            throw new UncheckedIOException(ex);
        }
    }

    public InetSocketAddress nakAddress() {
        if (nakChannel == null) {
            return null;
        }
        try {
            return (InetSocketAddress) nakChannel.getLocalAddress();
        } catch (final IOException ex) {
            throw new UncheckedIOException(ex);
        }
    }

    public InetSocketAddress snapshotAddress() {
        if (snapshotServer == null) {
            return null;
        }
        try {
            return (InetSocketAddress) snapshotServer.getLocalAddress();
        } catch (final IOException ex) {
            throw new UncheckedIOException(ex);
        }
    }

    public boolean isCompleted() {
        return completed;
    }

    public long sentMessages() {
        return nextSeqNum - 1L;
    }

    public long nakRequestsServed() {
        return nakRequestsServed;
    }

    public long snapshotsServed() {
        return snapshotsServed;
    }

    public long referenceDepthHash() {
        if (refBooks == null) {
            return 0L;
        }
        long h = 0xcbf29ce484222325L;
        for (int i = 0; i < refBooks.length; i++) {
            h ^= refBooks[i].computeDepthHash();
            h *= 0x100000001b3L;
        }
        return h;
    }

    public long referenceFullHash() {
        if (refBooks == null) {
            return 0L;
        }
        long h = 0xcbf29ce484222325L;
        for (int i = 0; i < refBooks.length; i++) {
            h ^= refBooks[i].computeFullHash();
            h *= 0x100000001b3L;
        }
        return h;
    }

    @Override
    public int doWork() {
        int work = 0;
        work += pollNakRequests();
        work += pollSnapshotServer();
        work += emitPrimaryFeed();
        return work;
    }

    private int emitPrimaryFeed() {
        if (nextSeqNum > targetMessages) {
            final int flushed = flushDueReorders(Long.MAX_VALUE);
            if (flushed == 0) {
                completed = true;
            }
            return flushed;
        }

        final long now = System.nanoTime();
        if (packetIntervalNs > 0L) {
            if (nextSendTimeNs == 0L) {
                nextSendTimeNs = now;
            }
            if (now < nextSendTimeNs) {
                return 0;
            }
            nextSendTimeNs += packetIntervalNs;
        }

        final long remaining = targetMessages - nextSeqNum + 1L;
        final int count = (int) Math.min(messagesPerPacket, remaining);

        final long batchStartSeq = nextSeqNum;
        for (int i = 0; i < count; i++) {
            generateAndRecordEvent(nextSeqNum++, now);
        }

        int work = 0;
        if (count == 1) {
            if (faultConfig.shouldDrop(batchStartSeq)) {
                work = 1;
            } else if (faultConfig.shouldReorder(batchStartSeq)) {
                enqueueReorder(batchStartSeq, batchStartSeq + faultConfig.reorderDelay);
                work = 1;
            } else {
                sendBatchFromHistory(batchStartSeq, 1);
                work = 1;
            }
        } else {
            sendBatchFromHistory(batchStartSeq, count);
            work = count;
        }

        work += flushDueReorders(nextSeqNum - 1L);
        if (nextSeqNum > targetMessages && !hasPendingReorders()) {
            completed = true;
        }
        return work;
    }

    private void generateAndRecordEvent(final long seq, final long nowNs) {
        final int hIdx = (int) (seq & HISTORY_MASK);
        byte msgType = MoldUdp64Codec.MSG_ADD_ORDER;
        int symbolId = (int) (seq % symbolCount);
        byte side = (byte) (seq & 1L);
        long orderId = nextOrderId;
        long priceTicks = 1_000_000L + ((seq % 40L) - 20L) * 100L;
        long qty = 100L + (seq % 10L) * 10L;

        if (trackBookState) {
            final int activeOrders = slab.activeCount();
            final int op = (int) (seq % 5L);
            final boolean forceReduce = activeOrders >= (TARGET_RESTING_ORDERS * 2);
            if ((activeOrders >= TARGET_RESTING_ORDERS && op != 0) || forceReduce) {
                final int slot = pickActiveOrderSlot();
                if (slot != OrderSlab.NULL_SLOT) {
                    orderId = slab.orderId(slot);
                    symbolId = slab.symbolId(slot);
                    side = slab.side(slot);
                    final long oldPrice = slab.priceTicks(slot);
                    final long oldQty = slab.qty(slot);

                    if (!forceReduce && op == 1) {
                        msgType = MoldUdp64Codec.MSG_MODIFY_ORDER;
                        priceTicks = oldPrice + (((seq & 2L) == 0L) ? 100L : -100L);
                        qty = Math.max(10L, oldQty + 20L);
                        slab.update(slot, priceTicks, qty);
                        refBooks[symbolId].modifyOrder(side, oldPrice, oldQty, priceTicks, qty);
                        pushLiveOrder(orderId);
                    } else if (forceReduce || op == 2) {
                        msgType = MoldUdp64Codec.MSG_CANCEL_ORDER;
                        priceTicks = oldPrice;
                        qty = oldQty;
                        final long rem = slab.reduceQty(slot, qty);
                        refBooks[symbolId].reduceOrder(side, oldPrice, qty, rem == 0L);
                    } else {
                        msgType = MoldUdp64Codec.MSG_EXECUTE_ORDER;
                        priceTicks = oldPrice;
                        qty = Math.min(oldQty, 50L);
                        final long rem = slab.reduceQty(slot, qty);
                        refBooks[symbolId].reduceOrder(side, oldPrice, qty, rem == 0L);
                        refBooks[symbolId].recordTrade(priceTicks, qty, nowNs);
                        if (rem > 0L) {
                            pushLiveOrder(orderId);
                        }
                    }
                } else {
                    orderId = nextOrderId++;
                    slab.add(orderId, symbolId, side, priceTicks, qty);
                    pushLiveOrder(orderId);
                    refBooks[symbolId].addOrder(side, priceTicks, qty);
                }
            } else {
                orderId = nextOrderId++;
                slab.add(orderId, symbolId, side, priceTicks, qty);
                pushLiveOrder(orderId);
                refBooks[symbolId].addOrder(side, priceTicks, qty);
            }
        } else {
            orderId = nextOrderId++;
        }

        histSeq[hIdx] = seq;
        histType[hIdx] = msgType;
        histSym[hIdx] = symbolId;
        histSide[hIdx] = side;
        histOrderId[hIdx] = orderId;
        histPrice[hIdx] = priceTicks;
        histQty[hIdx] = qty;
        histTs[hIdx] = nowNs;
    }

    private void pushLiveOrder(final long orderId) {
        liveOrderRing[liveRingTail % liveOrderRing.length] = orderId;
        liveRingTail++;
    }

    private int pickActiveOrderSlot() {
        while (liveRingHead < liveRingTail) {
            final long oid = liveOrderRing[liveRingHead % liveOrderRing.length];
            liveRingHead++;
            final int slot = slab.findSlot(oid);
            if (slot != OrderSlab.NULL_SLOT) {
                return slot;
            }
        }
        for (int i = 0; i < slab.capacity(); i++) {
            if (slab.isActive(i)) {
                return i;
            }
        }
        return OrderSlab.NULL_SLOT;
    }

    private void sendBatchFromHistory(final long firstSeq, final int count) {
        MoldUdp64Codec.writeHeader(sendView, 0, firstSeq, count);
        int pos = MoldUdp64Codec.HEADER_LENGTH;
        for (int i = 0; i < count; i++) {
            final int hIdx = (int) ((firstSeq + i) & HISTORY_MASK);
            pos = MoldUdp64Codec.writeItchMessage(
                sendView,
                pos,
                histType[hIdx],
                histSym[hIdx],
                histSide[hIdx],
                histOrderId[hIdx],
                histPrice[hIdx],
                histQty[hIdx],
                histTs[hIdx]);
        }
        sendByteBuffer.position(0);
        sendByteBuffer.limit(pos);
        try {
            feedChannel.write(sendByteBuffer);
        } catch (final IOException ex) {
            throw new UncheckedIOException("ExchangeSimAgent primary UDP write failed", ex);
        }
    }

    private void enqueueReorder(final long seq, final long releaseAtSeq) {
        for (int i = 0; i < MAX_REORDER_QUEUE; i++) {
            if (!delayedOccupied[i]) {
                delayedSeq[i] = seq;
                delayedReleaseAtSeq[i] = releaseAtSeq;
                delayedOccupied[i] = true;
                return;
            }
        }
    }

    private int flushDueReorders(final long currentSeq) {
        int flushed = 0;
        for (int i = 0; i < MAX_REORDER_QUEUE; i++) {
            if (delayedOccupied[i] && currentSeq >= delayedReleaseAtSeq[i]) {
                delayedOccupied[i] = false;
                sendBatchFromHistory(delayedSeq[i], 1);
                flushed++;
            }
        }
        return flushed;
    }

    private boolean hasPendingReorders() {
        for (int i = 0; i < MAX_REORDER_QUEUE; i++) {
            if (delayedOccupied[i]) {
                return true;
            }
        }
        return false;
    }

    private int pollNakRequests() {
        if (nakChannel == null) {
            return 0;
        }
        nakRecvBuffer.clear();
        final SocketAddress requester;
        try {
            requester = nakChannel.receive(nakRecvBuffer);
        } catch (final IOException ex) {
            throw new UncheckedIOException("NAK receive failed", ex);
        }
        if (requester == null) {
            return 0;
        }
        final int len = nakRecvBuffer.position();
        if (!SnapshotProtocol.isValidNakRequest(nakRecvView, 0, len)) {
            return 0;
        }
        final long fromSeq = SnapshotProtocol.readNakFromSeq(nakRecvView, 0);
        final int reqCount = Math.min(SnapshotProtocol.readNakCount(nakRecvView, 0), 128);
        nakRequestsServed++;

        int sent = 0;
        for (int i = 0; i < reqCount; i++) {
            final long seq = fromSeq + i;
            final int hIdx = (int) (seq & HISTORY_MASK);
            if (histSeq[hIdx] != seq) {
                continue;
            }
            MoldUdp64Codec.writeHeader(nakSendView, 0, seq, 1);
            final int end = MoldUdp64Codec.writeItchMessage(
                nakSendView,
                MoldUdp64Codec.HEADER_LENGTH,
                histType[hIdx],
                histSym[hIdx],
                histSide[hIdx],
                histOrderId[hIdx],
                histPrice[hIdx],
                histQty[hIdx],
                histTs[hIdx]);
            nakSendBuffer.position(0);
            nakSendBuffer.limit(end);
            try {
                nakChannel.send(nakSendBuffer, requester);
                sent++;
            } catch (final IOException ex) {
                throw new UncheckedIOException("NAK retransmit send failed", ex);
            }
        }
        return sent;
    }

    private int pollSnapshotServer() {
        if (snapshotServer == null || slab == null) {
            return 0;
        }
        try {
            if (activeSnapClient == null) {
                final SocketChannel accepted = snapshotServer.accept();
                if (accepted == null) {
                    return 0;
                }
                accepted.configureBlocking(false);
                accepted.setOption(StandardSocketOptions.TCP_NODELAY, true);
                activeSnapClient = accepted;
                snapReqReceived = false;
                snapReqBuffer.clear();
            }

            if (!snapReqReceived) {
                final int n = activeSnapClient.read(snapReqBuffer);
                if (n < 0) {
                    closeSnapClient();
                    return 0;
                }
                if (snapReqBuffer.hasRemaining()) {
                    return 0;
                }
                if (!SnapshotProtocol.isValidSnapshotRequest(snapReqView, 0)) {
                    closeSnapClient();
                    return 0;
                }
                snapReqReceived = true;
                serializeSnapshot();
            }

            final int written = activeSnapClient.write(snapRespBuffer);
            if (!snapRespBuffer.hasRemaining()) {
                snapshotsServed++;
                closeSnapClient();
                return 1;
            }
            return written > 0 ? 1 : 0;
        } catch (final IOException ex) {
            closeSnapClient();
            return 0;
        }
    }

    private void serializeSnapshot() {
        final long asOfSeq = nextSeqNum - 1L;
        final int activeCount = slab.activeCount();
        SnapshotProtocol.writeSnapshotHeader(snapRespView, 0, asOfSeq, activeCount);
        int offset = SnapshotProtocol.SNAPSHOT_HEADER_LENGTH;
        final int cap = slab.capacity();
        for (int slot = 0; slot < cap; slot++) {
            if (slab.isActive(slot)) {
                SnapshotProtocol.writeSnapshotOrder(
                    snapRespView,
                    offset,
                    slab.orderId(slot),
                    slab.symbolId(slot),
                    slab.side(slot),
                    slab.priceTicks(slot),
                    slab.qty(slot));
                offset += SnapshotProtocol.SNAPSHOT_ORDER_LENGTH;
            }
        }
        snapRespBuffer.position(0);
        snapRespBuffer.limit(offset);
    }

    private void closeSnapClient() {
        if (activeSnapClient != null) {
            try {
                activeSnapClient.close();
            } catch (final IOException ignored) {
            }
            activeSnapClient = null;
            snapReqReceived = false;
        }
    }

    @Override
    public void onClose() {
        closeSnapClient();
        closeQuietly(feedChannel);
        closeQuietly(nakChannel);
        closeQuietly(snapshotServer);
    }

    private static void closeQuietly(final java.io.Closeable c) {
        if (c != null) {
            try {
                c.close();
            } catch (final IOException ignored) {
            }
        }
    }

    @Override
    public String roleName() {
        return "exchange-sim";
    }
}
