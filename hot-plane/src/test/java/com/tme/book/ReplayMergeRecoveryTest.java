package com.tme.book;

import com.tme.config.AeronChannels;
import com.tme.config.DriverConfig;
import com.tme.config.IdleStrategies;
import com.tme.driver.ArchivingDriverMain;
import com.tme.feed.FeedHandlerAgent;
import com.tme.protocol.MoldUdp64Codec;
import io.aeron.Aeron;
import io.aeron.ExclusivePublication;
import io.aeron.Subscription;
import io.aeron.archive.client.AeronArchive;
import org.agrona.concurrent.Agent;
import org.agrona.concurrent.AgentRunner;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.net.InetSocketAddress;
import java.nio.file.Path;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class ReplayMergeRecoveryTest {

    private static final long TOTAL_EVENTS = 1_000_000L;
    private static final long KILL_AT_EVENTS = 500_000L;
    private static final long CHECKPOINT_INTERVAL = 200_000L;
    private static final int SYMBOL_COUNT = 16;
    private static final int MAX_ORDERS = 16_384;

    @Test
    void midStreamBookBuilderKillRecoversViaReplayMergeWithBitExactFinalBookHash(@TempDir final Path tempDir) throws Exception {
        final DriverConfig config = new DriverConfig(tempDir.resolve("aeron-rm").toString(), true, false);
        final Path archiveDir = tempDir.resolve("archive-rm");
        final BookCheckpoint checkpoint = new BookCheckpoint(tempDir.resolve("book-checkpoint.bin"));

        try (ArchivingDriverMain driverMain = ArchivingDriverMain.launch(config, archiveDir);
             Aeron aeron = Aeron.connect(config.newAeronContext());
             AeronArchive archive = ArchivingDriverMain.connectArchive(aeron, config)) {

            ArchivingDriverMain.startCoreRecordings(archive);

            try (ExclusivePublication ipcPub = aeron.addExclusivePublication(
                     AeronChannels.L3_IPC_CHANNEL, AeronChannels.L3_IPC_STREAM_ID);
                 ExclusivePublication mdcPub = aeron.addExclusivePublication(
                     AeronChannels.L3_MDC_CHANNEL, AeronChannels.L3_MDC_STREAM_ID);
                 ExclusivePublication bookOutPub = aeron.addExclusivePublication(
                     AeronChannels.BOOK_L2_IPC_CHANNEL, AeronChannels.BOOK_L2_IPC_STREAM_ID);
                 Subscription refIpcSub = aeron.addSubscription(
                     AeronChannels.L3_IPC_CHANNEL, AeronChannels.L3_IPC_STREAM_ID)) {

                final long connDeadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10L);
                while ((!ipcPub.isConnected() || !mdcPub.isConnected() || !bookOutPub.isConnected())
                    && System.nanoTime() < connDeadline) {
                    Thread.sleep(5L);
                }
                assertTrue(ipcPub.isConnected(), "IPC pub did not connect");
                assertTrue(mdcPub.isConnected(), "MDC pub did not connect");
                assertTrue(bookOutPub.isConnected(), "Stream 2001 BookOut IPC pub did not connect to local Archive spy");

                final ArchivingDriverMain.RecordingInfo l3Rec = ArchivingDriverMain.awaitLatestRecording(
                    archive, "control=localhost:40123", AeronChannels.L3_MDC_STREAM_ID, 5_000L);
                final ArchivingDriverMain.RecordingInfo l2Rec = ArchivingDriverMain.awaitLatestRecording(
                    archive, "aeron:ipc", AeronChannels.BOOK_L2_IPC_STREAM_ID, 5_000L);

                final FeedHandlerAgent feedHelper = new FeedHandlerAgent(
                    new InetSocketAddress(AeronChannels.MOLD_UDP_HOST, 0), null, ipcPub, mdcPub);

                final AtomicBoolean holdTailForMerge = new AtomicBoolean(true);
                final LiveL3WorkloadAgent workload = new LiveL3WorkloadAgent(
                    feedHelper, ipcPub, mdcPub, TOTAL_EVENTS, SYMBOL_COUNT, holdTailForMerge);

                // Uninterrupted ground-truth reference BookBuilder on Stream 1001 IPC
                final BookBuilderAgent referenceBook = BookBuilderAgent.directSubscription(
                    refIpcSub, null, SYMBOL_COUNT, MAX_ORDERS);

                // Each ReplayMerge agent thread owns its own AeronArchive client (AeronArchive is single-threaded)
                final AeronArchive bb1Archive = ArchivingDriverMain.connectArchive(aeron, config);
                AeronArchive bb2Archive = null;
                AeronArchive bb3Archive = null;

                // BookBuilder #1 on Stream 1002 via ReplayMerge (will be killed mid-stream at ~500K events)
                final BookBuilderAgent bookBuilder1 = BookBuilderAgent.withReplayMerge(
                    aeron,
                    bb1Archive,
                    l3Rec.recordingId(),
                    l3Rec.sessionId(),
                    bookOutPub,
                    SYMBOL_COUNT,
                    MAX_ORDERS,
                    checkpoint,
                    CHECKPOINT_INTERVAL);

                final AgentRunner refRunner = new AgentRunner(
                    IdleStrategies.backoff(), Throwable::printStackTrace, null, referenceBook);
                final AgentRunner pubRunner = new AgentRunner(
                    IdleStrategies.backoff(), Throwable::printStackTrace, null, workload);
                final AgentRunner bb1Runner = new AgentRunner(
                    IdleStrategies.backoff(), Throwable::printStackTrace, null, bookBuilder1);

                BookBuilderAgent bookBuilderCheckpoint = null;
                BookBuilderAgent bookBuilderFromZero = null;
                AgentRunner bb2Runner = null;
                AgentRunner bb3Runner = null;

                try {
                    AgentRunner.startOnThread(refRunner);
                    AgentRunner.startOnThread(bb1Runner);
                    AgentRunner.startOnThread(pubRunner);

                    // Wait until BookBuilder #1 processes >= 500,000 events and persists checkpoint(s)
                    final long killDeadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(25L);
                    while ((bookBuilder1.processedEvents() < KILL_AT_EVENTS || !checkpoint.exists())
                        && System.nanoTime() < killDeadline) {
                        Thread.sleep(5L);
                    }
                    assertTrue(bookBuilder1.processedEvents() >= KILL_AT_EVENTS,
                        "BookBuilder #1 did not reach 500k; got=" + bookBuilder1.processedEvents());
                    assertTrue(checkpoint.exists(), "BookCheckpoint was not written before kill");

                    final long killedAtEvents = bookBuilder1.processedEvents();
                    // Kill BookBuilder #1 mid-stream while FeedHandler continues live publishing
                    bb1Runner.close();

                    // Let live stream advance ahead while BookBuilder is offline
                    final long advanceTarget = Math.min(TOTAL_EVENTS - 100_000L, workload.publishedEvents() + 100_000L);
                    final long advDeadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10L);
                    while (workload.publishedEvents() < advanceTarget && System.nanoTime() < advDeadline) {
                        Thread.sleep(5L);
                    }

                    // Start BookBuilder #2 (checkpoint-assisted ReplayMerge) & BookBuilder #3 (byte-0 ReplayMerge)
                    bb2Archive = ArchivingDriverMain.connectArchive(aeron, config);
                    bb3Archive = ArchivingDriverMain.connectArchive(aeron, config);
                    bookBuilderCheckpoint = BookBuilderAgent.withReplayMerge(
                        aeron,
                        bb2Archive,
                        l3Rec.recordingId(),
                        l3Rec.sessionId(),
                        null,
                        SYMBOL_COUNT,
                        MAX_ORDERS,
                        checkpoint,
                        0L);
                    bookBuilderFromZero = BookBuilderAgent.withReplayMerge(
                        aeron,
                        bb3Archive,
                        l3Rec.recordingId(),
                        l3Rec.sessionId(),
                        null,
                        SYMBOL_COUNT,
                        MAX_ORDERS,
                        null,
                        0L);

                    bb2Runner = new AgentRunner(
                        IdleStrategies.backoff(), Throwable::printStackTrace, null, bookBuilderCheckpoint);
                    bb3Runner = new AgentRunner(
                        IdleStrategies.backoff(), Throwable::printStackTrace, null, bookBuilderFromZero);
                    AgentRunner.startOnThread(bb2Runner);
                    AgentRunner.startOnThread(bb3Runner);

                    // Wait for both recovering BookBuilders to transition past ATTEMPT_LIVE_JOIN to MERGED
                    final long mergeDeadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(25L);
                    while ((!bookBuilderCheckpoint.isMerged() || !bookBuilderFromZero.isMerged())
                        && System.nanoTime() < mergeDeadline) {
                        Thread.sleep(5L);
                    }
                    assertTrue(bookBuilderCheckpoint.isMerged(), "Checkpoint BookBuilder did not reach MERGED");
                    assertTrue(bookBuilderFromZero.isMerged(), "Zero-pos BookBuilder did not reach MERGED");

                    // Release final live tail to complete 1,000,000 events at full speed
                    holdTailForMerge.set(false);

                    final long doneDeadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(25L);
                    while ((referenceBook.lastSeqNum() < TOTAL_EVENTS
                        || bookBuilderCheckpoint.lastSeqNum() < TOTAL_EVENTS
                        || bookBuilderFromZero.lastSeqNum() < TOTAL_EVENTS)
                        && System.nanoTime() < doneDeadline) {
                        Thread.sleep(5L);
                    }

                    final long stream2001RecordedPos = archive.getRecordingPosition(l2Rec.recordingId());
                    System.out.printf(
                        "[ReplayMerge] killedAt=%d cpResumePos=%d cpMerged=%s zeroMerged=%s refHash=%x cpHash=%x zeroHash=%x stream2001RecPos=%d%n",
                        killedAtEvents,
                        bookBuilderCheckpoint.resumeStartPosition(),
                        bookBuilderCheckpoint.isMerged(),
                        bookBuilderFromZero.isMerged(),
                        referenceBook.computeFullHash(),
                        bookBuilderCheckpoint.computeFullHash(),
                        bookBuilderFromZero.computeFullHash(),
                        stream2001RecordedPos);

                    assertFalse(bookBuilderCheckpoint.isMergeFailed());
                    assertFalse(bookBuilderFromZero.isMergeFailed());
                    assertTrue(bookBuilderCheckpoint.resumeStartPosition() > 0L, "Expected checkpoint startPosition > 0");
                    assertEquals(0L, bookBuilderFromZero.resumeStartPosition());

                    assertEquals(TOTAL_EVENTS, referenceBook.lastSeqNum());
                    assertEquals(TOTAL_EVENTS, bookBuilderCheckpoint.lastSeqNum());
                    assertEquals(TOTAL_EVENTS, bookBuilderFromZero.lastSeqNum());
                    assertEquals(TOTAL_EVENTS, bookBuilderFromZero.processedEvents(), "Expected 0 gaps/duplicates on full replay");

                    assertEquals(
                        referenceBook.computeFullHash(),
                        bookBuilderCheckpoint.computeFullHash(),
                        "Checkpoint-assisted ReplayMerge final book hash mismatch");
                    assertEquals(
                        referenceBook.computeFullHash(),
                        bookBuilderFromZero.computeFullHash(),
                        "Full ReplayMerge final book hash mismatch");
                    assertTrue(stream2001RecordedPos > 0L, "Expected Stream 2001 Archive recording to capture L1/L2 output");
                } finally {
                    closeQuietly(bb3Runner);
                    closeQuietly(bb2Runner);
                    closeQuietly(bb1Runner);
                    closeQuietly(pubRunner);
                    closeQuietly(refRunner);
                    if (bb3Archive != null) {
                        bb3Archive.close();
                    }
                    if (bb2Archive != null) {
                        bb2Archive.close();
                    }
                    bb1Archive.close();
                    feedHelper.onClose();
                }
            }
        }
    }

    private static void closeQuietly(final AgentRunner runner) {
        if (runner != null) {
            runner.close();
        }
    }

    /**
     * Publishes a deterministic 1,000,000-event Add/Modify/Cancel/Execute stream identically
     * to Stream 1001 (IPC reference) and Stream 1002 (MDC + Archive).
     */
    private static final class LiveL3WorkloadAgent implements Agent {
        private static final int TARGET_RESTING = 500;
        private static final long TAIL_HOLD_THRESHOLD = 950_000L;

        private final FeedHandlerAgent feed;
        private final ExclusivePublication ipcPub;
        private final ExclusivePublication mdcPub;
        private final long totalEvents;
        private final int symbolCount;
        private final AtomicBoolean holdTailForMerge;

        private final OrderSlab tracker = new OrderSlab(MAX_ORDERS);
        private final long[] liveRing = new long[MAX_ORDERS];
        private int ringHead = 0;
        private int ringTail = 0;

        private long seqNum = 1L;
        private long nextOrderId = 1_000_000L;
        private long lastSlowEmitNs = 0L;

        private LiveL3WorkloadAgent(
            final FeedHandlerAgent feed,
            final ExclusivePublication ipcPub,
            final ExclusivePublication mdcPub,
            final long totalEvents,
            final int symbolCount,
            final AtomicBoolean holdTailForMerge) {
            this.feed = feed;
            this.ipcPub = ipcPub;
            this.mdcPub = mdcPub;
            this.totalEvents = totalEvents;
            this.symbolCount = symbolCount;
            this.holdTailForMerge = holdTailForMerge;
        }

        private long publishedEvents() {
            return seqNum - 1L;
        }

        @Override
        public int doWork() {
            if (seqNum > totalEvents) {
                return 0;
            }
            if (seqNum >= TAIL_HOLD_THRESHOLD && holdTailForMerge.get()) {
                // Keep live stream ticking gently while late-joining ReplayMerge instances complete live join
                final long now = System.nanoTime();
                if (now - lastSlowEmitNs < TimeUnit.MICROSECONDS.toNanos(200L)) {
                    return 0;
                }
                lastSlowEmitNs = now;
                emitOne(now);
                return 1;
            }

            final long now = System.nanoTime();
            int batch = 0;
            while (seqNum <= totalEvents && batch < 128) {
                if (seqNum >= TAIL_HOLD_THRESHOLD && holdTailForMerge.get()) {
                    break;
                }
                emitOne(now);
                batch++;
            }
            return batch;
        }

        private void emitOne(final long nowNs) {
            final long seq = seqNum++;
            byte msgType = MoldUdp64Codec.MSG_ADD_ORDER;
            int symbolId = (int) (seq % symbolCount);
            byte side = (byte) (seq & 1L);
            long orderId;
            long priceTicks = 1_000_000L + ((seq % 40L) - 20L) * 100L;
            long qty = 100L + (seq % 10L) * 10L;

            final int op = (int) (seq % 5L);
            final boolean forceReduce = tracker.activeCount() >= (TARGET_RESTING * 2);
            if ((tracker.activeCount() >= TARGET_RESTING && op != 0) || forceReduce) {
                final int slot = pickActiveSlot();
                if (slot != OrderSlab.NULL_SLOT) {
                    orderId = tracker.orderId(slot);
                    symbolId = tracker.symbolId(slot);
                    side = tracker.side(slot);
                    final long oldPrice = tracker.priceTicks(slot);
                    final long oldQty = tracker.qty(slot);
                    if (!forceReduce && op == 1) {
                        msgType = MoldUdp64Codec.MSG_MODIFY_ORDER;
                        priceTicks = oldPrice + (((seq & 2L) == 0L) ? 100L : -100L);
                        qty = Math.max(10L, oldQty + 20L);
                        tracker.update(slot, priceTicks, qty);
                        liveRing[ringTail++ % liveRing.length] = orderId;
                    } else if (forceReduce || op == 2) {
                        msgType = MoldUdp64Codec.MSG_CANCEL_ORDER;
                        priceTicks = oldPrice;
                        qty = oldQty;
                        tracker.reduceQty(slot, qty);
                    } else {
                        msgType = MoldUdp64Codec.MSG_EXECUTE_ORDER;
                        priceTicks = oldPrice;
                        qty = Math.min(oldQty, 50L);
                        final long rem = tracker.reduceQty(slot, qty);
                        if (rem > 0L) {
                            liveRing[ringTail++ % liveRing.length] = orderId;
                        }
                    }
                } else {
                    orderId = nextOrderId++;
                    tracker.add(orderId, symbolId, side, priceTicks, qty);
                    liveRing[ringTail++ % liveRing.length] = orderId;
                }
            } else {
                orderId = nextOrderId++;
                tracker.add(orderId, symbolId, side, priceTicks, qty);
                liveRing[ringTail++ % liveRing.length] = orderId;
            }

            // Use deterministic synthetic exchange timestamp (1ms increments) so rollingVol5m is 100% deterministic
            final long exchTsNs = 1_700_000_000_000_000_000L + (seq * 1_000L);
            feed.publishEvent(ipcPub, msgType, seq, nowNs, exchTsNs, orderId, symbolId, priceTicks, qty, side);
            feed.publishEvent(mdcPub, msgType, seq, nowNs, exchTsNs, orderId, symbolId, priceTicks, qty, side);
        }

        private int pickActiveSlot() {
            while (ringHead < ringTail) {
                final long oid = liveRing[ringHead++ % liveRing.length];
                final int slot = tracker.findSlot(oid);
                if (slot != OrderSlab.NULL_SLOT) {
                    return slot;
                }
            }
            for (int i = 0; i < tracker.capacity(); i++) {
                if (tracker.isActive(i)) {
                    return i;
                }
            }
            return OrderSlab.NULL_SLOT;
        }

        @Override
        public String roleName() {
            return "live-l3-workload";
        }
    }
}
