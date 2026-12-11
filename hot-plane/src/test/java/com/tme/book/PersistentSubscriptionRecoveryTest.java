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
import io.aeron.archive.codecs.SourceLocation;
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

/**
 * Verifies Aeron 1.51+ official PersistentSubscription mid-stream recovery directly over aeron:ipc.
 */
class PersistentSubscriptionRecoveryTest {

    private static final long TOTAL_EVENTS = 200_000L;
    private static final long KILL_AT_EVENTS = 100_000L;
    private static final int SYMBOL_COUNT = 8;
    private static final int MAX_ORDERS = 8_192;
    private static final String LIVE_IPC_CHANNEL = "aeron:ipc?term-length=64m";
    private static final int LIVE_IPC_STREAM_ID = 1101;
    private static final int REPLAY_IPC_STREAM_ID = 1102;

    @Test
    void ipcPersistentSubscriptionRecoversMidStreamWithBitExactBookHash(@TempDir final Path tempDir) throws Exception {
        final DriverConfig config = new DriverConfig(tempDir.resolve("aeron-ps").toString(), true, false);
        final Path archiveDir = tempDir.resolve("archive-ps");
        final BookCheckpoint checkpoint = new BookCheckpoint(tempDir.resolve("ps-checkpoint.bin"));

        try (ArchivingDriverMain driverMain = ArchivingDriverMain.launch(config, archiveDir);
             Aeron aeron = Aeron.connect(config.newAeronContext());
             AeronArchive archive = ArchivingDriverMain.connectArchive(aeron, config)) {

            archive.startRecording(LIVE_IPC_CHANNEL, LIVE_IPC_STREAM_ID, SourceLocation.LOCAL);

            try (ExclusivePublication liveIpcPub = aeron.addExclusivePublication(LIVE_IPC_CHANNEL, LIVE_IPC_STREAM_ID);
                 Subscription refSub = aeron.addSubscription(LIVE_IPC_CHANNEL, LIVE_IPC_STREAM_ID)) {

                final long connDeadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10L);
                while (!liveIpcPub.isConnected() && System.nanoTime() < connDeadline) {
                    Thread.sleep(5L);
                }
                assertTrue(liveIpcPub.isConnected());

                final ArchivingDriverMain.RecordingInfo rec = ArchivingDriverMain.awaitLatestRecording(
                    archive, "aeron:ipc", LIVE_IPC_STREAM_ID, 5_000L);

                final FeedHandlerAgent feedHelper = new FeedHandlerAgent(
                    new InetSocketAddress(AeronChannels.MOLD_UDP_HOST, 0), null, liveIpcPub, null);
                final AtomicBoolean holdTail = new AtomicBoolean(true);

                final Agent publisher = new Agent() {
                    private long seq = 1L;
                    private long nextOrderId = 1_000_000L;
                    private long lastSlowNs = 0L;

                    @Override
                    public int doWork() {
                        if (seq > TOTAL_EVENTS) {
                            return 0;
                        }
                        final long now = System.nanoTime();
                        if (seq >= TOTAL_EVENTS - 20_000L && holdTail.get()) {
                            if (now - lastSlowNs < TimeUnit.MICROSECONDS.toNanos(200L)) {
                                return 0;
                            }
                            lastSlowNs = now;
                            emitOne(now);
                            return 1;
                        }
                        int batch = 0;
                        while (seq <= TOTAL_EVENTS && batch < 128) {
                            if (seq >= TOTAL_EVENTS - 20_000L && holdTail.get()) {
                                break;
                            }
                            emitOne(now);
                            batch++;
                        }
                        return batch;
                    }

                    private void emitOne(final long now) {
                        final long s = seq++;
                        final int sym = (int) (s % SYMBOL_COUNT);
                        final byte side = (byte) (s & 1L);
                        final long px = 1_000_000L + ((s % 40L) - 20L) * 100L;
                        // Keep resting order slab bounded by alternating add and full cancel after 400 orders
                        if (s <= 400L || (s & 1L) == 1L) {
                            feedHelper.publishEvent(
                                liveIpcPub, MoldUdp64Codec.MSG_ADD_ORDER, s, now,
                                1_700_000_000_000_000_000L + (s * 1_000L), nextOrderId++, sym, px, 100L, side);
                        } else {
                            final long cancelId = nextOrderId - 200L;
                            feedHelper.publishEvent(
                                liveIpcPub, MoldUdp64Codec.MSG_CANCEL_ORDER, s, now,
                                1_700_000_000_000_000_000L + (s * 1_000L), cancelId, sym, px, 100L, side);
                        }
                    }

                    @Override
                    public String roleName() {
                        return "ps-ipc-publisher";
                    }
                };

                final BookBuilderAgent referenceBook = BookBuilderAgent.directSubscription(
                    refSub, null, SYMBOL_COUNT, MAX_ORDERS);

                final BookBuilderAgent bb1 = BookBuilderAgent.withPersistentSubscription(
                    aeron,
                    newArchiveContext(config),
                    rec.recordingId(),
                    LIVE_IPC_CHANNEL,
                    LIVE_IPC_STREAM_ID,
                    LIVE_IPC_CHANNEL,
                    REPLAY_IPC_STREAM_ID,
                    null,
                    SYMBOL_COUNT,
                    MAX_ORDERS,
                    checkpoint,
                    50_000L);

                final AgentRunner refRunner = new AgentRunner(
                    IdleStrategies.backoff(), Throwable::printStackTrace, null, referenceBook);
                final AgentRunner pubRunner = new AgentRunner(
                    IdleStrategies.backoff(), Throwable::printStackTrace, null, publisher);
                final AgentRunner bb1Runner = new AgentRunner(
                    IdleStrategies.backoff(), Throwable::printStackTrace, null, bb1);
                AgentRunner bb2Runner = null;

                try {
                    AgentRunner.startOnThread(refRunner);
                    AgentRunner.startOnThread(bb1Runner);
                    AgentRunner.startOnThread(pubRunner);

                    final long killDeadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(15L);
                    while ((bb1.processedEvents() < KILL_AT_EVENTS || !checkpoint.exists())
                        && System.nanoTime() < killDeadline) {
                        Thread.sleep(5L);
                    }
                    assertTrue(bb1.processedEvents() >= KILL_AT_EVENTS);
                    assertTrue(checkpoint.exists());

                    final long killedAt = bb1.processedEvents();
                    bb1Runner.close();

                    // Restart via PersistentSubscription resuming from checkpoint over pure aeron:ipc
                    final BookBuilderAgent bb2 = BookBuilderAgent.withPersistentSubscription(
                        aeron,
                        newArchiveContext(config),
                        rec.recordingId(),
                        LIVE_IPC_CHANNEL,
                        LIVE_IPC_STREAM_ID,
                        LIVE_IPC_CHANNEL,
                        REPLAY_IPC_STREAM_ID + 1,
                        null,
                        SYMBOL_COUNT,
                        MAX_ORDERS,
                        checkpoint,
                        0L);
                    bb2Runner = new AgentRunner(
                        IdleStrategies.backoff(), Throwable::printStackTrace, null, bb2);
                    AgentRunner.startOnThread(bb2Runner);

                    final long liveDeadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(15L);
                    while (!bb2.isMerged() && System.nanoTime() < liveDeadline) {
                        Thread.sleep(5L);
                    }
                    assertTrue(bb2.isMerged(), "PersistentSubscription did not reach LIVE state");
                    holdTail.set(false);

                    final long doneDeadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(15L);
                    while ((referenceBook.lastSeqNum() < TOTAL_EVENTS || bb2.lastSeqNum() < TOTAL_EVENTS)
                        && System.nanoTime() < doneDeadline) {
                        Thread.sleep(5L);
                    }

                    System.out.printf(
                        "[PersistentSubscriptionIPC] killedAt=%d cpResumePos=%d isLive=%s joinedCnt=%d refHash=%x psHash=%x%n",
                        killedAt,
                        bb2.resumeStartPosition(),
                        bb2.isLive(),
                        bb2.persistentLiveJoinedCount(),
                        referenceBook.computeFullHash(),
                        bb2.computeFullHash());

                    assertFalse(bb2.isMergeFailed());
                    assertTrue(bb2.resumeStartPosition() > 0L);
                    assertTrue(bb2.persistentLiveJoinedCount() >= 1L, "Expected CnC liveJoinedCounter >= 1");
                    assertTrue(bb2.listenerLiveJoinedCount() >= 1L, "Expected listener onLiveJoined >= 1");
                    assertEquals(TOTAL_EVENTS, referenceBook.lastSeqNum());
                    assertEquals(TOTAL_EVENTS, bb2.lastSeqNum());
                    assertEquals(referenceBook.computeFullHash(), bb2.computeFullHash());
                } finally {
                    if (bb2Runner != null) {
                        bb2Runner.close();
                    }
                    bb1Runner.close();
                    pubRunner.close();
                    refRunner.close();
                    feedHelper.onClose();
                }
            }
        }
    }

    @Test
    void untetheredSlowConsumerFallsBackToArchiveReplayAndRejoinsLive(@TempDir final Path tempDir) throws Exception {
        final long totalEvents = 60_000L;
        final String smallTermPubChannel = "aeron:ipc?term-length=64k|alias=ps-untethered-pub";
        final String smallTermUntetheredLive = "aeron:ipc?term-length=64k|tether=false|alias=ps-untethered-live";
        final String smallTermReplay = "aeron:ipc?term-length=64k|alias=ps-untethered-replay";
        final int liveStreamId = 1201;
        final int replayStreamId = 1202;

        final DriverConfig config = new DriverConfig(tempDir.resolve("aeron-ps-slow").toString(), true, false);
        final Path archiveDir = tempDir.resolve("archive-ps-slow");

        try (ArchivingDriverMain driverMain = ArchivingDriverMain.launch(
                 config,
                 archiveDir,
                 driverCtx -> driverCtx
                     .timerIntervalNs(TimeUnit.MILLISECONDS.toNanos(50L))
                     .untetheredWindowLimitTimeoutNs(TimeUnit.MILLISECONDS.toNanos(100L))
                     .untetheredLingerTimeoutNs(TimeUnit.MILLISECONDS.toNanos(100L))
                     .untetheredRestingTimeoutNs(TimeUnit.MILLISECONDS.toNanos(100L)),
                 null);
             Aeron aeron = Aeron.connect(config.newAeronContext());
             AeronArchive archive = ArchivingDriverMain.connectArchive(aeron, config)) {

            archive.startRecording(smallTermPubChannel, liveStreamId, SourceLocation.LOCAL);

            try (ExclusivePublication pub = aeron.addExclusivePublication(smallTermPubChannel, liveStreamId);
                 Subscription refSub = aeron.addSubscription(smallTermPubChannel, liveStreamId)) {

                final long connDeadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10L);
                while (!pub.isConnected() && System.nanoTime() < connDeadline) {
                    Thread.sleep(5L);
                }
                assertTrue(pub.isConnected());

                final ArchivingDriverMain.RecordingInfo rec = ArchivingDriverMain.awaitLatestRecording(
                    archive, "aeron:ipc", liveStreamId, 5_000L);

                final FeedHandlerAgent feedHelper = new FeedHandlerAgent(
                    new InetSocketAddress(AeronChannels.MOLD_UDP_HOST, 0), null, pub, null);
                final AtomicBoolean stallConsumer = new AtomicBoolean(false);
                final AtomicBoolean holdTail = new AtomicBoolean(true);

                final BookBuilderAgent referenceBook = BookBuilderAgent.directSubscription(
                    refSub, null, SYMBOL_COUNT, MAX_ORDERS);
                final BookBuilderAgent slowBook = BookBuilderAgent.withPersistentSubscription(
                    aeron,
                    newArchiveContext(config),
                    rec.recordingId(),
                    smallTermUntetheredLive,
                    liveStreamId,
                    smallTermReplay,
                    replayStreamId,
                    null,
                    SYMBOL_COUNT,
                    MAX_ORDERS,
                    null,
                    0L);

                // Gate wrapper that pauses slowBook.doWork() on command to simulate a real slow consumer stall
                final Agent gatedSlowAgent = new Agent() {
                    @Override
                    public int doWork() {
                        if (stallConsumer.get()) {
                            return 0;
                        }
                        return slowBook.doWork();
                    }

                    @Override
                    public void onClose() {
                        slowBook.onClose();
                    }

                    @Override
                    public String roleName() {
                        return "gated-slow-book";
                    }
                };

                final Agent publisher = new Agent() {
                    private long seq = 1L;
                    private long nextOrderId = 5_000_000L;
                    private long lastSlowNs = 0L;

                    @Override
                    public int doWork() {
                        if (seq > totalEvents) {
                            return 0;
                        }
                        final long now = System.nanoTime();
                        if (seq >= totalEvents - 10_000L && holdTail.get()) {
                            if (now - lastSlowNs < TimeUnit.MICROSECONDS.toNanos(200L)) {
                                return 0;
                            }
                            lastSlowNs = now;
                            emit(now);
                            return 1;
                        }
                        if (!stallConsumer.get() && seq < 5_000L) {
                            // Gentle initial cadence until slowBook joins live
                            if (now - lastSlowNs < TimeUnit.MICROSECONDS.toNanos(100L)) {
                                return 0;
                            }
                            lastSlowNs = now;
                            emit(now);
                            return 1;
                        }
                        int batch = 0;
                        while (seq <= totalEvents && batch < 64) {
                            if (seq >= totalEvents - 10_000L && holdTail.get()) {
                                break;
                            }
                            emit(now);
                            batch++;
                        }
                        return batch;
                    }

                    private void emit(final long now) {
                        final long s = seq++;
                        final int sym = (int) (s % SYMBOL_COUNT);
                        final byte side = (byte) (s & 1L);
                        final long px = 1_000_000L + ((s % 40L) - 20L) * 100L;
                        if (s <= 400L || (s & 1L) == 1L) {
                            feedHelper.publishEvent(
                                pub, MoldUdp64Codec.MSG_ADD_ORDER, s, now,
                                1_700_000_000_000_000_000L + (s * 1_000L), nextOrderId++, sym, px, 100L, side);
                        } else {
                            feedHelper.publishEvent(
                                pub, MoldUdp64Codec.MSG_CANCEL_ORDER, s, now,
                                1_700_000_000_000_000_000L + (s * 1_000L), nextOrderId - 200L, sym, px, 100L, side);
                        }
                    }

                    @Override
                    public String roleName() {
                        return "untethered-pub";
                    }
                };

                try (AgentRunner refRunner = new AgentRunner(
                         IdleStrategies.backoff(), Throwable::printStackTrace, null, referenceBook);
                     AgentRunner slowRunner = new AgentRunner(
                         IdleStrategies.backoff(), Throwable::printStackTrace, null, gatedSlowAgent);
                     AgentRunner pubRunner = new AgentRunner(
                         IdleStrategies.backoff(), Throwable::printStackTrace, null, publisher)) {
                    AgentRunner.startOnThread(refRunner);
                    AgentRunner.startOnThread(slowRunner);
                    AgentRunner.startOnThread(pubRunner);

                    // 1. Wait for initial live join
                    final long joinDeadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10L);
                    while ((!slowBook.isLive() || slowBook.processedEvents() < 500L)
                        && System.nanoTime() < joinDeadline) {
                        Thread.sleep(5L);
                    }
                    assertTrue(slowBook.isLive(), "Slow consumer did not join live initially");

                    // 2. Deliberately stall slowBook for 500ms while publisher blasts across 64KB terms
                    final long refBeforeStall = referenceBook.processedEvents();
                    stallConsumer.set(true);
                    Thread.sleep(500L);
                    final long refAdvancedWhileStalled = referenceBook.processedEvents() - refBeforeStall;

                    // 3. Resume slowBook -> Aeron detached untethered sub (onLiveLeft), auto-replays, rejoins live
                    stallConsumer.set(false);
                    final long rejoinDeadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(15L);
                    while ((slowBook.persistentLiveLeftCount() < 1L || slowBook.persistentLiveJoinedCount() < 2L)
                        && System.nanoTime() < rejoinDeadline) {
                        Thread.sleep(10L);
                    }
                    holdTail.set(false);

                    final long doneDeadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(15L);
                    while ((referenceBook.lastSeqNum() < totalEvents || slowBook.lastSeqNum() < totalEvents)
                        && System.nanoTime() < doneDeadline) {
                        Thread.sleep(5L);
                    }

                    System.out.printf(
                        "[UntetheredFallback] refAdvancedWhileSlowStalled=%d liveLeft=%d liveJoined=%d listenerLeft=%d listenerJoined=%d isLive=%s refHash=%x slowHash=%x%n",
                        refAdvancedWhileStalled,
                        slowBook.persistentLiveLeftCount(),
                        slowBook.persistentLiveJoinedCount(),
                        slowBook.listenerLiveLeftCount(),
                        slowBook.listenerLiveJoinedCount(),
                        slowBook.isLive(),
                        referenceBook.computeFullHash(),
                        slowBook.computeFullHash());

                    // 64KB term holds ~340 events (32KB window); advancing >10,000 events while slowBook is frozen proves untethering worked
                    assertTrue(refAdvancedWhileStalled > 10_000L,
                        "Expected publisher & healthy subscriber to advance >10k events while untethered consumer stalled; got=" + refAdvancedWhileStalled);
                    assertTrue(slowBook.persistentLiveLeftCount() >= 1L, "Expected untethered fallback onLiveLeft >= 1");
                    assertTrue(slowBook.persistentLiveJoinedCount() >= 2L, "Expected automatic rejoin onLiveJoined >= 2");
                    assertTrue(slowBook.listenerLiveLeftCount() >= 1L);
                    assertTrue(slowBook.listenerLiveJoinedCount() >= 2L);
                    assertTrue(slowBook.isLive(), "Expected PersistentSubscription back in LIVE state");
                    assertEquals(totalEvents, slowBook.lastSeqNum());
                    assertEquals(referenceBook.computeFullHash(), slowBook.computeFullHash(),
                        "Book hash must match bit-for-bit after untethered fallback + Archive replay + live rejoin");
                } finally {
                    feedHelper.onClose();
                }
            }
        }
    }

    private static AeronArchive.Context newArchiveContext(final DriverConfig config) {
        return new AeronArchive.Context()
            .aeronDirectoryName(config.aeronDir())
            .controlRequestChannel(AeronChannels.ARCHIVE_CONTROL_CHANNEL)
            .controlRequestStreamId(AeronChannels.ARCHIVE_CONTROL_STREAM_ID)
            .controlResponseChannel(AeronChannels.ARCHIVE_CONTROL_RESPONSE_CHANNEL)
            .controlResponseStreamId(AeronChannels.ARCHIVE_CONTROL_RESPONSE_STREAM_ID)
            .idleStrategy(IdleStrategies.backoff());
    }
}
