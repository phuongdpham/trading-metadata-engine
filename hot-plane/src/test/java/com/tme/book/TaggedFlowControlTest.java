package com.tme.book;

import com.tme.config.AeronChannels;
import com.tme.config.DriverConfig;
import com.tme.config.IdleStrategies;
import com.tme.driver.ArchivingDriverMain;
import com.tme.feed.FeedHandlerAgent;
import com.tme.probe.HftProbeAgent;
import com.tme.protocol.MoldUdp64Codec;
import io.aeron.Aeron;
import io.aeron.ExclusivePublication;
import io.aeron.FragmentAssembler;
import io.aeron.Subscription;
import io.aeron.archive.client.AeronArchive;
import org.agrona.concurrent.Agent;
import org.agrona.concurrent.AgentRunner;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.net.InetSocketAddress;
import java.nio.file.Path;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class TaggedFlowControlTest {

    private static final long TOTAL_EVENTS = 100_000L;
    private static final String UNTAGGED_MDC_SUB =
        "aeron:udp?endpoint=localhost:0|control=localhost:40123|control-mode=dynamic";

    @Test
    void stalledUntaggedSubscriberNeverStallsFeedHandlerAndArchiveDropsZeroFrames(@TempDir final Path tempDir) throws Exception {
        final DriverConfig config = new DriverConfig(tempDir.resolve("aeron-fc").toString(), true, false);
        final Path archiveDir = tempDir.resolve("archive-fc");

        try (ArchivingDriverMain driverMain = ArchivingDriverMain.launch(config, archiveDir);
             Aeron aeron = Aeron.connect(config.newAeronContext());
             AeronArchive archive = ArchivingDriverMain.connectArchive(aeron, config)) {

            ArchivingDriverMain.startCoreRecordings(archive);

            try (ExclusivePublication mdcPub = aeron.addExclusivePublication(
                     AeronChannels.L3_MDC_CHANNEL, AeronChannels.L3_MDC_STREAM_ID);
                 Subscription stalledUntaggedSub = aeron.addSubscription(
                     UNTAGGED_MDC_SUB, AeronChannels.L3_MDC_STREAM_ID);
                 Subscription healthyTaggedSub = aeron.addSubscription(
                     AeronChannels.L3_MDC_TAGGED_SUB_CHANNEL, AeronChannels.L3_MDC_STREAM_ID)) {

                final long connectDeadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10L);
                while ((!mdcPub.isConnected() || !stalledUntaggedSub.isConnected() || !healthyTaggedSub.isConnected())
                    && System.nanoTime() < connectDeadline) {
                    Thread.sleep(5L);
                }
                assertTrue(mdcPub.isConnected(), "MDC publication did not connect");
                assertTrue(stalledUntaggedSub.isConnected(), "Untagged stalled subscriber did not connect");
                assertTrue(healthyTaggedSub.isConnected(), "Healthy gtag=101 subscriber did not connect");

                final FeedHandlerAgent feedHandler = new FeedHandlerAgent(
                    new InetSocketAddress(AeronChannels.MOLD_UDP_HOST, 0), null, null, mdcPub);
                final HftProbeAgent healthyProbe = new HftProbeAgent(healthyTaggedSub, 0L, TOTAL_EVENTS, 0L);

                final Agent publisherAgent = new Agent() {
                    private long seq = 1L;

                    @Override
                    public int doWork() {
                        int batch = 0;
                        while (seq <= TOTAL_EVENTS && batch < 64) {
                            final long s = seq++;
                            feedHandler.publishEvent(
                                mdcPub,
                                MoldUdp64Codec.MSG_ADD_ORDER,
                                s,
                                System.nanoTime(),
                                System.nanoTime(),
                                1_000_000L + s,
                                (int) (s & 15L),
                                1_000_000L + (s % 50L) * 100L,
                                100L,
                                (byte) (s & 1L));
                            batch++;
                        }
                        return batch;
                    }

                    @Override
                    public String roleName() {
                        return "tagged-fc-publisher";
                    }
                };

                final long startNs = System.nanoTime();
                try (AgentRunner probeRunner = new AgentRunner(
                         IdleStrategies.backoff(), Throwable::printStackTrace, null, healthyProbe);
                     AgentRunner pubRunner = new AgentRunner(
                         IdleStrategies.backoff(), Throwable::printStackTrace, null, publisherAgent)) {
                    AgentRunner.startOnThread(probeRunner);
                    AgentRunner.startOnThread(pubRunner);

                    // Intentionally NEVER poll stalledUntaggedSub; 100k events (~9.6MB) far exceeds its UDP rcv-wnd
                    final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(15L);
                    while (!healthyProbe.isCompleted() && System.nanoTime() < deadline) {
                        Thread.sleep(5L);
                    }
                } finally {
                    feedHandler.onClose();
                }

                final double elapsedMs = (System.nanoTime() - startNs) / 1_000_000.0;
                final long finalPubPos = mdcPub.position();

                // Verify Archive recorded 100% of frames by waiting for stopPosition == finalPubPos and replaying all 100k
                final ArchivingDriverMain.RecordingInfo rec = ArchivingDriverMain.awaitLatestRecording(
                    archive, "control=localhost:40123", AeronChannels.L3_MDC_STREAM_ID, 5_000L);

                final long recWaitDeadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10L);
                while (archive.getRecordingPosition(rec.recordingId()) < finalPubPos
                    && System.nanoTime() < recWaitDeadline) {
                    Thread.sleep(5L);
                }
                final long recordedPos = archive.getRecordingPosition(rec.recordingId());

                // Replay the entire recording to confirm 100,000 intact frames with 0 drops
                final AtomicLong replayedCount = new AtomicLong(0L);
                final int replayStreamId = 9002;
                try (Subscription replaySub = aeron.addSubscription("aeron:ipc", replayStreamId)) {
                    archive.startReplay(rec.recordingId(), 0L, recordedPos, "aeron:ipc", replayStreamId);
                    final FragmentAssembler verifier = new FragmentAssembler((buf, off, len, hdr) -> replayedCount.incrementAndGet());
                    final long replayDeadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10L);
                    while (replayedCount.get() < TOTAL_EVENTS && System.nanoTime() < replayDeadline) {
                        if (replaySub.poll(verifier, 64) == 0) {
                            Thread.onSpinWait();
                        }
                    }
                }

                System.out.printf(
                    "[TaggedFlowControl] elapsed=%.1fms healthyRecv=%d gaps=%d archiveReplayed=%d pubPos=%d recPos=%d backpressure=%d%n",
                    elapsedMs,
                    healthyProbe.receivedMessages(),
                    healthyProbe.sequenceGaps(),
                    replayedCount.get(),
                    finalPubPos,
                    recordedPos,
                    feedHandler.backpressureCount());

                assertTrue(healthyProbe.isCompleted(), "Healthy gtag=101 subscriber stalled or timed out");
                assertEquals(TOTAL_EVENTS, healthyProbe.receivedMessages());
                assertEquals(0L, healthyProbe.sequenceGaps());
                assertEquals(finalPubPos, recordedPos, "Archive did not capture every byte published");
                assertEquals(TOTAL_EVENTS, replayedCount.get(), "Archive replay dropped frames");
            }
        }
    }
}
