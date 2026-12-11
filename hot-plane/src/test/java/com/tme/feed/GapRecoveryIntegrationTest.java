package com.tme.feed;

import com.tme.book.BookBuilderAgent;
import com.tme.config.AeronChannels;
import com.tme.config.DriverConfig;
import com.tme.config.IdleStrategies;
import com.tme.probe.HftProbeAgent;
import com.tme.sim.ExchangeSimAgent;
import io.aeron.Aeron;
import io.aeron.ExclusivePublication;
import io.aeron.Subscription;
import io.aeron.driver.MediaDriver;
import org.agrona.concurrent.AgentRunner;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.net.InetSocketAddress;
import java.nio.file.Path;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class GapRecoveryIntegrationTest {

    @Test
    void smallGapDropFiveAndReorderThreeRecoveredByUnicastNak(@TempDir final Path tempDir) throws Exception {
        final long totalEvents = 2_000L;
        final int symbolCount = 8;
        final DriverConfig config = new DriverConfig(tempDir.resolve("aeron-nak").toString(), true, false);

        final ExchangeSimAgent.FaultConfig faults = new ExchangeSimAgent.FaultConfig(
            new long[]{200L, 450L, 700L, 1100L, 1500L},
            -1L,
            -1L,
            new long[]{300L, 850L, 1300L},
            4);

        try (MediaDriver driver = MediaDriver.launch(config.newMediaDriverContext(true));
             Aeron aeron = Aeron.connect(config.newAeronContext());
             ExclusivePublication ipcPub = aeron.addExclusivePublication(
                 AeronChannels.L3_IPC_CHANNEL, AeronChannels.L3_IPC_STREAM_ID);
             Subscription probeSub = aeron.addSubscription(
                 AeronChannels.L3_IPC_CHANNEL, AeronChannels.L3_IPC_STREAM_ID);
             Subscription bookSub = aeron.addSubscription(
                 AeronChannels.L3_IPC_CHANNEL, AeronChannels.L3_IPC_STREAM_ID)) {

            final ExchangeSimAgent sim;
            final InetSocketAddress localhostAny = new InetSocketAddress(AeronChannels.MOLD_UDP_HOST, 0);
            final FeedHandlerAgent feedHandler;
            try (java.net.DatagramSocket tmpNak = new java.net.DatagramSocket(0, java.net.InetAddress.getByName("127.0.0.1"))) {
                final int nakPort = tmpNak.getLocalPort();
                tmpNak.close();

                final InetSocketAddress nakAddr = new InetSocketAddress("127.0.0.1", nakPort);
                feedHandler = new FeedHandlerAgent(localhostAny, null, nakAddr, null, ipcPub, null);
                sim = new ExchangeSimAgent(
                    localhostAny,
                    feedHandler.localAddress(),
                    nakAddr,
                    null,
                    totalEvents,
                    1,
                    symbolCount,
                    TimeUnit.MICROSECONDS.toNanos(50L),
                    faults,
                    true);
                feedHandler.connectSender(sim.localAddress());
            }

            final HftProbeAgent probe = new HftProbeAgent(probeSub, 0L, totalEvents, 0L);
            final BookBuilderAgent bookBuilder = BookBuilderAgent.directSubscription(bookSub, null, symbolCount, 8192);

            try (AgentRunner probeRunner = new AgentRunner(IdleStrategies.backoff(), Throwable::printStackTrace, null, probe);
                 AgentRunner bookRunner = new AgentRunner(IdleStrategies.backoff(), Throwable::printStackTrace, null, bookBuilder);
                 AgentRunner feedRunner = new AgentRunner(IdleStrategies.backoff(), Throwable::printStackTrace, null, feedHandler);
                 AgentRunner simRunner = new AgentRunner(IdleStrategies.backoff(), Throwable::printStackTrace, null, sim)) {
                AgentRunner.startOnThread(probeRunner);
                AgentRunner.startOnThread(bookRunner);
                AgentRunner.startOnThread(feedRunner);
                AgentRunner.startOnThread(simRunner);

                final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(15L);
                while ((!probe.isCompleted() || bookBuilder.lastSeqNum() < totalEvents) && System.nanoTime() < deadline) {
                    Thread.sleep(5L);
                }
            }

            System.out.printf(
                "[SmallGapNAK] received=%d gaps=%d naksSent=%d naksServed=%d refHash=%x bookHash=%x%n",
                probe.receivedMessages(),
                probe.sequenceGaps(),
                feedHandler.nakSentCount(),
                sim.nakRequestsServed(),
                sim.referenceFullHash(),
                bookBuilder.computeFullHash());

            assertTrue(probe.isCompleted(), "Probe did not receive all events; got=" + probe.receivedMessages());
            assertEquals(totalEvents, probe.receivedMessages());
            assertEquals(0L, probe.sequenceGaps(), "Expected strict monotonic L3 output with 0 gaps");
            assertTrue(feedHandler.nakSentCount() >= 5L, "Expected >= 5 NAKs sent, got " + feedHandler.nakSentCount());
            assertTrue(sim.nakRequestsServed() >= 5L, "Expected >= 5 NAKs served, got " + sim.nakRequestsServed());
            assertEquals(0L, feedHandler.snapshotRecoveries(), "Small gaps must not trigger TCP snapshot");
            assertEquals(sim.referenceFullHash(), bookBuilder.computeFullHash(), "Final book hash mismatch after NAK recovery");
        }
    }

    @Test
    void largeGapDrop250ConsecutiveRecoveredViaBufferLiveBeforeSnapshot(@TempDir final Path tempDir) throws Exception {
        final long totalEvents = 2_000L;
        final int symbolCount = 8;
        final DriverConfig config = new DriverConfig(tempDir.resolve("aeron-snap").toString(), true, false);

        // Drop 250 consecutive packets (seq 501..750) to trigger buffer-live-before-snapshot recovery
        final ExchangeSimAgent.FaultConfig faults = new ExchangeSimAgent.FaultConfig(
            new long[0],
            501L,
            750L,
            new long[0],
            0);

        try (MediaDriver driver = MediaDriver.launch(config.newMediaDriverContext(true));
             Aeron aeron = Aeron.connect(config.newAeronContext());
             ExclusivePublication ipcPub = aeron.addExclusivePublication(
                 AeronChannels.L3_IPC_CHANNEL, AeronChannels.L3_IPC_STREAM_ID);
             Subscription bookSub = aeron.addSubscription(
                 AeronChannels.L3_IPC_CHANNEL, AeronChannels.L3_IPC_STREAM_ID)) {

            final InetSocketAddress localhostAny = new InetSocketAddress(AeronChannels.MOLD_UDP_HOST, 0);
            final int nakPort;
            final int snapPort;
            try (java.net.DatagramSocket s1 = new java.net.DatagramSocket(0, java.net.InetAddress.getByName("127.0.0.1"));
                 java.net.ServerSocket s2 = new java.net.ServerSocket(0, 1, java.net.InetAddress.getByName("127.0.0.1"))) {
                nakPort = s1.getLocalPort();
                snapPort = s2.getLocalPort();
            }

            final InetSocketAddress nakAddr = new InetSocketAddress("127.0.0.1", nakPort);
            final InetSocketAddress snapAddr = new InetSocketAddress("127.0.0.1", snapPort);

            final FeedHandlerAgent feedHandler = new FeedHandlerAgent(
                localhostAny, null, nakAddr, snapAddr, ipcPub, null);
            final ExchangeSimAgent sim = new ExchangeSimAgent(
                localhostAny,
                feedHandler.localAddress(),
                nakAddr,
                snapAddr,
                totalEvents,
                1,
                symbolCount,
                TimeUnit.MICROSECONDS.toNanos(100L),
                faults,
                true);
            feedHandler.connectSender(sim.localAddress());

            final BookBuilderAgent bookBuilder = BookBuilderAgent.directSubscription(bookSub, null, symbolCount, 8192);

            try (AgentRunner bookRunner = new AgentRunner(IdleStrategies.backoff(), Throwable::printStackTrace, null, bookBuilder);
                 AgentRunner feedRunner = new AgentRunner(IdleStrategies.backoff(), Throwable::printStackTrace, null, feedHandler);
                 AgentRunner simRunner = new AgentRunner(IdleStrategies.backoff(), Throwable::printStackTrace, null, sim)) {
                AgentRunner.startOnThread(bookRunner);
                AgentRunner.startOnThread(feedRunner);
                AgentRunner.startOnThread(simRunner);

                final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(15L);
                while ((!sim.isCompleted() || bookBuilder.lastSeqNum() < totalEvents) && System.nanoTime() < deadline) {
                    Thread.sleep(5L);
                }
            }

            System.out.printf(
                "[LargeGapSnapshot] lastSeq=%d snapshotsClient=%d snapshotsServer=%d activeOrders=%d refDepthHash=%x bookDepthHash=%x%n",
                bookBuilder.lastSeqNum(),
                feedHandler.snapshotRecoveries(),
                sim.snapshotsServed(),
                bookBuilder.activeOrderCount(),
                sim.referenceDepthHash(),
                bookBuilder.computeDepthHash());

            assertEquals(1L, feedHandler.snapshotRecoveries(), "Expected exactly 1 snapshot recovery");
            assertEquals(1L, sim.snapshotsServed(), "Expected ExchangeSimAgent to serve 1 TCP snapshot");
            assertEquals(totalEvents, bookBuilder.lastSeqNum(), "Expected BookBuilder to reach final live sequence");
            assertEquals(
                sim.referenceDepthHash(),
                bookBuilder.computeDepthHash(),
                "Final L2/L3 book depth hash must match reference bit-for-bit after buffer-live-before-snapshot recovery");
        }
    }
}
