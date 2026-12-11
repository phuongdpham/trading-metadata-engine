package com.tme.feed;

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

class Phase1PipelineSmokeTest {

    @Test
    void moldUdpToFeedHandlerToAeronIpcDeliversAllEventsWithZeroGaps(@TempDir final Path tempDir) throws Exception {
        final long totalMessages = 10_000L;
        final DriverConfig config = new DriverConfig(tempDir.resolve("aeron").toString(), true, false);

        try (MediaDriver driver = MediaDriver.launch(config.newMediaDriverContext(true));
             Aeron aeron = Aeron.connect(config.newAeronContext());
             ExclusivePublication ipcPub = aeron.addExclusivePublication(
                 AeronChannels.L3_IPC_CHANNEL, AeronChannels.L3_IPC_STREAM_ID);
             Subscription ipcSub = aeron.addSubscription(
                 AeronChannels.L3_IPC_CHANNEL, AeronChannels.L3_IPC_STREAM_ID)) {

            final FeedHandlerAgent feedHandler = new FeedHandlerAgent(
                new InetSocketAddress(AeronChannels.MOLD_UDP_HOST, 0),
                null,
                ipcPub,
                null);
            final ExchangeSimAgent sim = new ExchangeSimAgent(
                new InetSocketAddress(AeronChannels.MOLD_UDP_HOST, 0),
                feedHandler.localAddress(),
                totalMessages,
                20,
                16,
                TimeUnit.MICROSECONDS.toNanos(20L));
            feedHandler.connectSender(sim.localAddress());

            final HftProbeAgent probe = new HftProbeAgent(ipcSub, 0L, totalMessages, 0L);

            try (AgentRunner probeRunner = new AgentRunner(IdleStrategies.backoff(), Throwable::printStackTrace, null, probe);
                 AgentRunner feedRunner = new AgentRunner(IdleStrategies.backoff(), Throwable::printStackTrace, null, feedHandler);
                 AgentRunner simRunner = new AgentRunner(IdleStrategies.backoff(), Throwable::printStackTrace, null, sim)) {
                AgentRunner.startOnThread(probeRunner);
                AgentRunner.startOnThread(feedRunner);
                AgentRunner.startOnThread(simRunner);

                final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(15L);
                while (!probe.isCompleted() && System.nanoTime() < deadline) {
                    Thread.sleep(5L);
                }
            }

            assertTrue(probe.isCompleted(), "Probe did not finish within timeout; received=" + probe.receivedMessages());
            assertEquals(totalMessages, probe.receivedMessages());
            assertEquals(0L, probe.sequenceGaps());
            assertEquals(totalMessages, feedHandler.publishedCount());
        }
    }
}
