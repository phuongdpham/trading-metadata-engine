package com.tme.driver;

import com.tme.config.AeronChannels;
import com.tme.config.DriverConfig;
import com.tme.config.IdleStrategies;
import com.tme.feed.FeedHandlerAgent;
import com.tme.probe.HftProbeAgent;
import com.tme.sim.ExchangeSimAgent;
import io.aeron.Aeron;
import io.aeron.ExclusivePublication;
import io.aeron.Subscription;
import io.aeron.driver.MediaDriver;
import org.agrona.concurrent.AgentRunner;
import org.agrona.concurrent.IdleStrategy;

import java.net.InetSocketAddress;

/**
 * Phase 1 entry point demonstrating decoupled driver lifecycle (AERON_DIR / EMBEDDED_DRIVER).
 */
public final class HotPlaneLauncher {
    private HotPlaneLauncher() {
    }

    public static void main(final String[] args) throws InterruptedException {
        final DriverConfig config = DriverConfig.fromEnvironment();
        final long messageCount = args.length > 0 ? Long.parseLong(args[0]) : 100_000L;

        MediaDriver embeddedDriver = null;
        if (config.embeddedDriver()) {
            embeddedDriver = MediaDriver.launch(config.newMediaDriverContext(true));
        }

        try (Aeron aeron = Aeron.connect(config.newAeronContext());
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
                messageCount,
                20,
                16,
                0L);
            feedHandler.connectSender(sim.localAddress());

            final HftProbeAgent probe = new HftProbeAgent(ipcSub, 0L, messageCount, 0L);
            final IdleStrategy idle = IdleStrategies.forMode(config.benchMode());

            try (AgentRunner probeRunner = new AgentRunner(idle, Throwable::printStackTrace, null, probe);
                 AgentRunner feedRunner = new AgentRunner(idle, Throwable::printStackTrace, null, feedHandler);
                 AgentRunner simRunner = new AgentRunner(idle, Throwable::printStackTrace, null, sim)) {
                AgentRunner.startOnThread(probeRunner);
                AgentRunner.startOnThread(feedRunner);
                AgentRunner.startOnThread(simRunner);

                while (!probe.isCompleted()) {
                    Thread.sleep(10L);
                }
            }
            System.out.printf(
                "HotPlaneLauncher complete: received=%d gaps=%d p99=%dns%n",
                probe.receivedMessages(),
                probe.sequenceGaps(),
                probe.rawHistogram().getValueAtPercentile(99.0));
        } finally {
            if (embeddedDriver != null) {
                embeddedDriver.close();
            }
        }
    }
}
