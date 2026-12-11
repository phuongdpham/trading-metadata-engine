package com.tme.perf;

import com.tme.config.AeronChannels;
import com.tme.config.DriverConfig;
import com.tme.config.IdleStrategies;
import com.tme.feed.FeedHandlerAgent;
import com.tme.probe.HftProbeAgent;
import com.tme.protocol.MoldUdp64Codec;
import io.aeron.Aeron;
import io.aeron.ExclusivePublication;
import io.aeron.Subscription;
import io.aeron.driver.MediaDriver;
import org.HdrHistogram.Histogram;
import org.agrona.concurrent.Agent;
import org.agrona.concurrent.AgentRunner;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.lang.management.GarbageCollectorMXBean;
import java.lang.management.ManagementFactory;
import java.net.InetSocketAddress;
import java.nio.file.Path;
import java.util.List;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

@Tag("ipc-bench")
class IpcLatencyZeroGcTest {

    private static final long WARMUP_EVENTS = 100_000L;
    private static final long MEASURED_EVENTS = 1_000_000L;
    // Target 500k events/sec paced cadence (2,000 ns expected interval) for CO-aware measurement
    private static final long EXPECTED_INTERVAL_NS = 2_000L;

    @Test
    void oneMillionEventsOverAeronIpcAchievesZeroSteadyStateGc(@TempDir final Path tempDir) throws Exception {
        final String aeronDir = tempDir.resolve("aeron-ipc-bench").toString();
        final DriverConfig config = new DriverConfig(aeronDir, true, true);
        final List<GarbageCollectorMXBean> gcBeans = ManagementFactory.getGarbageCollectorMXBeans();

        try (MediaDriver driver = MediaDriver.launch(config.newMediaDriverContext(true));
             Aeron aeron = Aeron.connect(config.newAeronContext());
             ExclusivePublication ipcPub = aeron.addExclusivePublication(
                 AeronChannels.L3_IPC_CHANNEL, AeronChannels.L3_IPC_STREAM_ID);
             Subscription ipcSub = aeron.addSubscription(
                 AeronChannels.L3_IPC_CHANNEL, AeronChannels.L3_IPC_STREAM_ID)) {

            while (!ipcPub.isConnected()) {
                Thread.onSpinWait();
            }

            final FeedHandlerAgent feedHandler = new FeedHandlerAgent(
                new InetSocketAddress(AeronChannels.MOLD_UDP_HOST, 0),
                null,
                ipcPub,
                null);
            final HftProbeAgent probe = new HftProbeAgent(
                ipcSub,
                WARMUP_EVENTS,
                MEASURED_EVENTS,
                EXPECTED_INTERVAL_NS);
            final IpcPacedFeedAgent producer = new IpcPacedFeedAgent(
                feedHandler,
                ipcPub,
                WARMUP_EVENTS,
                WARMUP_EVENTS + MEASURED_EVENTS,
                EXPECTED_INTERVAL_NS);

            long gcCountBeforeSteady = 0L;
            long gcTimeBeforeSteady = 0L;
            long gcCountAfterSteady = 0L;
            long gcTimeAfterSteady = 0L;

            try (AgentRunner probeRunner = new AgentRunner(
                     IdleStrategies.busySpin(), Throwable::printStackTrace, null, probe);
                 AgentRunner prodRunner = new AgentRunner(
                     IdleStrategies.busySpin(), Throwable::printStackTrace, null, producer)) {
                AgentRunner.startOnThread(probeRunner);
                AgentRunner.startOnThread(prodRunner);

                final long warmupDeadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(15L);
                while (!probe.isWarmupComplete() && System.nanoTime() < warmupDeadline) {
                    Thread.sleep(1L);
                }
                assertTrue(probe.isWarmupComplete(), "Warmup did not complete in time");

                gcCountBeforeSteady = totalGcCount(gcBeans);
                gcTimeBeforeSteady = totalGcTimeMs(gcBeans);
                System.out.println("[STEADY_STATE_START] gcCount=" + gcCountBeforeSteady);

                final long benchDeadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(15L);
                while (!probe.isCompleted() && System.nanoTime() < benchDeadline) {
                    Thread.sleep(5L);
                }
                gcCountAfterSteady = totalGcCount(gcBeans);
                gcTimeAfterSteady = totalGcTimeMs(gcBeans);
                System.out.printf(
                    "[STEADY_STATE_END] gcCount=%d completed=%s received=%d measured=%d sent=%d backpressure=%d pubPos=%d subConn=%s%n",
                    gcCountAfterSteady,
                    probe.isCompleted(),
                    probe.receivedMessages(),
                    probe.measuredMessages(),
                    producer.sentCount(),
                    feedHandler.backpressureCount(),
                    ipcPub.position(),
                    ipcSub.isConnected());
            } finally {
                feedHandler.onClose();
            }

            assertTrue(probe.isCompleted(), "Benchmark did not finish; measured=" + probe.measuredMessages());
            assertEquals(MEASURED_EVENTS, probe.measuredMessages());
            assertEquals(0L, probe.sequenceGaps(), "Expected 0 sequence gaps");

            final long steadyGcCount = gcCountAfterSteady - gcCountBeforeSteady;
            final long steadyGcTimeMs = gcTimeAfterSteady - gcTimeBeforeSteady;
            final double durationSec = (probe.steadyStateEndNs() - probe.steadyStateStartNs()) / 1_000_000_000.0;
            final double throughput = MEASURED_EVENTS / durationSec;

            final Histogram raw = probe.rawHistogram();
            final Histogram co = probe.coCorrectedHistogram();

            System.out.printf(
                "=== Phase 1 Aeron IPC Benchmark (1,000,000 steady-state events, BusySpin, -XX:+UseCompactObjectHeaders) ===%n"
                    + "Duration: %.3f s | Throughput: %,.0f events/s | Sequence Gaps: %d%n"
                    + "Steady-State GC Pauses: %d (total GC time: %d ms)%n"
                    + "Raw Latency (ns):          p50=%,d | p99=%,d | p99.9=%,d | p99.999=%,d | max=%,d%n"
                    + "CO-Corrected Latency (ns): p50=%,d | p99=%,d | p99.9=%,d | p99.999=%,d | max=%,d%n",
                durationSec,
                throughput,
                probe.sequenceGaps(),
                steadyGcCount,
                steadyGcTimeMs,
                raw.getValueAtPercentile(50.0),
                raw.getValueAtPercentile(99.0),
                raw.getValueAtPercentile(99.9),
                raw.getValueAtPercentile(99.999),
                raw.getMaxValue(),
                co.getValueAtPercentile(50.0),
                co.getValueAtPercentile(99.0),
                co.getValueAtPercentile(99.9),
                co.getValueAtPercentile(99.999),
                co.getMaxValue());

            assertEquals(0L, steadyGcCount, "Expected 0 GC pauses during steady-state 1M-event IPC run");
        }
    }

    private static long totalGcCount(final List<GarbageCollectorMXBean> beans) {
        long sum = 0L;
        for (int i = 0; i < beans.size(); i++) {
            final long c = beans.get(i).getCollectionCount();
            if (c > 0L) {
                sum += c;
            }
        }
        return sum;
    }

    private static long totalGcTimeMs(final List<GarbageCollectorMXBean> beans) {
        long sum = 0L;
        for (int i = 0; i < beans.size(); i++) {
            final long t = beans.get(i).getCollectionTime();
            if (t > 0L) {
                sum += t;
            }
        }
        return sum;
    }

    private static final class IpcPacedFeedAgent implements Agent {
        private final FeedHandlerAgent feedHandler;
        private final ExclusivePublication publication;
        private final long warmupEvents;
        private final long totalEvents;
        private final long intervalNs;

        private long seqNum = 1L;
        private long nextSendNs = 0L;

        private IpcPacedFeedAgent(
            final FeedHandlerAgent feedHandler,
            final ExclusivePublication publication,
            final long warmupEvents,
            final long totalEvents,
            final long intervalNs) {
            this.feedHandler = feedHandler;
            this.publication = publication;
            this.warmupEvents = warmupEvents;
            this.totalEvents = totalEvents;
            this.intervalNs = intervalNs;
        }

        @Override
        public int doWork() {
            if (seqNum > totalEvents) {
                return 0;
            }
            final long now = System.nanoTime();
            if (nextSendNs == 0L || seqNum == warmupEvents + 1L) {
                // Re-anchor schedule clock right as steady-state begins so warmup JIT pauses don't skew measurement
                nextSendNs = now;
            }
            if (now < nextSendNs) {
                return 0;
            }

            final long scheduledNs = nextSendNs;
            nextSendNs += intervalNs;

            final long seq = seqNum++;
            feedHandler.publishEvent(
                publication,
                MoldUdp64Codec.MSG_ADD_ORDER,
                seq,
                scheduledNs,
                now,
                1_000_000L + seq,
                (int) (seq & 15L),
                1_000_000L + ((seq & 63L) * 100L),
                100L,
                (byte) (seq & 1L));
            return 1;
        }

        private long sentCount() {
            return seqNum - 1L;
        }

        @Override
        public String roleName() {
            return "ipc-paced-feed";
        }
    }
}
