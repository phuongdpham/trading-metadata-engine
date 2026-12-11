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
import org.agrona.concurrent.AgentInvoker;
import org.agrona.concurrent.AgentRunner;
import org.agrona.concurrent.CountedErrorHandler;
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

        // Both producer and probe use dedicated single-threaded Aeron clients (useConductorAgentInvoker + NoOpLock)
        // with preTouchMappedMemory(true) and termBufferSparseFile(false) per official Aeron Best Practices
        // Unmodified DEDICATED MediaDriver (all 3 driver threads BusySpin, apples-to-apples with Phase 1)
        try (MediaDriver driver = MediaDriver.launch(config.newMediaDriverContext(true));
             Aeron pubAeron = Aeron.connect(config.newSingleThreadedAeronContext());
             Aeron subAeron = Aeron.connect(config.newSingleThreadedAeronContext());
             ExclusivePublication ipcPub = pubAeron.addExclusivePublication(
                 AeronChannels.L3_IPC_CHANNEL, AeronChannels.L3_IPC_STREAM_ID);
             Subscription ipcSub = subAeron.addSubscription(
                 AeronChannels.L3_IPC_CHANNEL, AeronChannels.L3_IPC_STREAM_ID);
             CountedErrorHandler pubErr = DriverConfig.newCountedErrorHandler(pubAeron, "ipc-pub", Throwable::printStackTrace);
             CountedErrorHandler subErr = DriverConfig.newCountedErrorHandler(subAeron, "ipc-sub", Throwable::printStackTrace)) {

            final AgentInvoker pubInvoker = pubAeron.conductorAgentInvoker();
            final AgentInvoker subInvoker = subAeron.conductorAgentInvoker();
            while (!ipcPub.isConnected() || !ipcSub.isConnected()) {
                pubInvoker.invoke();
                subInvoker.invoke();
                Thread.onSpinWait();
            }

            final FeedHandlerAgent feedHandler = new FeedHandlerAgent(
                new InetSocketAddress(AeronChannels.MOLD_UDP_HOST, 0),
                null,
                ipcPub,
                null);
            final HftProbeAgent probe = new HftProbeAgent(
                ipcSub,
                subInvoker,
                WARMUP_EVENTS,
                MEASURED_EVENTS,
                EXPECTED_INTERVAL_NS);
            probe.enableScheduledLatency();
            final IpcPacedFeedAgent producer = new IpcPacedFeedAgent(
                feedHandler,
                ipcPub,
                pubInvoker,
                WARMUP_EVENTS,
                WARMUP_EVENTS + MEASURED_EVENTS,
                EXPECTED_INTERVAL_NS);

            long gcCountBeforeSteady = 0L;
            long gcTimeBeforeSteady = 0L;
            long gcCountAfterSteady = 0L;
            long gcTimeAfterSteady = 0L;

            try (AgentRunner probeRunner = new AgentRunner(IdleStrategies.busySpin(), subErr, null, probe);
                 AgentRunner prodRunner = new AgentRunner(IdleStrategies.busySpin(), pubErr, null, producer)) {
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
                    "[STEADY_STATE_END] gcCount=%d completed=%s received=%d measured=%d sent=%d bp=%d adminAction=%d availImg=%d%n",
                    gcCountAfterSteady,
                    probe.isCompleted(),
                    probe.receivedMessages(),
                    probe.measuredMessages(),
                    producer.sentCount(),
                    feedHandler.backpressureCount(),
                    feedHandler.adminActionCount(),
                    config.availableImageCount());
            } finally {
                feedHandler.onClose();
            }

            assertTrue(probe.isCompleted(), "Benchmark did not finish; measured=" + probe.measuredMessages());
            assertEquals(MEASURED_EVENTS, probe.measuredMessages());
            assertEquals(0L, probe.sequenceGaps(), "Expected 0 sequence gaps");
            assertEquals(0L, feedHandler.backpressureCount(), "Expected 0 BACK_PRESSURED retries");
            assertTrue(config.availableImageCount() >= 1L, "Expected availableImageHandler to fire");

            final long steadyGcCount = gcCountAfterSteady - gcCountBeforeSteady;
            final long steadyGcTimeMs = gcTimeAfterSteady - gcTimeBeforeSteady;
            final double durationSec = (probe.steadyStateEndNs() - probe.steadyStateStartNs()) / 1_000_000_000.0;
            final double throughput = MEASURED_EVENTS / durationSec;

            final Histogram wire = probe.rawHistogram();
            final Histogram wireCo = probe.coCorrectedHistogram();
            final Histogram sched = probe.scheduledHistogram();

            System.out.printf(
                "=== Fair Aeron IPC Benchmark (1M events, unmodified DEDICATED BusySpin, NoOpLock+IdleInvoker, preTouch+nonSparse) ===%n"
                    + "Duration: %.3f s | Throughput: %,.0f events/s | Gaps: %d | BACK_PRESSURED: %d | ADMIN_ACTION: %d%n"
                    + "Steady-State GC Pauses: %d (total GC time: %d ms)%n"
                    + "Wire+Decode (recv - sendNs) [ns]:      p50=%,d | p99=%,d | p99.9=%,d | p99.999=%,d | max=%,d%n"
                    + "Wire CO-Corrected (2us) [ns]:          p50=%,d | p99=%,d | p99.9=%,d | p99.999=%,d | max=%,d%n"
                    + "End-to-End Scheduled (true CO) [ns]:   p50=%,d | p99=%,d | p99.9=%,d | p99.999=%,d | max=%,d%n",
                durationSec,
                throughput,
                probe.sequenceGaps(),
                feedHandler.backpressureCount(),
                feedHandler.adminActionCount(),
                steadyGcCount,
                steadyGcTimeMs,
                wire.getValueAtPercentile(50.0),
                wire.getValueAtPercentile(99.0),
                wire.getValueAtPercentile(99.9),
                wire.getValueAtPercentile(99.999),
                wire.getMaxValue(),
                wireCo.getValueAtPercentile(50.0),
                wireCo.getValueAtPercentile(99.0),
                wireCo.getValueAtPercentile(99.9),
                wireCo.getValueAtPercentile(99.999),
                wireCo.getMaxValue(),
                sched.getValueAtPercentile(50.0),
                sched.getValueAtPercentile(99.0),
                sched.getValueAtPercentile(99.9),
                sched.getValueAtPercentile(99.999),
                sched.getMaxValue());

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
        private final AgentInvoker conductorInvoker;
        private final long warmupEvents;
        private final long totalEvents;
        private final long intervalNs;

        private long seqNum = 1L;
        private long nextSendNs = 0L;
        private long idlePolls = 0L;

        private IpcPacedFeedAgent(
            final FeedHandlerAgent feedHandler,
            final ExclusivePublication publication,
            final AgentInvoker conductorInvoker,
            final long warmupEvents,
            final long totalEvents,
            final long intervalNs) {
            this.feedHandler = feedHandler;
            this.publication = publication;
            this.conductorInvoker = conductorInvoker;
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
                // Pump single-threaded client conductor only on idle (never spin-hammering before send)
                if (conductorInvoker != null && (++idlePolls & 4095L) == 0L) {
                    conductorInvoker.invoke();
                }
                return 0;
            }

            // Strict periodic schedule (never reset on stalls) so scheduledHistogram captures true single-counted CO
            final long scheduledNs = nextSendNs;
            nextSendNs += intervalNs;

            final long seq = seqNum++;
            feedHandler.publishEvent(
                publication,
                MoldUdp64Codec.MSG_ADD_ORDER,
                seq,
                now,
                scheduledNs,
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
