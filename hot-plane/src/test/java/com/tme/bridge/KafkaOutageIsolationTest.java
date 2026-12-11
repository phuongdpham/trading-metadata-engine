package com.tme.bridge;

import com.tme.book.BookBuilderAgent;
import com.tme.config.AeronChannels;
import com.tme.config.DriverConfig;
import com.tme.config.IdleStrategies;
import com.tme.driver.ArchivingDriverMain;
import com.tme.feed.FeedHandlerAgent;
import com.tme.probe.HftProbeAgent;
import com.tme.sbe.BookUpdateL2Decoder;
import com.tme.sbe.MessageHeaderDecoder;
import com.tme.sbe.TopOfBookL1Decoder;
import com.tme.sim.ExchangeSimAgent;
import io.aeron.Aeron;
import io.aeron.ExclusivePublication;
import io.aeron.Subscription;
import io.aeron.archive.client.AeronArchive;
import org.agrona.concurrent.AgentRunner;
import org.agrona.concurrent.UnsafeBuffer;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

@Tag("kafka-outage")
class KafkaOutageIsolationTest {

    private static final String BOOTSTRAP = System.getProperty("tme.kafka.bootstrap", "localhost:19092");
    private static final String REDPANDA_CONTAINER = System.getProperty("tme.redpanda.container", "tme-redpanda");
    private static final int SYMBOL_COUNT = 16;
    private static final int MAX_ORDERS = 16_384;
    // 50,000 L3 events paced at 2,000/sec (25s total) -> 100,000 L1+L2 SBE updates across pre/during/post 15s pause
    private static final long TOTAL_L3_EVENTS = 50_000L;
    private static final int MSGS_PER_PACKET = 20;
    private static final long PACKET_INTERVAL_NS = TimeUnit.MILLISECONDS.toNanos(10L); // 20 msgs / 10ms = 2,000 L3/s
    private static final long PAUSE_DURATION_MS = 15_000L;

    @Test
    void fifteenSecondRedpandaPauseIsolatesHotPlaneAndDrainsWithZeroGaps(@TempDir final Path tempDir) throws Exception {
        final DriverConfig config = new DriverConfig(tempDir.resolve("aeron-outage").toString(), true, false);
        final Path archiveDir = tempDir.resolve("archive-outage");
        final Path watermarkPath = tempDir.resolve("bridge-watermark.bin");

        final Map<TopicPartition, Long> startOffsets = fetchCurrentEndOffsets(
            BOOTSTRAP, AeronChannels.KAFKA_TOPIC_L2_UPDATES, AeronChannels.KAFKA_PARTITIONS);

        boolean paused = false;
        try (ArchivingDriverMain driverMain = ArchivingDriverMain.launch(config, archiveDir);
             Aeron aeron = Aeron.connect(config.newAeronContext());
             AeronArchive mainArchive = ArchivingDriverMain.connectArchive(aeron, config)) {

            ArchivingDriverMain.startCoreRecordings(mainArchive);

            try (ExclusivePublication ipcPub = aeron.addExclusivePublication(
                     AeronChannels.L3_IPC_CHANNEL, AeronChannels.L3_IPC_STREAM_ID);
                 ExclusivePublication mdcPub = aeron.addExclusivePublication(
                     AeronChannels.L3_MDC_CHANNEL, AeronChannels.L3_MDC_STREAM_ID);
                 ExclusivePublication bookOutPub = aeron.addExclusivePublication(
                     AeronChannels.BOOK_L2_IPC_CHANNEL, AeronChannels.BOOK_L2_IPC_STREAM_ID);
                 Subscription probeSub = aeron.addSubscription(
                     AeronChannels.L3_IPC_CHANNEL, AeronChannels.L3_IPC_STREAM_ID);
                 AeronArchive bookArchive = ArchivingDriverMain.connectArchive(aeron, config);
                 AeronArchive bridgeArchive = ArchivingDriverMain.connectArchive(aeron, config)) {

                final long connDeadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10L);
                while ((!ipcPub.isConnected() || !mdcPub.isConnected() || !bookOutPub.isConnected())
                    && System.nanoTime() < connDeadline) {
                    Thread.sleep(5L);
                }
                assertTrue(ipcPub.isConnected() && mdcPub.isConnected() && bookOutPub.isConnected());

                final ArchivingDriverMain.RecordingInfo l3Rec = ArchivingDriverMain.awaitLatestRecording(
                    mainArchive, "control=localhost:40123", AeronChannels.L3_MDC_STREAM_ID, 5_000L);
                final ArchivingDriverMain.RecordingInfo l2Rec = ArchivingDriverMain.awaitLatestRecording(
                    mainArchive, "aeron:ipc", AeronChannels.BOOK_L2_IPC_STREAM_ID, 5_000L);

                final InetSocketAddress localhostAny = new InetSocketAddress(AeronChannels.MOLD_UDP_HOST, 0);
                final FeedHandlerAgent feedHandler = new FeedHandlerAgent(
                    localhostAny, null, null, null, ipcPub, mdcPub);
                final ExchangeSimAgent sim = new ExchangeSimAgent(
                    localhostAny,
                    feedHandler.localAddress(),
                    null,
                    null,
                    TOTAL_L3_EVENTS,
                    MSGS_PER_PACKET,
                    SYMBOL_COUNT,
                    PACKET_INTERVAL_NS,
                    ExchangeSimAgent.FaultConfig.NONE,
                    true);
                feedHandler.connectSender(sim.localAddress());

                final HftProbeAgent probe = new HftProbeAgent(probeSub, 1_000L, TOTAL_L3_EVENTS - 1_000L, 0L);
                probe.enablePhaseTracking();
                final BookBuilderAgent bookBuilder = BookBuilderAgent.withReplayMerge(
                    aeron,
                    bookArchive,
                    l3Rec.recordingId(),
                    l3Rec.sessionId(),
                    bookOutPub,
                    SYMBOL_COUNT,
                    MAX_ORDERS,
                    null,
                    0L);
                final EgressBridgeAgent bridge = new EgressBridgeAgent(
                    aeron,
                    bridgeArchive,
                    l2Rec.recordingId(),
                    BOOTSTRAP,
                    AeronChannels.KAFKA_TOPIC_L2_UPDATES,
                    AeronChannels.KAFKA_PARTITIONS,
                    1024,
                    watermarkPath,
                    Map.of());

                long bpBeforePause = 0L;
                long bpAfterPause = 0L;
                long abortsBeforePause = 0L;
                long abortsAfterPause = 0L;
                long usedHeapStartMb = 0L;
                long usedHeapPeakDuringPauseMb = 0L;

                try (AgentRunner probeRunner = new AgentRunner(
                         IdleStrategies.backoff(), Throwable::printStackTrace, null, probe);
                     AgentRunner bookRunner = new AgentRunner(
                         IdleStrategies.backoff(), Throwable::printStackTrace, null, bookBuilder);
                     AgentRunner bridgeRunner = new AgentRunner(
                         IdleStrategies.backoff(), Throwable::printStackTrace, null, bridge);
                     AgentRunner feedRunner = new AgentRunner(
                         IdleStrategies.backoff(), Throwable::printStackTrace, null, feedHandler);
                     AgentRunner simRunner = new AgentRunner(
                         IdleStrategies.backoff(), Throwable::printStackTrace, null, sim)) {
                    AgentRunner.startOnThread(probeRunner);
                    AgentRunner.startOnThread(bookRunner);
                    AgentRunner.startOnThread(bridgeRunner);
                    AgentRunner.startOnThread(feedRunner);
                    AgentRunner.startOnThread(simRunner);

                    // Phase 0: Wait for steady-state pre-outage flow into Redpanda
                    final long preDeadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(15L);
                    while ((bridge.ackedCount() < 8_000L || probe.phaseHistogram(0).getTotalCount() < 4_000L)
                        && System.nanoTime() < preDeadline) {
                        Thread.sleep(20L);
                    }
                    assertTrue(bridge.ackedCount() >= 8_000L, "Pre-pause Kafka ACKs too low: " + bridge.ackedCount());

                    // Phase 1: Pause Redpanda for 15 full seconds while Hot Plane keeps publishing
                    probe.setActivePhase(1);
                    bpBeforePause = bookBuilder.outBackpressureCount();
                    abortsBeforePause = bridge.abortCount();
                    usedHeapStartMb = usedHeapMb();

                    runDockerCommand("pause", REDPANDA_CONTAINER);
                    paused = true;

                    final long pauseEndMs = System.currentTimeMillis() + PAUSE_DURATION_MS;
                    while (System.currentTimeMillis() < pauseEndMs) {
                        final long heapMb = usedHeapMb();
                        if (heapMb > usedHeapPeakDuringPauseMb) {
                            usedHeapPeakDuringPauseMb = heapMb;
                        }
                        Thread.sleep(250L);
                    }

                    bpAfterPause = bookBuilder.outBackpressureCount();
                    abortsAfterPause = bridge.abortCount();

                    // Phase 2: Unpause Redpanda and drain entire backlog
                    probe.setActivePhase(2);
                    runDockerCommand("unpause", REDPANDA_CONTAINER);
                    paused = false;

                    final long simDeadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30L);
                    while ((!sim.isCompleted() || bookBuilder.lastSeqNum() < TOTAL_L3_EVENTS)
                        && System.nanoTime() < simDeadline) {
                        Thread.sleep(20L);
                    }
                    assertEquals(TOTAL_L3_EVENTS, bookBuilder.lastSeqNum(), "BookBuilder did not finish all L3 events");

                    final long finalStream2001Pos = bookOutPub.position();
                    final long drainDeadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(45L);
                    while ((bridge.ackedWatermark() < finalStream2001Pos || bridge.inFlightCount() > 0)
                        && System.nanoTime() < drainDeadline) {
                        Thread.sleep(25L);
                    }

                    assertEquals(
                        finalStream2001Pos,
                        bridge.ackedWatermark(),
                        "EgressBridgeAgent did not drain Archive to final Stream 2001 position");
                } finally {
                    if (paused) {
                        runDockerCommand("unpause", REDPANDA_CONTAINER);
                    }
                }

                final long expectedUpdatesPerType = bookBuilder.publishedL2Count();
                assertEquals(TOTAL_L3_EVENTS, bookBuilder.publishedL1Count());
                assertEquals(TOTAL_L3_EVENTS, expectedUpdatesPerType);
                assertTrue(Files.isRegularFile(watermarkPath), "Expected watermark checkpoint file to be persisted");

                // Verify all records landed in Redpanda with 0 gaps and strictly monotonic bookSeqNum per symbol
                final VerificationResult kafkaResult = verifyKafkaRecords(
                    BOOTSTRAP,
                    AeronChannels.KAFKA_TOPIC_L2_UPDATES,
                    startOffsets,
                    TOTAL_L3_EVENTS * 2L);

                final long p99BeforeNs = probe.phaseHistogram(0).getValueAtPercentile(99.0);
                final long p99DuringNs = probe.phaseHistogram(1).getValueAtPercentile(99.0);
                final long bpDuringPause = bpAfterPause - bpBeforePause;
                final long abortsDuringPause = abortsAfterPause - abortsBeforePause;

                System.out.printf(
                    "=== Phase 3 Kafka 15s Outage Isolation Report ===%n"
                        + "HftProbe Raw IPC p99: beforePause=%,d ns | during15sPause=%,d ns | gaps=%d%n"
                        + "BookBuilder Stream 2001 backpressure during 15s pause: %d%n"
                        + "EgressBridge Action.ABORT during 15s pause: %,d | replayRestarts=%d | heapStart=%dMB heapPeak=%dMB%n"
                        + "Kafka Verified: uniqueL1=%,d | uniqueL2=%,d | duplicates=%d | gaps=%d | monotonicPerSymbol=%s%n",
                    p99BeforeNs,
                    p99DuringNs,
                    probe.sequenceGaps(),
                    bpDuringPause,
                    abortsDuringPause,
                    bridge.replayRestartCount(),
                    usedHeapStartMb,
                    usedHeapPeakDuringPauseMb,
                    kafkaResult.uniqueL1(),
                    kafkaResult.uniqueL2(),
                    kafkaResult.duplicates(),
                    kafkaResult.gaps(),
                    kafkaResult.monotonicPerSymbol());

                assertEquals(0L, probe.sequenceGaps(), "HftProbe observed sequence gaps");
                assertTrue(p99DuringNs < TimeUnit.MILLISECONDS.toNanos(5L),
                    "HftProbe p99 spiked during Kafka pause: " + p99DuringNs + " ns");
                assertEquals(0L, bpDuringPause, "BookBuilder experienced backpressure on Stream 2001 during Kafka pause");
                assertTrue(abortsDuringPause > 0L, "Expected EgressBridgeAgent to trigger Action.ABORT during 15s pause");
                assertEquals(TOTAL_L3_EVENTS, kafkaResult.uniqueL1(), "Missing L1 updates in Kafka");
                assertEquals(TOTAL_L3_EVENTS, kafkaResult.uniqueL2(), "Missing L2 updates in Kafka");
                assertEquals(0L, kafkaResult.gaps(), "Detected bookSeqNum gaps in Kafka");
                assertTrue(kafkaResult.monotonicPerSymbol(), "bookSeqNum was not monotonic per symbol");
            }
        }
    }

    private record VerificationResult(
        long uniqueL1,
        long uniqueL2,
        long duplicates,
        long gaps,
        boolean monotonicPerSymbol) {
    }

    private static VerificationResult verifyKafkaRecords(
        final String bootstrap,
        final String topic,
        final Map<TopicPartition, Long> startOffsets,
        final long expectedUniqueTotal) {
        final Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap);
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName());
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");
        props.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, "2000");

        final MessageHeaderDecoder hdrDec = new MessageHeaderDecoder();
        final TopOfBookL1Decoder l1Dec = new TopOfBookL1Decoder();
        final BookUpdateL2Decoder l2Dec = new BookUpdateL2Decoder();
        final UnsafeBuffer view = new UnsafeBuffer();

        final Set<Long> seenL1Seqs = new HashSet<>((int) (expectedUniqueTotal / 2));
        final Set<Long> seenL2Seqs = new HashSet<>((int) (expectedUniqueTotal / 2));
        final Map<Integer, Long> lastL1SeqBySymbol = new HashMap<>();
        final Map<Integer, Long> lastL2SeqBySymbol = new HashMap<>();
        long duplicates = 0L;
        boolean monotonic = true;

        try (KafkaConsumer<byte[], byte[]> consumer = new KafkaConsumer<>(props)) {
            final List<TopicPartition> partitions = new ArrayList<>(startOffsets.keySet());
            consumer.assign(partitions);
            for (final Map.Entry<TopicPartition, Long> e : startOffsets.entrySet()) {
                consumer.seek(e.getKey(), e.getValue());
            }

            final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30L);
            while ((seenL1Seqs.size() + seenL2Seqs.size()) < expectedUniqueTotal && System.nanoTime() < deadline) {
                final ConsumerRecords<byte[], byte[]> records = consumer.poll(Duration.ofMillis(200L));
                for (final ConsumerRecord<byte[], byte[]> rec : records) {
                    view.wrap(rec.value());
                    hdrDec.wrap(view, 0);
                    final int templateId = hdrDec.templateId();
                    final int blockLen = hdrDec.blockLength();
                    final int version = hdrDec.version();
                    final int bodyOffset = MessageHeaderDecoder.ENCODED_LENGTH;

                    if (templateId == TopOfBookL1Decoder.TEMPLATE_ID) {
                        l1Dec.wrap(view, bodyOffset, blockLen, version);
                        final int sym = (int) l1Dec.symbolId();
                        final long seq = l1Dec.bookSeqNum();
                        assertEquals(Math.floorMod(sym, AeronChannels.KAFKA_PARTITIONS), rec.partition(),
                            "Record routed to wrong partition for symbolId=" + sym);
                        if (!seenL1Seqs.add(seq)) {
                            duplicates++;
                        } else {
                            final long prev = lastL1SeqBySymbol.getOrDefault(sym, 0L);
                            if (seq <= prev) {
                                monotonic = false;
                            }
                            lastL1SeqBySymbol.put(sym, seq);
                        }
                    } else if (templateId == BookUpdateL2Decoder.TEMPLATE_ID) {
                        l2Dec.wrap(view, bodyOffset, blockLen, version);
                        final int sym = (int) l2Dec.symbolId();
                        final long seq = l2Dec.bookSeqNum();
                        assertEquals(Math.floorMod(sym, AeronChannels.KAFKA_PARTITIONS), rec.partition(),
                            "Record routed to wrong partition for symbolId=" + sym);
                        if (!seenL2Seqs.add(seq)) {
                            duplicates++;
                        } else {
                            final long prev = lastL2SeqBySymbol.getOrDefault(sym, 0L);
                            if (seq <= prev) {
                                monotonic = false;
                            }
                            lastL2SeqBySymbol.put(sym, seq);
                        }
                    }
                }
            }
        }

        long gaps = 0L;
        final long maxSeq = expectedUniqueTotal / 2L;
        for (long s = 1L; s <= maxSeq; s++) {
            if (!seenL1Seqs.contains(s)) {
                gaps++;
            }
            if (!seenL2Seqs.contains(s)) {
                gaps++;
            }
        }
        return new VerificationResult(seenL1Seqs.size(), seenL2Seqs.size(), duplicates, gaps, monotonic);
    }

    private static Map<TopicPartition, Long> fetchCurrentEndOffsets(
        final String bootstrap,
        final String topic,
        final int partitionCount) {
        final Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap);
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName());
        final List<TopicPartition> partitions = new ArrayList<>(partitionCount);
        for (int p = 0; p < partitionCount; p++) {
            partitions.add(new TopicPartition(topic, p));
        }
        try (KafkaConsumer<byte[], byte[]> consumer = new KafkaConsumer<>(props)) {
            return consumer.endOffsets(partitions, Duration.ofSeconds(10L));
        }
    }

    private static void runDockerCommand(final String action, final String container) throws IOException, InterruptedException {
        final Process proc = new ProcessBuilder("docker", action, container)
            .redirectErrorStream(true)
            .start();
        final String out = new String(proc.getInputStream().readAllBytes());
        final int exit = proc.waitFor();
        if (exit != 0) {
            throw new IllegalStateException("docker " + action + " " + container + " failed (exit=" + exit + "): " + out);
        }
    }

    private static long usedHeapMb() {
        final Runtime rt = Runtime.getRuntime();
        return (rt.totalMemory() - rt.freeMemory()) / (1024L * 1024L);
    }
}
