package com.tme.bridge;

import com.tme.config.AeronChannels;
import com.tme.sbe.BookUpdateL2Decoder;
import com.tme.sbe.MessageHeaderDecoder;
import com.tme.sbe.TopOfBookL1Decoder;
import io.aeron.Aeron;
import io.aeron.ControlledFragmentAssembler;
import io.aeron.Subscription;
import io.aeron.archive.client.AeronArchive;
import io.aeron.archive.client.ArchiveException;
import io.aeron.logbuffer.ControlledFragmentHandler;
import io.aeron.logbuffer.Header;
import org.agrona.DirectBuffer;
import org.agrona.concurrent.Agent;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.errors.TimeoutException;
import org.apache.kafka.common.header.internals.RecordHeader;
import org.apache.kafka.common.serialization.ByteArraySerializer;

import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicIntegerArray;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Golden Seam bridge consuming Stream 2001 via Aeron Archive live-tailing replay and publishing
 * raw SBE updates idempotently to Kafka. Uses ControlledFragmentAssembler returning Action.ABORT
 * under backpressure so BookBuilderAgent and FeedHandlerAgent experience zero backpressure.
 */
public final class EgressBridgeAgent implements Agent {
    private static final int FRAGMENT_LIMIT = 64;
    private static final int STATE_FREE = 0;
    private static final int STATE_IN_FLIGHT = 1;
    private static final int STATE_ACKED = 2;
    private static final int WATERMARK_MAGIC = 0x544D4557; // "TMEW"
    private static final long WATERMARK_PERSIST_INTERVAL_NS = TimeUnit.MILLISECONDS.toNanos(500L);
    private static final long REPLAY_RESTART_BACKOFF_NS = TimeUnit.MILLISECONDS.toNanos(250L);

    private final Aeron aeron;
    private final AeronArchive archive;
    private final long recordingId;
    private final String replayChannel;
    private final int replayStreamId;
    private final String topic;
    private final int partitionCount;
    private final int maxInFlight;
    private final Path watermarkCheckpointPath;

    private final KafkaProducer<byte[], byte[]> producer;
    private final ControlledFragmentAssembler fragmentAssembler;

    private final MessageHeaderDecoder headerDecoder = new MessageHeaderDecoder();
    private final TopOfBookL1Decoder l1Decoder = new TopOfBookL1Decoder();
    private final BookUpdateL2Decoder l2Decoder = new BookUpdateL2Decoder();

    // Bounded lock-free single-producer / callback-writer ring for contiguous watermark advancement
    private final int ringMask;
    private final long[] slotEndPos;
    private final AtomicIntegerArray slotState;
    private long headSeq = 0L;
    private long tailSeq = 0L;

    private final AtomicBoolean deliveryError = new AtomicBoolean(false);
    private final AtomicReference<Throwable> lastDeliveryError = new AtomicReference<>();
    private volatile int sendGeneration = 0;

    private Subscription replaySubscription;
    private long activeReplaySessionId = Aeron.NULL_VALUE;
    private int activeAeronSessionId = Aeron.NULL_VALUE;

    private volatile long ackedWatermark = 0L;
    private long lastPersistedWatermark = 0L;
    private long lastPersistNs = 0L;
    private long lastRestartAttemptNs = 0L;

    // Optional Archive segment pruning state (prevents unbounded disk growth on Stream 2001)
    private boolean pruningEnabled = false;
    private long recordingStartPosition = 0L;
    private int recordingTermBufferLength = 0;
    private int recordingSegmentFileLength = 0;
    private volatile long purgedSegmentsCount = 0L;

    private volatile long sentCount = 0L;
    private volatile long ackedCount = 0L;
    private volatile long abortCount = 0L;
    private volatile long replayRestartCount = 0L;

    public EgressBridgeAgent(
        final Aeron aeron,
        final AeronArchive archive,
        final long recordingId,
        final String bootstrapServers,
        final String topic,
        final int partitionCount,
        final int maxInFlight,
        final Path watermarkCheckpointPath,
        final Map<String, Object> extraProducerConfig) {
        this(
            aeron,
            archive,
            recordingId,
            AeronChannels.BOOK_L2_BRIDGE_REPLAY_CHANNEL,
            AeronChannels.BOOK_L2_BRIDGE_REPLAY_STREAM_ID,
            bootstrapServers,
            topic,
            partitionCount,
            maxInFlight,
            watermarkCheckpointPath,
            extraProducerConfig);
    }

    public EgressBridgeAgent(
        final Aeron aeron,
        final AeronArchive archive,
        final long recordingId,
        final String replayChannel,
        final int replayStreamId,
        final String bootstrapServers,
        final String topic,
        final int partitionCount,
        final int maxInFlight,
        final Path watermarkCheckpointPath,
        final Map<String, Object> extraProducerConfig) {
        this.aeron = aeron;
        this.archive = archive;
        this.recordingId = recordingId;
        this.replayChannel = replayChannel;
        this.replayStreamId = replayStreamId;
        this.topic = topic;
        this.partitionCount = partitionCount;
        this.maxInFlight = Math.max(1, maxInFlight);
        this.watermarkCheckpointPath = watermarkCheckpointPath;

        final int ringCapacity = Integer.highestOneBit(Math.max(2, this.maxInFlight) - 1) << 1;
        this.ringMask = ringCapacity - 1;
        this.slotEndPos = new long[ringCapacity];
        this.slotState = new AtomicIntegerArray(ringCapacity);

        if (watermarkCheckpointPath != null && Files.isRegularFile(watermarkCheckpointPath)) {
            this.ackedWatermark = loadWatermark(watermarkCheckpointPath);
            this.lastPersistedWatermark = this.ackedWatermark;
        }

        this.producer = createProducer(bootstrapServers, extraProducerConfig);
        this.fragmentAssembler = new ControlledFragmentAssembler(this::onFragment);
        startReplayFrom(this.ackedWatermark);
    }

    private static KafkaProducer<byte[], byte[]> createProducer(
        final String bootstrapServers,
        final Map<String, Object> extraConfig) {
        final Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName());
        props.put(ProducerConfig.ACKS_CONFIG, "all");
        props.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);
        props.put(ProducerConfig.COMPRESSION_TYPE_CONFIG, "lz4");
        props.put(ProducerConfig.LINGER_MS_CONFIG, 1);
        props.put(ProducerConfig.BATCH_SIZE_CONFIG, 65_536);
        props.put(ProducerConfig.MAX_BLOCK_MS_CONFIG, 50);
        props.put(ProducerConfig.MAX_IN_FLIGHT_REQUESTS_PER_CONNECTION, 5);
        props.put(ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG, 10_000);
        props.put(ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG, 120_000);
        if (extraConfig != null) {
            props.putAll(extraConfig);
        }
        return new KafkaProducer<>(props);
    }

    /**
     * Enables periodic AeronArchive.purgeSegments() strictly below ackedWatermark to cap Stream 2001 disk usage.
     */
    public void enableSegmentPruning(
        final long initialStartPosition,
        final int termBufferLength,
        final int segmentFileLength) {
        this.recordingStartPosition = initialStartPosition;
        this.recordingTermBufferLength = termBufferLength;
        this.recordingSegmentFileLength = segmentFileLength;
        this.pruningEnabled = termBufferLength > 0 && segmentFileLength > 0;
    }

    /**
     * Purges completed Archive segments strictly below safeWatermarkPos; returns new startPosition.
     */
    public static long pruneCompletedSegments(
        final AeronArchive archive,
        final long recordingId,
        final long currentStartPos,
        final long safeWatermarkPos,
        final int termBufferLength,
        final int segmentFileLength) {
        if (safeWatermarkPos <= currentStartPos) {
            return currentStartPos;
        }
        final long newStartPos = AeronArchive.segmentFileBasePosition(
            currentStartPos, safeWatermarkPos, termBufferLength, segmentFileLength);
        if (newStartPos <= currentStartPos) {
            return currentStartPos;
        }
        archive.purgeSegments(recordingId, newStartPos);
        return newStartPos;
    }
    private void startReplayFrom(final long position) {
        if (replaySubscription == null || replaySubscription.isClosed()) {
            replaySubscription = aeron.addSubscription(replayChannel, replayStreamId);
        }
        activeReplaySessionId = archive.startReplay(
            recordingId,
            position,
            AeronArchive.NULL_LENGTH,
            replayChannel,
            replayStreamId);
        activeAeronSessionId = (int) activeReplaySessionId;
    }

    private void maybePruneSegments() {
        if (!pruningEnabled || ackedWatermark <= recordingStartPosition) {
            return;
        }
        final long newStartPos = AeronArchive.segmentFileBasePosition(
            recordingStartPosition, ackedWatermark, recordingTermBufferLength, recordingSegmentFileLength);
        if (newStartPos <= recordingStartPosition) {
            return;
        }
        try {
            final long purged = archive.purgeSegments(recordingId, newStartPos);
            if (purged > 0L) {
                purgedSegmentsCount += purged;
                recordingStartPosition = newStartPos;
            }
        } catch (final ArchiveException ignored) {
            // Segment may still be referenced by an active replay; retry on next watermark tick
        }
    }

    private void restartReplayFromWatermark() {
        final long now = System.nanoTime();
        if (now - lastRestartAttemptNs < REPLAY_RESTART_BACKOFF_NS) {
            return;
        }
        lastRestartAttemptNs = now;

        drainAckedSlots();
        if (activeReplaySessionId != Aeron.NULL_VALUE) {
            try {
                archive.stopReplay(activeReplaySessionId);
            } catch (final ArchiveException ignored) {
            }
            activeReplaySessionId = Aeron.NULL_VALUE;
        }

        // Bump generation first so any late callbacks from pre-restart sends become no-ops
        sendGeneration++;
        for (long seq = headSeq; seq < tailSeq; seq++) {
            slotState.set((int) (seq & ringMask), STATE_FREE);
        }
        tailSeq = headSeq;
        deliveryError.set(false);
        fragmentAssembler.clear();

        if (replaySubscription != null && !replaySubscription.isClosed()) {
            replaySubscription.close();
        }
        replaySubscription = null;
        startReplayFrom(ackedWatermark);
        replayRestartCount++;
    }

    @Override
    public int doWork() {
        int work = drainAckedSlots();

        if (deliveryError.get()) {
            restartReplayFromWatermark();
            return work;
        }

        if (replaySubscription != null && !replaySubscription.isClosed()) {
            work += replaySubscription.controlledPoll(fragmentAssembler, FRAGMENT_LIMIT);
        }

        work += drainAckedSlots();
        maybePersistWatermark();
        maybePruneSegments();
        return work;
    }

    private ControlledFragmentHandler.Action onFragment(
        final DirectBuffer buffer,
        final int offset,
        final int length,
        final Header header) {
        if (header.sessionId() != activeAeronSessionId) {
            return ControlledFragmentHandler.Action.CONTINUE;
        }
        final long endPos = header.position();
        if (endPos <= ackedWatermark) {
            return ControlledFragmentHandler.Action.CONTINUE;
        }

        drainAckedSlots();
        if (deliveryError.get() || (tailSeq - headSeq) >= maxInFlight) {
            abortCount++;
            return ControlledFragmentHandler.Action.ABORT;
        }

        headerDecoder.wrap(buffer, offset);
        final int templateId = headerDecoder.templateId();
        final int blockLength = headerDecoder.blockLength();
        final int version = headerDecoder.version();
        final int bodyOffset = offset + MessageHeaderDecoder.ENCODED_LENGTH;

        final int symbolId;
        final long bookSeqNum;
        if (templateId == TopOfBookL1Decoder.TEMPLATE_ID) {
            l1Decoder.wrap(buffer, bodyOffset, blockLength, version);
            symbolId = (int) l1Decoder.symbolId();
            bookSeqNum = l1Decoder.bookSeqNum();
        } else if (templateId == BookUpdateL2Decoder.TEMPLATE_ID) {
            l2Decoder.wrap(buffer, bodyOffset, blockLength, version);
            symbolId = (int) l2Decoder.symbolId();
            bookSeqNum = l2Decoder.bookSeqNum();
        } else {
            return ControlledFragmentHandler.Action.CONTINUE;
        }

        final int partition = Math.floorMod(symbolId, partitionCount);
        final byte[] key = encodeKey(endPos, bookSeqNum);
        final byte[] value = new byte[length];
        buffer.getBytes(offset, value, 0, length);

        final byte[] posBytes = encodeLongBE(endPos);
        final byte[] seqBytes = encodeLongBE(bookSeqNum);
        final ProducerRecord<byte[], byte[]> record = new ProducerRecord<>(
            topic,
            partition,
            null,
            key,
            value,
            List.of(
                new RecordHeader("x-aeron-pos", posBytes),
                new RecordHeader("x-aeron-seq", seqBytes)));

        final long slotSeq = tailSeq;
        final int idx = (int) (slotSeq & ringMask);
        final int gen = sendGeneration;
        slotEndPos[idx] = endPos;
        slotState.set(idx, STATE_IN_FLIGHT);

        try {
            producer.send(record, (metadata, exception) -> {
                if (gen != sendGeneration) {
                    return;
                }
                if (exception != null) {
                    lastDeliveryError.set(exception);
                    deliveryError.set(true);
                } else {
                    slotState.set(idx, STATE_ACKED);
                }
            });
        } catch (final TimeoutException ex) {
            // Buffer pool exhausted or metadata unavailable within max.block.ms=50: ABORT without freezing duty cycle
            slotState.set(idx, STATE_FREE);
            abortCount++;
            return ControlledFragmentHandler.Action.ABORT;
        }

        tailSeq = slotSeq + 1L;
        sentCount++;
        return ControlledFragmentHandler.Action.CONTINUE;
    }

    private int drainAckedSlots() {
        int drained = 0;
        while (headSeq < tailSeq) {
            final int idx = (int) (headSeq & ringMask);
            if (slotState.get(idx) != STATE_ACKED) {
                break;
            }
            ackedWatermark = slotEndPos[idx];
            slotState.set(idx, STATE_FREE);
            headSeq++;
            ackedCount++;
            drained++;
        }
        return drained;
    }

    private void maybePersistWatermark() {
        if (watermarkCheckpointPath == null || ackedWatermark <= lastPersistedWatermark) {
            return;
        }
        final long now = System.nanoTime();
        if (now - lastPersistNs < WATERMARK_PERSIST_INTERVAL_NS) {
            return;
        }
        persistWatermark(watermarkCheckpointPath, ackedWatermark);
        lastPersistedWatermark = ackedWatermark;
        lastPersistNs = now;
    }

    private static byte[] encodeKey(final long aeronPosition, final long bookSeqNum) {
        final byte[] key = new byte[16];
        ByteBuffer.wrap(key).putLong(aeronPosition).putLong(bookSeqNum);
        return key;
    }

    private static byte[] encodeLongBE(final long value) {
        final byte[] out = new byte[8];
        ByteBuffer.wrap(out).putLong(value);
        return out;
    }

    private static void persistWatermark(final Path path, final long position) {
        final Path tmp = path.resolveSibling(path.getFileName().toString() + ".tmp");
        try {
            if (path.getParent() != null) {
                Files.createDirectories(path.getParent());
            }
            try (DataOutputStream out = new DataOutputStream(Files.newOutputStream(tmp))) {
                out.writeInt(WATERMARK_MAGIC);
                out.writeLong(position);
            }
            Files.move(tmp, path, StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE);
        } catch (final IOException ex) {
            throw new UncheckedIOException("Failed to persist EgressBridgeAgent watermark", ex);
        }
    }

    private static long loadWatermark(final Path path) {
        try (DataInputStream in = new DataInputStream(Files.newInputStream(path))) {
            final int magic = in.readInt();
            if (magic != WATERMARK_MAGIC) {
                throw new IllegalStateException("Invalid watermark file magic: " + magic);
            }
            return in.readLong();
        } catch (final IOException ex) {
            throw new UncheckedIOException("Failed to load EgressBridgeAgent watermark", ex);
        }
    }

    public long ackedWatermark() {
        return ackedWatermark;
    }

    public long sentCount() {
        return sentCount;
    }

    public long ackedCount() {
        return ackedCount;
    }

    public long abortCount() {
        return abortCount;
    }

    public long replayRestartCount() {
        return replayRestartCount;
    }

    public long purgedSegmentsCount() {
        return purgedSegmentsCount;
    }

    public int inFlightCount() {
        return (int) Math.max(0L, tailSeq - headSeq);
    }

    public Throwable lastDeliveryError() {
        return lastDeliveryError.get();
    }

    @Override
    public void onClose() {
        drainAckedSlots();
        try {
            producer.flush();
            drainAckedSlots();
        } catch (final RuntimeException ignored) {
        }
        if (watermarkCheckpointPath != null && ackedWatermark > lastPersistedWatermark) {
            persistWatermark(watermarkCheckpointPath, ackedWatermark);
            lastPersistedWatermark = ackedWatermark;
        }
        if (activeReplaySessionId != Aeron.NULL_VALUE) {
            try {
                archive.stopReplay(activeReplaySessionId);
            } catch (final RuntimeException ignored) {
            }
            activeReplaySessionId = Aeron.NULL_VALUE;
        }
        if (replaySubscription != null && !replaySubscription.isClosed()) {
            replaySubscription.close();
        }
        producer.close(java.time.Duration.ofSeconds(3L));
    }

    @Override
    public String roleName() {
        return "egress-bridge";
    }
}
