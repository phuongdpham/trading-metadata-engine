package com.tme.bridge;

import com.tme.config.AeronChannels;
import com.tme.config.DriverConfig;
import com.tme.driver.ArchivingDriverMain;
import com.tme.feed.FeedHandlerAgent;
import com.tme.protocol.MoldUdp64Codec;
import io.aeron.Aeron;
import io.aeron.ControlledFragmentAssembler;
import io.aeron.ExclusivePublication;
import io.aeron.Subscription;
import io.aeron.archive.client.AeronArchive;
import io.aeron.archive.codecs.SourceLocation;
import io.aeron.logbuffer.ControlledFragmentHandler;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Verifies AeronArchive.purgeSegments() prunes completed segments strictly below ackedWatermark
 * without disrupting an active live-tailing replay.
 */
class ArchiveSegmentPurgeTest {

    private static final int TERM_LENGTH = 64 * 1024;
    private static final int SEGMENT_LENGTH = 256 * 1024; // 256 KB Archive segments
    private static final String CHANNEL = "aeron:ipc?term-length=64k|alias=purge-test-ipc";
    private static final int STREAM_ID = 2101;
    private static final int REPLAY_STREAM_ID = 2102;
    private static final long TOTAL_FRAMES = 20_000L; // ~1.92 MB -> ~7-8 segments

    @Test
    void purgeSegmentsDeletesOldAckedSegmentsWhileLiveTailingReplayContinues(@TempDir final Path tempDir) throws Exception {
        final DriverConfig config = new DriverConfig(tempDir.resolve("aeron-purge").toString(), true, false);
        final Path archiveDir = tempDir.resolve("archive-purge");

        try (ArchivingDriverMain driverMain = ArchivingDriverMain.launch(
                 config,
                 archiveDir,
                 null,
                 archiveCtx -> archiveCtx.segmentFileLength(SEGMENT_LENGTH));
             Aeron aeron = Aeron.connect(config.newAeronContext());
             AeronArchive archive = ArchivingDriverMain.connectArchive(aeron, config)) {

            archive.startRecording(CHANNEL, STREAM_ID, SourceLocation.LOCAL);

            try (ExclusivePublication pub = aeron.addExclusivePublication(CHANNEL, STREAM_ID);
                 Subscription replaySub = aeron.addSubscription(CHANNEL, REPLAY_STREAM_ID)) {

                final long connDeadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10L);
                while (!pub.isConnected() && System.nanoTime() < connDeadline) {
                    Thread.sleep(5L);
                }
                assertTrue(pub.isConnected());

                final ArchivingDriverMain.RecordingInfo rec = ArchivingDriverMain.awaitLatestRecording(
                    archive, "aeron:ipc", STREAM_ID, 5_000L);
                assertEquals(TERM_LENGTH, rec.termBufferLength());
                assertEquals(SEGMENT_LENGTH, rec.segmentFileLength());

                final FeedHandlerAgent feedHelper = new FeedHandlerAgent(
                    new InetSocketAddress(AeronChannels.MOLD_UDP_HOST, 0), null, pub, null);
                try {
                    // Start live-tailing replay from position 0
                    archive.startReplay(rec.recordingId(), 0L, AeronArchive.NULL_LENGTH, CHANNEL, REPLAY_STREAM_ID);

                    final AtomicLong received = new AtomicLong(0L);
                    final AtomicLong ackedWatermark = new AtomicLong(0L);
                    final ControlledFragmentAssembler assembler = new ControlledFragmentAssembler((buf, off, len, hdr) -> {
                        received.incrementAndGet();
                        ackedWatermark.set(hdr.position());
                        return ControlledFragmentHandler.Action.CONTINUE;
                    });

                    // Publish first half (~960 KB -> ~4 segments), consume, and record peak .rec file count
                    for (long s = 1L; s <= TOTAL_FRAMES / 2; s++) {
                        feedHelper.publishEvent(
                            pub, MoldUdp64Codec.MSG_ADD_ORDER, s, s, s, 1000L + s, 1, 1_000_000L, 100L, (byte) 0);
                    }
                    final long midDeadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10L);
                    while (received.get() < TOTAL_FRAMES / 2 && System.nanoTime() < midDeadline) {
                        if (replaySub.controlledPoll(assembler, 64) == 0) {
                            Thread.onSpinWait();
                        }
                    }
                    assertEquals(TOTAL_FRAMES / 2, received.get());

                    final long segmentsBeforePurge = countSegmentFiles(archiveDir);
                    long currentStartPos = rec.startPosition();
                    currentStartPos = EgressBridgeAgent.pruneCompletedSegments(
                        archive,
                        rec.recordingId(),
                        currentStartPos,
                        ackedWatermark.get(),
                        rec.termBufferLength(),
                        rec.segmentFileLength());

                    final long midUnlinkDeadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5L);
                    long segmentsAfterMidPurge = countSegmentFiles(archiveDir);
                    while (segmentsAfterMidPurge >= segmentsBeforePurge && System.nanoTime() < midUnlinkDeadline) {
                        Thread.sleep(5L);
                        segmentsAfterMidPurge = countSegmentFiles(archiveDir);
                    }

                    // Publish remaining half while the SAME live-tailing replay continues uninterrupted
                    for (long s = (TOTAL_FRAMES / 2) + 1L; s <= TOTAL_FRAMES; s++) {
                        feedHelper.publishEvent(
                            pub, MoldUdp64Codec.MSG_ADD_ORDER, s, s, s, 1000L + s, 1, 1_000_000L, 100L, (byte) 0);
                    }
                    final long endDeadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10L);
                    while (received.get() < TOTAL_FRAMES && System.nanoTime() < endDeadline) {
                        if (replaySub.controlledPoll(assembler, 64) == 0) {
                            Thread.onSpinWait();
                        }
                    }

                    currentStartPos = EgressBridgeAgent.pruneCompletedSegments(
                        archive,
                        rec.recordingId(),
                        currentStartPos,
                        ackedWatermark.get(),
                        rec.termBufferLength(),
                        rec.segmentFileLength());

                    final long unlinkDeadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5L);
                    long segmentsAfterFinalPurge = countSegmentFiles(archiveDir);
                    while (segmentsAfterFinalPurge > 2L && System.nanoTime() < unlinkDeadline) {
                        Thread.sleep(5L);
                        segmentsAfterFinalPurge = countSegmentFiles(archiveDir);
                    }

                    System.out.printf(
                        "[ArchivePurge] frames=%d watermark=%d newStartPos=%d segsBefore=%d segsAfterMid=%d segsAfterFinal=%d%n",
                        received.get(),
                        ackedWatermark.get(),
                        currentStartPos,
                        segmentsBeforePurge,
                        segmentsAfterMidPurge,
                        segmentsAfterFinalPurge);

                    assertEquals(TOTAL_FRAMES, received.get(), "Live-tailing replay lost frames across segment purge");
                    assertTrue(currentStartPos >= SEGMENT_LENGTH * 4L, "Expected recording startPosition to advance past purged segments");
                    assertTrue(segmentsAfterMidPurge < segmentsBeforePurge,
                        "Expected physical .rec files on disk to drop after purgeSegments");
                    assertTrue(segmentsAfterFinalPurge <= 2L,
                        "Expected at most 1-2 active tail segments remaining on disk, got " + segmentsAfterFinalPurge);
                } finally {
                    feedHelper.onClose();
                }
            }
        }
    }

    private static long countSegmentFiles(final Path archiveDir) throws IOException {
        try (Stream<Path> s = Files.list(archiveDir)) {
            return s.filter(p -> p.getFileName().toString().endsWith(".rec")).count();
        }
    }
}
