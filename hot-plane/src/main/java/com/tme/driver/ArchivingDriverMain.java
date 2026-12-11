package com.tme.driver;

import com.tme.config.AeronChannels;
import com.tme.config.DriverConfig;
import com.tme.config.IdleStrategies;
import io.aeron.Aeron;
import io.aeron.archive.Archive;
import io.aeron.archive.ArchiveThreadingMode;
import io.aeron.archive.ArchivingMediaDriver;
import io.aeron.archive.client.AeronArchive;
import io.aeron.archive.codecs.SourceLocation;
import io.aeron.driver.MediaDriver;
import org.agrona.collections.MutableInteger;
import org.agrona.collections.MutableLong;

import java.nio.file.Path;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;

/**
 * Launches ArchivingMediaDriver (when EMBEDDED_DRIVER=true) and starts SourceLocation.LOCAL
 * recordings for Stream 1002 (L3 MDC) and Stream 2001 (normalized L1/L2 IPC).
 */
public final class ArchivingDriverMain implements AutoCloseable {
    private final DriverConfig config;
    private final ArchivingMediaDriver driver;

    private ArchivingDriverMain(final DriverConfig config, final ArchivingMediaDriver driver) {
        this.config = config;
        this.driver = driver;
    }

    public static ArchivingDriverMain launch(final DriverConfig config, final Path archiveDir) {
        return launch(config, archiveDir, null, null);
    }

    public static ArchivingDriverMain launch(
        final DriverConfig config,
        final Path archiveDir,
        final Consumer<MediaDriver.Context> driverCustomizer,
        final Consumer<Archive.Context> archiveCustomizer) {
        ArchivingMediaDriver launched = null;
        if (config.embeddedDriver()) {
            final MediaDriver.Context driverCtx = config.newMediaDriverContext(true);
            if (driverCustomizer != null) {
                driverCustomizer.accept(driverCtx);
            }

            final Archive.Context archiveCtx = new Archive.Context()
                .aeronDirectoryName(config.aeronDir())
                .archiveDir(archiveDir.toFile())
                .deleteArchiveOnStart(true)
                .controlChannel(AeronChannels.ARCHIVE_CONTROL_CHANNEL)
                .controlStreamId(AeronChannels.ARCHIVE_CONTROL_STREAM_ID)
                .localControlChannel("aeron:ipc")
                .recordingEventsChannel(AeronChannels.ARCHIVE_RECORDING_EVENTS_CHANNEL)
                .recordingEventsStreamId(AeronChannels.ARCHIVE_RECORDING_EVENTS_STREAM_ID)
                .recordingEventsEnabled(true)
                .replicationChannel(AeronChannels.ARCHIVE_REPLICATION_CHANNEL)
                .threadingMode(config.benchMode() ? ArchiveThreadingMode.DEDICATED : ArchiveThreadingMode.SHARED)
                .idleStrategySupplier(() -> IdleStrategies.forMode(config.benchMode()));
            if (archiveCustomizer != null) {
                archiveCustomizer.accept(archiveCtx);
            }

            launched = ArchivingMediaDriver.launch(driverCtx, archiveCtx);
        }
        return new ArchivingDriverMain(config, launched);
    }

    public static AeronArchive connectArchive(final Aeron aeron, final DriverConfig config) {
        return AeronArchive.connect(new AeronArchive.Context()
            .aeron(aeron)
            .ownsAeronClient(false)
            .aeronDirectoryName(config.aeronDir())
            .controlRequestChannel(AeronChannels.ARCHIVE_CONTROL_CHANNEL)
            .controlRequestStreamId(AeronChannels.ARCHIVE_CONTROL_STREAM_ID)
            .controlResponseChannel(AeronChannels.ARCHIVE_CONTROL_RESPONSE_CHANNEL)
            .controlResponseStreamId(AeronChannels.ARCHIVE_CONTROL_RESPONSE_STREAM_ID)
            .idleStrategy(IdleStrategies.forMode(config.benchMode())));
    }

    /**
     * Records Stream 1002 (post-FeedHandler L3 MDC) and Stream 2001 (normalized L1/L2 IPC) locally.
     */
    public static void startCoreRecordings(final AeronArchive archive) {
        archive.startRecording(
            AeronChannels.L3_MDC_CHANNEL,
            AeronChannels.L3_MDC_STREAM_ID,
            SourceLocation.LOCAL);
        archive.startRecording(
            AeronChannels.BOOK_L2_IPC_CHANNEL,
            AeronChannels.BOOK_L2_IPC_STREAM_ID,
            SourceLocation.LOCAL);
    }

    public record RecordingInfo(
        long recordingId,
        int sessionId,
        long startPosition,
        long stopPosition,
        int termBufferLength,
        int segmentFileLength) {
    }

    public static RecordingInfo awaitLatestRecording(
        final AeronArchive archive,
        final String channelFragment,
        final int streamId,
        final long timeoutMs) {
        final MutableLong foundId = new MutableLong(Aeron.NULL_VALUE);
        final MutableInteger foundSession = new MutableInteger(Aeron.NULL_VALUE);
        final MutableLong foundStartPos = new MutableLong(0L);
        final MutableLong foundStopPos = new MutableLong(0L);
        final MutableInteger foundTermLen = new MutableInteger(0);
        final MutableInteger foundSegLen = new MutableInteger(0);

        final long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(timeoutMs);
        while (System.nanoTime() < deadline) {
            final int count = archive.listRecordingsForUri(
                0L,
                100,
                channelFragment,
                streamId,
                (controlSessionId, correlationId, recordingId, startTimestamp, stopTimestamp,
                 startPosition, stopPosition, initialTermId, segmentFileLength, termBufferLength,
                 mtuLength, sessionId, recStreamId, strippedChannel, originalChannel, sourceIdentity) -> {
                    foundId.set(recordingId);
                    foundSession.set(sessionId);
                    foundStartPos.set(startPosition);
                    foundStopPos.set(stopPosition);
                    foundTermLen.set(termBufferLength);
                    foundSegLen.set(segmentFileLength);
                });
            if (count > 0 && foundId.get() != Aeron.NULL_VALUE) {
                return new RecordingInfo(
                    foundId.get(),
                    foundSession.get(),
                    foundStartPos.get(),
                    foundStopPos.get(),
                    foundTermLen.get(),
                    foundSegLen.get());
            }
            Thread.onSpinWait();
        }
        throw new IllegalStateException(
            "Timed out waiting for active recording on stream " + streamId + " (" + channelFragment + ")");
    }

    public DriverConfig config() {
        return config;
    }

    @Override
    public void close() {
        if (driver != null) {
            driver.close();
        }
    }

    public static void main(final String[] args) throws InterruptedException {
        final DriverConfig config = DriverConfig.fromEnvironment();
        final Path archiveDir = args.length > 0
            ? Path.of(args[0])
            : Path.of(System.getProperty("java.io.tmpdir"), "tme-aeron-archive");

        try (ArchivingDriverMain driverMain = launch(config, archiveDir);
             Aeron aeron = Aeron.connect(config.newAeronContext());
             AeronArchive archive = connectArchive(aeron, config)) {
            startCoreRecordings(archive);
            System.out.printf(
                "ArchivingDriverMain running: aeronDir=%s archiveDir=%s recordings=[1002,2001]%n",
                config.aeronDir(),
                archiveDir);
            Thread.currentThread().join();
        }
    }
}
