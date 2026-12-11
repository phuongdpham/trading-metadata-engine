package com.tme.config;

import io.aeron.Aeron;
import io.aeron.Counter;
import io.aeron.driver.MediaDriver;
import io.aeron.driver.ThreadingMode;
import org.agrona.ErrorHandler;
import org.agrona.concurrent.CountedErrorHandler;
import org.agrona.concurrent.NoOpLock;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.concurrent.atomic.AtomicLong;

public final class DriverConfig {
    private static final String DEFAULT_SHM_DIR = "/dev/shm/aeron-tme";

    private final String aeronDir;
    private final boolean embeddedDriver;
    private final boolean benchMode;

    private final AtomicLong availableImages = new AtomicLong(0L);
    private final AtomicLong unavailableImages = new AtomicLong(0L);

    public DriverConfig(final String aeronDir, final boolean embeddedDriver, final boolean benchMode) {
        this.aeronDir = aeronDir;
        this.embeddedDriver = embeddedDriver;
        this.benchMode = benchMode;
    }

    public static DriverConfig fromEnvironment() {
        final String dir = resolveAeronDir();
        final boolean embedded = parseBoolean("tme.embedded.driver", "EMBEDDED_DRIVER", true);
        final boolean bench = parseBoolean("tme.bench.mode", "TME_BENCH_MODE", false);
        return new DriverConfig(dir, embedded, bench);
    }

    public String aeronDir() {
        return aeronDir;
    }

    public boolean embeddedDriver() {
        return embeddedDriver;
    }

    public boolean benchMode() {
        return benchMode;
    }

    public long availableImageCount() {
        return availableImages.get();
    }

    public long unavailableImageCount() {
        return unavailableImages.get();
    }

    public Aeron.Context newAeronContext() {
        return new Aeron.Context()
            .aeronDirectoryName(aeronDir)
            .preTouchMappedMemory(benchMode)
            .availableImageHandler(image -> availableImages.incrementAndGet())
            .unavailableImageHandler(image -> unavailableImages.incrementAndGet());
    }

    /**
     * Single-threaded Aeron client context eliminating the background conductor thread and client locks
     * (official Aeron Best Practices idiom: caller invokes aeron.conductorAgentInvoker().invoke() in doWork()).
     */
    public Aeron.Context newSingleThreadedAeronContext() {
        return newAeronContext()
            .useConductorAgentInvoker(true)
            .clientLock(NoOpLock.INSTANCE);
    }

    public MediaDriver.Context newMediaDriverContext(final boolean dirDeleteOnStart) {
        final MediaDriver.Context ctx = new MediaDriver.Context()
            .aeronDirectoryName(aeronDir)
            .spiesSimulateConnection(true)
            .dirDeleteOnStart(dirDeleteOnStart)
            .dirDeleteOnShutdown(dirDeleteOnStart);

        if (benchMode) {
            ctx.threadingMode(ThreadingMode.DEDICATED)
                .termBufferSparseFile(false)
                .conductorIdleStrategy(IdleStrategies.busySpin())
                .senderIdleStrategy(IdleStrategies.busySpin())
                .receiverIdleStrategy(IdleStrategies.busySpin());
        } else {
            ctx.threadingMode(ThreadingMode.SHARED)
                .sharedIdleStrategy(IdleStrategies.backoff());
        }
        return ctx;
    }

    /**
     * Creates a non-blocking CnC-backed CountedErrorHandler for AgentRunner or Aeron.Context.
     */
    public static CountedErrorHandler newCountedErrorHandler(
        final Aeron aeron,
        final String agentLabel,
        final ErrorHandler delegate) {
        final Counter counter = aeron.addCounter(
            AeronChannels.COUNTER_TYPE_AGENT_ERRORS,
            "tme-errors:" + agentLabel);
        return new CountedErrorHandler(delegate, counter);
    }

    private static String resolveAeronDir() {
        final String prop = System.getProperty("aeron.dir");
        if (prop != null && !prop.isBlank()) {
            return prop;
        }
        final String env = System.getenv("AERON_DIR");
        if (env != null && !env.isBlank()) {
            return env;
        }
        final Path shm = Path.of("/dev/shm");
        if (Files.isDirectory(shm) && Files.isWritable(shm)) {
            return DEFAULT_SHM_DIR;
        }
        return Path.of(System.getProperty("java.io.tmpdir"), "aeron-tme").toString();
    }

    private static boolean parseBoolean(final String sysProp, final String envVar, final boolean defaultValue) {
        final String prop = System.getProperty(sysProp);
        if (prop != null && !prop.isBlank()) {
            return Boolean.parseBoolean(prop);
        }
        final String env = System.getenv(envVar);
        if (env != null && !env.isBlank()) {
            return Boolean.parseBoolean(env);
        }
        return defaultValue;
    }
}
