package com.tme.config;

import org.agrona.concurrent.BackoffIdleStrategy;
import org.agrona.concurrent.BusySpinIdleStrategy;
import org.agrona.concurrent.IdleStrategy;

import java.util.concurrent.TimeUnit;

public final class IdleStrategies {
    private IdleStrategies() {
    }

    public static IdleStrategy busySpin() {
        return new BusySpinIdleStrategy();
    }

    public static IdleStrategy backoff() {
        return new BackoffIdleStrategy(
            100L,
            10L,
            TimeUnit.MICROSECONDS.toNanos(1L),
            TimeUnit.MILLISECONDS.toNanos(1L));
    }

    public static IdleStrategy forMode(final boolean benchMode) {
        return benchMode ? busySpin() : backoff();
    }
}
