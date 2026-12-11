package com.tme.probe;

import com.tme.sbe.AddOrderDecoder;
import com.tme.sbe.CancelOrderDecoder;
import com.tme.sbe.ExecuteOrderDecoder;
import com.tme.sbe.MessageHeaderDecoder;
import com.tme.sbe.ModifyOrderDecoder;
import io.aeron.FragmentAssembler;
import io.aeron.Subscription;
import io.aeron.logbuffer.Header;
import org.HdrHistogram.Histogram;
import org.agrona.DirectBuffer;
import org.agrona.concurrent.Agent;
import org.agrona.concurrent.AgentInvoker;

import java.util.concurrent.TimeUnit;

/**
 * Local HFT IPC subscriber recording raw and Coordinated-Omission-corrected latencies.
 */
public final class HftProbeAgent implements Agent {
    private static final int FRAGMENT_LIMIT = 64;
    private static final long HIGHEST_TRACKABLE_NS = TimeUnit.SECONDS.toNanos(10L);

    private final Subscription subscription;
    private final AgentInvoker conductorInvoker;
    private final FragmentAssembler fragmentAssembler;
    private final long warmupMessages;
    private final long targetMessages;
    private final long expectedIntervalNs;

    private final MessageHeaderDecoder headerDecoder = new MessageHeaderDecoder();
    private final AddOrderDecoder addOrderDecoder = new AddOrderDecoder();
    private final ModifyOrderDecoder modifyOrderDecoder = new ModifyOrderDecoder();
    private final CancelOrderDecoder cancelOrderDecoder = new CancelOrderDecoder();
    private final ExecuteOrderDecoder executeOrderDecoder = new ExecuteOrderDecoder();

    private final Histogram rawHistogram = new Histogram(1L, HIGHEST_TRACKABLE_NS, 3);
    private Histogram scheduledHistogram = null;
    private boolean scheduledTrackingEnabled = false;
    private Histogram[] phaseHistograms = null;
    private boolean phaseTrackingEnabled = false;
    private volatile int activePhase = 0;

    private long receivedMessages = 0L;
    private long measuredMessages = 0L;
    private long idlePolls = 0L;
    private long lastSeqNum = 0L;
    private long sequenceGaps = 0L;
    private volatile boolean warmupComplete = false;
    private volatile boolean completed = false;
    private volatile long steadyStateStartNs = 0L;
    private volatile long steadyStateEndNs = 0L;

    public HftProbeAgent(
        final Subscription subscription,
        final long warmupMessages,
        final long targetMessages,
        final long expectedIntervalNs) {
        this(subscription, null, warmupMessages, targetMessages, expectedIntervalNs);
    }

    public HftProbeAgent(
        final Subscription subscription,
        final AgentInvoker conductorInvoker,
        final long warmupMessages,
        final long targetMessages,
        final long expectedIntervalNs) {
        this.subscription = subscription;
        this.conductorInvoker = conductorInvoker;
        this.warmupMessages = warmupMessages;
        this.targetMessages = targetMessages;
        this.expectedIntervalNs = expectedIntervalNs;
        this.fragmentAssembler = new FragmentAssembler(this::onFragment);
    }

    @Override
    public int doWork() {
        final int fragments = subscription.poll(fragmentAssembler, FRAGMENT_LIMIT);
        if (fragments > 0) {
            return fragments;
        }
        // Only pump single-threaded client conductor on idle (official Aeron Best Practices)
        if (conductorInvoker != null && (++idlePolls & 4095L) == 0L) {
            return conductorInvoker.invoke();
        }
        return 0;
    }

    private void onFragment(final DirectBuffer buffer, final int offset, final int length, final Header header) {
        headerDecoder.wrap(buffer, offset);
        final int templateId = headerDecoder.templateId();
        final int blockLength = headerDecoder.blockLength();
        final int actingVersion = headerDecoder.version();
        final int bodyOffset = offset + MessageHeaderDecoder.ENCODED_LENGTH;

        final long seqNum;
        final long ingestTsNs;
        final long exchangeTsNs;
        switch (templateId) {
            case AddOrderDecoder.TEMPLATE_ID -> {
                addOrderDecoder.wrap(buffer, bodyOffset, blockLength, actingVersion);
                seqNum = addOrderDecoder.seqNum();
                ingestTsNs = addOrderDecoder.ingestTsNs();
                exchangeTsNs = addOrderDecoder.exchangeTsNs();
            }
            case ModifyOrderDecoder.TEMPLATE_ID -> {
                modifyOrderDecoder.wrap(buffer, bodyOffset, blockLength, actingVersion);
                seqNum = modifyOrderDecoder.seqNum();
                ingestTsNs = modifyOrderDecoder.ingestTsNs();
                exchangeTsNs = modifyOrderDecoder.exchangeTsNs();
            }
            case CancelOrderDecoder.TEMPLATE_ID -> {
                cancelOrderDecoder.wrap(buffer, bodyOffset, blockLength, actingVersion);
                seqNum = cancelOrderDecoder.seqNum();
                ingestTsNs = cancelOrderDecoder.ingestTsNs();
                exchangeTsNs = cancelOrderDecoder.exchangeTsNs();
            }
            case ExecuteOrderDecoder.TEMPLATE_ID -> {
                executeOrderDecoder.wrap(buffer, bodyOffset, blockLength, actingVersion);
                seqNum = executeOrderDecoder.seqNum();
                ingestTsNs = executeOrderDecoder.ingestTsNs();
                exchangeTsNs = executeOrderDecoder.exchangeTsNs();
            }
            default -> {
                return;
            }
        }

        if (lastSeqNum > 0L && seqNum != lastSeqNum + 1L) {
            sequenceGaps++;
        }
        lastSeqNum = seqNum;
        receivedMessages++;

        if (receivedMessages > warmupMessages && measuredMessages < targetMessages) {
            if (!warmupComplete) {
                warmupComplete = true;
                steadyStateStartNs = System.nanoTime();
            }
            final long recvNs = System.nanoTime();
            final long wireLatencyNs = Math.max(1L, Math.min(HIGHEST_TRACKABLE_NS, recvNs - ingestTsNs));
            rawHistogram.recordValue(wireLatencyNs);
            if (scheduledTrackingEnabled) {
                final long schedLatencyNs = Math.max(1L, Math.min(HIGHEST_TRACKABLE_NS, recvNs - exchangeTsNs));
                scheduledHistogram.recordValue(schedLatencyNs);
            }
            if (phaseTrackingEnabled) {
                phaseHistograms[activePhase].recordValue(wireLatencyNs);
            }
            measuredMessages++;
            if (measuredMessages == targetMessages) {
                steadyStateEndNs = System.nanoTime();
                completed = true;
            }
        }
    }

    public boolean isWarmupComplete() {
        return warmupComplete;
    }

    public boolean isCompleted() {
        return completed;
    }

    public long receivedMessages() {
        return receivedMessages;
    }

    public long measuredMessages() {
        return measuredMessages;
    }

    public long sequenceGaps() {
        return sequenceGaps;
    }

    public long steadyStateStartNs() {
        return steadyStateStartNs;
    }

    public long steadyStateEndNs() {
        return steadyStateEndNs;
    }

    public void enableScheduledLatency() {
        this.scheduledHistogram = new Histogram(1L, HIGHEST_TRACKABLE_NS, 3);
        this.scheduledTrackingEnabled = true;
    }

    public Histogram scheduledHistogram() {
        return scheduledHistogram;
    }

    public void enablePhaseTracking() {
        this.phaseHistograms = new Histogram[]{
            new Histogram(1L, HIGHEST_TRACKABLE_NS, 3),
            new Histogram(1L, HIGHEST_TRACKABLE_NS, 3),
            new Histogram(1L, HIGHEST_TRACKABLE_NS, 3)
        };
        this.phaseTrackingEnabled = true;
    }

    public void setActivePhase(final int phase) {
        if (!phaseTrackingEnabled || phase < 0 || phase >= phaseHistograms.length) {
            throw new IllegalArgumentException("phase tracking not enabled or phase out of range: " + phase);
        }
        this.activePhase = phase;
    }

    public Histogram phaseHistogram(final int phase) {
        return phaseHistograms[phase];
    }

    public Histogram rawHistogram() {
        return rawHistogram;
    }

    public Histogram coCorrectedHistogram() {
        return expectedIntervalNs > 0L
            ? rawHistogram.copyCorrectedForCoordinatedOmission(expectedIntervalNs)
            : rawHistogram.copy();
    }

    @Override
    public String roleName() {
        return "hft-probe";
    }
}
