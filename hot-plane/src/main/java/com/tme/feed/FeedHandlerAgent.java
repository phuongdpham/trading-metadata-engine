package com.tme.feed;

import com.tme.protocol.MoldUdp64Codec;
import com.tme.protocol.SnapshotProtocol;
import com.tme.sbe.AddOrderEncoder;
import com.tme.sbe.CancelOrderEncoder;
import com.tme.sbe.ExecuteOrderEncoder;
import com.tme.sbe.MessageHeaderEncoder;
import com.tme.sbe.ModifyOrderEncoder;
import com.tme.sbe.Side;
import io.aeron.ExclusivePublication;
import io.aeron.logbuffer.BufferClaim;
import org.agrona.concurrent.Agent;
import org.agrona.concurrent.UnsafeBuffer;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.InetSocketAddress;
import java.net.StandardSocketOptions;
import java.nio.ByteBuffer;
import java.nio.channels.DatagramChannel;
import java.nio.channels.SocketChannel;
import java.util.concurrent.TimeUnit;

/**
 * Ingests MoldUDP64 frames with small-gap NAK recovery and large-gap buffer-live-before-snapshot recovery,
 * encoding SBE flyweights zero-copy via ExclusivePublication.tryClaim to Stream 1001 (IPC) and Stream 1002 (MDC).
 */
public final class FeedHandlerAgent implements Agent {
    public static final int LARGE_GAP_THRESHOLD = 100;
    private static final int RECV_BUFFER_BYTES = 2048;
    private static final int REORDER_CAPACITY = 256;
    private static final int SNAPSHOT_LIVE_BUFFER_CAPACITY = 16384;
    private static final int MAX_SNAPSHOT_BYTES = 16 + (8192 * SnapshotProtocol.SNAPSHOT_ORDER_LENGTH);
    private static final long NAK_GRACE_NS = TimeUnit.MILLISECONDS.toNanos(2L);
    private static final long NAK_RETRY_NS = TimeUnit.MILLISECONDS.toNanos(10L);

    private static final int ADD_ORDER_FRAME_LEN =
        MessageHeaderEncoder.ENCODED_LENGTH + AddOrderEncoder.BLOCK_LENGTH;
    private static final int MODIFY_ORDER_FRAME_LEN =
        MessageHeaderEncoder.ENCODED_LENGTH + ModifyOrderEncoder.BLOCK_LENGTH;
    private static final int CANCEL_ORDER_FRAME_LEN =
        MessageHeaderEncoder.ENCODED_LENGTH + CancelOrderEncoder.BLOCK_LENGTH;
    private static final int EXECUTE_ORDER_FRAME_LEN =
        MessageHeaderEncoder.ENCODED_LENGTH + ExecuteOrderEncoder.BLOCK_LENGTH;

    private enum RecoveryState {
        LIVE,
        SNAPSHOT_CONNECTING,
        SNAPSHOT_READING_HEADER,
        SNAPSHOT_READING_BODY
    }

    private final DatagramChannel recvChannel;
    private final DatagramChannel nakChannel;
    private final InetSocketAddress snapshotAddress;
    private final ExclusivePublication ipcPublication;
    private final ExclusivePublication mdcPublication;

    private final ByteBuffer recvByteBuffer = ByteBuffer.allocateDirect(RECV_BUFFER_BYTES);
    private final UnsafeBuffer recvView = new UnsafeBuffer(recvByteBuffer);
    private final ByteBuffer nakSendBuffer = ByteBuffer.allocateDirect(SnapshotProtocol.NAK_PACKET_LENGTH);
    private final UnsafeBuffer nakSendView = new UnsafeBuffer(nakSendBuffer);
    private final ByteBuffer snapReqBuffer = ByteBuffer.allocateDirect(SnapshotProtocol.SNAPSHOT_REQ_LENGTH);
    private final UnsafeBuffer snapReqView = new UnsafeBuffer(snapReqBuffer);
    private final ByteBuffer snapRespBuffer;
    private final UnsafeBuffer snapRespView;

    private final ReorderBuffer reorderBuffer = new ReorderBuffer(REORDER_CAPACITY);
    private final ReorderBuffer liveSnapshotBuffer;

    private final BufferClaim bufferClaim = new BufferClaim();
    private final MessageHeaderEncoder headerEncoder = new MessageHeaderEncoder();
    private final AddOrderEncoder addOrderEncoder = new AddOrderEncoder();
    private final ModifyOrderEncoder modifyOrderEncoder = new ModifyOrderEncoder();
    private final CancelOrderEncoder cancelOrderEncoder = new CancelOrderEncoder();
    private final ExecuteOrderEncoder executeOrderEncoder = new ExecuteOrderEncoder();

    private RecoveryState state = RecoveryState.LIVE;
    private SocketChannel snapshotChannel = null;
    private long snapshotAsOfSeq = 0L;
    private int snapshotOrderCount = 0;

    private long expectedSeqNum = 1L;
    private long gapDetectedAtNs = 0L;
    private long lastNakSentAtNs = 0L;
    private long highestBufferedSeq = 0L;

    private long publishedCount = 0L;
    private long backpressureCount = 0L;
    private long adminActionCount = 0L;
    private long nakSentCount = 0L;
    private long snapshotRecoveries = 0L;

    public FeedHandlerAgent(
        final InetSocketAddress bindAddress,
        final InetSocketAddress connectedSender,
        final ExclusivePublication ipcPublication,
        final ExclusivePublication mdcPublication) {
        this(bindAddress, connectedSender, null, null, ipcPublication, mdcPublication);
    }

    public FeedHandlerAgent(
        final InetSocketAddress bindAddress,
        final InetSocketAddress connectedSender,
        final InetSocketAddress nakServerAddress,
        final InetSocketAddress snapshotAddress,
        final ExclusivePublication ipcPublication,
        final ExclusivePublication mdcPublication) {
        this.ipcPublication = ipcPublication;
        this.mdcPublication = mdcPublication;
        this.snapshotAddress = snapshotAddress;
        this.liveSnapshotBuffer = snapshotAddress != null ? new ReorderBuffer(SNAPSHOT_LIVE_BUFFER_CAPACITY) : null;
        this.snapRespBuffer = snapshotAddress != null ? ByteBuffer.allocateDirect(MAX_SNAPSHOT_BYTES) : null;
        this.snapRespView = snapRespBuffer != null ? new UnsafeBuffer(snapRespBuffer) : null;

        try {
            this.recvChannel = DatagramChannel.open();
            this.recvChannel.setOption(StandardSocketOptions.SO_RCVBUF, 16 * 1024 * 1024);
            this.recvChannel.configureBlocking(false);
            this.recvChannel.bind(bindAddress);
            if (connectedSender != null) {
                this.recvChannel.connect(connectedSender);
            }

            if (nakServerAddress != null) {
                this.nakChannel = DatagramChannel.open();
                this.nakChannel.setOption(StandardSocketOptions.SO_RCVBUF, 4 * 1024 * 1024);
                this.nakChannel.configureBlocking(false);
                this.nakChannel.bind(new InetSocketAddress("127.0.0.1", 0));
                this.nakChannel.connect(nakServerAddress);
            } else {
                this.nakChannel = null;
            }
        } catch (final IOException ex) {
            throw new UncheckedIOException("Failed to open FeedHandlerAgent channels", ex);
        }
    }

    public InetSocketAddress localAddress() {
        try {
            return (InetSocketAddress) recvChannel.getLocalAddress();
        } catch (final IOException ex) {
            throw new UncheckedIOException(ex);
        }
    }

    public void connectSender(final InetSocketAddress sender) {
        try {
            recvChannel.connect(sender);
        } catch (final IOException ex) {
            throw new UncheckedIOException(ex);
        }
    }

    public long publishedCount() {
        return publishedCount;
    }

    public long backpressureCount() {
        return backpressureCount;
    }

    public long adminActionCount() {
        return adminActionCount;
    }

    public long nakSentCount() {
        return nakSentCount;
    }

    public long snapshotRecoveries() {
        return snapshotRecoveries;
    }

    public long expectedSeqNum() {
        return expectedSeqNum;
    }

    @Override
    public int doWork() {
        int workDone = 0;
        workDone += drainUdpChannel(recvChannel);
        if (nakChannel != null) {
            workDone += drainUdpChannel(nakChannel);
        }

        if (state == RecoveryState.LIVE) {
            maybeSendNak();
        } else {
            workDone += advanceSnapshotRecovery();
        }
        return workDone;
    }

    private int drainUdpChannel(final DatagramChannel channel) {
        int workDone = 0;
        for (int p = 0; p < 16; p++) {
            recvByteBuffer.clear();
            final int bytesRead;
            try {
                bytesRead = channel.read(recvByteBuffer);
            } catch (final IOException ex) {
                throw new UncheckedIOException("FeedHandlerAgent UDP read failed", ex);
            }
            if (bytesRead <= 0) {
                break;
            }
            if (bytesRead < MoldUdp64Codec.HEADER_LENGTH) {
                continue;
            }

            final long firstSeq = MoldUdp64Codec.readFirstSeqNum(recvView, 0);
            final int msgCount = MoldUdp64Codec.readMessageCount(recvView, 0);
            int offset = MoldUdp64Codec.HEADER_LENGTH;

            for (int i = 0; i < msgCount; i++) {
                if (offset + 2 > bytesRead) {
                    break;
                }
                final int frameLen = MoldUdp64Codec.readFrameLength(recvView, offset);
                final int bodyOffset = offset + 2;
                if (bodyOffset + frameLen > bytesRead) {
                    break;
                }

                final long seqNum = firstSeq + i;
                final byte msgType = MoldUdp64Codec.readMsgType(recvView, bodyOffset);
                final int symbolId = MoldUdp64Codec.readSymbolId(recvView, bodyOffset);
                final byte sideByte = MoldUdp64Codec.readSide(recvView, bodyOffset);
                final long orderId = MoldUdp64Codec.readOrderId(recvView, bodyOffset);
                final long priceTicks = MoldUdp64Codec.readPriceTicks(recvView, bodyOffset);
                final long qty = MoldUdp64Codec.readQty(recvView, bodyOffset);
                final long exchangeTsNs = MoldUdp64Codec.readExchangeTsNs(recvView, bodyOffset);

                handleIncomingEvent(seqNum, msgType, symbolId, sideByte, orderId, priceTicks, qty, exchangeTsNs);
                workDone++;
                offset = bodyOffset + frameLen;
            }
        }
        return workDone;
    }

    private void handleIncomingEvent(
        final long seqNum,
        final byte msgType,
        final int symbolId,
        final byte sideByte,
        final long orderId,
        final long priceTicks,
        final long qty,
        final long exchangeTsNs) {
        if (state != RecoveryState.LIVE) {
            if (liveSnapshotBuffer != null) {
                liveSnapshotBuffer.put(seqNum, msgType, symbolId, sideByte, orderId, priceTicks, qty, exchangeTsNs);
                if (seqNum > highestBufferedSeq) {
                    highestBufferedSeq = seqNum;
                }
            }
            return;
        }

        if (seqNum < expectedSeqNum) {
            return;
        }

        if (seqNum == expectedSeqNum) {
            emitToStreams(msgType, seqNum, exchangeTsNs, orderId, symbolId, priceTicks, qty, sideByte);
            expectedSeqNum++;
            drainReorderBuffer();
            if (reorderBuffer.size() == 0) {
                gapDetectedAtNs = 0L;
                lastNakSentAtNs = 0L;
            }
            return;
        }

        final long gap = seqNum - expectedSeqNum;
        if (gap > LARGE_GAP_THRESHOLD && snapshotAddress != null) {
            startSnapshotRecovery(seqNum, msgType, symbolId, sideByte, orderId, priceTicks, qty, exchangeTsNs);
            return;
        }

        // Small gap (<= 100): hold in primitive ReorderBuffer and trigger NAK after grace window
        reorderBuffer.put(seqNum, msgType, symbolId, sideByte, orderId, priceTicks, qty, exchangeTsNs);
        if (seqNum > highestBufferedSeq) {
            highestBufferedSeq = seqNum;
        }
        if (gapDetectedAtNs == 0L) {
            gapDetectedAtNs = System.nanoTime();
        }
    }

    private void drainReorderBuffer() {
        while (true) {
            final int slot = reorderBuffer.slotOf(expectedSeqNum);
            if (slot < 0) {
                return;
            }
            emitToStreams(
                reorderBuffer.msgType(slot),
                reorderBuffer.seqNum(slot),
                reorderBuffer.exchangeTsNs(slot),
                reorderBuffer.orderId(slot),
                reorderBuffer.symbolId(slot),
                reorderBuffer.priceTicks(slot),
                reorderBuffer.qty(slot),
                reorderBuffer.side(slot));
            reorderBuffer.release(slot);
            expectedSeqNum++;
        }
    }

    private void maybeSendNak() {
        if (nakChannel == null || gapDetectedAtNs == 0L || reorderBuffer.size() == 0) {
            return;
        }
        final long now = System.nanoTime();
        if (now - gapDetectedAtNs < NAK_GRACE_NS) {
            return;
        }
        if (lastNakSentAtNs != 0L && (now - lastNakSentAtNs) < NAK_RETRY_NS) {
            return;
        }

        int missingCount = 0;
        final long limit = Math.min(highestBufferedSeq, expectedSeqNum + LARGE_GAP_THRESHOLD);
        for (long s = expectedSeqNum; s < limit; s++) {
            if (!reorderBuffer.contains(s)) {
                missingCount++;
            } else if (missingCount > 0) {
                break;
            }
        }
        if (missingCount <= 0) {
            return;
        }

        SnapshotProtocol.writeNakRequest(nakSendView, 0, expectedSeqNum, missingCount);
        nakSendBuffer.position(0);
        nakSendBuffer.limit(SnapshotProtocol.NAK_PACKET_LENGTH);
        try {
            nakChannel.write(nakSendBuffer);
            nakSentCount++;
            lastNakSentAtNs = now;
        } catch (final IOException ex) {
            throw new UncheckedIOException("Failed to send unicast NAK request", ex);
        }
    }

    private void startSnapshotRecovery(
        final long seqNum,
        final byte msgType,
        final int symbolId,
        final byte sideByte,
        final long orderId,
        final long priceTicks,
        final long qty,
        final long exchangeTsNs) {
        reorderBuffer.clear();
        liveSnapshotBuffer.clear();
        liveSnapshotBuffer.put(seqNum, msgType, symbolId, sideByte, orderId, priceTicks, qty, exchangeTsNs);
        highestBufferedSeq = seqNum;
        gapDetectedAtNs = 0L;
        lastNakSentAtNs = 0L;

        try {
            snapshotChannel = SocketChannel.open();
            snapshotChannel.configureBlocking(false);
            snapshotChannel.setOption(StandardSocketOptions.TCP_NODELAY, true);
            snapshotChannel.connect(snapshotAddress);
            state = RecoveryState.SNAPSHOT_CONNECTING;
        } catch (final IOException ex) {
            closeSnapshotChannel();
            state = RecoveryState.LIVE;
            throw new UncheckedIOException("Failed to connect to snapshot server", ex);
        }
    }

    private int advanceSnapshotRecovery() {
        try {
            if (state == RecoveryState.SNAPSHOT_CONNECTING) {
                if (!snapshotChannel.finishConnect()) {
                    return 0;
                }
                SnapshotProtocol.writeSnapshotRequest(snapReqView, 0);
                snapReqBuffer.position(0);
                snapReqBuffer.limit(SnapshotProtocol.SNAPSHOT_REQ_LENGTH);
                while (snapReqBuffer.hasRemaining()) {
                    if (snapshotChannel.write(snapReqBuffer) == 0) {
                        return 0;
                    }
                }
                snapRespBuffer.position(0);
                snapRespBuffer.limit(SnapshotProtocol.SNAPSHOT_HEADER_LENGTH);
                state = RecoveryState.SNAPSHOT_READING_HEADER;
                return 1;
            }

            if (state == RecoveryState.SNAPSHOT_READING_HEADER) {
                final int n = snapshotChannel.read(snapRespBuffer);
                if (n < 0) {
                    throw new IOException("Snapshot channel closed while reading header");
                }
                if (snapRespBuffer.hasRemaining()) {
                    return n > 0 ? 1 : 0;
                }
                if (!SnapshotProtocol.isValidSnapshotHeader(snapRespView, 0)) {
                    throw new IllegalStateException("Invalid snapshot header magic");
                }
                snapshotAsOfSeq = SnapshotProtocol.readSnapshotAsOfSeq(snapRespView, 0);
                snapshotOrderCount = SnapshotProtocol.readSnapshotOrderCount(snapRespView, 0);
                final int bodyBytes = snapshotOrderCount * SnapshotProtocol.SNAPSHOT_ORDER_LENGTH;
                snapRespBuffer.position(SnapshotProtocol.SNAPSHOT_HEADER_LENGTH);
                snapRespBuffer.limit(SnapshotProtocol.SNAPSHOT_HEADER_LENGTH + bodyBytes);
                state = RecoveryState.SNAPSHOT_READING_BODY;
                if (bodyBytes == 0) {
                    applySnapshotAndDrainLiveBuffer();
                    return 1;
                }
                return 1;
            }

            if (state == RecoveryState.SNAPSHOT_READING_BODY) {
                final int n = snapshotChannel.read(snapRespBuffer);
                if (n < 0) {
                    throw new IOException("Snapshot channel closed while reading body");
                }
                if (snapRespBuffer.hasRemaining()) {
                    return n > 0 ? 1 : 0;
                }
                applySnapshotAndDrainLiveBuffer();
                return 1;
            }
            return 0;
        } catch (final IOException ex) {
            closeSnapshotChannel();
            state = RecoveryState.LIVE;
            throw new UncheckedIOException("Snapshot recovery failed", ex);
        }
    }

    private void applySnapshotAndDrainLiveBuffer() {
        closeSnapshotChannel();
        final long nowNs = System.nanoTime();

        // Book-reset sentinel (CancelOrder with orderId=0, cancelQty=0) instructs BookBuilder to clear stale state
        emitToStreams(MoldUdp64Codec.MSG_CANCEL_ORDER, snapshotAsOfSeq, nowNs, 0L, 0, 0L, 0L, (byte) 0);

        int offset = SnapshotProtocol.SNAPSHOT_HEADER_LENGTH;
        for (int i = 0; i < snapshotOrderCount; i++) {
            emitToStreams(
                MoldUdp64Codec.MSG_ADD_ORDER,
                snapshotAsOfSeq,
                nowNs,
                SnapshotProtocol.readOrderId(snapRespView, offset),
                SnapshotProtocol.readSymbolId(snapRespView, offset),
                SnapshotProtocol.readPriceTicks(snapRespView, offset),
                SnapshotProtocol.readQty(snapRespView, offset),
                SnapshotProtocol.readSide(snapRespView, offset));
            offset += SnapshotProtocol.SNAPSHOT_ORDER_LENGTH;
        }

        // Discard buffered live events <= asOfSeqNum and drain > asOfSeqNum in strict monotonic order
        expectedSeqNum = snapshotAsOfSeq + 1L;
        while (expectedSeqNum <= highestBufferedSeq) {
            final int slot = liveSnapshotBuffer.slotOf(expectedSeqNum);
            if (slot < 0) {
                break;
            }
            emitToStreams(
                liveSnapshotBuffer.msgType(slot),
                liveSnapshotBuffer.seqNum(slot),
                liveSnapshotBuffer.exchangeTsNs(slot),
                liveSnapshotBuffer.orderId(slot),
                liveSnapshotBuffer.symbolId(slot),
                liveSnapshotBuffer.priceTicks(slot),
                liveSnapshotBuffer.qty(slot),
                liveSnapshotBuffer.side(slot));
            liveSnapshotBuffer.release(slot);
            expectedSeqNum++;
        }

        // Any remaining future events above a post-snapshot small gap transfer into ReorderBuffer
        for (long s = expectedSeqNum + 1L; s <= highestBufferedSeq; s++) {
            final int slot = liveSnapshotBuffer.slotOf(s);
            if (slot >= 0) {
                reorderBuffer.put(
                    liveSnapshotBuffer.seqNum(slot),
                    liveSnapshotBuffer.msgType(slot),
                    liveSnapshotBuffer.symbolId(slot),
                    liveSnapshotBuffer.side(slot),
                    liveSnapshotBuffer.orderId(slot),
                    liveSnapshotBuffer.priceTicks(slot),
                    liveSnapshotBuffer.qty(slot),
                    liveSnapshotBuffer.exchangeTsNs(slot));
                liveSnapshotBuffer.release(slot);
            }
        }
        liveSnapshotBuffer.clear();
        snapshotRecoveries++;
        state = RecoveryState.LIVE;
    }

    private void emitToStreams(
        final byte msgType,
        final long seqNum,
        final long exchangeTsNs,
        final long orderId,
        final int symbolId,
        final long priceTicks,
        final long qty,
        final byte sideByte) {
        final long ingestTsNs = System.nanoTime();
        if (ipcPublication != null) {
            publishEvent(
                ipcPublication,
                msgType,
                seqNum,
                ingestTsNs,
                exchangeTsNs,
                orderId,
                symbolId,
                priceTicks,
                qty,
                sideByte);
        }
        if (mdcPublication != null) {
            publishEvent(
                mdcPublication,
                msgType,
                seqNum,
                ingestTsNs,
                exchangeTsNs,
                orderId,
                symbolId,
                priceTicks,
                qty,
                sideByte);
        }
        publishedCount++;
    }

    /**
     * Direct zero-copy SBE publish helper via ExclusivePublication.tryClaim.
     */
    public void publishEvent(
        final ExclusivePublication publication,
        final byte msgType,
        final long seqNum,
        final long ingestTsNs,
        final long exchangeTsNs,
        final long orderId,
        final int symbolId,
        final long priceTicks,
        final long qty,
        final byte sideByte) {
        final int encodedLen = switch (msgType) {
            case MoldUdp64Codec.MSG_ADD_ORDER -> ADD_ORDER_FRAME_LEN;
            case MoldUdp64Codec.MSG_MODIFY_ORDER -> MODIFY_ORDER_FRAME_LEN;
            case MoldUdp64Codec.MSG_CANCEL_ORDER -> CANCEL_ORDER_FRAME_LEN;
            case MoldUdp64Codec.MSG_EXECUTE_ORDER -> EXECUTE_ORDER_FRAME_LEN;
            default -> ADD_ORDER_FRAME_LEN;
        };

        if (encodedLen > publication.maxPayloadLength()) {
            throw new IllegalArgumentException(
                "SBE frame length " + encodedLen + " exceeds publication maxPayloadLength " + publication.maxPayloadLength());
        }

        long result;
        while ((result = publication.tryClaim(encodedLen, bufferClaim)) <= 0L) {
            if (result == ExclusivePublication.ADMIN_ACTION) {
                adminActionCount++;
            } else if (result == ExclusivePublication.BACK_PRESSURED) {
                backpressureCount++;
            } else if (result == ExclusivePublication.CLOSED || result == ExclusivePublication.MAX_POSITION_EXCEEDED) {
                throw new IllegalStateException("Publication unavailable: " + result);
            }
            if (Thread.currentThread().isInterrupted()) {
                return;
            }
            Thread.onSpinWait();
        }

        try {
            final int claimOffset = bufferClaim.offset();
            switch (msgType) {
                case MoldUdp64Codec.MSG_MODIFY_ORDER -> modifyOrderEncoder
                    .wrapAndApplyHeader(bufferClaim.buffer(), claimOffset, headerEncoder)
                    .seqNum(seqNum)
                    .ingestTsNs(ingestTsNs)
                    .exchangeTsNs(exchangeTsNs)
                    .orderId(orderId)
                    .newPriceTicks(priceTicks)
                    .newQty(qty)
                    .symbolId(symbolId);
                case MoldUdp64Codec.MSG_CANCEL_ORDER -> cancelOrderEncoder
                    .wrapAndApplyHeader(bufferClaim.buffer(), claimOffset, headerEncoder)
                    .seqNum(seqNum)
                    .ingestTsNs(ingestTsNs)
                    .exchangeTsNs(exchangeTsNs)
                    .orderId(orderId)
                    .cancelQty(qty)
                    .symbolId(symbolId);
                case MoldUdp64Codec.MSG_EXECUTE_ORDER -> executeOrderEncoder
                    .wrapAndApplyHeader(bufferClaim.buffer(), claimOffset, headerEncoder)
                    .seqNum(seqNum)
                    .ingestTsNs(ingestTsNs)
                    .exchangeTsNs(exchangeTsNs)
                    .orderId(orderId)
                    .execPriceTicks(priceTicks)
                    .execQty(qty)
                    .matchId(seqNum)
                    .symbolId(symbolId);
                default -> addOrderEncoder
                    .wrapAndApplyHeader(bufferClaim.buffer(), claimOffset, headerEncoder)
                    .seqNum(seqNum)
                    .ingestTsNs(ingestTsNs)
                    .exchangeTsNs(exchangeTsNs)
                    .orderId(orderId)
                    .priceTicks(priceTicks)
                    .qty(qty)
                    .symbolId(symbolId)
                    .side(sideByte == 0 ? Side.BID : Side.ASK);
            }
            bufferClaim.commit();
        } catch (final RuntimeException ex) {
            bufferClaim.abort();
            throw ex;
        }
    }

    private void closeSnapshotChannel() {
        if (snapshotChannel != null) {
            try {
                snapshotChannel.close();
            } catch (final IOException ignored) {
            }
            snapshotChannel = null;
        }
    }

    @Override
    public void onClose() {
        closeSnapshotChannel();
        try {
            recvChannel.close();
        } catch (final IOException ignored) {
        }
        if (nakChannel != null) {
            try {
                nakChannel.close();
            } catch (final IOException ignored) {
            }
        }
    }

    @Override
    public String roleName() {
        return "feed-handler";
    }
}
