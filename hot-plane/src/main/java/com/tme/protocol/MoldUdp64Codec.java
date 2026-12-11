package com.tme.protocol;

import org.agrona.DirectBuffer;
import org.agrona.MutableDirectBuffer;

import java.nio.ByteOrder;

/**
 * Zero-allocation MoldUDP64 packet framing (20-byte header + length-prefixed ITCH frames).
 */
public final class MoldUdp64Codec {
    public static final int HEADER_LENGTH = 20;
    public static final int SESSION_OFFSET = 0;
    public static final int SESSION_LENGTH = 10;
    public static final int SEQ_NUM_OFFSET = 10;
    public static final int MSG_COUNT_OFFSET = 18;

    public static final byte MSG_ADD_ORDER = 'A';
    public static final byte MSG_MODIFY_ORDER = 'M';
    public static final byte MSG_CANCEL_ORDER = 'X';
    public static final byte MSG_EXECUTE_ORDER = 'E';

    // Fixed binary ITCH body: type(1) + symbolId(4) + side(1) + orderId(8) + price(8) + qty(8) + exchTs(8) = 38 bytes
    public static final int ITCH_BODY_LENGTH = 38;
    public static final int ITCH_FRAME_LENGTH = 2 + ITCH_BODY_LENGTH;

    private static final byte[] DEFAULT_SESSION = {'T', 'M', 'E', 'S', 'E', 'S', 'S', '0', '0', '1'};

    private MoldUdp64Codec() {
    }

    public static void writeHeader(
        final MutableDirectBuffer buf,
        final int offset,
        final long firstSeqNum,
        final int messageCount) {
        buf.putBytes(offset + SESSION_OFFSET, DEFAULT_SESSION, 0, SESSION_LENGTH);
        buf.putLong(offset + SEQ_NUM_OFFSET, firstSeqNum, ByteOrder.BIG_ENDIAN);
        buf.putShort(offset + MSG_COUNT_OFFSET, (short) messageCount, ByteOrder.BIG_ENDIAN);
    }

    public static long readFirstSeqNum(final DirectBuffer buf, final int offset) {
        return buf.getLong(offset + SEQ_NUM_OFFSET, ByteOrder.BIG_ENDIAN);
    }

    public static int readMessageCount(final DirectBuffer buf, final int offset) {
        return buf.getShort(offset + MSG_COUNT_OFFSET, ByteOrder.BIG_ENDIAN) & 0xFFFF;
    }

    public static int writeItchMessage(
        final MutableDirectBuffer buf,
        final int offset,
        final byte msgType,
        final int symbolId,
        final byte side,
        final long orderId,
        final long priceTicks,
        final long qty,
        final long exchangeTsNs) {
        buf.putShort(offset, (short) ITCH_BODY_LENGTH, ByteOrder.BIG_ENDIAN);
        final int body = offset + 2;
        buf.putByte(body, msgType);
        buf.putInt(body + 1, symbolId, ByteOrder.LITTLE_ENDIAN);
        buf.putByte(body + 5, side);
        buf.putLong(body + 6, orderId, ByteOrder.LITTLE_ENDIAN);
        buf.putLong(body + 14, priceTicks, ByteOrder.LITTLE_ENDIAN);
        buf.putLong(body + 22, qty, ByteOrder.LITTLE_ENDIAN);
        buf.putLong(body + 30, exchangeTsNs, ByteOrder.LITTLE_ENDIAN);
        return offset + ITCH_FRAME_LENGTH;
    }

    public static int readFrameLength(final DirectBuffer buf, final int offset) {
        return buf.getShort(offset, ByteOrder.BIG_ENDIAN) & 0xFFFF;
    }

    public static byte readMsgType(final DirectBuffer buf, final int bodyOffset) {
        return buf.getByte(bodyOffset);
    }

    public static int readSymbolId(final DirectBuffer buf, final int bodyOffset) {
        return buf.getInt(bodyOffset + 1, ByteOrder.LITTLE_ENDIAN);
    }

    public static byte readSide(final DirectBuffer buf, final int bodyOffset) {
        return buf.getByte(bodyOffset + 5);
    }

    public static long readOrderId(final DirectBuffer buf, final int bodyOffset) {
        return buf.getLong(bodyOffset + 6, ByteOrder.LITTLE_ENDIAN);
    }

    public static long readPriceTicks(final DirectBuffer buf, final int bodyOffset) {
        return buf.getLong(bodyOffset + 14, ByteOrder.LITTLE_ENDIAN);
    }

    public static long readQty(final DirectBuffer buf, final int bodyOffset) {
        return buf.getLong(bodyOffset + 22, ByteOrder.LITTLE_ENDIAN);
    }

    public static long readExchangeTsNs(final DirectBuffer buf, final int bodyOffset) {
        return buf.getLong(bodyOffset + 30, ByteOrder.LITTLE_ENDIAN);
    }
}
