package com.tme.protocol;

import org.agrona.DirectBuffer;
import org.agrona.MutableDirectBuffer;

import java.nio.ByteOrder;

/**
 * Binary wire framing for MoldUDP64 unicast NAK requests and TCP L3 book snapshots.
 */
public final class SnapshotProtocol {
    // Unicast NAK request: magic(4) + fromSeq(8) + count(4) = 16 bytes
    public static final int NAK_MAGIC = 0x4E414B31; // "NAK1"
    public static final int NAK_PACKET_LENGTH = 16;

    // TCP Snapshot request: magic(4) + version(4) = 8 bytes
    public static final int SNAPSHOT_REQ_MAGIC = 0x534E4150; // "SNAP"
    public static final int SNAPSHOT_REQ_LENGTH = 8;

    // TCP Snapshot response header: magic(4) + asOfSeqNum(8) + orderCount(4) = 16 bytes
    public static final int SNAPSHOT_RESP_MAGIC = 0x534E5231; // "SNR1"
    public static final int SNAPSHOT_HEADER_LENGTH = 16;

    // Per-order record: orderId(8) + symbolId(4) + side(1) + pad(3) + priceTicks(8) + qty(8) = 32 bytes
    public static final int SNAPSHOT_ORDER_LENGTH = 32;

    private SnapshotProtocol() {
    }

    public static void writeNakRequest(
        final MutableDirectBuffer buf,
        final int offset,
        final long fromSeq,
        final int count) {
        buf.putInt(offset, NAK_MAGIC, ByteOrder.BIG_ENDIAN);
        buf.putLong(offset + 4, fromSeq, ByteOrder.BIG_ENDIAN);
        buf.putInt(offset + 12, count, ByteOrder.BIG_ENDIAN);
    }

    public static boolean isValidNakRequest(final DirectBuffer buf, final int offset, final int length) {
        return length >= NAK_PACKET_LENGTH && buf.getInt(offset, ByteOrder.BIG_ENDIAN) == NAK_MAGIC;
    }

    public static long readNakFromSeq(final DirectBuffer buf, final int offset) {
        return buf.getLong(offset + 4, ByteOrder.BIG_ENDIAN);
    }

    public static int readNakCount(final DirectBuffer buf, final int offset) {
        return buf.getInt(offset + 12, ByteOrder.BIG_ENDIAN);
    }

    public static void writeSnapshotRequest(final MutableDirectBuffer buf, final int offset) {
        buf.putInt(offset, SNAPSHOT_REQ_MAGIC, ByteOrder.BIG_ENDIAN);
        buf.putInt(offset + 4, 1, ByteOrder.BIG_ENDIAN);
    }

    public static boolean isValidSnapshotRequest(final DirectBuffer buf, final int offset) {
        return buf.getInt(offset, ByteOrder.BIG_ENDIAN) == SNAPSHOT_REQ_MAGIC;
    }

    public static void writeSnapshotHeader(
        final MutableDirectBuffer buf,
        final int offset,
        final long asOfSeqNum,
        final int orderCount) {
        buf.putInt(offset, SNAPSHOT_RESP_MAGIC, ByteOrder.BIG_ENDIAN);
        buf.putLong(offset + 4, asOfSeqNum, ByteOrder.BIG_ENDIAN);
        buf.putInt(offset + 12, orderCount, ByteOrder.BIG_ENDIAN);
    }

    public static boolean isValidSnapshotHeader(final DirectBuffer buf, final int offset) {
        return buf.getInt(offset, ByteOrder.BIG_ENDIAN) == SNAPSHOT_RESP_MAGIC;
    }

    public static long readSnapshotAsOfSeq(final DirectBuffer buf, final int offset) {
        return buf.getLong(offset + 4, ByteOrder.BIG_ENDIAN);
    }

    public static int readSnapshotOrderCount(final DirectBuffer buf, final int offset) {
        return buf.getInt(offset + 12, ByteOrder.BIG_ENDIAN);
    }

    public static void writeSnapshotOrder(
        final MutableDirectBuffer buf,
        final int offset,
        final long orderId,
        final int symbolId,
        final byte side,
        final long priceTicks,
        final long qty) {
        buf.putLong(offset, orderId, ByteOrder.LITTLE_ENDIAN);
        buf.putInt(offset + 8, symbolId, ByteOrder.LITTLE_ENDIAN);
        buf.putByte(offset + 12, side);
        buf.putByte(offset + 13, (byte) 0);
        buf.putShort(offset + 14, (short) 0);
        buf.putLong(offset + 16, priceTicks, ByteOrder.LITTLE_ENDIAN);
        buf.putLong(offset + 24, qty, ByteOrder.LITTLE_ENDIAN);
    }

    public static long readOrderId(final DirectBuffer buf, final int offset) {
        return buf.getLong(offset, ByteOrder.LITTLE_ENDIAN);
    }

    public static int readSymbolId(final DirectBuffer buf, final int offset) {
        return buf.getInt(offset + 8, ByteOrder.LITTLE_ENDIAN);
    }

    public static byte readSide(final DirectBuffer buf, final int offset) {
        return buf.getByte(offset + 12);
    }

    public static long readPriceTicks(final DirectBuffer buf, final int offset) {
        return buf.getLong(offset + 16, ByteOrder.LITTLE_ENDIAN);
    }

    public static long readQty(final DirectBuffer buf, final int offset) {
        return buf.getLong(offset + 24, ByteOrder.LITTLE_ENDIAN);
    }
}
