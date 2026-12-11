package com.tme.feed;

/**
 * Zero-allocation bounded primitive ring buffer for out-of-order MoldUDP64 events.
 */
public final class ReorderBuffer {
    private final int mask;
    private final long[] seqNums;
    private final byte[] msgTypes;
    private final int[] symbolIds;
    private final byte[] sides;
    private final long[] orderIds;
    private final long[] priceTicks;
    private final long[] qtys;
    private final long[] exchangeTsNs;
    private final boolean[] occupied;

    private int size = 0;

    public ReorderBuffer(final int powerOfTwoCapacity) {
        if (Integer.bitCount(powerOfTwoCapacity) != 1) {
            throw new IllegalArgumentException("Capacity must be a power of 2: " + powerOfTwoCapacity);
        }
        this.mask = powerOfTwoCapacity - 1;
        this.seqNums = new long[powerOfTwoCapacity];
        this.msgTypes = new byte[powerOfTwoCapacity];
        this.symbolIds = new int[powerOfTwoCapacity];
        this.sides = new byte[powerOfTwoCapacity];
        this.orderIds = new long[powerOfTwoCapacity];
        this.priceTicks = new long[powerOfTwoCapacity];
        this.qtys = new long[powerOfTwoCapacity];
        this.exchangeTsNs = new long[powerOfTwoCapacity];
        this.occupied = new boolean[powerOfTwoCapacity];
    }

    public boolean put(
        final long seqNum,
        final byte msgType,
        final int symbolId,
        final byte side,
        final long orderId,
        final long price,
        final long qty,
        final long exchTs) {
        final int idx = (int) (seqNum & mask);
        if (occupied[idx]) {
            return seqNums[idx] == seqNum;
        }
        seqNums[idx] = seqNum;
        msgTypes[idx] = msgType;
        symbolIds[idx] = symbolId;
        sides[idx] = side;
        orderIds[idx] = orderId;
        priceTicks[idx] = price;
        qtys[idx] = qty;
        exchangeTsNs[idx] = exchTs;
        occupied[idx] = true;
        size++;
        return true;
    }

    public boolean contains(final long seqNum) {
        final int idx = (int) (seqNum & mask);
        return occupied[idx] && seqNums[idx] == seqNum;
    }

    public int slotOf(final long seqNum) {
        final int idx = (int) (seqNum & mask);
        return (occupied[idx] && seqNums[idx] == seqNum) ? idx : -1;
    }

    public void release(final int slot) {
        if (occupied[slot]) {
            occupied[slot] = false;
            size--;
        }
    }

    public void clear() {
        for (int i = 0; i < occupied.length; i++) {
            occupied[i] = false;
        }
        size = 0;
    }

    public int size() {
        return size;
    }

    public int capacity() {
        return occupied.length;
    }

    public long seqNum(final int slot) {
        return seqNums[slot];
    }

    public byte msgType(final int slot) {
        return msgTypes[slot];
    }

    public int symbolId(final int slot) {
        return symbolIds[slot];
    }

    public byte side(final int slot) {
        return sides[slot];
    }

    public long orderId(final int slot) {
        return orderIds[slot];
    }

    public long priceTicks(final int slot) {
        return priceTicks[slot];
    }

    public long qty(final int slot) {
        return qtys[slot];
    }

    public long exchangeTsNs(final int slot) {
        return exchangeTsNs[slot];
    }
}
