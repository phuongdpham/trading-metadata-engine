package com.tme.book;

import org.agrona.collections.Long2LongHashMap;

/**
 * Zero-allocation pre-allocated L3 order slab with intrusive free list and primitive orderId index.
 */
public final class OrderSlab {
    public static final int NULL_SLOT = -1;

    private final int capacity;
    private final long[] orderIds;
    private final int[] symbolIds;
    private final byte[] sides;
    private final long[] priceTicks;
    private final long[] qtys;
    private final boolean[] active;
    private final int[] nextFree;
    private final Long2LongHashMap orderIdToSlot;

    private int freeHead;
    private int activeCount;

    public OrderSlab(final int capacity) {
        this.capacity = capacity;
        this.orderIds = new long[capacity];
        this.symbolIds = new int[capacity];
        this.sides = new byte[capacity];
        this.priceTicks = new long[capacity];
        this.qtys = new long[capacity];
        this.active = new boolean[capacity];
        this.nextFree = new int[capacity];
        this.orderIdToSlot = new Long2LongHashMap(capacity, 0.65f, NULL_SLOT);
        resetFreeList();
    }

    private void resetFreeList() {
        for (int i = 0; i < capacity - 1; i++) {
            nextFree[i] = i + 1;
            active[i] = false;
        }
        nextFree[capacity - 1] = NULL_SLOT;
        active[capacity - 1] = false;
        freeHead = 0;
        activeCount = 0;
    }

    public void clear() {
        orderIdToSlot.clear();
        resetFreeList();
    }

    public int add(
        final long orderId,
        final int symbolId,
        final byte side,
        final long price,
        final long qty) {
        final int existing = (int) orderIdToSlot.get(orderId);
        if (existing != NULL_SLOT) {
            symbolIds[existing] = symbolId;
            sides[existing] = side;
            priceTicks[existing] = price;
            qtys[existing] = qty;
            return existing;
        }
        if (freeHead == NULL_SLOT) {
            throw new IllegalStateException("OrderSlab exhausted (capacity=" + capacity + ")");
        }
        final int slot = freeHead;
        freeHead = nextFree[slot];
        nextFree[slot] = NULL_SLOT;

        orderIds[slot] = orderId;
        symbolIds[slot] = symbolId;
        sides[slot] = side;
        priceTicks[slot] = price;
        qtys[slot] = qty;
        active[slot] = true;
        orderIdToSlot.put(orderId, slot);
        activeCount++;
        return slot;
    }

    public int findSlot(final long orderId) {
        return (int) orderIdToSlot.get(orderId);
    }

    public void update(final int slot, final long newPrice, final long newQty) {
        priceTicks[slot] = newPrice;
        qtys[slot] = newQty;
    }

    public long reduceQty(final int slot, final long deltaQty) {
        final long remaining = qtys[slot] - deltaQty;
        if (remaining <= 0L) {
            removeSlot(slot);
            return 0L;
        }
        qtys[slot] = remaining;
        return remaining;
    }

    public void removeSlot(final int slot) {
        if (!active[slot]) {
            return;
        }
        orderIdToSlot.remove(orderIds[slot]);
        active[slot] = false;
        qtys[slot] = 0L;
        nextFree[slot] = freeHead;
        freeHead = slot;
        activeCount--;
    }

    public int capacity() {
        return capacity;
    }

    public int activeCount() {
        return activeCount;
    }

    public boolean isActive(final int slot) {
        return active[slot];
    }

    public long orderId(final int slot) {
        return orderIds[slot];
    }

    public int symbolId(final int slot) {
        return symbolIds[slot];
    }

    public byte side(final int slot) {
        return sides[slot];
    }

    public long priceTicks(final int slot) {
        return priceTicks[slot];
    }

    public long qty(final int slot) {
        return qtys[slot];
    }
}
