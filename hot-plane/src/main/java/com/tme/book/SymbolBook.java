package com.tme.book;

import com.tme.sbe.BookUpdateL2Encoder;
import com.tme.sbe.TopOfBookL1Encoder;

/**
 * Zero-allocation per-symbol L3->L2/L1 book aggregator using contiguous primitive arrays.
 */
public final class SymbolBook {
    public static final int MAX_L2_LEVELS = 10;
    private static final int DEFAULT_MAX_PRICE_LEVELS = 4096;
    private static final int ROLLING_WINDOW_SECONDS = 300;
    private static final long NANOS_PER_SECOND = 1_000_000_000L;

    private final int symbolId;
    private final PriceSide bids;
    private final PriceSide asks;

    private long lastTradeTicks = 0L;
    private long lastTradeQty = 0L;

    // 300 x 1-second circular volume buckets for O(1) rolling 5-minute volume
    private final long[] volBuckets = new long[ROLLING_WINDOW_SECONDS];
    private long lastVolBucketSec = Long.MIN_VALUE;
    private long rollingVol5m = 0L;

    public SymbolBook(final int symbolId) {
        this(symbolId, DEFAULT_MAX_PRICE_LEVELS);
    }

    public SymbolBook(final int symbolId, final int maxPriceLevels) {
        this.symbolId = symbolId;
        this.bids = new PriceSide(maxPriceLevels, true);
        this.asks = new PriceSide(maxPriceLevels, false);
    }

    public void clear() {
        bids.clear();
        asks.clear();
        lastTradeTicks = 0L;
        lastTradeQty = 0L;
        for (int i = 0; i < ROLLING_WINDOW_SECONDS; i++) {
            volBuckets[i] = 0L;
        }
        lastVolBucketSec = Long.MIN_VALUE;
        rollingVol5m = 0L;
    }

    public void addOrder(final byte side, final long priceTicks, final long qty) {
        if (qty <= 0L) {
            return;
        }
        sideOf(side).addOrder(priceTicks, qty);
    }

    public void modifyOrder(
        final byte side,
        final long oldPriceTicks,
        final long oldQty,
        final long newPriceTicks,
        final long newQty) {
        final PriceSide bookSide = sideOf(side);
        if (oldPriceTicks == newPriceTicks) {
            bookSide.adjustQty(oldPriceTicks, newQty - oldQty, newQty <= 0L ? -1 : 0);
        } else {
            bookSide.removeOrder(oldPriceTicks, oldQty);
            if (newQty > 0L) {
                bookSide.addOrder(newPriceTicks, newQty);
            }
        }
    }

    public void reduceOrder(final byte side, final long priceTicks, final long deltaQty, final boolean fullyRemoved) {
        if (deltaQty <= 0L) {
            return;
        }
        sideOf(side).adjustQty(priceTicks, -deltaQty, fullyRemoved ? -1 : 0);
    }

    public void recordTrade(final long execPriceTicks, final long execQty, final long timestampNs) {
        if (execQty <= 0L) {
            return;
        }
        lastTradeTicks = execPriceTicks;
        lastTradeQty = execQty;
        addRollingVolume(execQty, timestampNs);
    }

    private void addRollingVolume(final long qty, final long timestampNs) {
        final long sec = timestampNs / NANOS_PER_SECOND;
        if (lastVolBucketSec == Long.MIN_VALUE) {
            lastVolBucketSec = sec;
        } else if (sec > lastVolBucketSec) {
            final long delta = sec - lastVolBucketSec;
            if (delta >= ROLLING_WINDOW_SECONDS) {
                for (int i = 0; i < ROLLING_WINDOW_SECONDS; i++) {
                    volBuckets[i] = 0L;
                }
                rollingVol5m = 0L;
            } else {
                for (long s = lastVolBucketSec + 1L; s <= sec; s++) {
                    final int idx = (int) Math.floorMod(s, ROLLING_WINDOW_SECONDS);
                    rollingVol5m -= volBuckets[idx];
                    volBuckets[idx] = 0L;
                }
            }
            lastVolBucketSec = sec;
        } else if (sec <= lastVolBucketSec - ROLLING_WINDOW_SECONDS) {
            return;
        }

        final int idx = (int) Math.floorMod(sec, ROLLING_WINDOW_SECONDS);
        volBuckets[idx] += qty;
        rollingVol5m += qty;
    }

    public int symbolId() {
        return symbolId;
    }

    public int bidLevelCount() {
        return bids.count;
    }

    public int askLevelCount() {
        return asks.count;
    }

    public long bestBidTicks() {
        return bids.count > 0 ? bids.prices[0] : 0L;
    }

    public long bestBidQty() {
        return bids.count > 0 ? bids.qtys[0] : 0L;
    }

    public long bestAskTicks() {
        return asks.count > 0 ? asks.prices[0] : 0L;
    }

    public long bestAskQty() {
        return asks.count > 0 ? asks.qtys[0] : 0L;
    }

    public long lastTradeTicks() {
        return lastTradeTicks;
    }

    public long lastTradeQty() {
        return lastTradeQty;
    }

    public long rollingVol5m() {
        return rollingVol5m;
    }

    public long lastVolBucketSec() {
        return lastVolBucketSec;
    }

    public void restoreTradeState(
        final long tradeTicks,
        final long tradeQty,
        final long volBucketSec,
        final long vol5m) {
        this.lastTradeTicks = tradeTicks;
        this.lastTradeQty = tradeQty;
        this.lastVolBucketSec = volBucketSec;
        this.rollingVol5m = vol5m;
        for (int i = 0; i < ROLLING_WINDOW_SECONDS; i++) {
            volBuckets[i] = 0L;
        }
        if (volBucketSec != Long.MIN_VALUE && vol5m > 0L) {
            volBuckets[(int) Math.floorMod(volBucketSec, ROLLING_WINDOW_SECONDS)] = vol5m;
        }
    }

    public int encodedL2PayloadLength() {
        final int bidLevels = Math.min(MAX_L2_LEVELS, bids.count);
        final int askLevels = Math.min(MAX_L2_LEVELS, asks.count);
        return BookUpdateL2Encoder.BLOCK_LENGTH
            + BookUpdateL2Encoder.BidsEncoder.HEADER_SIZE
            + (bidLevels * BookUpdateL2Encoder.BidsEncoder.sbeBlockLength())
            + BookUpdateL2Encoder.AsksEncoder.HEADER_SIZE
            + (askLevels * BookUpdateL2Encoder.AsksEncoder.sbeBlockLength());
    }

    public void encodeTopOfBook(
        final TopOfBookL1Encoder encoder,
        final long bookSeqNum,
        final long aeronPosition,
        final long ingestTsNs,
        final long publishTsNs) {
        encoder
            .bookSeqNum(bookSeqNum)
            .aeronPosition(aeronPosition)
            .ingestTsNs(ingestTsNs)
            .publishTsNs(publishTsNs)
            .bestBidTicks(bestBidTicks())
            .bestBidQty(bestBidQty())
            .bestAskTicks(bestAskTicks())
            .bestAskQty(bestAskQty())
            .lastTradeTicks(lastTradeTicks)
            .lastTradeQty(lastTradeQty)
            .rollingVol5m(rollingVol5m)
            .symbolId(symbolId);
    }

    public void encodeBookUpdateL2(
        final BookUpdateL2Encoder encoder,
        final long bookSeqNum,
        final long aeronPosition,
        final long ingestTsNs,
        final long publishTsNs,
        final short flags) {
        encoder
            .bookSeqNum(bookSeqNum)
            .aeronPosition(aeronPosition)
            .ingestTsNs(ingestTsNs)
            .publishTsNs(publishTsNs)
            .lastTradeTicks(lastTradeTicks)
            .rollingVol5m(rollingVol5m)
            .symbolId(symbolId)
            .flags(flags);

        final int bidLevels = Math.min(MAX_L2_LEVELS, bids.count);
        final BookUpdateL2Encoder.BidsEncoder bidsEnc = encoder.bidsCount(bidLevels);
        for (int i = 0; i < bidLevels; i++) {
            bidsEnc.next()
                .priceTicks(bids.prices[i])
                .qty(bids.qtys[i])
                .orderCount(bids.orderCounts[i]);
        }

        final int askLevels = Math.min(MAX_L2_LEVELS, asks.count);
        final BookUpdateL2Encoder.AsksEncoder asksEnc = encoder.asksCount(askLevels);
        for (int i = 0; i < askLevels; i++) {
            asksEnc.next()
                .priceTicks(asks.prices[i])
                .qty(asks.qtys[i])
                .orderCount(asks.orderCounts[i]);
        }
    }

    public long computeDepthHash() {
        long h = 0xcbf29ce484222325L;
        h = fnvMix(h, symbolId);
        h = fnvMix(h, bids.count);
        for (int i = 0; i < bids.count; i++) {
            h = fnvMix(h, bids.prices[i]);
            h = fnvMix(h, bids.qtys[i]);
            h = fnvMix(h, bids.orderCounts[i]);
        }
        h = fnvMix(h, asks.count);
        for (int i = 0; i < asks.count; i++) {
            h = fnvMix(h, asks.prices[i]);
            h = fnvMix(h, asks.qtys[i]);
            h = fnvMix(h, asks.orderCounts[i]);
        }
        return h;
    }

    public long computeFullHash() {
        long h = computeDepthHash();
        h = fnvMix(h, lastTradeTicks);
        h = fnvMix(h, lastTradeQty);
        h = fnvMix(h, rollingVol5m);
        return h;
    }

    private PriceSide sideOf(final byte side) {
        return side == 0 ? bids : asks;
    }

    private static long fnvMix(long hash, final long value) {
        hash ^= value;
        hash *= 0x100000001b3L;
        return hash;
    }

    private static final class PriceSide {
        private final boolean descending;
        private final long[] prices;
        private final long[] qtys;
        private final int[] orderCounts;
        private int count = 0;

        private PriceSide(final int maxLevels, final boolean descending) {
            this.descending = descending;
            this.prices = new long[maxLevels];
            this.qtys = new long[maxLevels];
            this.orderCounts = new int[maxLevels];
        }

        private void clear() {
            count = 0;
        }

        private void addOrder(final long price, final long qty) {
            final int pos = findIndex(price);
            if (pos >= 0) {
                qtys[pos] += qty;
                orderCounts[pos]++;
                return;
            }
            final int insertAt = -(pos + 1);
            if (count >= prices.length) {
                throw new IllegalStateException("PriceSide capacity exceeded: " + prices.length);
            }
            if (insertAt < count) {
                System.arraycopy(prices, insertAt, prices, insertAt + 1, count - insertAt);
                System.arraycopy(qtys, insertAt, qtys, insertAt + 1, count - insertAt);
                System.arraycopy(orderCounts, insertAt, orderCounts, insertAt + 1, count - insertAt);
            }
            prices[insertAt] = price;
            qtys[insertAt] = qty;
            orderCounts[insertAt] = 1;
            count++;
        }

        private void removeOrder(final long price, final long qty) {
            adjustQty(price, -qty, -1);
        }

        private void adjustQty(final long price, final long qtyDelta, final int orderCountDelta) {
            final int pos = findIndex(price);
            if (pos < 0) {
                return;
            }
            final long newQty = qtys[pos] + qtyDelta;
            final int newOrders = orderCounts[pos] + orderCountDelta;
            if (newQty <= 0L || newOrders <= 0) {
                final int tail = count - pos - 1;
                if (tail > 0) {
                    System.arraycopy(prices, pos + 1, prices, pos, tail);
                    System.arraycopy(qtys, pos + 1, qtys, pos, tail);
                    System.arraycopy(orderCounts, pos + 1, orderCounts, pos, tail);
                }
                count--;
            } else {
                qtys[pos] = newQty;
                orderCounts[pos] = newOrders;
            }
        }

        private int findIndex(final long price) {
            int low = 0;
            int high = count - 1;
            while (low <= high) {
                final int mid = (low + high) >>> 1;
                final long midPrice = prices[mid];
                if (midPrice == price) {
                    return mid;
                }
                final boolean goRight = descending ? (midPrice > price) : (midPrice < price);
                if (goRight) {
                    low = mid + 1;
                } else {
                    high = mid - 1;
                }
            }
            return -(low + 1);
        }
    }
}
