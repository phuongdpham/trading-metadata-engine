package com.tme.book;

import java.io.BufferedInputStream;
import java.io.BufferedOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;

/**
 * Atomic binary checkpoint persisting Archive stream position, bookSeqNum, and resting L3 orders
 * so BookBuilderAgent can resume ReplayMerge from archivePosition instead of byte 0.
 */
public final class BookCheckpoint {
    private static final int MAGIC = 0x544D4543; // "TMEC"
    private static final int VERSION = 1;

    public record LoadedMetadata(long archivePosition, long bookSeqNum, long lastSeqNum, int restoredOrders) {
    }

    private final Path path;

    public BookCheckpoint(final Path path) {
        this.path = path;
    }

    public Path path() {
        return path;
    }

    public boolean exists() {
        return Files.isRegularFile(path);
    }

    public void save(
        final long archivePosition,
        final long bookSeqNum,
        final long lastSeqNum,
        final OrderSlab slab,
        final SymbolBook[] books) {
        final Path tmp = path.resolveSibling(path.getFileName().toString() + ".tmp");
        try {
            if (path.getParent() != null) {
                Files.createDirectories(path.getParent());
            }
            try (DataOutputStream out = new DataOutputStream(new BufferedOutputStream(Files.newOutputStream(tmp)))) {
                out.writeInt(MAGIC);
                out.writeInt(VERSION);
                out.writeLong(archivePosition);
                out.writeLong(bookSeqNum);
                out.writeLong(lastSeqNum);

                out.writeInt(books.length);
                for (int i = 0; i < books.length; i++) {
                    out.writeLong(books[i].lastTradeTicks());
                    out.writeLong(books[i].lastTradeQty());
                    out.writeLong(books[i].lastVolBucketSec());
                    out.writeLong(books[i].rollingVol5m());
                }

                out.writeInt(slab.activeCount());
                final int cap = slab.capacity();
                for (int slot = 0; slot < cap; slot++) {
                    if (slab.isActive(slot)) {
                        out.writeLong(slab.orderId(slot));
                        out.writeInt(slab.symbolId(slot));
                        out.writeByte(slab.side(slot));
                        out.writeLong(slab.priceTicks(slot));
                        out.writeLong(slab.qty(slot));
                    }
                }
            }
            Files.move(tmp, path, StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE);
        } catch (final IOException ex) {
            throw new UncheckedIOException("Failed to write BookCheckpoint: " + path, ex);
        }
    }

    public LoadedMetadata loadInto(final OrderSlab slab, final SymbolBook[] books) {
        slab.clear();
        for (int i = 0; i < books.length; i++) {
            books[i].clear();
        }
        try (DataInputStream in = new DataInputStream(new BufferedInputStream(Files.newInputStream(path)))) {
            final int magic = in.readInt();
            final int version = in.readInt();
            if (magic != MAGIC || version != VERSION) {
                throw new IllegalStateException("Invalid BookCheckpoint header: magic=" + magic + " ver=" + version);
            }
            final long archivePosition = in.readLong();
            final long bookSeqNum = in.readLong();
            final long lastSeqNum = in.readLong();

            final int savedSymbols = in.readInt();
            for (int i = 0; i < savedSymbols; i++) {
                final long lastTradePx = in.readLong();
                final long lastTradeQty = in.readLong();
                final long lastVolSec = in.readLong();
                final long rollingVol5m = in.readLong();
                if (i < books.length) {
                    books[i].restoreTradeState(lastTradePx, lastTradeQty, lastVolSec, rollingVol5m);
                }
            }

            final int orderCount = in.readInt();
            for (int i = 0; i < orderCount; i++) {
                final long orderId = in.readLong();
                final int symbolId = in.readInt();
                final byte side = in.readByte();
                final long priceTicks = in.readLong();
                final long qty = in.readLong();
                slab.add(orderId, symbolId, side, priceTicks, qty);
                if (symbolId >= 0 && symbolId < books.length) {
                    books[symbolId].addOrder(side, priceTicks, qty);
                }
            }
            return new LoadedMetadata(archivePosition, bookSeqNum, lastSeqNum, orderCount);
        } catch (final IOException ex) {
            throw new UncheckedIOException("Failed to read BookCheckpoint: " + path, ex);
        }
    }
}
