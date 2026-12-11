package conflation

import (
	"fmt"
	"runtime"
	"sync"
	"testing"
	"time"
)

func TestConflationPublishZeroAllocs(t *testing.T) {
	plant := NewConflatedTickerPlant(16)
	client := plant.RegisterClient("alloc-check")
	q := Quote{
		SymbolID:       3,
		BookSeqNum:     1,
		BestBidTicks:   999_900,
		BestBidQty:     500,
		BestAskTicks:   1_000_100,
		BestAskQty:     400,
		LastTradeTicks: 1_000_000,
	}

	allocs := testing.AllocsPerRun(10_000, func() {
		q.BookSeqNum++
		plant.Publish(q)
	})
	if allocs != 0 {
		t.Fatalf("expected 0 allocs/op on ConflatedTickerPlant.Publish, got %.2f", allocs)
	}
	if client.PublishedCount() == 0 {
		t.Fatal("expected updates recorded on client")
	}
}

func TestConflatedTickerPlantSlowClientFlatMemory5s(t *testing.T) {
	const (
		numSymbols     = 16
		duration       = 5 * time.Second
		targetRate     = 200_000 // ticks/sec
		totalTicks     = targetRate * 5
		batchSize      = 200 // 200 ticks every 1ms = 200,000 ticks/sec
		slowClientWait = 10 * time.Millisecond
	)

	plant := NewConflatedTickerPlant(numSymbols)
	slowClient := plant.RegisterClient("slow-gui-10ms")

	// Warm up structures and baseline heap
	for sym := uint32(0); sym < numSymbols; sym++ {
		plant.Publish(Quote{SymbolID: sym, BookSeqNum: 1, LastTradeTicks: 1_000_000})
	}
	drainScratch := make([]Quote, 0, numSymbols)
	_ = slowClient.Drain(drainScratch[:0])

	runtime.GC()
	var memBefore runtime.MemStats
	runtime.ReadMemStats(&memBefore)

	stopClient := make(chan struct{})
	var wg sync.WaitGroup
	lastSeenSeq := make([]uint64, numSymbols)
	var batchesDrained int64

	wg.Add(1)
	go func() {
		defer wg.Done()
		buf := make([]Quote, 0, numSymbols)
		for {
			select {
			case <-slowClient.Notify():
				buf = slowClient.Drain(buf[:0])
				for _, q := range buf {
					if q.BookSeqNum < lastSeenSeq[q.SymbolID] {
						t.Errorf("non-monotonic quote on sym=%d: got %d < %d",
							q.SymbolID, q.BookSeqNum, lastSeenSeq[q.SymbolID])
					}
					lastSeenSeq[q.SymbolID] = q.BookSeqNum
				}
				batchesDrained++
				time.Sleep(slowClientWait)
			case <-stopClient:
				// Final flush after producer finishes
				buf = slowClient.Drain(buf[:0])
				for _, q := range buf {
					lastSeenSeq[q.SymbolID] = q.BookSeqNum
				}
				return
			}
		}
	}()

	start := time.Now()
	var peakHeapAlloc uint64 = memBefore.HeapAlloc
	expectedFinalSeq := make([]uint64, numSymbols)
	var seq uint64 = 1

	ticker := time.NewTicker(1 * time.Millisecond)
	defer ticker.Stop()

	for sent := 0; sent < totalTicks; {
		<-ticker.C
		for b := 0; b < batchSize && sent < totalTicks; b++ {
			seq++
			sym := uint32(seq % numSymbols)
			plant.Publish(Quote{
				SymbolID:       sym,
				BookSeqNum:     seq,
				BestBidTicks:   999_900 + int64(seq%50),
				BestBidQty:     500,
				BestAskTicks:   1_000_100 + int64(seq%50),
				BestAskQty:     500,
				LastTradeTicks: 1_000_000 + int64(seq%50),
				PublishTsNs:    int64(seq),
			})
			expectedFinalSeq[sym] = seq
			sent++
		}
		if sent%100_000 == 0 {
			var m runtime.MemStats
			runtime.ReadMemStats(&m)
			if m.HeapAlloc > peakHeapAlloc {
				peakHeapAlloc = m.HeapAlloc
			}
		}
	}
	elapsed := time.Since(start)

	close(stopClient)
	wg.Wait()

	runtime.GC()
	var memAfter runtime.MemStats
	runtime.ReadMemStats(&memAfter)

	var heapDeltaKB int64 = (int64(memAfter.HeapAlloc) - int64(memBefore.HeapAlloc)) / 1024
	peakDeltaKB := (int64(peakHeapAlloc) - int64(memBefore.HeapAlloc)) / 1024
	actualRate := float64(totalTicks) / elapsed.Seconds()

	fmt.Printf(
		"[Conflation5s] ticks=%d elapsed=%.2fs rate=%.0f ticks/s batchesDrained=%d delivered=%d conflated=%d heapBefore=%dKB heapAfter=%dKB heapDelta=%dKB peakDelta=%dKB\n",
		totalTicks,
		elapsed.Seconds(),
		actualRate,
		batchesDrained,
		slowClient.DeliveredCount(),
		slowClient.ConflatedCount(),
		memBefore.HeapAlloc/1024,
		memAfter.HeapAlloc/1024,
		heapDeltaKB,
		peakDeltaKB,
	)

	// 1. Producer must not be stalled by the 10ms slow client (target 5s, allow reasonable scheduling headroom)
	if elapsed > 8*time.Second {
		t.Fatalf("producer appears blocked by slow client: elapsed=%v", elapsed)
	}
	// 2. Massive conflation occurred (>95% of ticks coalesced in place)
	if slowClient.ConflatedCount() < int64(totalTicks*95/100) {
		t.Fatalf("expected >95%% ticks conflated, got %d / %d", slowClient.ConflatedCount(), totalTicks)
	}
	// 3. Slow client observed the exact latest quote per symbol upon final drain
	for sym := uint32(0); sym < numSymbols; sym++ {
		if lastSeenSeq[sym] != expectedFinalSeq[sym] {
			t.Fatalf("symbol %d missed latest quote: got seq=%d, want %d",
				sym, lastSeenSeq[sym], expectedFinalSeq[sym])
		}
	}
	// 4. Flat heap memory bounded by O(clients * symbols), not O(ticks)
	if heapDeltaKB > 512 || peakDeltaKB > 2048 {
		t.Fatalf("heap grew unexpectedly: heapDelta=%dKB peakDelta=%dKB", heapDeltaKB, peakDeltaKB)
	}
}
