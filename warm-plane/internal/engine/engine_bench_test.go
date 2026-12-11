package engine

import (
	"fmt"
	"testing"

	"github.com/phuongdpham/trading-marketdata-engine/warm-plane/pkg/sbe"
)

const (
	benchTickBurst    = 50_000
	benchPriceBuckets = 20_000
)

func buildOrders(count int) []*Order {
	orders := make([]*Order, count)
	for i := 0; i < count; i++ {
		if i&1 == 0 {
			// Resting sell-stops spread across $10.00 .. $95.00
			px := int64(100_000) + int64(i%benchPriceBuckets)*42
			orders[i] = &Order{
				OrderID:           uint64(i + 1),
				SymbolID:          1,
				Side:              sbe.Side_ASK,
				OrderType:         sbe.OrdType_STOP_MARKET,
				Direction:         TriggerBelow,
				TriggerPriceTicks: px,
				Qty:               10,
			}
		} else {
			// Resting buy-stops spread across $105.00 .. $190.00
			px := int64(1_050_000) + int64(i%benchPriceBuckets)*42
			orders[i] = &Order{
				OrderID:           uint64(i + 1),
				SymbolID:          1,
				Side:              sbe.Side_BID,
				OrderType:         sbe.OrdType_STOP_MARKET,
				Direction:         TriggerAbove,
				TriggerPriceTicks: px,
				Qty:               10,
			}
		}
	}
	return orders
}

func buildTickBurst(n int) []Tick {
	ticks := make([]Tick, n)
	for i := 0; i < n; i++ {
		// Oscillate within active $98.00 .. $102.00 spread so standing stops stay armed across the 50K burst
		ticks[i] = Tick{
			SymbolID:     1,
			BookSeqNum:   uint64(i + 1),
			PriceTicks:   int64(980_000 + (i%400)*100),
			RollingVol5m: 250_000,
			TimestampNs:  int64(i) * 1000,
		}
	}
	return ticks
}

func BenchmarkEngineComparison(b *testing.B) {
	ticks := buildTickBurst(benchTickBurst)

	for _, orderCount := range []int{1_000_000, 2_000_000} {
		orders := buildOrders(orderCount)

		b.Run(fmt.Sprintf("PriceIndexed_OlogM_%dOrders_50KTicks", orderCount), func(b *testing.B) {
			eng := NewPriceIndexedEngine()
			for _, o := range orders {
				eng.AddOrder(o)
			}
			var out []TriggerResult
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				for tIdx := 0; tIdx < len(ticks); tIdx++ {
					out = eng.OnTick(ticks[tIdx], out[:0])
				}
			}
			b.StopTimer()
			totalTicks := float64(b.N) * float64(len(ticks))
			nsPerTick := float64(b.Elapsed().Nanoseconds()) / totalTicks
			ticksPerSec := totalTicks / b.Elapsed().Seconds()
			b.ReportMetric(nsPerTick, "ns/tick")
			b.ReportMetric(ticksPerSec, "ticks/s")
		})

		b.Run(fmt.Sprintf("LinearScan_ON_%dOrders_50KTicks", orderCount), func(b *testing.B) {
			eng := NewLinearScanEngine()
			for _, o := range orders {
				eng.AddOrder(o)
			}
			// Sample 100 ticks per op for O(N) at 1M-2M orders (50K ticks would take ~25s per iter) and report exact ns/tick
			const sampleTicks = 100
			var out []TriggerResult
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				for tIdx := 0; tIdx < sampleTicks; tIdx++ {
					out = eng.OnTick(ticks[tIdx], out[:0])
				}
			}
			b.StopTimer()
			totalTicks := float64(b.N) * float64(sampleTicks)
			nsPerTick := float64(b.Elapsed().Nanoseconds()) / totalTicks
			ticksPerSec := totalTicks / b.Elapsed().Seconds()
			b.ReportMetric(nsPerTick, "ns/tick")
			b.ReportMetric(ticksPerSec, "ticks/s")
		})
	}
}
