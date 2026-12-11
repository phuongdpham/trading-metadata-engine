package engine

import (
	"fmt"
	"testing"

	"github.com/phuongdpham/trading-marketdata-engine/warm-plane/pkg/sbe"
)

func dollars(d int64) int64 {
	return d * 10_000 // scale 10^-4
}

func TestStopMarketAndStopLimitGapDownCascade(t *testing.T) {
	eng := NewPriceIndexedEngine()

	// Standing orders before gap-down ($100.00 -> $94.00)
	// 1. Stop-Market Sell @ $98.00 -> must execute immediately at $94.00 (slippage)
	eng.AddOrder(&Order{
		OrderID:           1001,
		SymbolID:          7,
		Side:              sbe.Side_ASK,
		OrderType:         sbe.OrdType_STOP_MARKET,
		Direction:         TriggerBelow,
		TriggerPriceTicks: dollars(98),
		Qty:               100,
	})
	// 2. Stop-Limit Sell (trigger $98.00, limit $96.00) -> market is $94.00 < $96.00, must rest at $96.00
	eng.AddOrder(&Order{
		OrderID:           1002,
		SymbolID:          7,
		Side:              sbe.Side_ASK,
		OrderType:         sbe.OrdType_STOP_LIMIT,
		Direction:         TriggerBelow,
		TriggerPriceTicks: dollars(98),
		LimitPriceTicks:   dollars(96),
		Qty:               200,
	})
	// 3. Stop-Limit Sell (trigger $95.00, limit $93.00) -> market is $94.00 >= $93.00, marketable at $94.00
	eng.AddOrder(&Order{
		OrderID:           1003,
		SymbolID:          7,
		Side:              sbe.Side_ASK,
		OrderType:         sbe.OrdType_STOP_LIMIT,
		Direction:         TriggerBelow,
		TriggerPriceTicks: dollars(95),
		LimitPriceTicks:   dollars(93),
		Qty:               150,
	})
	// 4. Uncrossed Stop-Market Sell @ $92.00 -> must remain resting
	eng.AddOrder(&Order{
		OrderID:           1004,
		SymbolID:          7,
		Side:              sbe.Side_ASK,
		OrderType:         sbe.OrdType_STOP_MARKET,
		Direction:         TriggerBelow,
		TriggerPriceTicks: dollars(92),
		Qty:               50,
	})

	// Initial tick at $100.00 triggers nothing
	res := eng.OnTick(Tick{SymbolID: 7, BookSeqNum: 10, PriceTicks: dollars(100)}, nil)
	if len(res) != 0 {
		t.Fatalf("expected 0 triggers at $100, got %d", len(res))
	}

	// Gap-down from $100.00 -> $94.00 fires $98 bucket first, then $95 bucket (descending priority)
	res = eng.OnTick(Tick{SymbolID: 7, BookSeqNum: 11, PriceTicks: dollars(94), TimestampNs: 12345}, nil)
	if len(res) != 3 {
		t.Fatalf("expected 3 triggers on $100->$94 gap-down, got %d", len(res))
	}

	if res[0].OrderID != 1001 || res[0].FillStatus != FillMarketImmediate || res[0].ExecutionPriceTicks != dollars(94) {
		t.Fatalf("Stop-Market mismatch: %+v", res[0])
	}
	if res[1].OrderID != 1002 || res[1].FillStatus != FillLimitResting || res[1].ExecutionPriceTicks != dollars(96) {
		t.Fatalf("Stop-Limit resting mismatch: %+v", res[1])
	}
	if res[2].OrderID != 1003 || res[2].FillStatus != FillLimitMarketable || res[2].ExecutionPriceTicks != dollars(94) {
		t.Fatalf("Stop-Limit marketable mismatch: %+v", res[2])
	}

	// Verify deterministic idempotency keys {order_id}:{source_book_seq}
	if res[0].IdempotencyKey != "1001:11" || res[1].IdempotencyKey != "1002:11" || res[2].IdempotencyKey != "1003:11" {
		t.Fatalf("unexpected idempotency keys: %s, %s, %s",
			res[0].IdempotencyKey, res[1].IdempotencyKey, res[2].IdempotencyKey)
	}
	if eng.OrderCount() != 1 {
		t.Fatalf("expected 1 uncrossed order remaining, got %d", eng.OrderCount())
	}
}

func TestOCOAtomicSiblingCancellation(t *testing.T) {
	eng := NewPriceIndexedEngine()

	// Bracket OCO pair (group 777): Take-Profit Buy/Sell Above @ $110 AND Stop-Loss Below @ $95
	eng.AddOrder(&Order{
		OrderID:           2001,
		OCOGroupID:        777,
		SymbolID:          3,
		Side:              sbe.Side_ASK,
		OrderType:         sbe.OrdType_STOP_LIMIT,
		Direction:         TriggerAbove,
		TriggerPriceTicks: dollars(110),
		LimitPriceTicks:   dollars(110),
		Qty:               100,
	})
	eng.AddOrder(&Order{
		OrderID:           2002,
		OCOGroupID:        777,
		SymbolID:          3,
		Side:              sbe.Side_ASK,
		OrderType:         sbe.OrdType_STOP_MARKET,
		Direction:         TriggerBelow,
		TriggerPriceTicks: dollars(95),
		Qty:               100,
	})

	// Price rallies to $111 -> triggers leg 2001 and must atomically remove leg 2002 from sellStops
	res := eng.OnTick(Tick{SymbolID: 3, BookSeqNum: 50, PriceTicks: dollars(111)}, nil)
	if len(res) != 1 || res[0].OrderID != 2001 {
		t.Fatalf("expected only OCO leg 2001 to trigger, got %+v", res)
	}
	if eng.OrderCount() != 0 {
		t.Fatalf("expected OCO sibling 2002 to be removed atomically, remaining=%d", eng.OrderCount())
	}

	// Subsequent crash to $90 must NOT trigger cancelled sibling 2002
	res = eng.OnTick(Tick{SymbolID: 3, BookSeqNum: 51, PriceTicks: dollars(90)}, nil)
	if len(res) != 0 {
		t.Fatalf("expected 0 triggers after OCO sibling cancelled, got %+v", res)
	}
}

func TestCompoundRuleAnchoringEvaluatesOnlyKCrossedCandidates(t *testing.T) {
	eng := NewPriceIndexedEngine()
	const standingOrders = 10_000
	const crossedOrders = 5

	// Plant 9,995 orders far below market ($50..$90) + 5 orders at $98..$99 with secondary rollingVol5m predicate
	for i := 0; i < standingOrders-crossedOrders; i++ {
		eng.AddOrder(&Order{
			OrderID:           uint64(i + 1),
			SymbolID:          1,
			Side:              sbe.Side_ASK,
			OrderType:         sbe.OrdType_STOP_MARKET,
			Direction:         TriggerBelow,
			TriggerPriceTicks: dollars(50) + int64(i%4000)*100, // $50.00 .. $89.99
			Qty:               10,
			Secondary:         SecondaryRule{HasMaxVol5m: true, MaxRollingVol5m: 500_000},
		})
	}
	for i := 0; i < crossedOrders; i++ {
		eng.AddOrder(&Order{
			OrderID:           uint64(100_000 + i),
			SymbolID:          1,
			Side:              sbe.Side_ASK,
			OrderType:         sbe.OrdType_STOP_MARKET,
			Direction:         TriggerBelow,
			TriggerPriceTicks: dollars(98) + int64(i)*1000, // $98.00 .. $98.40
			Qty:               25,
			Secondary:         SecondaryRule{HasMaxVol5m: true, MaxRollingVol5m: 100_000},
		})
	}

	// Tick at $97.50 crosses only the K=5 candidates; volume=200_000 fails MaxRollingVol5m=100_000 so 0 fire
	res := eng.OnTick(Tick{SymbolID: 1, BookSeqNum: 100, PriceTicks: dollars(97) + 5000, RollingVol5m: 200_000}, nil)
	if len(res) != 0 {
		t.Fatalf("expected 0 triggers when secondary predicate fails, got %d", len(res))
	}
	evals := eng.SecondaryEvaluations()
	fmt.Printf("[CompoundAnchoring] standingOrders=%d candidatesEvaluated=%d fired=%d\n",
		standingOrders, evals, len(res))
	if evals != crossedOrders {
		t.Fatalf("secondary predicate evaluated %d times, want strictly K=%d (not M=%d)",
			evals, crossedOrders, standingOrders)
	}

	// Now volume drops to 50_000 -> same K=5 candidates evaluated and all 5 trigger
	eng.ResetSecondaryEvaluations()
	res = eng.OnTick(Tick{SymbolID: 1, BookSeqNum: 101, PriceTicks: dollars(97) + 5000, RollingVol5m: 50_000}, nil)
	if len(res) != crossedOrders || eng.SecondaryEvaluations() != crossedOrders {
		t.Fatalf("expected K=%d triggers and K=%d evals, got triggers=%d evals=%d",
			crossedOrders, crossedOrders, len(res), eng.SecondaryEvaluations())
	}
}

func TestSamePriceBucketCoexistenceAndTreeDepth(t *testing.T) {
	eng := NewPriceIndexedEngine()
	for i := 0; i < 250; i++ {
		eng.AddOrder(&Order{
			OrderID:           uint64(i + 1),
			SymbolID:          9,
			Side:              sbe.Side_BID,
			OrderType:         sbe.OrdType_STOP_MARKET,
			Direction:         TriggerAbove,
			TriggerPriceTicks: dollars(105),
			Qty:               10,
		})
	}
	buyLevels, sellLevels := eng.DistinctPriceLevels(9)
	if buyLevels != 1 || sellLevels != 0 {
		t.Fatalf("expected 1 distinct buy price bucket for 250 same-price orders, got buy=%d sell=%d", buyLevels, sellLevels)
	}
	res := eng.OnTick(Tick{SymbolID: 9, BookSeqNum: 1, PriceTicks: dollars(105)}, nil)
	if len(res) != 250 || eng.OrderCount() != 0 {
		t.Fatalf("expected all 250 bucket orders to trigger, got triggered=%d remaining=%d", len(res), eng.OrderCount())
	}
}
