package engine

import (
	"strconv"

	"github.com/phuongdpham/trading-marketdata-engine/warm-plane/pkg/sbe"
)

type TriggerDirection uint8

const (
	// TriggerAbove fires when market price >= TriggerPriceTicks (buy-stop breakout / stop-loss on short).
	TriggerAbove TriggerDirection = iota
	// TriggerBelow fires when market price <= TriggerPriceTicks (sell-stop / stop-loss on long).
	TriggerBelow
)

type FillStatus uint8

const (
	FillMarketImmediate FillStatus = iota
	FillLimitMarketable
	FillLimitResting
)

func (f FillStatus) String() string {
	switch f {
	case FillMarketImmediate:
		return "MARKET_IMMEDIATE"
	case FillLimitMarketable:
		return "LIMIT_MARKETABLE"
	case FillLimitResting:
		return "LIMIT_RESTING"
	default:
		return "UNKNOWN"
	}
}

// SecondaryRule defines an optional compound condition evaluated only after the price index crosses.
type SecondaryRule struct {
	HasMaxVol5m     bool
	MaxRollingVol5m int64
	HasMinVol5m     bool
	MinRollingVol5m int64
	Custom          func(tick Tick) bool
}

func (r SecondaryRule) IsActive() bool {
	return r.HasMaxVol5m || r.HasMinVol5m || r.Custom != nil
}

func (r SecondaryRule) Matches(tick Tick) bool {
	if r.HasMaxVol5m && tick.RollingVol5m >= r.MaxRollingVol5m {
		return false
	}
	if r.HasMinVol5m && tick.RollingVol5m < r.MinRollingVol5m {
		return false
	}
	if r.Custom != nil && !r.Custom(tick) {
		return false
	}
	return true
}

// Order represents a standing conditional order stored in a symbol's price-bucket tree.
type Order struct {
	OrderID           uint64
	OCOGroupID        uint64
	SymbolID          uint32
	Side              sbe.Side
	OrderType         sbe.OrdType
	Direction         TriggerDirection
	TriggerPriceTicks int64
	LimitPriceTicks   int64
	Qty               int64
	Secondary         SecondaryRule
}

// Tick represents a normalized L1/L2 market data update decoded from SBE.
type Tick struct {
	SymbolID     uint32
	BookSeqNum   uint64
	PriceTicks   int64
	RollingVol5m int64
	TimestampNs  int64
}

// TriggerResult is emitted when a standing order's price and optional secondary rule are satisfied.
type TriggerResult struct {
	OrderID             uint64
	OCOGroupID          uint64
	SymbolID            uint32
	Side                sbe.Side
	OrderType           sbe.OrdType
	TriggerPriceTicks   int64
	LimitPriceTicks     int64
	ExecutionPriceTicks int64
	Qty                 int64
	SourceBookSeq       uint64
	TriggeredTsNs       int64
	FillStatus          FillStatus
	IdempotencyKey      string
}

// BuildIdempotencyKey constructs the deterministic key "{order_id}:{source_book_seq}"
// derived strictly from immutable order + Kafka event data (zero in-memory counters).
func BuildIdempotencyKey(orderID uint64, sourceBookSeq uint64) string {
	var buf [44]byte
	b := strconv.AppendUint(buf[:0], orderID, 10)
	b = append(b, ':')
	b = strconv.AppendUint(b, sourceBookSeq, 10)
	return string(b)
}

// evaluateTriggerResult computes execution semantics (Stop-Market slippage vs Stop-Limit resting/marketable).
func evaluateTriggerResult(o *Order, tick Tick) TriggerResult {
	status := FillMarketImmediate
	execPrice := tick.PriceTicks

	if o.OrderType == sbe.OrdType_STOP_LIMIT {
		if o.Side == sbe.Side_ASK {
			// Sell Stop-Limit: marketable only if market >= limit; if market gapped below limit, rest at limit.
			if tick.PriceTicks >= o.LimitPriceTicks {
				status = FillLimitMarketable
				execPrice = tick.PriceTicks
			} else {
				status = FillLimitResting
				execPrice = o.LimitPriceTicks
			}
		} else {
			// Buy Stop-Limit: marketable only if market <= limit; if market gapped above limit, rest at limit.
			if tick.PriceTicks <= o.LimitPriceTicks {
				status = FillLimitMarketable
				execPrice = tick.PriceTicks
			} else {
				status = FillLimitResting
				execPrice = o.LimitPriceTicks
			}
		}
	}

	return TriggerResult{
		OrderID:             o.OrderID,
		OCOGroupID:          o.OCOGroupID,
		SymbolID:            o.SymbolID,
		Side:                o.Side,
		OrderType:           o.OrderType,
		TriggerPriceTicks:   o.TriggerPriceTicks,
		LimitPriceTicks:     o.LimitPriceTicks,
		ExecutionPriceTicks: execPrice,
		Qty:                 o.Qty,
		SourceBookSeq:       tick.BookSeqNum,
		TriggeredTsNs:       tick.TimestampNs,
		FillStatus:          status,
		IdempotencyKey:      BuildIdempotencyKey(o.OrderID, tick.BookSeqNum),
	}
}
