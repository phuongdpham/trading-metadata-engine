package engine

// LinearScanEngine scans all N standing orders per symbol on every tick.
// Included strictly as an O(N) baseline for head-to-head Go benchmarks against PriceIndexedEngine.
type LinearScanEngine struct {
	bySymbol map[uint32][]*Order
}

func NewLinearScanEngine() *LinearScanEngine {
	return &LinearScanEngine{
		bySymbol: make(map[uint32][]*Order, 16),
	}
}

func (e *LinearScanEngine) AddOrder(o *Order) {
	e.bySymbol[o.SymbolID] = append(e.bySymbol[o.SymbolID], o)
}

func (e *LinearScanEngine) OnTick(tick Tick, dst []TriggerResult) []TriggerResult {
	orders := e.bySymbol[tick.SymbolID]
	if len(orders) == 0 {
		return dst
	}

	writeIdx := 0
	for i := 0; i < len(orders); i++ {
		o := orders[i]
		crossed := (o.Direction == TriggerAbove && tick.PriceTicks >= o.TriggerPriceTicks) ||
			(o.Direction == TriggerBelow && tick.PriceTicks <= o.TriggerPriceTicks)
		if crossed && (!o.Secondary.IsActive() || o.Secondary.Matches(tick)) {
			dst = append(dst, evaluateTriggerResult(o, tick))
			continue
		}
		orders[writeIdx] = o
		writeIdx++
	}
	e.bySymbol[tick.SymbolID] = orders[:writeIdx]
	return dst
}

func (e *LinearScanEngine) OrderCount() int {
	total := 0
	for _, list := range e.bySymbol {
		total += len(list)
	}
	return total
}
