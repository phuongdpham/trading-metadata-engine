package engine

import "github.com/google/btree"

const defaultBTreeDegree = 32

type priceBucket struct {
	price  int64
	orders []*Order
}

func priceBucketLess(a, b priceBucket) bool {
	return a.price < b.price
}

type symbolIndex struct {
	buyStops  *btree.BTreeG[priceBucket]
	sellStops *btree.BTreeG[priceBucket]

	// Reusable per-symbol scratch buffers owned exclusively by one partition goroutine (zero per-tick allocs).
	crossedBuckets []priceBucket
	triggeredBuf   []*Order
	removedPrices  []int64
}

func newSymbolIndex() *symbolIndex {
	return &symbolIndex{
		buyStops:       btree.NewG(defaultBTreeDegree, priceBucketLess),
		sellStops:      btree.NewG(defaultBTreeDegree, priceBucketLess),
		crossedBuckets: make([]priceBucket, 0, 16),
		triggeredBuf:   make([]*Order, 0, 32),
		removedPrices:  make([]int64, 0, 16),
	}
}

// PriceIndexedEngine evaluates conditional orders in O(log M + K) per tick using dual
// generic price-bucket B-trees per symbol. Owned by a single partition goroutine (no locks).
type PriceIndexedEngine struct {
	symbols        map[uint32]*symbolIndex
	orderIndex     map[uint64]*Order
	ocoGroups      map[uint64][]*Order
	secondaryEvals uint64
}

func NewPriceIndexedEngine() *PriceIndexedEngine {
	return &PriceIndexedEngine{
		symbols:    make(map[uint32]*symbolIndex, 64),
		orderIndex: make(map[uint64]*Order, 1024),
		ocoGroups:  make(map[uint64][]*Order, 128),
	}
}

func (e *PriceIndexedEngine) getOrCreateSymbol(symbolID uint32) *symbolIndex {
	s, ok := e.symbols[symbolID]
	if !ok {
		s = newSymbolIndex()
		e.symbols[symbolID] = s
	}
	return s
}

func (e *PriceIndexedEngine) treeFor(s *symbolIndex, dir TriggerDirection) *btree.BTreeG[priceBucket] {
	if dir == TriggerAbove {
		return s.buyStops
	}
	return s.sellStops
}

func (e *PriceIndexedEngine) AddOrder(o *Order) {
	if _, exists := e.orderIndex[o.OrderID]; exists {
		e.CancelOrder(o.OrderID)
	}
	s := e.getOrCreateSymbol(o.SymbolID)
	tree := e.treeFor(s, o.Direction)

	pivot := priceBucket{price: o.TriggerPriceTicks}
	if bucket, found := tree.Get(pivot); found {
		bucket.orders = append(bucket.orders, o)
		tree.ReplaceOrInsert(bucket)
	} else {
		tree.ReplaceOrInsert(priceBucket{
			price:  o.TriggerPriceTicks,
			orders: []*Order{o},
		})
	}

	e.orderIndex[o.OrderID] = o
	if o.OCOGroupID != 0 {
		e.ocoGroups[o.OCOGroupID] = append(e.ocoGroups[o.OCOGroupID], o)
	}
}

func (e *PriceIndexedEngine) CancelOrder(orderID uint64) bool {
	o, ok := e.orderIndex[orderID]
	if !ok {
		return false
	}
	delete(e.orderIndex, orderID)
	e.removeFromTree(o)
	if o.OCOGroupID != 0 {
		e.removeFromOCOGroup(o.OCOGroupID, orderID)
	}
	return true
}

func (e *PriceIndexedEngine) removeFromTree(o *Order) {
	s, ok := e.symbols[o.SymbolID]
	if !ok {
		return
	}
	tree := e.treeFor(s, o.Direction)
	pivot := priceBucket{price: o.TriggerPriceTicks}
	bucket, found := tree.Get(pivot)
	if !found {
		return
	}
	for i, existing := range bucket.orders {
		if existing.OrderID == o.OrderID {
			copy(bucket.orders[i:], bucket.orders[i+1:])
			bucket.orders[len(bucket.orders)-1] = nil
			bucket.orders = bucket.orders[:len(bucket.orders)-1]
			break
		}
	}
	if len(bucket.orders) == 0 {
		tree.Delete(pivot)
	} else {
		tree.ReplaceOrInsert(bucket)
	}
}

func (e *PriceIndexedEngine) removeFromOCOGroup(groupID uint64, orderID uint64) {
	members := e.ocoGroups[groupID]
	for i, m := range members {
		if m.OrderID == orderID {
			members[i] = members[len(members)-1]
			members[len(members)-1] = nil
			members = members[:len(members)-1]
			break
		}
	}
	if len(members) == 0 {
		delete(e.ocoGroups, groupID)
	} else {
		e.ocoGroups[groupID] = members
	}
}

func (e *PriceIndexedEngine) cancelOCOSiblings(triggered *Order) {
	if triggered.OCOGroupID == 0 {
		return
	}
	members := e.ocoGroups[triggered.OCOGroupID]
	delete(e.ocoGroups, triggered.OCOGroupID)
	for _, sibling := range members {
		if sibling.OrderID == triggered.OrderID {
			continue
		}
		if _, active := e.orderIndex[sibling.OrderID]; active {
			delete(e.orderIndex, sibling.OrderID)
			e.removeFromTree(sibling)
		}
	}
}

// OnTick evaluates crossed buy-stops (ascending) and sell-stops (descending) in O(log M + K)
// and appends triggered orders into dst (allowing caller buffer reuse).
func (e *PriceIndexedEngine) OnTick(tick Tick, dst []TriggerResult) []TriggerResult {
	s, ok := e.symbols[tick.SymbolID]
	if !ok {
		return dst
	}

	// 1. Evaluate buyStops (price >= triggerPrice) in ascending trigger-price order
	if s.buyStops.Len() > 0 {
		dst = e.evaluateSide(s, s.buyStops, true, tick, dst)
	}

	// 2. Evaluate sellStops (price <= triggerPrice) in descending trigger-price order (e.g. Gap-Down $100 -> $94)
	if s.sellStops.Len() > 0 {
		dst = e.evaluateSide(s, s.sellStops, false, tick, dst)
	}

	return dst
}

func (e *PriceIndexedEngine) evaluateSide(
	s *symbolIndex,
	tree *btree.BTreeG[priceBucket],
	ascending bool,
	tick Tick,
	dst []TriggerResult,
) []TriggerResult {
	s.crossedBuckets = s.crossedBuckets[:0]

	if ascending {
		tree.AscendLessThan(priceBucket{price: tick.PriceTicks + 1}, func(item priceBucket) bool {
			s.crossedBuckets = append(s.crossedBuckets, item)
			return true
		})
	} else {
		tree.DescendGreaterThan(priceBucket{price: tick.PriceTicks - 1}, func(item priceBucket) bool {
			s.crossedBuckets = append(s.crossedBuckets, item)
			return true
		})
	}

	if len(s.crossedBuckets) == 0 {
		return dst
	}

	for _, bucket := range s.crossedBuckets {
		// Copy candidate slice pointers so OCO sibling cancellations within the same bucket stay safe
		s.triggeredBuf = append(s.triggeredBuf[:0], bucket.orders...)
		for _, o := range s.triggeredBuf {
			if _, active := e.orderIndex[o.OrderID]; !active {
				continue
			}
			// Compound Rule Anchoring: evaluate secondary predicate ONLY on the K price-crossed candidates
			if o.Secondary.IsActive() {
				e.secondaryEvals++
				if !o.Secondary.Matches(tick) {
					continue
				}
			}

			delete(e.orderIndex, o.OrderID)
			e.removeFromTree(o)
			e.cancelOCOSiblings(o)
			dst = append(dst, evaluateTriggerResult(o, tick))
		}
	}

	return dst
}

func (e *PriceIndexedEngine) OrderCount() int {
	return len(e.orderIndex)
}

func (e *PriceIndexedEngine) DistinctPriceLevels(symbolID uint32) (buyLevels int, sellLevels int) {
	s, ok := e.symbols[symbolID]
	if !ok {
		return 0, 0
	}
	return s.buyStops.Len(), s.sellStops.Len()
}

func (e *PriceIndexedEngine) SecondaryEvaluations() uint64 {
	return e.secondaryEvals
}

func (e *PriceIndexedEngine) ResetSecondaryEvaluations() {
	e.secondaryEvals = 0
}
