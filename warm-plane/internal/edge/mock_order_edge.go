package edge

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"

	"github.com/phuongdpham/trading-marketdata-engine/warm-plane/internal/codec"
	"github.com/phuongdpham/trading-marketdata-engine/warm-plane/internal/engine"
	"github.com/phuongdpham/trading-marketdata-engine/warm-plane/pkg/sbe"
	"github.com/twmb/franz-go/pkg/kgo"
)

// AcceptedTrigger records a deduplicated order execution accepted by the mock order edge.
type AcceptedTrigger struct {
	IdempotencyKey    string
	OrderID           uint64
	OCOGroupID        uint64
	SymbolID          uint32
	TriggerPriceTicks int64
	LimitPriceTicks   int64
	Qty               int64
	SourceBookSeq     uint64
	Side              sbe.Side
	OrderType         sbe.OrdType
}

// MockOrderEdge consumes SBE TriggerEvent records from Kafka and enforces strict
// deterministic idempotency keyed by "{order_id}:{source_book_seq}" and one-shot order_id.
type MockOrderEdge struct {
	mu              sync.Mutex
	seenKeys        map[string]struct{}
	executedOrderID map[uint64]string
	accepted        []AcceptedTrigger

	totalConsumed       atomic.Int64
	acceptedCount       atomic.Int64
	duplicateSuppressed atomic.Int64
}

func NewMockOrderEdge() *MockOrderEdge {
	return &MockOrderEdge{
		seenKeys:        make(map[string]struct{}, 1024),
		executedOrderID: make(map[uint64]string, 1024),
		accepted:        make([]AcceptedTrigger, 0, 1024),
	}
}

// ProcessRecord decodes a Kafka SBE TriggerEvent record and returns true if accepted (false if duplicate).
func (e *MockOrderEdge) ProcessRecord(dec *codec.Decoder, rec *kgo.Record) (bool, error) {
	e.totalConsumed.Add(1)

	tid, err := dec.Wrap(rec.Value)
	if err != nil {
		return false, fmt.Errorf("decode trigger sbe: %w", err)
	}
	if tid != sbe.TriggerEventSbeTemplateID {
		return false, fmt.Errorf("unexpected templateId %d on trigger topic", tid)
	}

	m := &dec.TriggerEvent
	orderID := m.OrderId()
	sourceBookSeq := m.SourceBookSeq()
	idemKey := engine.BuildIdempotencyKey(orderID, sourceBookSeq)

	// Verify record key matches deterministic "{order_id}:{source_book_seq}" when present
	if len(rec.Key) > 0 && string(rec.Key) != idemKey {
		return false, fmt.Errorf("record key %q != deterministic key %q", string(rec.Key), idemKey)
	}

	e.mu.Lock()
	defer e.mu.Unlock()

	if _, dupKey := e.seenKeys[idemKey]; dupKey {
		e.duplicateSuppressed.Add(1)
		return false, nil
	}
	if _, dupOrder := e.executedOrderID[orderID]; dupOrder {
		e.duplicateSuppressed.Add(1)
		return false, nil
	}

	e.seenKeys[idemKey] = struct{}{}
	e.executedOrderID[orderID] = idemKey
	e.accepted = append(e.accepted, AcceptedTrigger{
		IdempotencyKey:    idemKey,
		OrderID:           orderID,
		OCOGroupID:        m.OcoGroupId(),
		SymbolID:          m.SymbolId(),
		TriggerPriceTicks: m.TriggerPriceTicks(),
		LimitPriceTicks:   m.LimitPriceTicks(),
		Qty:               m.Qty(),
		SourceBookSeq:     sourceBookSeq,
		Side:              m.Side(),
		OrderType:         m.OrderType(),
	})
	e.acceptedCount.Add(1)
	return true, nil
}

// Run consumes SBE TriggerEvents from Kafka until ctx is cancelled.
func (e *MockOrderEdge) Run(ctx context.Context, brokers []string, topic string, group string) error {
	opts := []kgo.Opt{
		kgo.SeedBrokers(brokers...),
		kgo.ConsumeTopics(topic),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
	}
	if group != "" {
		opts = append(opts, kgo.ConsumerGroup(group))
	}

	cl, err := kgo.NewClient(opts...)
	if err != nil {
		return fmt.Errorf("create mock order edge client: %w", err)
	}
	defer cl.Close()

	var dec codec.Decoder
	for {
		fetches := cl.PollFetches(ctx)
		if ctx.Err() != nil {
			return nil
		}
		if errs := fetches.Errors(); len(errs) > 0 {
			for _, fe := range errs {
				if fe.Err == context.Canceled || fe.Err == context.DeadlineExceeded {
					return nil
				}
			}
		}
		var procErr error
		fetches.EachRecord(func(rec *kgo.Record) {
			if procErr != nil {
				return
			}
			_, procErr = e.ProcessRecord(&dec, rec)
		})
		if procErr != nil {
			return procErr
		}
	}
}

func (e *MockOrderEdge) TotalConsumed() int64       { return e.totalConsumed.Load() }
func (e *MockOrderEdge) AcceptedCount() int64       { return e.acceptedCount.Load() }
func (e *MockOrderEdge) DuplicateSuppressed() int64 { return e.duplicateSuppressed.Load() }

func (e *MockOrderEdge) SnapshotAccepted() []AcceptedTrigger {
	e.mu.Lock()
	defer e.mu.Unlock()
	out := make([]AcceptedTrigger, len(e.accepted))
	copy(out, e.accepted)
	return out
}
