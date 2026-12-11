package kafka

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

// OrderSeeder loads standing conditional orders for symbols belonging to a newly assigned partition.
type OrderSeeder func(partition int32, eng *engine.PriceIndexedEngine)

// WorkerConfig configures a partition-pinned franz-go conditional order engine worker pool.
type WorkerConfig struct {
	Brokers        []string
	InputTopic     string
	TriggerTopic   string
	ConsumerGroup  string
	PartitionCount int32
	SeedOrders     OrderSeeder
	CommitOffsets  bool
}

type partitionKey struct {
	topic     string
	partition int32
}

// partitionRunner owns 1 Kafka partition exclusively on 1 goroutine: zero inter-stage channels, zero per-tick mutexes.
type partitionRunner struct {
	topic          string
	partition      int32
	triggerTopic   string
	partitionCount int32
	commitOffsets  bool

	cl      *kgo.Client
	eng     *engine.PriceIndexedEngine
	dec     codec.Decoder
	trigBuf []engine.TriggerResult
	outRecs []*kgo.Record
	sbeBuf  [128]byte

	batches chan kgo.FetchTopicPartition
	quit    chan struct{}
	done    chan struct{}

	processedTicks   *atomic.Int64
	emittedTriggers  *atomic.Int64
	lastCommitOffset atomic.Int64
}

func (r *partitionRunner) run(ctx context.Context) {
	defer close(r.done)

	for {
		select {
		case <-r.quit:
			return
		case <-ctx.Done():
			return
		case batch := <-r.batches:
			r.processBatch(ctx, batch)
		}
	}
}

func (r *partitionRunner) processBatch(ctx context.Context, batch kgo.FetchTopicPartition) {
	var maxRec *kgo.Record
	r.outRecs = r.outRecs[:0]

	for _, rec := range batch.Records {
		tick, ok := r.decodeTick(rec.Value)
		if !ok {
			maxRec = rec
			continue
		}

		r.trigBuf = r.eng.OnTick(tick, r.trigBuf[:0])
		r.processedTicks.Add(1)

		for i := range r.trigBuf {
			trig := &r.trigBuf[i]
			payloadLen := EncodeTriggerEvent(r.sbeBuf[:], trig)
			payload := make([]byte, payloadLen)
			copy(payload, r.sbeBuf[:payloadLen])

			r.outRecs = append(r.outRecs, &kgo.Record{
				Topic:     r.triggerTopic,
				Partition: int32(trig.SymbolID) % r.partitionCount,
				Key:       []byte(trig.IdempotencyKey),
				Value:     payload,
			})
		}
		maxRec = rec
	}

	if len(r.outRecs) > 0 {
		// Batch all K triggers from this partition batch into one synchronous flush (no per-trigger RTT stall)
		if err := r.cl.ProduceSync(ctx, r.outRecs...).FirstErr(); err != nil {
			return
		}
		r.emittedTriggers.Add(int64(len(r.outRecs)))
		// Clear references so GC can reclaim sent payloads immediately
		clear(r.outRecs)
		r.outRecs = r.outRecs[:0]
	}

	if maxRec != nil {
		r.lastCommitOffset.Store(maxRec.Offset + 1)
		if r.commitOffsets {
			r.cl.MarkCommitRecords(maxRec)
		}
	}
}

func (r *partitionRunner) decodeTick(payload []byte) (engine.Tick, bool) {
	tid, err := r.dec.Wrap(payload)
	if err != nil {
		return engine.Tick{}, false
	}

	switch tid {
	case sbe.TopOfBookL1SbeTemplateID:
		m := &r.dec.TopOfBookL1
		px := m.LastTradeTicks()
		if px <= 0 {
			px = m.BestBidTicks()
		}
		return engine.Tick{
			SymbolID:     m.SymbolId(),
			BookSeqNum:   m.BookSeqNum(),
			PriceTicks:   px,
			RollingVol5m: m.RollingVol5m(),
			TimestampNs:  m.PublishTsNs(),
		}, true
	case sbe.BookUpdateL2SbeTemplateID:
		m := &r.dec.BookUpdateL2
		px := m.LastTradeTicks()
		if px <= 0 {
			bids := m.Bids()
			if bids.HasNext() {
				bids.Next()
				px = bids.PriceTicks()
			}
		}
		return engine.Tick{
			SymbolID:     m.SymbolId(),
			BookSeqNum:   m.BookSeqNum(),
			PriceTicks:   px,
			RollingVol5m: m.RollingVol5m(),
			TimestampNs:  m.PublishTsNs(),
		}, true
	default:
		return engine.Tick{}, false
	}
}

// EncodeTriggerEvent encodes a TriggerResult into raw SBE bytes using the generated Go flyweight.
func EncodeTriggerEvent(buf []byte, trig *engine.TriggerResult) int {
	var enc sbe.TriggerEvent
	enc.WrapAndApplyHeader(buf, 0, uint64(len(buf)))
	enc.SetTriggerSeq(trig.SourceBookSeq).
		SetOrderId(trig.OrderID).
		SetOcoGroupId(trig.OCOGroupID).
		SetTriggerPriceTicks(trig.TriggerPriceTicks).
		SetLimitPriceTicks(trig.LimitPriceTicks).
		SetQty(trig.Qty).
		SetTriggeredTsNs(trig.TriggeredTsNs).
		SetSourceBookSeq(trig.SourceBookSeq).
		SetSymbolId(trig.SymbolID).
		SetSide(trig.Side).
		SetOrderType(trig.OrderType)
	return int(sbe.MessageHeaderEncodedLength + enc.EncodedLength())
}

// PartitionWorkerPool manages partition-pinned franz-go consumption (1 partition = 1 goroutine).
type PartitionWorkerPool struct {
	cfg     WorkerConfig
	cl      *kgo.Client
	mu      sync.Mutex
	workers map[partitionKey]*partitionRunner

	processedTicks  atomic.Int64
	emittedTriggers atomic.Int64
	rebalanceCount  atomic.Int64
}

func NewPartitionWorkerPool(cfg WorkerConfig) (*PartitionWorkerPool, error) {
	if cfg.PartitionCount <= 0 {
		cfg.PartitionCount = 16
	}
	pool := &PartitionWorkerPool{
		cfg:     cfg,
		workers: make(map[partitionKey]*partitionRunner, cfg.PartitionCount),
	}

	opts := []kgo.Opt{
		kgo.SeedBrokers(cfg.Brokers...),
		kgo.ConsumerGroup(cfg.ConsumerGroup),
		kgo.ConsumeTopics(cfg.InputTopic),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
		kgo.BlockRebalanceOnPoll(),
		kgo.RecordPartitioner(kgo.ManualPartitioner()),
		kgo.RequiredAcks(kgo.AllISRAcks()),
		kgo.OnPartitionsAssigned(pool.onAssigned),
		kgo.OnPartitionsRevoked(pool.onRevoked),
		kgo.OnPartitionsLost(pool.onLost),
	}
	if cfg.CommitOffsets {
		// Official franz-go pattern: AutoCommitMarks enables MarkCommitRecords + CommitMarkedOffsets
		opts = append(opts, kgo.AutoCommitMarks())
	} else {
		opts = append(opts, kgo.DisableAutoCommit())
	}

	cl, err := kgo.NewClient(opts...)
	if err != nil {
		return nil, fmt.Errorf("create franz-go client: %w", err)
	}
	pool.cl = cl
	return pool, nil
}

func (p *PartitionWorkerPool) onAssigned(ctx context.Context, cl *kgo.Client, assigned map[string][]int32) {
	p.mu.Lock()
	defer p.mu.Unlock()

	p.rebalanceCount.Add(1)
	for topic, partitions := range assigned {
		for _, part := range partitions {
			key := partitionKey{topic: topic, partition: part}
			eng := engine.NewPriceIndexedEngine()
			if p.cfg.SeedOrders != nil {
				p.cfg.SeedOrders(part, eng)
			}
			runner := &partitionRunner{
				topic:           topic,
				partition:       part,
				triggerTopic:    p.cfg.TriggerTopic,
				partitionCount:  p.cfg.PartitionCount,
				commitOffsets:   p.cfg.CommitOffsets,
				cl:              cl,
				eng:             eng,
				trigBuf:         make([]engine.TriggerResult, 0, 32),
				outRecs:         make([]*kgo.Record, 0, 64),
				batches:         make(chan kgo.FetchTopicPartition, 4),
				quit:            make(chan struct{}),
				done:            make(chan struct{}),
				processedTicks:  &p.processedTicks,
				emittedTriggers: &p.emittedTriggers,
			}
			p.workers[key] = runner
			go runner.run(ctx)
		}
	}
}

func (p *PartitionWorkerPool) onRevoked(ctx context.Context, cl *kgo.Client, revoked map[string][]int32) {
	p.stopWorkers(revoked)
	if p.cfg.CommitOffsets {
		_ = cl.CommitMarkedOffsets(ctx)
	}
}

func (p *PartitionWorkerPool) onLost(_ context.Context, _ *kgo.Client, lost map[string][]int32) {
	p.stopWorkers(lost)
}

func (p *PartitionWorkerPool) stopWorkers(partMap map[string][]int32) {
	p.mu.Lock()
	toWait := make([]*partitionRunner, 0)
	for topic, partitions := range partMap {
		for _, part := range partitions {
			key := partitionKey{topic: topic, partition: part}
			if runner, ok := p.workers[key]; ok {
				close(runner.quit)
				toWait = append(toWait, runner)
				delete(p.workers, key)
			}
		}
	}
	p.mu.Unlock()

	for _, runner := range toWait {
		<-runner.done
	}
}

// Run polls Kafka fetches and dispatches each partition's batch to its dedicated goroutine.
func (p *PartitionWorkerPool) Run(ctx context.Context) error {
	for {
		fetches := p.cl.PollFetches(ctx)
		if ctx.Err() != nil {
			p.cl.AllowRebalance()
			return nil
		}
		if fetches.IsClientClosed() {
			return nil
		}

		fetches.EachPartition(func(fp kgo.FetchTopicPartition) {
			if len(fp.Records) == 0 {
				return
			}
			p.mu.Lock()
			runner := p.workers[partitionKey{topic: fp.Topic, partition: fp.Partition}]
			p.mu.Unlock()
			if runner == nil {
				return
			}
			select {
			case runner.batches <- fp:
			case <-runner.quit:
			case <-ctx.Done():
			}
		})

		if p.cfg.CommitOffsets {
			_ = p.cl.CommitMarkedOffsets(ctx)
		}
		p.cl.AllowRebalance()
	}
}

func (p *PartitionWorkerPool) Close() {
	p.cl.Close()
}

func (p *PartitionWorkerPool) ProcessedTicks() int64  { return p.processedTicks.Load() }
func (p *PartitionWorkerPool) EmittedTriggers() int64 { return p.emittedTriggers.Load() }
func (p *PartitionWorkerPool) RebalanceCount() int64  { return p.rebalanceCount.Load() }
