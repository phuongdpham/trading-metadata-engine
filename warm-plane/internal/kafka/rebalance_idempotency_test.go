package kafka

import (
	"context"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/phuongdpham/trading-marketdata-engine/warm-plane/internal/edge"
	"github.com/phuongdpham/trading-marketdata-engine/warm-plane/internal/engine"
	"github.com/phuongdpham/trading-marketdata-engine/warm-plane/pkg/sbe"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
)

func kafkaBrokers() []string {
	if b := os.Getenv("KAFKA_BROKERS"); b != "" {
		return []string{b}
	}
	return []string{"localhost:19092"}
}

func createTopic(t *testing.T, brokers []string, name string, partitions int32) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	cl, err := kgo.NewClient(kgo.SeedBrokers(brokers...))
	if err != nil {
		t.Fatalf("connect kafka admin client: %v", err)
	}
	defer cl.Close()

	req := kmsg.NewCreateTopicsRequest()
	topic := kmsg.NewCreateTopicsRequestTopic()
	topic.Topic = name
	topic.NumPartitions = partitions
	topic.ReplicationFactor = 1
	req.Topics = append(req.Topics, topic)

	resp, err := req.RequestWith(ctx, cl)
	if err != nil {
		t.Fatalf("create topic %s: %v", name, err)
	}
	for _, rt := range resp.Topics {
		if rt.ErrorCode != 0 && rt.ErrorCode != 36 { // 36 = TOPIC_ALREADY_EXISTS
			t.Fatalf("create topic %s error code=%d msg=%v", name, rt.ErrorCode, rt.ErrorMessage)
		}
	}
}

func encodeL1TickSBE(symbolID uint32, bookSeq uint64, priceTicks int64, vol5m int64) []byte {
	buf := make([]byte, int(sbe.MessageHeaderEncodedLength)+int(sbe.TopOfBookL1SbeBlockLength))
	var enc sbe.TopOfBookL1
	enc.WrapAndApplyHeader(buf, 0, uint64(len(buf)))
	enc.SetBookSeqNum(bookSeq).
		SetAeronPosition(int64(bookSeq * 128)).
		SetIngestTsNs(int64(bookSeq * 1000)).
		SetPublishTsNs(int64(bookSeq * 1000)).
		SetBestBidTicks(priceTicks - 100).
		SetBestBidQty(500).
		SetBestAskTicks(priceTicks + 100).
		SetBestAskQty(500).
		SetLastTradeTicks(priceTicks).
		SetLastTradeQty(100).
		SetRollingVol5m(vol5m).
		SetSymbolId(symbolID)
	return buf
}

func TestLiveRedpandaRebalanceIdempotency(t *testing.T) {
	if os.Getenv("RUN_LIVE_KAFKA_TESTS") != "1" {
		t.Skip("set RUN_LIVE_KAFKA_TESTS=1 to run against live Redpanda")
	}

	brokers := kafkaBrokers()
	const numPartitions int32 = 4
	const ordersPerPartition = 10
	const totalExpectedOrders = int64(numPartitions * ordersPerPartition)

	suffix := time.Now().UnixNano()
	inputTopic := fmt.Sprintf("tme.rebalance.l2.%d", suffix)
	triggerTopic := fmt.Sprintf("tme.rebalance.triggers.%d", suffix)
	group := fmt.Sprintf("tme-rebalance-grp-%d", suffix)

	createTopic(t, brokers, inputTopic, numPartitions)
	createTopic(t, brokers, triggerTopic, numPartitions)

	// Seed deterministic standing orders per partition (symbolId == partition): 10 sell-stops @ $99..$90
	seeder := func(part int32, eng *engine.PriceIndexedEngine) {
		sym := uint32(part)
		for i := 0; i < ordersPerPartition; i++ {
			eng.AddOrder(&engine.Order{
				OrderID:           uint64(part*1000 + int32(i) + 1),
				SymbolID:          sym,
				Side:              sbe.Side_ASK,
				OrderType:         sbe.OrdType_STOP_MARKET,
				Direction:         engine.TriggerBelow,
				TriggerPriceTicks: int64(990_000 - i*10_000), // $99.00 down to $90.00
				Qty:               100,
			})
		}
	}

	// Produce 40 ticks (10 per symbol) stepping $99 -> $90 to cross every standing order
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	prod, err := kgo.NewClient(
		kgo.SeedBrokers(brokers...),
		kgo.RecordPartitioner(kgo.ManualPartitioner()),
		kgo.RequiredAcks(kgo.AllISRAcks()),
	)
	if err != nil {
		t.Fatalf("create producer: %v", err)
	}
	var seq uint64 = 1
	for step := 0; step < ordersPerPartition; step++ {
		price := int64(990_000 - step*10_000)
		for part := int32(0); part < numPartitions; part++ {
			rec := &kgo.Record{
				Topic:     inputTopic,
				Partition: part,
				Value:     encodeL1TickSBE(uint32(part), seq, price, 250_000),
			}
			if err := prod.ProduceSync(ctx, rec).FirstErr(); err != nil {
				t.Fatalf("produce tick seq=%d: %v", seq, err)
			}
			seq++
		}
	}
	prod.Close()

	// Phase A: Worker 1 processes ALL ticks & emits 40 triggers WITHOUT committing offsets (simulating crash pre-commit)
	worker1, err := NewPartitionWorkerPool(WorkerConfig{
		Brokers:        brokers,
		InputTopic:     inputTopic,
		TriggerTopic:   triggerTopic,
		ConsumerGroup:  group,
		PartitionCount: numPartitions,
		SeedOrders:     seeder,
		CommitOffsets:  false,
	})
	if err != nil {
		t.Fatalf("create worker1: %v", err)
	}
	ctx1, cancel1 := context.WithCancel(ctx)
	done1 := make(chan struct{})
	go func() {
		defer close(done1)
		_ = worker1.Run(ctx1)
	}()

	deadline := time.Now().Add(15 * time.Second)
	for worker1.EmittedTriggers() < totalExpectedOrders && time.Now().Before(deadline) {
		time.Sleep(20 * time.Millisecond)
	}
	if worker1.EmittedTriggers() < totalExpectedOrders {
		t.Fatalf("worker1 emitted %d triggers, want %d", worker1.EmittedTriggers(), totalExpectedOrders)
	}

	// Phase B: Join Worker 2 into the SAME consumer group to force a real rebalance, then kill Worker 1 uncommitted
	worker2, err := NewPartitionWorkerPool(WorkerConfig{
		Brokers:        brokers,
		InputTopic:     inputTopic,
		TriggerTopic:   triggerTopic,
		ConsumerGroup:  group,
		PartitionCount: numPartitions,
		SeedOrders:     seeder,
		CommitOffsets:  true,
	})
	if err != nil {
		t.Fatalf("create worker2: %v", err)
	}
	ctx2, cancel2 := context.WithCancel(ctx)
	done2 := make(chan struct{})
	go func() {
		defer close(done2)
		_ = worker2.Run(ctx2)
	}()

	// Let rebalance occur, then stop Worker 1 so Worker 2 takes over all 4 partitions from uncommitted offset 0
	time.Sleep(1 * time.Second)
	cancel1()
	worker1.Close()
	<-done1

	deadline2 := time.Now().Add(15 * time.Second)
	for worker2.EmittedTriggers() < totalExpectedOrders && time.Now().Before(deadline2) {
		time.Sleep(20 * time.Millisecond)
	}
	// Give worker2 one commit cycle so AutoCommitMarks + CommitMarkedOffsets flushes committed offsets cleanly
	time.Sleep(200 * time.Millisecond)
	cancel2()
	worker2.Close()
	<-done2

	if worker2.EmittedTriggers() < totalExpectedOrders {
		t.Fatalf("worker2 emitted %d triggers after rebalance takeover, want %d",
			worker2.EmittedTriggers(), totalExpectedOrders)
	}

	// Phase B2: Start Worker 3 in the SAME consumer group to verify Worker 2 actually committed offsets
	worker3, err := NewPartitionWorkerPool(WorkerConfig{
		Brokers:        brokers,
		InputTopic:     inputTopic,
		TriggerTopic:   triggerTopic,
		ConsumerGroup:  group,
		PartitionCount: numPartitions,
		SeedOrders:     seeder,
		CommitOffsets:  true,
	})
	if err != nil {
		t.Fatalf("create worker3: %v", err)
	}
	ctx3, cancel3 := context.WithTimeout(ctx, 2*time.Second)
	defer cancel3()
	done3 := make(chan struct{})
	go func() {
		defer close(done3)
		_ = worker3.Run(ctx3)
	}()
	<-done3
	worker3.Close()
	if worker3.ProcessedTicks() != 0 || worker3.EmittedTriggers() != 0 {
		t.Fatalf("expected worker3 to see 0 uncommitted ticks after worker2 commit, got ticks=%d triggers=%d",
			worker3.ProcessedTicks(), worker3.EmittedTriggers())
	}

	// Phase C: MockOrderEdge consumes every trigger record produced by Worker 1 + Worker 2 across the rebalance
	orderEdge := edge.NewMockOrderEdge()
	edgeCtx, edgeCancel := context.WithTimeout(ctx, 10*time.Second)
	defer edgeCancel()

	edgeDone := make(chan error, 1)
	go func() {
		edgeDone <- orderEdge.Run(edgeCtx, brokers, triggerTopic, "")
	}()

	expectedRawRecords := worker1.EmittedTriggers() + worker2.EmittedTriggers()
	edgeDeadline := time.Now().Add(8 * time.Second)
	for orderEdge.TotalConsumed() < expectedRawRecords && time.Now().Before(edgeDeadline) {
		time.Sleep(20 * time.Millisecond)
	}
	edgeCancel()
	if runErr := <-edgeDone; runErr != nil {
		t.Fatalf("mock order edge error: %v", runErr)
	}

	fmt.Printf(
		"[RebalanceIdempotency] worker1Emitted=%d worker2Emitted=%d edgeRawConsumed=%d edgeAccepted=%d edgeDuplicatesSuppressed=%d\n",
		worker1.EmittedTriggers(),
		worker2.EmittedTriggers(),
		orderEdge.TotalConsumed(),
		orderEdge.AcceptedCount(),
		orderEdge.DuplicateSuppressed(),
	)

	if orderEdge.TotalConsumed() < totalExpectedOrders*2 {
		t.Fatalf("expected >= %d raw records across rebalance replay, got %d",
			totalExpectedOrders*2, orderEdge.TotalConsumed())
	}
	if orderEdge.DuplicateSuppressed() < totalExpectedOrders {
		t.Fatalf("expected >= %d duplicates suppressed, got %d",
			totalExpectedOrders, orderEdge.DuplicateSuppressed())
	}
	if orderEdge.AcceptedCount() != totalExpectedOrders {
		t.Fatalf("expected exactly %d unique accepted orders (0 duplicate executions), got %d",
			totalExpectedOrders, orderEdge.AcceptedCount())
	}
}
