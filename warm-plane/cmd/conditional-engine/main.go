package main

import (
	"context"
	"log"
	"os"
	"os/signal"
	"strings"
	"syscall"

	"github.com/phuongdpham/trading-marketdata-engine/warm-plane/internal/engine"
	"github.com/phuongdpham/trading-marketdata-engine/warm-plane/internal/kafka"
	"github.com/phuongdpham/trading-marketdata-engine/warm-plane/pkg/sbe"
)

func envOr(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	brokers := strings.Split(envOr("KAFKA_BROKERS", "localhost:19092"), ",")
	inputTopic := envOr("INPUT_TOPIC", "md.l2.updates.v1")
	triggerTopic := envOr("TRIGGER_TOPIC", "orders.triggers.v1")
	group := envOr("CONSUMER_GROUP", "conditional-engine-v1")

	pool, err := kafka.NewPartitionWorkerPool(kafka.WorkerConfig{
		Brokers:        brokers,
		InputTopic:     inputTopic,
		TriggerTopic:   triggerTopic,
		ConsumerGroup:  group,
		PartitionCount: 16,
		CommitOffsets:  true,
		SeedOrders: func(part int32, eng *engine.PriceIndexedEngine) {
			// Seed sample standing sell-stop per symbol mapped to this partition
			eng.AddOrder(&engine.Order{
				OrderID:           uint64(part*1000 + 1),
				SymbolID:          uint32(part),
				Side:              sbe.Side_ASK,
				OrderType:         sbe.OrdType_STOP_MARKET,
				Direction:         engine.TriggerBelow,
				TriggerPriceTicks: 980_000, // $98.00
				Qty:               100,
			})
		},
	})
	if err != nil {
		log.Fatalf("init conditional engine: %v", err)
	}
	defer pool.Close()

	log.Printf("conditional-engine listening on brokers=%v input=%s output=%s group=%s",
		brokers, inputTopic, triggerTopic, group)
	if err := pool.Run(ctx); err != nil {
		log.Fatalf("conditional-engine exited with error: %v", err)
	}
	log.Printf("conditional-engine shutdown: processedTicks=%d emittedTriggers=%d",
		pool.ProcessedTicks(), pool.EmittedTriggers())
}
