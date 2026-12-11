package main

import (
	"context"
	"log"
	"os"
	"os/signal"
	"strings"
	"syscall"

	"github.com/phuongdpham/trading-marketdata-engine/warm-plane/internal/edge"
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
	topic := envOr("TRIGGER_TOPIC", "orders.triggers.v1")
	group := envOr("CONSUMER_GROUP", "mock-order-edge-v1")

	orderEdge := edge.NewMockOrderEdge()
	log.Printf("mock-order-edge listening on brokers=%v topic=%s group=%s", brokers, topic, group)
	if err := orderEdge.Run(ctx, brokers, topic, group); err != nil {
		log.Fatalf("mock-order-edge error: %v", err)
	}
	log.Printf("mock-order-edge shutdown: consumed=%d accepted=%d duplicatesSuppressed=%d",
		orderEdge.TotalConsumed(), orderEdge.AcceptedCount(), orderEdge.DuplicateSuppressed())
}
