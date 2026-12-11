package main

import (
	"context"
	"log"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/phuongdpham/trading-marketdata-engine/warm-plane/internal/codec"
	"github.com/phuongdpham/trading-marketdata-engine/warm-plane/internal/conflation"
	"github.com/phuongdpham/trading-marketdata-engine/warm-plane/pkg/sbe"
	"github.com/twmb/franz-go/pkg/kgo"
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
	topic := envOr("INPUT_TOPIC", "md.l2.updates.v1")
	group := envOr("CONSUMER_GROUP", "ticker-plant-v1")

	cl, err := kgo.NewClient(
		kgo.SeedBrokers(brokers...),
		kgo.ConsumerGroup(group),
		kgo.ConsumeTopics(topic),
	)
	if err != nil {
		log.Fatalf("create ticker-plant kafka client: %v", err)
	}
	defer cl.Close()

	plant := conflation.NewConflatedTickerPlant(64)
	demoClient := plant.RegisterClient("console-client")

	go func() {
		buf := make([]conflation.Quote, 0, 64)
		for {
			select {
			case <-ctx.Done():
				return
			case <-demoClient.Notify():
				buf = demoClient.Drain(buf[:0])
				time.Sleep(100 * time.Millisecond)
			}
		}
	}()

	log.Printf("ticker-plant listening on brokers=%v topic=%s group=%s", brokers, topic, group)
	var dec codec.Decoder
	for {
		fetches := cl.PollFetches(ctx)
		if ctx.Err() != nil {
			break
		}
		fetches.EachRecord(func(rec *kgo.Record) {
			tid, err := dec.Wrap(rec.Value)
			if err != nil || tid != sbe.TopOfBookL1SbeTemplateID {
				return
			}
			m := &dec.TopOfBookL1
			plant.Publish(conflation.Quote{
				SymbolID:       m.SymbolId(),
				BookSeqNum:     m.BookSeqNum(),
				BestBidTicks:   m.BestBidTicks(),
				BestBidQty:     m.BestBidQty(),
				BestAskTicks:   m.BestAskTicks(),
				BestAskQty:     m.BestAskQty(),
				LastTradeTicks: m.LastTradeTicks(),
				PublishTsNs:    m.PublishTsNs(),
			})
		})
	}
	log.Printf("ticker-plant shutdown: published=%d delivered=%d conflated=%d",
		demoClient.PublishedCount(), demoClient.DeliveredCount(), demoClient.ConflatedCount())
}
