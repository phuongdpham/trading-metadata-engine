.PHONY: generate-sbe build-hot build-warm build test-hot test-warm test-all bench-hot bench-warm test-kafka-outage test-rebalance up down clean

generate-sbe:
	cd hot-plane && ./gradlew generateSbe

build-hot:
	cd hot-plane && ./gradlew compileJava compileTestJava

build-warm:
	cd warm-plane && go build ./...

build: generate-sbe build-hot build-warm

test-hot:
	cd hot-plane && ./gradlew test

test-warm:
	cd warm-plane && go vet ./... && go test -race -v -count=1 ./...

test-all: generate-sbe test-hot test-warm

bench-hot:
	cd hot-plane && ./gradlew ipcLatencyBench

bench-warm:
	cd warm-plane && go test -bench=. -benchmem -run='^$$' ./internal/engine/...

test-kafka-outage:
	cd hot-plane && ./gradlew kafkaOutageTest

test-rebalance:
	cd warm-plane && RUN_LIVE_KAFKA_TESTS=1 go test -race -v -count=1 -run TestLiveRedpandaRebalanceIdempotency ./internal/kafka/...

up:
	docker compose up -d

down:
	docker compose down -v

clean:
	cd hot-plane && ./gradlew clean
	rm -rf warm-plane/pkg/sbe
