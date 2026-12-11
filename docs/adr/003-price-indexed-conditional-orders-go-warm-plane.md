# ADR-003: Price-Indexed Conditional Order Engine & Conflated Ticker Plant (Go Warm Plane)

- **Status:** Accepted
- **Date:** 2026-12-11

## Context

Downstream of the Kafka/Redpanda Golden Seam (`md.l2.updates.v1`, 16 partitions, explicitly routed by `symbolId % 16`), the Warm Plane evaluates millions of standing conditional orders (`Stop-Market`, `Stop-Limit`, `OCO`, compound volume rules) against normalized SBE book updates and fans out live quotes to slow GUI/API clients.

Naive Go designs fail under real market-data bursts in three ways:
1. Reactive wrappers (`RxGo`) and per-stage Go channels (`decodeCh -> evalCh -> produceCh`) add per-tick mutex/channel hops, goroutine wakeups, and interface boxing on every message.
2. Scanning `N` standing orders linearly (`O(N)`) collapses once a symbol holds `1M-2M` standing orders (`5.6-10.1 ms/tick`, `< 180 ticks/s`).
3. Unbounded per-client queues in a ticker plant cause OOM crashes when a slow GUI client (`10 ms/msg`) lags behind a `200K ticks/s` feed.

## Decision

### 1. Partition-Pinned `franz-go` Execution (Zero RxGo, Zero Inter-Stage Channels)
- `PartitionWorkerPool` (`warm-plane/internal/kafka/partition_worker.go`) consumes `md.l2.updates.v1` using `github.com/twmb/franz-go` with `kgo.BlockRebalanceOnPoll()`, `kgo.AutoCommitMarks()` (paired with `MarkCommitRecords` + `CommitMarkedOffsets`, or `DisableAutoCommit()` when simulating uncommitted crashes), and `kgo.OnPartitionsAssigned` / `OnPartitionsRevoked` / `OnPartitionsLost`.
- **1 Kafka partition = 1 goroutine:** Each assigned partition goroutine exclusively owns its `PriceIndexedEngine`, reusable zero-alloc `codec.Decoder` (`warm-plane/pkg/sbe`), reusable trigger slice, batched `*kgo.Record` output buffer (flushing all triggers per partition batch in one `ProduceSync(ctx, outRecs...)`), and SBE `TriggerEvent` encode buffer.
- Decoding, price-tree evaluation, OCO sibling cancellation, and SBE trigger serialization execute synchronously inside that partition goroutine with zero per-tick mutexes and zero inter-stage channels.

### 2. Dual Price-Bucket Generic B-Trees (`O(log M + K)`)
- Per symbol, `PriceIndexedEngine` maintains two generic `btree.BTreeG[priceBucket]` trees (degree `32`, zero interface boxing) keyed by distinct fixed-point `PriceTicks` (`int64`, scale `10^-4`):
  - `buyStops`: walked ascending (`AscendLessThan(price + 1)`) when `price >= triggerPrice`.
  - `sellStops`: walked descending (`DescendGreaterThan(price - 1)`) when `price <= triggerPrice`.
- Each bucket holds a slice of all orders at that exact trigger price so hundreds of orders at the same price coexist without inflating tree depth (`M` = distinct price levels).
- An `orderIndex map[uint64]*Order` and `ocoGroups map[uint64][]*Order` provide `O(log M)` cancel and atomic OCO sibling removal before evaluation continues.

### 3. Trading Semantics & Compound Rule Anchoring
- **Gap-Down Cascade (`$100.00 -> $94.00`):** `sellStops` evaluates crossed buckets in descending trigger-price priority. A `Stop-Market @ $98.00` emits `MARKET_IMMEDIATE` at `$94.00` (modeling slippage), whereas a `Stop-Limit (trigger $98.00, limit $96.00)` emits `LIMIT_RESTING` at `$96.00` rather than crossing `$94.00`.
- **Compound Rule Anchoring:** Optional secondary predicates (such as `rollingVol5m < threshold`) are evaluated only on the `K` orders returned by the price-index range scan, never on all `M` standing orders.

### 4. Deterministic Trigger Idempotency Across Rebalances
- No in-memory counter is used for trigger deduplication. Every emitted SBE `TriggerEvent` carries Kafka key `{order_id}:{source_book_seq}` derived strictly from immutable order ID and Kafka event `bookSeqNum`.
- `MockOrderEdge` deduplicates on both `{order_id}:{source_book_seq}` and one-shot `order_id`, suppressing duplicate deliveries emitted when Kafka consumer rebalances rewind uncommitted offsets.

### 5. Conflated Ticker Plant (Flat `O(clients * symbols)` Heap)
- `ConflatedTickerPlant` (`warm-plane/internal/conflation/ticker_plant.go`) stores one fixed `Quote` slot per `(client, symbol)` overwritten in place, paired with a size-1 non-blocking wakeup signal (`select { case c.notify <- struct{}{}: default: }`).
- Slow clients automatically skip stale intermediate ticks, receive fresher quotes, never block the producer, and keep heap growth flat regardless of tick rate.

## Verification Evidence (Phase 4)

- **Head-to-Head Benchmark (`go test -bench=. -benchmem ./internal/engine/...`, Intel i7-11700K):**
  - `1,000,000` standing orders (`50K` tick burst): `PriceIndexed` = `50.15 ns/tick` (`19,940,216 ticks/s`, `0 B/op`, `0 allocs/op`) vs. `LinearScan` = `5,590,972 ns/tick` (`178.9 ticks/s`) — **111,485x faster**.
  - `2,000,000` standing orders (`50K` tick burst): `PriceIndexed` = `47.17 ns/tick` (`21,200,597 ticks/s`, `0 B/op`, `0 allocs/op`) vs. `LinearScan` = `10,119,203 ns/tick` (`98.82 ticks/s`) — **214,526x faster**.
- **Compound Anchoring (`TestCompoundRuleAnchoringEvaluatesOnlyKCrossedCandidates`):** `10,000` standing orders with `K=5` price-crossed -> secondary predicate evaluated strictly `5` times (`candidatesEvaluated=5`).
- **Live Redpanda Rebalance (`TestLiveRedpandaRebalanceIdempotency` with `-race`):** `worker1Emitted=40`, `worker2Emitted=40` (uncommitted takeover), `MockOrderEdge` consumed `80`, suppressed `40` duplicates, accepted `40` unique orders (`0` duplicate executions).
- **Conflation 5s Slow-Client Flat Memory (`TestConflatedTickerPlantSlowClientFlatMemory5s` with `-race`):** `1,000,000` ticks over `5.25 s` (`190,432 ticks/s`) into a `10 ms` slow client -> `992,096` ticks conflated in place, `heapBefore=370KB`, `heapAfter=369KB` (`heapDelta=-1KB`, `peakDelta=1KB`), `0 allocs/op` on `Publish`.
