# trading-marketdata-engine

Hybrid ultra-low-latency market data pipeline and price-indexed conditional order engine implementing the **Three Speed Planes** pattern:

- **Hot Plane (Java 25 LTS + Aeron `1.54.3` / Agrona / SBE `1.42.1`):** MoldUDP64 ingress with unicast NAK and buffer-live-before-snapshot recovery, zero-copy `ExclusivePublication.tryClaim` SBE publishing, `ArchivingMediaDriver` local recording, zero-allocation L3/L2 order book with official `ReplayMerge`, and Coordinated-Omission-aware `HdrHistogram` probing.
- **Golden Seam (`EgressBridgeAgent` -> Redpanda):** Archive live-tailing replay of normalized L1/L2 SBE updates (`Stream 2001`) using `ControlledFragmentAssembler` returning `Action.ABORT` under Kafka backpressure so Hot-Plane latency and throughput stay isolated during broker outages.
- **Warm Plane (Go `1.27` + `franz-go` + generic `google/btree`):** Partition-pinned (`1 Kafka partition = 1 goroutine`, zero RxGo, zero inter-stage channels) `O(log M + K)` dual price-bucket conditional order engine with Stop-Market, Stop-Limit, OCO, Gap-Down Cascade, Compound Rule Anchoring, deterministic `{order_id}:{source_book_seq}` idempotency, and an `O(clients * symbols)` conflated ticker plant.

## Architecture

```mermaid
flowchart LR
    EX["ExchangeSimAgent<br/>MoldUDP64 + NAK + TCP Snapshot"] -->|UDP 30100/30101 + TCP 30102| FH["FeedHandlerAgent<br/>Gap Recovery + SBE tryClaim"]

    FH -->|"Stream 1001<br/>aeron:ipc (64m)"| HFT["HftProbeAgent<br/>HdrHistogram"]
    FH -->|"Stream 1002<br/>Dynamic MDC fc=tagged,g:101/0"| ARCH["ArchivingMediaDriver<br/>SourceLocation.LOCAL (1002, 2001)"]
    ARCH -->|"ReplayMerge<br/>control-mode=manual + session-id"| BB["BookBuilderAgent<br/>Zero-Alloc L3 Slab -> L1/L2"]
    BB -->|"Stream 2001<br/>aeron:ipc (64m)"| ARCH

    ARCH -->|"Archive Live-Tail Replay<br/>Stream 2002 (Action.ABORT)"| BR["EgressBridgeAgent<br/>acks=all, idempotence, lz4"]
    BR -->|"Golden Seam: Raw SBE<br/>md.l2.updates.v1 (16 parts)"| RP["Redpanda / Kafka"]

    RP -->|"1 partition = 1 goroutine<br/>franz-go + SBE Go flyweights"| CE["ConditionalOrderEngine<br/>O(log M + K) Dual B-Trees"]
    RP -->|"md.l2.updates.v1"| TP["ConflatedTickerPlant<br/>In-Place Slot + Size-1 Signal"]
    CE -->|"orders.triggers.v1<br/>Key: order_id:source_book_seq"| EDGE["MockOrderEdge<br/>Idempotent Dedup Store"]
```

For detailed Level 1–3 architecture, threading/memory layout, and failure recovery sequence diagrams, see [docs/architecture.md](docs/architecture.md).

## Measured Benchmarks & Chaos Results

All numbers below were measured directly on this repository (Intel Core i7-11700K @ 3.60 GHz, Linux, OpenJDK 27 running Java 25 LTS bytecode with `-XX:+UseCompactObjectHeaders`, Go 1.27):

### Hot Plane (`hot-plane/`)

- **1M-Event Aeron IPC Benchmark (`./gradlew ipcLatencyBench`, unmodified `ThreadingMode.DEDICATED` `BusySpinIdleStrategy`, `NoOpLock` + idle `AgentInvoker`, `preTouchMappedMemory` + `termBufferSparseFile(false)`, `-Xlog:gc*:stdout`):**
  - Throughput: `500,006 events/s` (`2.000 s`, `0` sequence gaps, `0` `BACK_PRESSURED`, `1` `ADMIN_ACTION` term rollover)
  - Steady-State GC Pauses: `0` (`0 ms`, `UseCompactObjectHeaders 1`)
  - **Wire + Decode (`recv - actualSendNs`):** `p50 = 123 ns`, `p99 = 507 ns` (`0.51 us`), `p99.9 = 10,255 ns`, `p99.999 = 199,039 ns`, `max = 217,855 ns`
  - **End-to-End Scheduled / True CO (`recv - scheduledNs`, strict `2,000 ns` cadence, never reset):** `p50 = 160 ns`, `p99 = 2,785 ns` (`2.79 us`), `p99.9 = 24,687 ns`, `p99.999 = 290,559 ns`, `max = 300,543 ns` (tail spikes at `p99.999` reflect unpinned Linux CFS preemption across 5 busy-spinning threads on a shared workstation).
- **Gap Recovery (`GapRecoveryIntegrationTest`):**
  - Small gap (5 dropped + 3 reordered packets): `5/5` unicast NAKs served, `0` downstream gaps, bit-exact final book hash (`7ad3414a1f352c74`).
  - Large gap (250 consecutive drops): `1` TCP snapshot via buffer-live-before-snapshot, `0` missed updates, bit-exact final depth hash (`b162496b3042b0c8`).
- **Tagged MDC Flow Control (`TaggedFlowControlTest`):**
  - `100,000` L3 frames (`9.6 MB`) delivered in `42.1 ms` with a deliberately stalled untagged subscriber attached: `backpressure = 0`, `0` Archive drops, `100,000` frames replayed intact.
- **Mid-Stream Kill + `ReplayMerge` & `PersistentSubscription` (`ReplayMergeRecoveryTest`, `PersistentSubscriptionRecoveryTest`):**
  - `ReplayMerge` (UDP manual MDC): killed `BookBuilderAgent` at event `503,833` of `1,000,000`; both checkpoint-assisted (`resumePos = 42,922,976`) and byte-`0` instances reached `MERGED` with bit-exact final book hash (`684bbe0574ce63c0`) matching the uninterrupted IPC reference book.
  - `PersistentSubscription` (Aeron `1.51+` over `aeron:ipc` with `PersistentSubscriptionListener` + CnC `Counter`s): crash/restart killed at `102,323` of `200,000` (`resumePos = 9,600,000`, `isLive = true`, hash `88928d9ff845aaad`); untethered slow-consumer fallback (`tether=false`) froze subscriber for `500 ms` while healthy subscriber advanced `50,158` events, then automatically replayed from Archive (`liveLeft = 1`, `liveJoined = 2`) with bit-exact hash `88928d9ff845aaad`.
- **Archive Segment Pruning (`ArchiveSegmentPurgeTest`):**
  - `AeronArchive.purgeSegments` pruned completed 256 KB `.rec` files strictly below `ackedWatermark` (`4 -> 1` active tail segment, `newStartPos = 1,835,008`) while live-tailing replay delivered all `20,000` frames with `0` loss.
- **15s Redpanda Outage Isolation (`./gradlew kafkaOutageTest`, `BackoffIdleStrategy` CI mode):**
  - `HftProbeAgent` raw IPC p99: `1,050,623 ns` before pause vs. `1,046,015 ns` during the 15s `docker pause` (`0` gaps; ~1.05 ms baseline reflects `BackoffIdleStrategy`'s 1 ms max park period in dev/CI mode, distinct from the `BusySpinIdleStrategy` IPC benchmark above).
  - `BookBuilderAgent` Stream `2001` backpressure during 15s pause: `0`.
  - `EgressBridgeAgent`: `14,132` `Action.ABORT` calls, `0` replay restarts, bounded heap (`29 MB -> 48 MB`).
  - Post-unpause Kafka verification: `50,000` unique L1 + `50,000` unique L2 updates drained with `0` duplicates, `0` gaps, and strictly monotonic `bookSeqNum` per symbol across all 16 partitions.

### Warm Plane (`warm-plane/`)

- **Head-to-Head Conditional Order Benchmark (`go test -bench=. -benchmem ./internal/engine/...`, `50K` tick burst):**

| Standing Orders | `PriceIndexedEngine` (`O(log M + K)`) | `LinearScanEngine` (`O(N)`) | Speedup |
|---|---:|---:|---:|
| `1,000,000` | `50.15 ns/tick` (`19.94M ticks/s`, `0 B/op`, `0 allocs/op`) | `5,590,972 ns/tick` (`178.9 ticks/s`) | `~111,485x` |
| `2,000,000` | `47.17 ns/tick` (`21.20M ticks/s`, `0 B/op`, `0 allocs/op`) | `10,119,203 ns/tick` (`98.82 ticks/s`) | `~214,526x` |

  *Benchmark note (`engine_bench_test.go`): standing orders span `20,000` distinct price buckets per side (`$10..$95` sell-stops, `$105..$190` buy-stops) with ticks oscillating in `$98..$102` (`K = 0` firing so orders remain armed). `PriceIndexedEngine` runs all `50,000 ticks/op`; `LinearScanEngine` samples `100 ticks/op` because `50,000` ticks at `2M` orders (~`10.1 ms/tick`) would take ~8.4 minutes per iteration.*

- **Compound Rule Anchoring (`TestCompoundRuleAnchoringEvaluatesOnlyKCrossedCandidates`):** `10,000` standing orders, `K = 5` price-crossed -> secondary `rollingVol5m` predicate evaluated strictly `5` times.
- **Live Redpanda Rebalance Idempotency (`TestLiveRedpandaRebalanceIdempotency -race`):** `worker1` emitted `40` uncommitted triggers -> rebalance + takeover by `worker2` emitted `40` -> `MockOrderEdge` consumed `80`, suppressed `40` duplicates via `{order_id}:{source_book_seq}`, accepted `40` unique orders (`0` duplicate executions).
- **Conflated Ticker Plant 5s Slow-Client Test (`TestConflatedTickerPlantSlowClientFlatMemory5s -race`):** `1,000,000` ticks over `5.25 s` (`190,432 ticks/s`) into a `10 ms` slow client -> `992,096` ticks conflated in place, `heapBefore = 370 KB`, `heapAfter = 369 KB` (`heapDelta = -1 KB`, `peakDelta = 1 KB`), `0 allocs/op` on `Publish`.

## Architecture Decision Records

- [ADR-001: Aeron IPC, SBE Flyweights, Zero-GC Hot Path, and Media Driver Evolution](docs/adr/001-aeron-ipc-sbe-and-zero-gc-hot-path.md)
- [ADR-002: Golden Seam Egress Isolation, Tagged MDC, and Archive ReplayMerge](docs/adr/002-golden-seam-and-archive-replay-merge.md)
- [ADR-003: Price-Indexed Conditional Order Engine & Conflated Ticker Plant (Go Warm Plane)](docs/adr/003-price-indexed-conditional-orders-go-warm-plane.md)

## Quickstart

```bash
# 1. Generate Java + Go SBE flyweights from schemas/sbe/marketdata.xml & run all unit/integration tests
make test-all

# 2. Run Hot-Plane 1M-event Aeron IPC latency + zero-GC benchmark
make bench-hot

# 3. Run Warm-Plane 1M & 2M standing-order Go benchmarks (O(log M + K) vs O(N))
make bench-warm

# 4. Start Redpanda (16-partition topics) and run live chaos tests
make up
make test-kafka-outage
make test-rebalance
make down
```
