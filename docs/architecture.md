# Architecture Reference

This document maps the implemented components, threading boundaries, Aeron/Kafka wire contracts, and failure recovery sequences in `trading-marketdata-engine`.

- **Shared binary contract:** `schemas/sbe/marketdata.xml` (`sbe-tool:1.42.1`, little-endian, fixed-point `int64` ticks scale `10^-4`, generating Java flyweights in `hot-plane/build/generated/sources/sbe` and Go flyweights in `warm-plane/pkg/sbe`).
- **ADRs:** [ADR-001](adr/001-aeron-ipc-sbe-and-zero-gc-hot-path.md), [ADR-002](adr/002-golden-seam-and-archive-replay-merge.md), [ADR-003](adr/003-price-indexed-conditional-orders-go-warm-plane.md).

---

## Level 1 — Three Speed Planes & Golden Seam Overview

```mermaid
flowchart LR
    subgraph hot["Hot Plane (Java 25 LTS, Aeron 1.54.3, Agrona, SBE 1.42.1, /dev/shm)"]
        EX["ExchangeSimAgent\nMoldUDP64 udp:30100\nNAK udp:30101 / Snap tcp:30102"]
        FH["FeedHandlerAgent\nGap Recovery + SBE tryClaim"]
        HFT["HftProbeAgent\nHdrHistogram (CO-aware)"]
        ARCH["ArchivingMediaDriver\nSourceLocation.LOCAL\nRecords Streams 1002 & 2001"]
        BB["BookBuilderAgent\nReplayMerge / PersistentSub\nOrderSlab + SymbolBook"]
        BR["EgressBridgeAgent\nControlledFragmentAssembler\nAction.ABORT + purgeSegments"]

        EX -->|"MoldUDP64 udp:30100\nNAK udp:30101\nSnapshot tcp:30102"| FH
        FH -->|"Stream 1001\naeron:ipc?term-length=64m|alias=l3-ipc"| HFT
        FH -->|"Stream 1002 (Dynamic MDC)\nfc=tagged,g:101/0|control=localhost:40123"| ARCH
        ARCH -->|"ReplayMerge (manual MDC + session-id)\nor PersistentSubscription (aeron:ipc)"| BB
        BB -->|"Stream 2001\naeron:ipc?term-length=64m|alias=book-l2-ipc"| ARCH
        ARCH -->|"Stream 2002 (Archive Live-Tail Replay)\nstartReplay(ackedWatermark, NULL_LENGTH)"| BR
    end

    subgraph seam["Golden Seam (Redpanda / Kafka — 16 Partitions)"]
        L2TOPIC["md.l2.updates.v1\nPartition: symbolId % 16\nKey: aeronPos || bookSeqNum\nVal: Raw SBE L1/L2 bytes"]
        TRIGTOPIC["orders.triggers.v1\nPartition: symbolId % 16\nKey: {order_id}:{source_book_seq}\nVal: Raw SBE TriggerEvent"]
    end

    subgraph warm["Warm Plane (Go 1.27, franz-go, google/btree, Zero RxGo)"]
        CE["PartitionWorkerPool\n1 Partition = 1 Goroutine\nPriceIndexedEngine O(log M + K)"]
        EDGE["MockOrderEdge\nIdempotent Dedup Store\nseenKeys + executedOrderID"]
        TP["ConflatedTickerPlant\nIn-Place Quote Slots\nSize-1 Non-Blocking Wakeup"]

        CE -->|"Batched ProduceSync\nSBE TriggerEvent"| TRIGTOPIC
        TRIGTOPIC -->|"franz-go consumer"| EDGE
    end

    BR -->|"acks=all, idempotence=true, lz4\nmax.block.ms=50"| L2TOPIC
    L2TOPIC -->|"group: conditional-engine-v1"| CE
    L2TOPIC -->|"group: ticker-plant-v1"| TP
```

**Key Invariants:**
- `FeedHandlerAgent` never waits on slow untagged subscribers (`fc=tagged,g:101/0` + `spiesSimulateConnection(true)`), and `BookBuilderAgent` never suffers Kafka backpressure because `EgressBridgeAgent` live-tails Stream `2001` from Archive (`Stream 2002`) rather than subscribing directly to live IPC.
- Raw little-endian SBE bytes cross the Golden Seam untouched (`md.l2.updates.v1`, explicit partition `symbolId % 16`), guaranteeing strict per-symbol ordering inside each Kafka partition with zero JSON/Protobuf conversion.

---

## Level 2 — Internal Threading & Memory Architecture

### 2A. Hot Plane Zero-GC & `AERON_DIR` Seam

```mermaid
flowchart TB
    subgraph seam["Driver Lifecycle Seam (DriverConfig: AERON_DIR / EMBEDDED_DRIVER)"]
        DEV["Stage 1 (Dev / CI)\nJava ArchivingMediaDriver\nThreadingMode.DEDICATED (bench)\ntermBufferSparseFile=false"]
        PROD["Stage 2/3 (Prod / HFT — 0 Code Changes)\nExternal C Media Driver (aeronmd)\nOpenOnload (LD_PRELOAD) / DPDK (ef_vi)"]
        SHM["/dev/shm/aeron-tme\nShared Log Buffers + CnC Counters\npreTouchMappedMemory=true (bench)"]
        DEV --> SHM
        PROD -.->|"EMBEDDED_DRIVER=false"| SHM
    end

    subgraph agents["Dedicated Single-Writer AgentRunner Threads (Zero ExecutorService / Zero Locks)"]
        subgraph fhbox["FeedHandlerAgent (AgentRunner)"]
            UDP["Connected DatagramChannels\nZero-alloc read(ByteBuffer)\nFeed + NAK + Non-blocking TCP Snap"]
            RB["ReorderBuffer (256-slot primitive ring)\n+ liveSnapshotBuffer (16,384 slots)"]
            CLAIM["ExclusivePublication.tryClaim\nmaxPayloadLength() guard\nSplit BACK_PRESSURED vs ADMIN_ACTION"]
            UDP --> RB --> CLAIM
        end

        subgraph hftbox["HftProbeAgent (AgentRunner)"]
            INV["Single-Threaded Aeron Client\nuseConductorAgentInvoker(true)\nNoOpLock (invoked on idle only)"]
            HDR["FragmentAssembler + HdrHistogram\nO(1) raw recordValue()\nOff-hot-path CO correction"]
            INV --> HDR
        end

        subgraph bbbox["BookBuilderAgent (AgentRunner)"]
            RM["ReplayMerge (manual MDC + session-id)\nor PersistentSubscription (CnC Counters)"]
            SLAB["OrderSlab (Pre-Allocated Primitives)\nLong2LongHashMap + Intrusive Free List"]
            SYM["SymbolBook[] Contiguous Price Arrays\nTop-10 L2 + L1 BBO + 300s rollingVol5m"]
            CP["BookCheckpoint\nAtomic .tmp -> ATOMIC_MOVE\narchivePos + bookSeqNum + L3 Slab"]
            RM --> SLAB --> SYM
            SLAB -.->|"Periodic Checkpoint"| CP
        end

        subgraph brbox["EgressBridgeAgent (AgentRunner)"]
            CFA["ControlledFragmentAssembler\nArchive Live-Tail Replay (Stream 2002)"]
            RING["Bounded Lock-Free In-Flight Ring\nslotEndPos[] + AtomicIntegerArray\nsendGeneration ABA Guard"]
            WM["Contiguous ackedWatermark\nAtomic Checkpoint + purgeSegments()"]
            CFA --> RING --> WM
        end
    end

    SHM <--> fhbox
    SHM <--> hftbox
    SHM <--> bbbox
    SHM <--> brbox
```

**Key Invariants:**
- Every Hot-Plane agent executes on one dedicated `AgentRunner` thread with zero `ExecutorService`, zero synchronized blocks, and zero hot-loop heap allocations (`IpcLatencyZeroGcTest`: `0` steady-state GC pauses over `1M` events with `-XX:+UseCompactObjectHeaders`).
- `DriverConfig` decouples every agent from the Media Driver process via `AERON_DIR`, letting deployments move from Java `ArchivingMediaDriver` to C `aeronmd` and OpenOnload/DPDK with zero application code changes; `EgressBridgeAgent` caps Archive disk usage via `purgeSegments` strictly below `ackedWatermark`.

---

### 2B. Warm Plane Lock-Free Go Architecture

```mermaid
flowchart TB
    RP["Redpanda / Kafka\nmd.l2.updates.v1 (16 Partitions)\nPartition = symbolId % 16"]

    subgraph cond["Conditional Order Engine (warm-plane/internal/kafka + engine)"]
        POOL["PartitionWorkerPool (franz-go)\nBlockRebalanceOnPoll() + AutoCommitMarks()\nOnPartitionsAssigned / Revoked / Lost"]
        subgraph worker["partitionRunner (1 Partition = 1 Goroutine — Zero Per-Tick Mutexes)"]
            DEC["internal/codec.Decoder\nZero-Copy pkg/sbe Go Flyweights\n0 allocs/op on TopOfBookL1"]
            ENG["PriceIndexedEngine\nbuyStops: btree.BTreeG[priceBucket] (asc)\nsellStops: btree.BTreeG[priceBucket] (desc)\ndegree=32, orderIndex + ocoGroups"]
            RULES["Trading Semantics\nStop-Market vs Stop-Limit (Gap-Down)\nAtomic OCO Cancel + Compound Anchoring (K only)"]
            BATCH["Batched Trigger Flush\nReusable outRecs []*kgo.Record\nProduceSync(ctx, outRecs...)"]
            DEC --> ENG --> RULES --> BATCH
        end
        POOL -->|"Dispatches FetchTopicPartition\n(No Inter-Stage Channels)"| worker
    end

    subgraph edgebox["Order Edge (warm-plane/internal/edge)"]
        EDGE["MockOrderEdge\nConsumes orders.triggers.v1\nDedup: seenKeys[{order_id}:{source_book_seq}]\n+ One-Shot executedOrderID[order_id]"]
    end

    subgraph confl["Conflated Ticker Plant (warm-plane/internal/conflation)"]
        PLANT["ConflatedTickerPlant\nFixed O(clients * symbols) Quote Table"]
        SLOT["ClientSession\nIn-Place slots[symbolId] Overwrite (0 allocs/op)\nSize-1 Non-Blocking chan struct{} Wakeup"]
        SLOW["Slow GUI / API Client\nDrains Dirty Latest Quotes Only"]
        PLANT --> SLOT -->|"select notify <- struct{}{} / default"| SLOW
    end

    RP --> POOL
    BATCH -->|"orders.triggers.v1\nKey: {order_id}:{source_book_seq}"| EDGE
    RP --> PLANT
```

**Key Invariants:**
- Each `partitionRunner` goroutine owns its assigned `symbolId` shards, `codec.Decoder`, `PriceIndexedEngine`, and reusable `outRecs` buffer exclusively—zero RxGo, zero inter-stage Go channels, and `0 allocs/op` on `OnTick` (`47.17 ns/tick` at `2M` standing orders).
- `ConflatedTickerPlant` bounds memory strictly to `O(clients * symbols)` (`heapDelta = -1 KB`, `peakDelta = 1 KB` across `1M` ticks into a `10 ms` slow client), while `MockOrderEdge` enforces zero duplicate executions across Kafka rebalances.

---

## Level 3 — Critical Failure & Recovery Sequences

### 3A. Hot-Plane Gap Recovery & `BookBuilderAgent` Mid-Stream Kill

```mermaid
sequenceDiagram
    participant EX as ExchangeSimAgent
    participant FH as FeedHandlerAgent
    participant AR as ArchivingMediaDriver
    participant BB as BookBuilderAgent

    Note over EX,FH: Part 1 — MoldUDP64 Ingress Gap Recovery
    EX->>FH: MoldUDP64 seq 1..N (UDP 30100)
    alt Small gap (seq - expectedSeq <= 100)
        FH->>FH: Store future frames in 256-slot ReorderBuffer
        FH->>EX: Unicast NAK1 [fromSeq, count] (UDP 30101)
        EX->>FH: Retransmit missing sequences from 8192-slot history ring
        FH->>FH: Drain contiguous ReorderBuffer in strict monotonic order
    else Large gap (seq - expectedSeq > 100)
        FH->>FH: Enter SNAPSHOT_CONNECTING and buffer live UDP into liveSnapshotBuffer
        FH->>EX: Non-blocking TCP SNAP request (TCP 30102)
        EX->>FH: SNR1 (asOfSeqNum + active OrderSlab resting orders)
        FH->>AR: Emit CancelOrder(orderId=0, cancelQty=0) reset sentinel + snapshot AddOrders
        FH->>FH: Discard buffered <= asOfSeqNum and drain > asOfSeqNum monotonically
    end

    Note over FH,BB: Part 2 — BookBuilderAgent Mid-Stream Kill & ReplayMerge Recovery
    FH->>AR: Publish L3 SBE Stream 1002 (Dynamic MDC fc=tagged,g:101/0)
    AR->>BB: Stream 1002 live events + periodic BookCheckpoint
    Note over BB: BookBuilderAgent killed mid-stream (~500K of 1M events)
    FH->>AR: Continues live publishing uninterrupted (SourceLocation.LOCAL spy)
    Note over BB: Fresh BookBuilderAgent restarts
    opt BookCheckpoint exists
        BB->>BB: Load archivePosition, bookSeqNum, L3 OrderSlab, trade/vol state
    end
    BB->>AR: listRecordingsForUri(Stream 1002) -> recordingId + sessionId
    BB->>AR: ReplayMerge(manual MDC, replayChannel="aeron:udp?session-id=sessionId", startPos)
    AR->>BB: Historical replay from startPos -> ATTEMPT_LIVE_JOIN -> MERGED
    BB->>AR: Resume live Stream 1002 & publish normalized L1/L2 to Stream 2001
```

**Key Invariants:**
- Both small-gap unicast NAK recovery (`5/5` drops) and large-gap buffer-live-before-snapshot recovery (`250` consecutive drops) execute non-blockingly on `FeedHandlerAgent`'s single `AgentRunner` thread and produce bit-exact book hashes against an uninterrupted reference book.
- Pinning the recording's `session-id` on `replayChannel` lets `ReplayMerge` merge replay and live images cleanly into `MERGED` (zero gaps, zero duplicates); over `aeron:ipc`, `withPersistentSubscription` with `tether=false` provides equivalent bit-exact recovery plus automatic slow-consumer fallback.

---

### 3B. 15s Redpanda Outage Isolation & Go Consumer Rebalance Idempotency

```mermaid
sequenceDiagram
    participant HFT as HftProbeAgent
    participant BB as BookBuilderAgent
    participant AR as Archive (Stream 2001)
    participant BR as EgressBridgeAgent
    participant RP as Redpanda (md.l2 / triggers)
    participant W1 as Go Worker 1
    participant W2 as Go Worker 2
    participant EDGE as MockOrderEdge

    Note over HFT,RP: Part 1 — 15-Second Redpanda Outage Isolation
    Note over RP: docker pause tme-redpanda (15s)
    loop Continuous Hot-Plane publishing during 15s pause
        BB->>AR: tryClaim L1/L2 to Stream 2001 (0 BACK_PRESSURED)
        HFT->>HFT: Poll Stream 1001 IPC (p99 flat, 0 gaps)
        AR->>BR: Live-tail replay Stream 2002
        BR-->>AR: inFlight >= maxInFlight -> Action.ABORT (cursor held, heap flat)
    end
    Note over RP: docker unpause tme-redpanda
    BR->>RP: Drain Archive backlog (acks=all, idempotence=true, lz4)
    RP-->>BR: Partition ACKs advance contiguous ackedWatermark
    BR->>AR: purgeSegments() below ackedWatermark

    Note over RP,EDGE: Part 2 — Go Consumer Rebalance & Trigger Idempotency
    RP->>W1: PollFetches (CommitOffsets=false simulating pre-commit crash)
    W1->>RP: Batched ProduceSync TriggerEvents (Key: {order_id}:{source_book_seq})
    Note over W1,W2: Worker 2 joins consumer group -> rebalance -> Worker 1 exits uncommitted
    RP->>W2: OnPartitionsAssigned -> replay from uncommitted offset 0
    W2->>RP: Re-emit TriggerEvents with identical Key: {order_id}:{source_book_seq}
    W2->>RP: MarkCommitRecords + CommitMarkedOffsets (AutoCommitMarks)
    RP->>EDGE: Deliver all raw TriggerEvents (originals + rebalance duplicates)
    EDGE->>EDGE: Dedup via seenKeys[{order_id}:{source_book_seq}] + executedOrderID[order_id]
    Note over EDGE: 0 duplicate executions (40 unique accepted, 40 duplicates suppressed)
```

**Key Invariants:**
- Because `EgressBridgeAgent` tails Stream `2001` from Archive rather than live IPC, `Action.ABORT` during a 15-second Redpanda pause isolates `BookBuilderAgent` (`0` backpressure) and `HftProbeAgent` (`1,050,623 ns` before vs. `1,046,015 ns` during) while draining `100%` of updates with `0` gaps on recovery.
- Deterministic trigger keys `{order_id}:{source_book_seq}` derived strictly from immutable order ID and Kafka `bookSeqNum` guarantee `0` duplicate executions at `MockOrderEdge` across uncommitted crashes and Kafka consumer group rebalances.
