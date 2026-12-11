# ADR-002: Golden Seam Egress Isolation, Tagged MDC, and Archive ReplayMerge

- **Status:** Accepted
- **Date:** 2026-12-11

## Context

The Hot Plane must keep publishing normalized L3 and L1/L2 market data at deterministic latency regardless of downstream failures:
1. A slow or stalled downstream subscriber on UDP must not backpressure `FeedHandlerAgent`.
2. Killing or deploying `BookBuilderAgent` mid-stream must recover the exact L3/L2 book with zero gaps and zero duplicates.
3. A prolonged Kafka/Redpanda outage (15+ seconds) must never backpressure `BookBuilderAgent` or perturb `HftProbeAgent` IPC latency, while still delivering every normalized L1/L2 update to Kafka once the broker returns.

## Decision

### 1. Tagged MDC (`fc=tagged,g:101/0`) + Local Archive Spy
- `FeedHandlerAgent` publishes clean post-gap-recovery L3 SBE on Stream `1002`:
  `aeron:udp?control-mode=dynamic|control=localhost:40123|fc=tagged,g:101/0|term-length=64m`.
- `ArchivingMediaDriver` runs with `spiesSimulateConnection(true)` and records Stream `1002` via `SourceLocation.LOCAL`. Because a local spy reads `/dev/shm` directly without emitting UDP Status Messages carrying `gtag=101`, `minGroupSize` is set to `0` (`g:101/0`) so untagged live UDP subscribers (`BookBuilderAgent`) receive frames immediately while `gtag=101` stays available for remote critical receivers.
- Slow or stalled untagged subscribers are excluded from tagged flow control and cannot stall `FeedHandlerAgent`.

### 2. Official `ReplayMerge` with Pinned `session-id` & Checkpointing
- `BookBuilderAgent` discovers Stream `1002`'s active `(recordingId, sessionId)` via `AeronArchive.listRecordingsForUri(...)`, subscribes on a manual MDS channel (`aeron:udp?control-mode=manual`), and constructs `io.aeron.archive.client.ReplayMerge` with:
  - `replayChannel = "aeron:udp?session-id=" + sessionId`
  - `replayDestination = "aeron:udp?endpoint=localhost:0"`
  - `liveDestination = "aeron:udp?endpoint=localhost:0|control=localhost:40123"`
- Pinning the recording's exact `session-id` on `replayChannel` ensures the replay image and live MDC image share the same session so `ReplayMerge` transitions cleanly through `ATTEMPT_LIVE_JOIN` to `MERGED` without stalling.
- `BookCheckpoint` optionally persists `(archivePosition, bookSeqNum, lastSeqNum, trade/volume metadata, active L3 orders)` atomically via `.tmp` + `ATOMIC_MOVE`. On restart, `ReplayMerge` resumes from `archivePosition` rather than byte `0`.
- `BookBuilderAgent` also provides an Aeron `1.51+` `withPersistentSubscription(...)` factory backed by `io.aeron.archive.client.PersistentSubscription` (polling the raw fragment handler directly without `FragmentAssembler`), enabling archive-to-live recovery directly over `aeron:ipc` with built-in slow-consumer fallback (`PersistentSubscriptionRecoveryTest`: killed at `126,836` of `200,000`, resumed at byte `9,600,000`, reached `isLive=true` with bit-exact hash `88928d9ff845aaad`).

### 3. Golden Seam: Stream 2001 Archive Live-Tailing Replay + `Action.ABORT`
- Subscribing `EgressBridgeAgent` directly to live `aeron:ipc` Stream `2001` would cause `Action.ABORT` during a 15-second Kafka outage to fill `term-length / 2` (32 MB) and backpressure `BookBuilderAgent`.
- Instead, `ArchivingDriverMain` records Stream `2001` (`aeron:ipc?term-length=64m`) via `SourceLocation.LOCAL`, and `EgressBridgeAgent` consumes it through an Archive live-tailing replay (`startReplay(recordingId, ackedWatermark, AeronArchive.NULL_LENGTH, "aeron:ipc?term-length=64m", 2002)`).
- `EgressBridgeAgent` polls via `ControlledFragmentAssembler` with a bounded lock-free in-flight ring (`maxInFlight`), `max.block.ms=50`, `acks=all`, `enable.idempotence=true`, `compression.type=lz4`, and `linger.ms=1`:
  - When `inFlight >= maxInFlight`, `TimeoutException` triggers, or a Kafka callback flags a delivery failure, `onFragment` returns `ControlledFragmentHandler.Action.ABORT`, holding the replay cursor with flat heap while Stream `2001` continues recording to Archive uninterrupted.
  - `ackedWatermark` advances strictly contiguously as the head of the in-flight ring receives Kafka ACKs across partitions, and persists atomically to disk.
  - On non-retriable or `delivery.timeout.ms` failures, `EgressBridgeAgent` bumps `sendGeneration` (ignoring stale callbacks), stops the replay session, and restarts `startReplay` from `ackedWatermark` (strict at-least-once; downstream consumers deduplicate idempotently).

### 4. Kafka Partitioning vs. Deterministic Key
- `EgressBridgeAgent` routes `ProducerRecord` explicitly to partition `symbolId % 16` so all updates for a given symbol stay strictly ordered inside a single Kafka partition—enabling lock-free `1 partition = 1 goroutine` consumption in Go (`franz-go`) with zero inter-stage channels.
- The 16-byte big-endian record key stores `(aeronPosition || bookSeqNum)` (mirrored in `x-aeron-pos` and `x-aeron-seq` headers) for deterministic sequence tracking and auditing, while the value carries raw SBE bytes with zero JSON/Protobuf conversion.

## Verification Evidence (Phase 2 & Phase 3)

- **Tagged MDC (`TaggedFlowControlTest`):** 100,000 L3 frames (9.6 MB) delivered in `42.1 ms` with a deliberately stalled untagged subscriber attached; `backpressure=0`, healthy `gtag=101` received `100,000` (`gaps=0`), Archive replayed `100,000` (`0` drops).
- **Mid-Stream Kill + `ReplayMerge` (`ReplayMergeRecoveryTest`):** Killed `BookBuilderAgent` at event `503,833` of `1,000,000`; both checkpoint-assisted (`cpResumePos=42,922,976`) and byte-`0` instances reached `MERGED` with bit-exact final L2/L3 book hash (`684bbe0574ce63c0`) matching the uninterrupted IPC reference book.
- **15s Redpanda Pause (`KafkaOutageIsolationTest`):** Paused `tme-redpanda` for `15 s` mid-stream over `50,000` L3 events (`100,000` L1+L2 updates):
  - `HftProbeAgent` raw IPC p99: `1,050,623 ns` before pause vs. `1,046,015 ns` during pause (`gaps=0`).
  - `BookBuilderAgent` Stream `2001` backpressure during pause: `0`.
  - `EgressBridgeAgent`: `14,132` `Action.ABORT` calls, `0` replay restarts, heap bounded (`29 MB -> 48 MB`).
  - Kafka post-unpause drain: `50,000` unique L1 + `50,000` unique L2, `0` duplicates, `0` gaps, strictly monotonic `bookSeqNum` per symbol across all 16 partitions.
