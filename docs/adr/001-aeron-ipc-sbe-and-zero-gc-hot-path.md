# ADR-001: Aeron IPC, SBE Flyweights, Zero-GC Hot Path, and Media Driver Evolution

- **Status:** Accepted
- **Date:** 2026-12-11

## Context

The Hot Plane ingests exchange MoldUDP64 market data, normalizes L3 order events into SBE, maintains an L3 order book, and delivers sub-microsecond local IPC quotes to HFT consumers while feeding normalized L1/L2 book updates to the Go Warm Plane. Standard JVM patterns—thread pools (`ExecutorService`), blocking queues, boxed maps (`HashMap<Long, Order>`), JSON/Protobuf serialization, and embedded network I/O—trigger Young/Full GC pauses and kernel context switches that ruin p99.9 and p99.999 tail latency.

We also need a clean boundary between application logic and the Aeron Media Driver so local development runs out-of-the-box in Java while production deployments can upgrade to out-of-process C drivers and kernel bypass without touching application code.

## Decision

### 1. Runtime & JVM Baseline (Java 25 LTS)
- Compile Hot-Plane bytecode to **Java 25 LTS** (`--release 25`) via Gradle Wrapper `9.9.1`.
- Pass these JVM flags across tests, `JavaExec`, and distribution launch scripts:
  - `-XX:+UseCompactObjectHeaders` (JEP 519): shrinks object headers to 64 bits, reducing heap footprint and improving CPU cache density for non-hot-loop structures.
  - `--sun-misc-unsafe-memory-access=allow` and `--add-opens=java.base/jdk.internal.misc=ALL-UNNAMED`: required by Agrona/Aeron off-heap direct buffer operations on Java 25+.

### 2. Deterministic Single-Writer Execution (`Agent` + `AgentRunner`)
- Every Hot-Plane service (`ExchangeSimAgent`, `FeedHandlerAgent`, `BookBuilderAgent`, `HftProbeAgent`, `EgressBridgeAgent`) implements `org.agrona.concurrent.Agent` (`doWork()` duty cycle) scheduled on a dedicated thread via `AgentRunner`.
- Idle strategy is configurable via `IdleStrategies`: `BusySpinIdleStrategy` for benchmarks, `BackoffIdleStrategy` for dev/CI.
- Benchmark mode enables `MediaDriver.Context.termBufferSparseFile(false)` and `Aeron.Context.preTouchMappedMemory(true)` so `/dev/shm` term pages are pre-faulted upfront. Dedicated HFT loops can attach via `DriverConfig.newSingleThreadedAeronContext()` (`useConductorAgentInvoker(true)` + `NoOpLock.INSTANCE`), invoking `conductorAgentInvoker().invoke()` only on idle polls to eliminate background conductor threads and client locks.
- Observability uses `|alias=...` channel labels, non-blocking `availableImageHandler`/`unavailableImageHandler`, CnC-backed `CountedErrorHandler`, and split `BACK_PRESSURED` vs. `ADMIN_ACTION` counters plus `maxPayloadLength()` guards (with fragmented `offer()` fallback on `BookBuilderAgent`).
- Zero `ExecutorService`, zero synchronized blocks, and zero ad-hoc locks on the hot path.
- UDP ingress binds and connects `DatagramChannel` so `read(ByteBuffer)` reuses a single direct `ByteBuffer` without allocating a per-packet `InetSocketAddress`.

### 3. Zero-Copy Binary Contract (`sbe-tool:1.42.1`)
- `schemas/sbe/marketdata.xml` defines all L3 ITCH, L1/L2 normalized book, and trigger messages using little-endian fixed-point `int64` ticks (`10^-4`) and integer `int64` lots.
- `FeedHandlerAgent` publishes directly into Aeron term buffers via `ExclusivePublication.tryClaim(length, bufferClaim)`, wrapping the SBE flyweight directly over `bufferClaim.buffer()` at `bufferClaim.offset()`. Zero intermediate `byte[]` copies.
- The same schema generates zero-allocation Go flyweights (`-Dsbe.target.language=Golang -Dsbe.go.generate.generate.flyweights=true`) into `warm-plane/pkg/sbe/`, verified bit-for-bit by a Java-to-Go golden fixture test.

### 4. Locked Transport & Backpressure Configuration
- **Stream 1001 (`aeron:ipc?term-length=64m`):** Direct `/dev/shm` IPC from `FeedHandlerAgent` to local HFT subscribers (`HftProbeAgent`), bypassing the kernel network stack.
- **Stream 1002 (`aeron:udp?control-mode=dynamic|control=localhost:40123|fc=tagged,g:101/0|term-length=64m`):** Recorded via `SourceLocation.LOCAL` with `spiesSimulateConnection(true)`. Setting `minGroupSize = 0` (`g:101/0`) lets the local in-process Archive spy record without blocking live UDP delivery to untagged `BookBuilderAgent` subscribers, while keeping `gtag=101` available for remote tagged receivers.
- **Stream 2001 (`aeron:ipc?term-length=64m`):** Recorded locally via `SourceLocation.LOCAL` so `EgressBridgeAgent` consumes via an Archive live-tailing replay rather than subscribing directly to IPC. Returning `Action.ABORT` during a 15-second Kafka outage pauses only the Archive replay session and never backpressures `BookBuilderAgent`.

### 5. Decoupled Media Driver & 3-Stage Kernel-Bypass Evolution Path
Application agents never instantiate or own a `MediaDriver`. `DriverConfig` reads `AERON_DIR` (or `-Daeron.dir`, defaulting to `/dev/shm/aeron-tme`) and `EMBEDDED_DRIVER=true|false`. We intentionally do not mock DPDK or kernel bypass in Java/Docker because loopback interfaces never traverse a physical NIC and `aeron:ipc` already bypasses the kernel socket layer via `/dev/shm`.

This decoupling supports a 3-stage operational evolution with **zero application code changes**:

| Stage | Environment | Media Driver & Transport | Latency / Isolation Profile |
|---|---|---|---|
| 1 | Dev / Single-Host (this repo) | Embedded/local Java `ArchivingMediaDriver` (`ThreadingMode.DEDICATED` for benchmarks) + `aeron:ipc` / UDP loopback | Sub-microsecond local IPC; zero external binaries |
| 2 | Standard Cross-Host Production | Standalone **C Media Driver** (`aeronmd`) out-of-process via shared `AERON_DIR` (`EMBEDDED_DRIVER=false`) | Network I/O isolated completely from JVM GC pauses |
| 3 | Co-located HFT Production | C Media Driver with **OpenOnload (`LD_PRELOAD`)** on Solarflare NICs or **Aeron Premium (DPDK / `ef_vi`)** | `<15 us` cross-host p99; eliminates kernel syscalls, socket buffer copies, and softirq jitter |

## Consequences

- Steady-state Hot-Plane loops produce `0` heap allocations and `0` GC pauses under 1M-event bursts.
- Moving from single-host dev to out-of-process C `aeronmd` or kernel-bypass NICs is purely a deployment change (`EMBEDDED_DRIVER=false` + pointing `AERON_DIR` at `/dev/shm/aeron`).
- Containerized runs require `shm_size: '1gb'` (configured in `docker-compose.yml`) so `/dev/shm` accommodates Aeron term buffers without `SIGBUS`.
