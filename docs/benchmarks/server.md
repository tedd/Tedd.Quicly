# Server & Core — Adaptive L3-Aware Sharding and Hot-Path Optimizations (2026-12-28)

Multi-pass DotNetLab campaign (`79fe250` → `deb25dd`) covering `Tedd.Quicly.Server` and `Tedd.Quicly.Core`.
Method: EventPipe CPU/allocation/contention profiling, Tier 1 x64 JIT disassembly scorecards, paired fresh-process
10-block confirmatory comparisons (`mode="confirmatory"`, `quiet_gate: { enabled: true, affinity_mode: "none" }`),
and dedicated L3 placement, load-transition, restricted-affinity, and loaded-host contention harnesses.

## Hardware & Runtime

```
Host:    AMD Ryzen 9 5950X 3.40 GHz, Windows 11 25H2
Cores:   16 physical cores / 32 logical threads (SMT enabled)
L3/LLC:  2 domains (CCDs), 32 MiB each
           L3[0]: Group 0, Logical 0x0000FFFF (16T), Physical 0x00005555 (8C)
           L3[1]: Group 0, Logical 0xFFFF0000 (16T), Physical 0x55550000 (8C)
Runtime: .NET 11.0.1 & .NET 10.0.16 (X64 RyuJIT AVX2)
```

## Summary of Retained Passes

1. **`CpuTopology` & `AdaptiveShardExecutor` (`dff6808`, `fac28a6`, `01aa4d4`) — `[PAR-05b]`**
   * NativeAOT-compatible (`[LibraryImport]`) topology discovery via `GetLogicalProcessorInformationEx(RelationCache + RelationProcessorCore)` on Windows and `/sys/devices/system/cpu/cpu*/cache/` on Linux, intersected with `ProcessAffinityMask`.
   * Confines shard workers to the **last L3 domain** when `BitOperations.PopCount(mask) >= shardCount`, preferring physical cores first to avoid Core 0 DPCs and cross-CCD Infinity Fabric bouncing.
   * Proportional multi-L3 spillover when `shardCount > lastL3.LogicalThreadCount` (e.g. 24 shards split 12 on `L3[1]` + 12 on `L3[0]` avoiding Core 0), preventing 16+8 barrier straggler skew.
   * Dynamic worker scaling from work-equivalent poll/flush load with wave capping, affinity hysteresis, and co-tenant contention relaxation driven by worker straggler skew (`minWorkerTicks` vs `maxWorkerTicks`).
2. **Dense Per-Shard SoA & AVX2 SIMD Deadline Scans (`e3de90e`) — `[ALG-04][PAR-01][SIMD-01/03/06]`**
   * Dense per-shard SoA peer/deadline arrays, `Vector256<long>` SIMD deadline scans, dense zero-false-sharing `SendShared`, and `_admittedLock` concurrency fix.
3. **Batched Lease Returns & Hardware-Adaptive `SlabAllocator` (`8bedad2`, `a2ab481`, `f3b5a26`) — `[MEM-02][MEM-08][PAR-01][PAR-02][JIT-01/02/03b]`**
   * `[ThreadStatic]` `BufferLease[32]` batched receive-lease returns grouped by `(ClassIndex, Shard)` + empty-poll early-out + batched `CompleteCoalescedMembers` via `ReturnMany`.
   * `SlabAllocatorOptions.DefaultFreeListShards = Clamp(RoundUpToPowerOf2(ProcessorCount >> 1), 8, 32)`, compact `_blockSizes[]`, single-lookup `TryRentWithPointer`, zero-bounds-check `ReturnMany`, and non-empty `t_shardSlot` migration on steal.
4. **Core Tier 1 Codegen Shrinking & Hot `SendEntry` Metadata (`5009e4a`, `8530337`) — `[MEM-08][JIT-03b]`**
   * `[NoInlining]` on `QuiclyPeer.PollAt` shrank `QuiclyServer.PollShardMarked` Tier 1 x64 from **8 857 B → 3 039 B (−65.7 %)** and prolog zeroing **120 B → 24 B**; added idle guards in `PollAt`/`RunTimers` and `StreamTable.HasMidMessage`.
   * `SendEntry.InternalFlags` (`HasLease`/`HasShared`) in reserved byte `[FieldOffset(12)]`, `SendEntryTable.TryAllocateForPeer` skipping 9 cold side-table writes per `Admit`, and flag-guarded `PeerCore.ReleasePayload` (`fgCalledCount` **531 456 → 59 648, −88.8 %**, prolog zeroing **40 B → 0 B**).

Rejected & reverted experiments: longer hybrid-signal spin ceiling (`+22–40 %` regression) and `SharedLeaseTable` TLS check in broadcast dispatch (`+1.9 %` on `server.broadcast-512`).

## 10-Block Confirmatory Results (`79fe250` → `deb25dd`, `affinity_mode: "none"`)

| Scenario | Baseline (`79fe250`) | Current (`deb25dd`) | Speedup | Thread CPU cycles | Alloc delta | Notes |
|---|---:|---:|---:|---:|---:|---|
| `server.burst-512` | 7.48 ms | **2.41 ms** | **3.11×–3.45×** | −69.6 % | 0 B | `p=5.09e-5`, zero overlap; server-only ~12–16× faster |
| `server.sparse-1024` | 0.947 ms | **0.549 ms** | **1.73×** | −42.1 % | 0 B | `p=0.000334` |
| `server.broadcast-512` | 1.642 ms | **0.842 ms** | **1.95×** | −44.1 % | −79 B/op | `p=0.0219` |
| `server.dense-64` | 0.794 ms | **0.573 ms** | **1.39×–1.49×** | −28.3 % | 0 B | `p=0.0132`; faster than manual 4-shard baseline |
| `core.slab-mt-16` | 17.34 µs | **10.52 µs** | **1.65×** | — | 0 B | `p=4.79e-7`, zero overlap |
| `core.ordered64-e2e` | 141.37 µs | **63.41 µs** | **2.23×–2.61×** | −54.8 % | 0 B | Auto-settle warmed; 92.4 % now in `SimulatedTransport.CopySegments` |
| `core.packed64-e2e` | 26.45 µs | **22.69 µs** | **1.17×** | −14.0 % | 0 B | `p=0.00715` (4.41M msgs/s single-threaded) |
| `server.msquic-16` | 485.6 µs | **431.9 µs** | **1.12×** | −10.4 % | 0 B | Real MsQuic loopback |
| `server.msquic-rtt-1` | 125.4 µs | **125.8 µs** | **1.00×** | — | 0 B | OS loopback UDP/MsQuic RTT floor |

## EventPipe Hotspot Diff (`server.burst-512`)

* `SlabAllocator.PushSlow`: **−96.45 %** (`184.2 → 6.5 samples/s`)
* `QuiclyPeer.DispatchReceived`: **−96.72 %** (`64.1 → 2.1 samples/s`)
* `RunTimers`: **−72.85 %**
* `DrainPongs` / `RetrySendWaiters` / `FlushAll` / `PollSlot` / `PollWord`: **−100 %** (eliminated from profile)
* Remaining CPU in `server.burst-512` is >80 % benchmark harness (`DirectTransport.SendDatagram` `ZeroMemoryNative` + `Parallel.For`) and Windows `QueryPerformanceCounter` (`MonotonicClock.NowMicros`).

## Round 2: Fast Clocks & L3-Ordered MsQuic Execution (`a7a1a0a` → `2826434`, 2026-12-29)

Follow-up DotNetLab campaign eliminating the per-packet `QueryPerformanceCounter` hotspot identified in Round 1 and tuning MsQuic's execution/datapath configuration and send fast paths (`3828075`, `3b38575`, `2826434`):

5. **Coarse & Wave-Cached Clocks + Shard QPC Sampling (`3828075`) — `[ALG-06][JIT-03b][PAR-10]`**
   * `CoarseMonotonicClock` (`QueryInterruptTime` `[SuppressGCTransition]` on Windows / `clock_gettime(CLOCK_MONOTONIC_COARSE)` on Linux / `TickCount64` fallback): **`3.50 ns/call` vs `30.41 ns/call` QPC (8.7× faster, 0 B alloc)**, epoch-locked `≤ MonotonicClock.Instance`, 128B-isolated cache struct. Used automatically for non-control data-plane receive timestamps when `Clock` is `MonotonicClock` (`PeerOptions.ExactReceiveTimestamps` opt-out; Control Ping/Pong stays exact; `VirtualClock` untouched).
   * `CachedClock`: **`0.58 ns/call` `Volatile.Read` (52× faster, 0 B alloc)**, auto-refreshed once per `QuiclyServer.PollAll`/`FlushAll` wave when configured on `ServerOptions.PeerOptions.Clock`.
   * `AdaptiveShardExecutor`: skips QPC worker timing on spilled and relaxed waves, sampling 1-in-4 on steady confined waves.
6. **L3-Ordered `MsQuicExecutionConfig`, Partition Open & Send Fast Paths (`3b38575`, `2826434`) — `[PAR-05b][JIT-01/03b]`**
   * `MsQuicExecutionConfig.CreateAdaptive` (`QUIC_PARAM_GLOBAL_EXECUTION_CONFIG`, NativeAOT `[LibraryImport]` Windows/Linux topology probe) auto-applied before first `RegistrationOpen` via `MsQuicApi.AutoConfigureExecution` / `TryConfigureExecution`.
   * Default safe posture: **all physical performance cores excluding Core 0**, ordered with `L3[0]` physical P-cores first (`[2, 4, 6, 8, 10, 12, 14, 16, 18, 20, 22, 24, 26, 28, 30]` on dual-CCD 16C/32T), OS ideal-processor hints (`Flags = NONE`, no hard-affinity starvation under co-tenant load), `PollingIdleTimeoutUs = 250` µs, safe no-op fallback on tiny/constrained hosts (`< 4` physical cores or `≤ 2` allowed logical CPUs).
   * Dedicated single-tenant servers may opt into `affinitize: true` (and/or `singleL3DomainOnly: true`).
   * Added `MsQuicConnection(registration, partitionIndex, events)` (`ConnectionOpenInPartition` on MsQuic 2.5+) and `MsQuicTransport` single-segment send fast paths, cached native send function pointers, pre-validated `SendDatagramUnchecked`/`SendUnchecked`, and cold `[DoesNotReturn]` throw helpers (keeping ADR 0002: no `[SuppressGCTransition]` on MsQuic API calls).

### Round 2 Confirmatory Results (`a7a1a0a` → `2826434`, 10-block paired fresh-process, `affinity_mode: "none"`)

| Scenario | `v0.2.6` (`a7a1a0a`) | Round 2 (`2826434`) | Speedup / Delta | Thread CPU cycles | Alloc delta | Evidence |
|---|---:|---:|---:|---:|---:|---|
| `server.msquic-rtt-1` (64 B real MsQuic RTT) | 111.18 µs | **74.03 µs** | **1.50×–1.52× (−34.0 %)** | −33.3 % | 0 B | `p=1.74e-5`, SNR 8.2 (`build-cmp-49e127fe...`) |
| `server.msquic-64` (64 peers, real MsQuic) | 950.2 µs | **912.6 µs** | **−3.5 %** (`1.20×` in probe) | −1.1 % | 0 B | Zero regression (`build-cmp-95c3a988...`; probe `1 990 → 1 656 µs`) |
| `server.msquic-16` (16 peers, real MsQuic) | 889.5 µs | **859.9 µs** | **−1.9 %** (`1.05×` in probe) | −3.4 % | 0 B | Zero regression (`build-cmp-95c3a988...`; probe `1 107 → 1 050 µs`) |
| `server.msquic-stream64k` (64 KiB stream) | 11.56 ms | **11.59 ms** | **−0.8 % geom** (`+10.4 %` in probe) | −0.7 % | 0 B | Probe `168.9 → 186.5 MiB/s` (`build-cmp-fed57fa4...`) |
| `server.burst-512` (512 peers, 32 shards) | 2.65 ms (1.61 ms scr) | **2.31 ms (1.47 ms scr)** | **−6.1 % to −11.7 %** | −10.2 % | 0 B | Pass 6 screen `p=0.002` + 10-block (`build-cmp-af6aaf7d...`) |
| `server.dense-64` (64 active peers) | 777.6 µs | **599.8 µs** | **−18.5 %** | −16.7 % | 0 B | `build-cmp-af6aaf7d...` |
| `core.ordered64-e2e` / `core.packed64-e2e` | 115.6 / 95.3 µs | **91.9 / 94.3 µs** | **−16.5 % / −2.2 %** | −19.5 / −3.2 % | 0 B | Zero regression (`build-cmp-7c331801...`) |
| Clock read (`Monotonic` → `Coarse` / `Cached`) | 30.41 ns | **3.50 ns / 0.58 ns** | **8.7× / 52×** | — | 0 B | Standalone microbenchmark |

### Rejected Round 2 Experiments
* **`ReservedRioEnabled` (MsQuic RIO):** threw access violation (`0xC0000005`) inside `msquic.dll` 2.5.12 on Windows 11 Schannel — rejected.
* **Single-L3 7-core MsQuic default:** regressed `server.msquic-64` by `+69.9 %` (`p=0.0184`, `build-cmp-06c0b699...`) and cut `Stream64K` to `85 MiB/s` due to 4.5× fewer partitions than stock MsQuic — replaced by all-physical non-Core-0 L3-ordered default (`15` partitions on 16C/32T).
* **Hard `AFFINITIZE` by default:** collapsed under co-tenant host CPU load when Windows could not migrate polling threads off occupied cores — kept as an opt-in (`affinitize: true`) for dedicated bare-metal servers where it measured **50.5–58.8 µs RTT p50 (2.45×–2.85×)** and **272–282 MiB/s Stream64K (+78–85 %)**.

## L3 Placement Contrast, Spillover, Dynamic Transitions & Contention

### 16 Shards · 256 Peers (`PlacementBench`)

| Placement policy | Median (p50) | p95 | p99 | Throughput | Relative |
|---|---:|---:|---:|---:|---|
| Core 0 / `L3[0]` (`0x0000FFFF`) | 5.434 ms | 41.91 ms | 46.86 ms | 0.75M msgs/s | Core 0 DPC stalls |
| OS unpinned | 4.835 ms | — | 7.513 ms | 0.85M msgs/s | Cross-CCD coherence bouncing |
| Last-L3 logical (`L3[1]`, `0xFFFF0000`) | 2.309 ms | — | 3.933 ms | 1.77M msgs/s | 2.09× faster, 11.9× lower p99 vs Core 0 |
| **Adaptive default (last-L3 + hysteresis)** | **2.060 ms** | — | **3.280 ms** | **1.99M msgs/s** | **2.35× faster than unpinned, 14.3× lower p99 vs Core 0** |

### Scaling, Restricted Affinity & Dynamic Adaptation

* **24 shards · 384 peers (proportional multi-L3 spillover):** masks `[G0:0xFFFF0000, G0:0xFFFC]` achieve **`p50 = 1.607 ms`** vs unpinned `p50 = 3.030 ms` (**1.89× faster**).
* **32 shards · 512 peers:** **4.80–4.91M msgs/s**.
* **Restricted 4-CPU `ProcessAffinityMask = 0x0F`:** discovered `Logical=4, Physical=2, L3Domains=1`; `SelectShardPlacement(4)` confines to `[0xF]`; `SelectShardPlacement(8)` (`PopCount < shardCount`) falls back to `[0xE]` avoiding Core 0 (`1.61M msgs/s`).
* **Load transitions & hysteresis:** 64 active peers → 10 workers confined to `L3[1]`; 512 active peers → 32 workers with multi-L3 spillover; brief 8-tick dip (< hysteresis 16) → `0` affinity updates; sustained cool-down → contracts cleanly to 3 physical-core workers on `L3[1]`.
* **Loaded-host co-tenant contention:** with 8 busy CPU burners pinned to `L3[1]` (`0xFFFF0000`), `AdaptiveShardExecutor.UpdateContentionAdaptation` detected worker straggler skew and relaxed placement (`Relaxed = true`).

## Autonomous Coordinator & High-Resolution Flush-Window Precision (2026-12-29)

To support bounded sub-tick flush windows (`ChannelOptions.FlushWindowMicros`, `SendMode.Windowed`,
`HoldUntilFlushWindow`) and zero-poll-loop autonomous servers (`ServerShardOptions.AutonomousCoordinator = true`)
without mutating process-wide Windows timer resolution (`timeBeginPeriod`), `HybridShardSignal.WaitUntilMicros`
combines a <500 µs spin with a NativeAOT `[LibraryImport("kernel32.dll")]` `CREATE_WAITABLE_TIMER_HIGH_RESOLUTION`
waitable timer and a manual-reset Win32 event (`WaitForMultipleObjects`).

Measured across **5 fresh-process runs × 50 samples each** on AMD Ryzen 9 5950X, Windows 11 Pro 25H2 (default
15.6 ms system timer tick), .NET 11.0.1:

| Measurement (2.0 ms target flush window) | p50 (min–max across 5 runs) | p95 | p99 | Notes |
|---|---:|---:|---:|---|
| Standard .NET `ManualResetEventSlim.Wait(2)` | **15,557 µs** (15,537–15,566 µs) | 16,121 µs | 16,168 µs | Quantized to Windows 15.6 ms system tick (+13.56 ms overshoot) |
| **`QuiclyServer` `AutonomousCoordinator` + 2 ms `HoldUntilFlushWindow` (end-to-end real MsQuic loopback)** | **2,383 µs** (2,280–2,504 µs) | **2,530 µs** | **2,581 µs** | **6.5× closer to 2.0 ms target (−84.7 % overshoot)**, includes real QUIC loopback RTT + high-res waitable timer, no `timeBeginPeriod` |

In the same 5-run campaign, full `QuiclyServer` `AdaptiveAutonomous` + `AutonomousCoordinator = true` reliable ordered
RPCs (`SendRequestAsync(..., SendOptions.Immediate)` + `Respond(..., SendOptions.Immediate)`) measured **93.4 µs p50**
(62.0–98.9 µs; **76.2 µs** bare-metal `affinitize: true`) over real MsQuic loopback (see
[msquic-transport.md](msquic-transport.md) §7).
