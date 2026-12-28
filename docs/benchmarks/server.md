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
