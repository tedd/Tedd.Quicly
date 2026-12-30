# Tedd.QUICLY

Efficient game communication protocol and library for .NET, built directly on QUIC (MsQuic).

Project site: [tedd.no/Tedd.Quicly](https://tedd.no/Tedd.Quicly/) · Documentation: [tedd.no/Tedd.Quicly/docs.html](https://tedd.no/Tedd.Quicly/docs.html)

QUICLY gives a game the transport primitives it actually needs — on one UDP port, with one API:

| Need | Channel mode | Under the hood |
|---|---|---|
| positions, aim, animation state at 20–120 Hz | `UnreliableSequenced` | QUIC DATAGRAM + serial sequence numbers, newest wins |
| bullets, hit markers, one-shot lossy events | `UnreliableUnordered` | QUIC DATAGRAM |
| RPCs, chat, inventory, matchmaking | `ReliableOrdered` | one persistent QUIC stream per channel |
| independent reliable events (no head-of-line blocking) | `ReliableUnordered` | one QUIC stream per flush group |
| "the latest value must eventually arrive" state | `ReliableLatest` | versioned datagrams + acks + retries |
| files, assets, world snapshots — any size | `Bulk` | low-priority streams, chunked, checksummed per range, resumable |

Design goals: zero allocations and no locks on the hot path, data-oriented (struct arrays, cache locality),
explicit buffer ownership (zero-copy send from your own buffers, receive straight into memory you choose),
a 1–6 byte application header, an opt-in WebTransport-over-HTTP/3 carrier so a browser can speak the same
protocol, and an HTTP/1.1 server that obtains its own certificates from any ACME CA (Let's Encrypt, ZeroSSL,
Buypass, Google Trust Services, …).

* [Capabilities & tuning guide](docs/CAPABILITIES.md) · [Architecture](docs/ARCHITECTURE.md) ·
  [Wire protocol](docs/PROTOCOL.md) · [Decisions](docs/adr/) · [Benchmarks](docs/benchmarks/) ·
  [Development guide](docs/DEVELOPMENT.md) · [Troubleshooting](docs/TROUBLESHOOTING.md) ·
  [Release notes](docs/RELEASE-NOTES.md)

## Send scheduling & low-latency modes

Every channel separates **delivery semantics** from **transmission timing**, with all scheduling
knobs sender-local (excluded from the wire `TableHash` so endpoints tune independently):

* **Tick-batched (`SendMode.Buffered`):** pack into containers and flush once per tick.
* **Bounded flush window (`SendMode.Windowed`, `ChannelOptions.FlushWindowMicros`, `SendOptions.MaxDelayMicros`):**
  cache and batch messages within a microsecond window, automatically arming `NextFlushDeadlineMicros` and
  flushing via `QuiclyPeer.FlushDue()` (auto-driven by `QuiclyClient.Poll()` and `QuiclyServer`). Set
  `HoldUntilFlushWindow = true` to prevent unrelated `Immediate` sends from flushing the cache early.
* **Send-side coalescing (`ChannelOptions.CoalesceOnSend`):** overwrite unsent queued values per key in O(1)
  (100 rapid updates per key collapse into 1 wire message — **119.3 ns/update**, **8.38 M updates/s**, 0 B alloc).
* **Auto-flush on full (`ChannelOptions.AutoFlushOnFull` / `AutoFlushBytes`):** flush immediately once a
  datagram container, group stream, or stream chunk fills (**227.1 ns/msg**, 0 B alloc).
* **Immediate sends & RPCs (`SendOptions.Immediate`):** bypass batching delay on datagrams, group streams, and
  `SendRequestAsync` / `Respond` (**72.4 µs** real MsQuic p50 RPC RTT; **54.8 µs** bare-metal; 0 B alloc).
* **Zero-hop direct reflex (`RegisterTransportHandler` + `TrySendDatagramDirect`):** handle unreliable datagrams
  inline on the MsQuic worker thread and reply from any thread via a lock-free 32-slot native pool — no ring
  hand-off, no `Poll`, no `Flush` (**57.7 µs** real MsQuic p50 RTT; **41.0 µs** bare-metal; 0 B alloc).
* **Presets, expiry & high-res autonomous hosting:** `PeerOptions.LowLatency()`, `MsQuicSettings.LowLatency()`,
  `MsQuicTransportOptions.LowLatency()`, `ExpiryFromSend` creation-anchored expiry, per-channel/per-send
  `DropWhenBlocked` overrides, `QuiclyClient.WaitForWorkAsync()`, and `ServerShardOptions.AutonomousCoordinator`
  with NativeAOT Windows `CREATE_WAITABLE_TIMER_HIGH_RESOLUTION` waits (**2.38 ms p50** end-to-end on a 2.0 ms
  flush window vs **15.56 ms** on standard Windows timers).

See [docs/CAPABILITIES.md](docs/CAPABILITIES.md) for the complete capability matrix and tuning recipes.

## Carriers

The same QUICLY session runs over either carrier, so nothing above the transport changes:

```csharp
// Raw QUIC, ALPN quicly/1
var listener = new MsQuicTransportListener(endPoint, certificate);

// WebTransport over HTTP/3, ALPN h3 — what a browser can reach (docs/PROTOCOL.md §5)
var listener = WebTransportListener.CreateMsQuic(endPoint, certificate,
    options: new WebTransportOptions { Path = "/quicly" });
```

Both hand an `ITransport` to the accept callback and both pass the same transport conformance suite.

## Bulk objects

A Bulk channel's `MaxMessageSize` bounds one *transfer* — 16 MiB at most — and not the object it belongs to. An object
of any size up to 2^62 − 1 bytes is sent as one call: the driver splits it into ranges, keeps a window of them in
flight, re-sends any that fail their checksum, and completes once.

```csharp
// Sending: one call, one completion. The source is read at absolute object
// offsets and never buffered, so a 10 GB file costs a few hundred bytes of state.
var result = await peer.SendBulkObjectAsync(
    new BulkObjectDescriptor(Channel: 5, ObjectId: 42, ObjectVersion: 1, TotalLength: file.Length),
    source: new MyFileSource(file),
    progress: (in BulkObjectProgress p) => Console.Write($"\r{p.Fraction:P0}"));

// Receiving: asked once per object, not once per transfer.
options.BulkObjectRouter = new MyRouter();   // returns one IBulkObjectSink per object
```

Every range carries an xxHash64 trailer over its own bytes, so a corrupt range is caught at *its* end rather than the
object's and is re-sent on its own. That is an end-to-end check against bugs and bad hardware — QUIC's mandatory AEAD
already covers the wire — so it is a switch: `PeerOptions.BulkChecksum`, overridable per transfer.

## Performance

`QuiclyServer` includes built-in L3-aware adaptive multi-threaded sharding (`CpuTopology` + `AdaptiveShardExecutor`)
alongside a lock-free hardware-adaptive `SlabAllocator` and zero-allocation core hot paths:

* **L3 cache domain confinement (`CpuTopology`):** discovers cache topology via
  `GetLogicalProcessorInformationEx(RelationCache + RelationProcessorCore)` on Windows (sysfs fallback on Linux),
  intersected with the process affinity mask. When the last L3 domain has enough logical threads
  (`BitOperations.PopCount(mask) >= shardCount`), shard workers are confined to that L3 domain (preferring physical
  cores first) to avoid Core 0 DPC stalls and cross-CCD coherence bouncing; larger shard counts spill proportionally
  across L3 domains while avoiding Core 0.
* **Dynamic load & contention adaptation:** `AdaptiveShardExecutor` scales active workers from work-equivalent load
  with hysteresis (no thrashing on short dips) and relaxes affinity automatically if co-tenant contention creates
  worker straggler skew.
* **Dense SoA, AVX2 SIMD & batched slab returns:** dense per-shard SoA peer/deadline arrays with `Vector256<long>`
  deadline scans, batched `[ThreadStatic]` receive-lease returns via `SlabAllocator.ReturnMany`, hardware-adaptive
  slab shard counts (`Clamp(RoundUpToPowerOf2(ProcessorCount >> 1), 8, 32)`), and compact Tier 1 JIT codegen.
* **Fast monotonic clocks (`CoarseMonotonicClock` & `CachedClock`):** `CoarseMonotonicClock` reads OS coarse
  monotonic ticks (`QueryInterruptTime` `[SuppressGCTransition]` on Windows / `CLOCK_MONOTONIC_COARSE` on Linux,
  **3.50 ns — 8.7× faster** than QPC's 30.41 ns, epoch-locked `≤ MonotonicClock`) and is used automatically for
  data-plane receive timestamps (Control Ping/Pong stays exact; opt out via `PeerOptions.ExactReceiveTimestamps`).
  `CachedClock` provides a **0.58 ns (52× faster)** wave-cached clock that `QuiclyServer` auto-refreshes once per
  `PollAll`/`FlushAll` wave.
* **L3-ordered MsQuic execution & send fast paths (`MsQuicExecutionConfig`):** auto-configures
  `QUIC_PARAM_GLOBAL_EXECUTION_CONFIG` before the first registration across all non-Core-0 physical P-cores
  (ordering `L3[0]` first so low-to-medium peer counts stay split from `QuiclyServer`'s `L3[^1]` shards while
  high-peer bursts scale across all physical cores, using ideal-processor hints + 250 µs idle polling; safe no-op
  on `<4`-core / constrained hosts; opt into `affinitize: true` for dedicated bare-metal servers), plus
  `ConnectionOpenInPartition` (MsQuic 2.5+) and single-segment `MsQuicTransport` send fast paths.

Measured with 10-block paired fresh-process DotNetLab confirmatory runs (`affinity_mode: none`, AMD Ryzen 9 5950X
16C/32T, 2× 32 MiB L3 CCDs, Windows 11 25H2, .NET 11.0.1 / 10.0.16, Round 1 `79fe250` → `deb25dd` + Round 2 `a7a1a0a` → `2826434`):

| Workload | Baseline | Current | Speedup | Thread CPU cycles | Alloc delta |
|---|---:|---:|---:|---:|---:|
| `server.burst-512` (512 peers, 32 shards) | 7.48 ms | **2.31 ms** | **3.24×–3.66×** | −72.7 % | 0 B |
| `core.ordered64-e2e` (64 B ordered stream) | 141.37 µs | **63.41 µs** | **2.23×–2.61×** | −54.8 % | 0 B |
| `server.broadcast-512` (512-peer `SendShared`) | 1.642 ms | **0.842 ms** | **1.95×** | −44.1 % | −79 B/op |
| `server.sparse-1024` (1 024 peers, sparse active) | 0.947 ms | **0.549 ms** | **1.73×** | −42.1 % | 0 B |
| `core.slab-mt-16` (16-thread `SlabAllocator`) | 17.34 µs | **10.52 µs** | **1.65×** | — | 0 B |
| `server.msquic-rtt-1` (64 B real MsQuic RTT) | 111.2 µs (125.4 µs R1) | **74.0 µs** | **1.50×–1.69×** | −33.3 % | 0 B |
| `server.dense-64` (64 active peers) | 0.794 ms | **0.573 ms** | **1.39×–1.65×** | −28.3 % | 0 B |
| `core.packed64-e2e` (64 B packed datagrams) | 26.45 µs | **22.69 µs** | **1.17×** (4.41M msgs/s) | −14.0 % | 0 B |
| `server.msquic-16` / `64` (16 & 64 peers, real MsQuic) | 485.6 µs / 1 990 µs | **423 µs / 1 656 µs** | **1.15× / 1.20×** | −13.4 % | 0 B |
| Clock read (`MonotonicClock` → `Coarse` / `Cached`) | 30.41 ns | **3.50 ns / 0.58 ns** | **8.7× / 52×** | — | 0 B |

On dedicated single-tenant bare-metal servers, opting into `MsQuicExecutionConfig.CreateAdaptive(pollingIdleTimeoutUs: 500, affinitize: true)` further cuts real MsQuic loopback RTT to **50.5–58.8 µs (2.45×–2.85×)** (and **41.0 µs** on the zero-hop direct reflex path) and raises 64 KiB stream throughput from 153 to **272–282 MiB/s (+78–85 %)** (default ideal-processor mode reaches **186.5–191.6 MiB/s** with zero co-tenant starvation).

**Low-latency & scheduling paths** (AMD Ryzen 9 5950X, Windows 11 Pro, .NET 11.0.1, `LowLatencyBench` + 5 fresh-process loopback runs / 3 bare-metal runs):

| Path | Default / Simulated | Bare-metal (`affinitize: true`) | Alloc | Notes |
|---|---:|---:|---:|---|
| Real MsQuic zero-hop direct reflex RTT (64 B) | **57.7 µs p50** (53.0–68.2 µs) | **41.0 µs p50** (40.1–54.6 µs) | **0 B** | `TransportMessageHandler` + `TrySendDatagramDirect` |
| Real MsQuic `Poll` + `SendOptions.Immediate` RTT (64 B) | **68.2 µs p50** (55.7–71.5 µs) | **61.7 µs p50** (47.6–73.0 µs) | **0 B** | Standard game-thread handler path |
| Real MsQuic immediate ordered RPC RTT (64 B) | **72.4 µs p50** (55.2–75.0 µs) | **54.8 µs p50** (53.5–67.2 µs) | **0 B** | `SendRequestAsync` + `Respond` (`Immediate`) |
| Real MsQuic `QuiclyServer` `AutonomousCoordinator` RPC RTT | **93.4 µs p50** (62.0–98.9 µs) | **76.2 µs p50** (73.0–82.9 µs) | **0 B** | Zero manual poll loop on Shard 0 + worker shard |
| 2 ms `HoldUntilFlushWindow` loopback precision (`AutonomousCoordinator`) | **2.38 ms p50** (p99 **2.58 ms**) | — | **0 B** | vs **15.56 ms p50** (p99 16.17 ms) standard Windows timer (**−84.7 % overshoot**) |
| `LowLatencyBench.CoalesceOnSendWindowed` (8 keys × 100 updates) | **119.3 ns / update** (**8.38 M/s**) | — | **0 B** | 800 updates → **1 packed datagram** (**100× reduction**) |
| `LowLatencyBench.DirectReflexRoundTrip` (simulated 64 B RTT) | **523.4 ns** (**1.91 M RTT/s**) | — | **0 B** | Zero `Poll` / zero `Flush` |
| `LowLatencyBench.ImmediateRpcRoundTrip` (simulated 64 B RPC) | **1,457.1 ns** (**686 k RPC/s**) | — | **0 B** | vs 2,084 ns single buffered request |
| `LowLatencyBench.AutoFlushDatagrams` (`AutoFlushBytes = 640`) | **227.1 ns / msg** (**4.40 M/s**) | — | **0 B** | Matches `Unreliable64Packed` (`239.0 ns`, `Ordered64` `200.3 ns`) |

**L3 placement contrast (16 shards, 256 peers, `PlacementBench`):**

| Placement | Median (p50) | Tail (p99) | Throughput | Notes |
|---|---:|---:|---:|---|
| Core 0 / `L3[0]` | 5.434 ms | 46.86 ms | 0.75M msgs/s | Core 0 DPC stalls |
| OS unpinned | 4.835 ms | 7.51 ms | 0.85M msgs/s | Cross-CCD bouncing |
| Last-L3 logical (`L3[1]`, `0xFFFF0000`) | 2.309 ms | 3.93 ms | 1.77M msgs/s | 2.09× vs unpinned |
| **Adaptive default (last-L3 + hysteresis)** | **2.060 ms** | **3.28 ms** | **1.99M msgs/s** | **2.35× vs unpinned · 14.3× lower p99 vs Core 0** |

At 24 shards (384 peers), proportional multi-L3 spillover (`[0xFFFF0000, 0xFFFC]`) achieves `1.607 ms` median vs
`3.030 ms` unpinned (**1.89×**); 32 shards (512 peers) reach **4.80–4.91M msgs/s**. In `server.burst-512`, server
work alone is ~12–16× faster (>80 % of remaining wall time is test-harness client simulation and Windows QPC).
See [docs/benchmarks/server.md](docs/benchmarks/server.md), [docs/benchmarks/memory.md](docs/benchmarks/memory.md)
and [docs/benchmarks/session.md](docs/benchmarks/session.md) for full methodology and measurements.

## Status

Under construction; see [docs/STATUS.md](docs/STATUS.md) for what is merged, what is in progress and the test and coverage numbers. Targets `net11.0` (primary) and `net10.0`. Windows 11 / Server 2022+ (Schannel QUIC),
Linux with `libmsquic`, macOS with `libmsquic`. Browser (WebAssembly) client support is optional and experimental.

## Tests and releases

The test suite runs **locally, one project at a time**, before anything is pushed — that is the gate, not CI.
A full-solution run shares ports, the machine certificate store and HttpListener prefixes between assemblies and
fails a rotating handful of real-network tests for that reason alone, so the per-project run is also the only one
worth reading. CI on `main` is a safety net: it builds everything on both target frameworks and runs the fast,
deterministic suites, leaving the slow socket-, certificate- and MsQuic-bound ones to the machine that can run
them properly.

Releases are cut from the **`deploy`** branch: pushing to it publishes the packages to nuget.org and the project
site, so the two always describe the same version. `main` never publishes. See
[docs/DEVELOPMENT.md](docs/DEVELOPMENT.md).

## Layout

```
src/        Tedd.Quicly.Core, Client, Server, Http3, Transport.MsQuic, Http, Acme, Testing, Replication
tests/      one xunit.v3 project per library + EndToEnd
benchmarks/ Tedd.Quicly.Benchmarks (BenchmarkDotNet) and Tedd.Quicly.Archive (superseded versions)
samples/    a runnable bulk-object file transfer over real MsQuic (server + client)
docs/       architecture, protocol, ADRs, benchmark records, reference material
```

## License

See [LICENSE](LICENSE).
