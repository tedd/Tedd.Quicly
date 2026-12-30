# Tedd.QUICLY — Capabilities & Tuning Guide

This document is the complete reference for every capability in `Tedd.QUICLY`: delivery semantics,
send scheduling (from buffered tick-batching and bounded flush windows to zero-hop sub-60 µs direct
reflexes), memory ownership, client/server hosting, L3-aware adaptive sharding, carriers, ACME/HTTP
side services, game replication helpers, and deterministic simulation testing.

For wire details see [PROTOCOL.md](PROTOCOL.md); for internal architecture and sizing see
[ARCHITECTURE.md](ARCHITECTURE.md); for counter diagnostics see [TROUBLESHOOTING.md](TROUBLESHOOTING.md);
for measured performance see [docs/benchmarks/](benchmarks/); for the hosted web reference see
[tedd.no/Tedd.Quicly/docs.html](https://tedd.no/Tedd.Quicly/docs.html).

---

## Quick Opt-In Guide (Upgrading to v0.2.8+)

**No breaking changes and no wire changes.** All new scheduling knobs are sender-local and excluded from
`ChannelTable.Hash`, so clients and servers can upgrade independently and opt in per channel or per send:

1. **Enable low-latency presets:** switch to `PeerOptions.LowLatency()` (`AckDelay = 0`, `GroupMinInterval = 0`,
   `FlushInterval = 1 ms`) and `MsQuicTransportOptions.LowLatency()` (`MaxAckDelayMs = 1`, `PacingEnabled = false`,
   `SendBufferingEnabled = false`). On dedicated single-tenant hosts, optionally call
   `MsQuicApi.Instance.TryConfigureExecution(MsQuicExecutionConfig.CreateAdaptive(500, affinitize: true), out _)`
   before opening the first connection.
2. **Switch client loops to event-driven waiting:** replace fixed sleep intervals with
   `await client.WaitForWorkAsync(maxWait, ct); client.Poll();` — `Poll()` now automatically calls
   `peer.FlushDue()` when any flush window is due and preserves/chains your `PeerOptions.WorkSignal`.
3. **Enable bounded flush windows & send-side coalescing on high-rate state channels:** set
   `FlushWindowMicros`, `HoldUntilFlushWindow = true`, `CoalesceOnSend = true`, `AutoFlushOnFull = true`,
   and `ExpiryFromSend = true` on keyed `UnreliableSequenced` channels — or pass
   `SendOptions.Windowed(TimeSpan)` per send.
4. **Send urgent messages and RPCs immediately:** pass `SendOptions.Immediate` to `Send*`,
   `SendRequestAsync(..., SendOptions.Immediate, ct)`, and `Respond(in req, payload, SendOptions.Immediate)`
   (including from background threads when `PeerOptions.ThreadSafeSend = true`).
5. **Opt into zero-hop direct reflexes where sub-60 µs RTT matters:** register an inline
   `RegisterTransportHandler` on unreliable channels and reply with `TrySendDatagramDirect` (lock-free,
   0 B allocation, any thread).
6. **Eliminate manual server poll loops (optional):** set `ServerShardOptions.Mode = ShardExecutionMode.AdaptiveAutonomous`
   and `ServerShardOptions.AutonomousCoordinator = true` so Shard 0 and worker shards wake immediately on
   peer work and flush sub-tick windows via high-resolution Windows waitable timers.

---

## 1. Library Packages at a Glance

| Package | Targets | Responsibility |
|---|---|---|
| `Tedd.Quicly.Core` | `net11.0`, `net10.0` (browser-safe) | `QuiclyPeer`, `ChannelTable`, 6 delivery engines, send scheduling & coalescing, direct transport reflex path, zero-copy `SlabAllocator`, SPSC/MPSC native rings, LZ4 block codec, xxHash64, control protocol, fast monotonic clocks, `ITransport` contract |
| `Tedd.Quicly.Client` | `net11.0`, `net10.0` | `QuiclyClient`: connect, authentication, exponential-backoff reconnect with jitter, in-place session resume, chained `IPeerWorkSignal`, event-driven `WaitForWorkAsync`, automatic deadline-driven `FlushDue` |
| `Tedd.Quicly.Server` | `net11.0`, `net10.0` (native) | `QuiclyServer`: admission policies, per-IP rate limiting, session tokens & replay guard, `PeerSet` shared broadcast, L3-aware `CpuTopology`, `AdaptiveShardExecutor` (`AdaptiveTickDriven`, `AdaptiveAutonomous`, `AutonomousCoordinator`), high-resolution Windows waitable-timer deadline waits, certificate provisioning |
| `Tedd.Quicly.Transport.MsQuic` | `net11.0`, `net10.0` (native) | NativeAOT-compatible MsQuic bindings, raw QUIC carrier (`quicly/1`), WebTransport-over-HTTP/3 carrier (`h3`), `MsQuicSettings.LowLatency` / `MsQuicTransportOptions.LowLatency`, L3-ordered `MsQuicExecutionConfig`, `ConnectionOpenInPartition`, reference-counted certificate hot swap, SPKI pinning & callback validation |
| `Tedd.Quicly.Http3` | `net11.0`, `net10.0` | Pure-managed HTTP/3 framing, QPACK static table + Huffman, RFC 9297 HTTP Datagrams, WebTransport capsules |
| `Tedd.Quicly.Http` | `net11.0`, `net10.0` (native) | Hardened HTTP/1.1 server (plain + TLS with ClientHello ALPN peek), static file serving, ACME `http-01` & `tls-alpn-01` responders |
| `Tedd.Quicly.Acme` | `net11.0`, `net10.0` (native) | RFC 8555 ACME v2 client for any CA (Let's Encrypt, ZeroSSL, Buypass, Google Trust Services, …), External Account Binding (EAB), `http-01`/`tls-alpn-01`/`dns-01`, ARI-aware renewal |
| `Tedd.Quicly.Replication` | `net11.0`, `net10.0` | Optional game-layer primitives: entity generations, bit packing, quantization, SIMD delta codec, snapshot history with baseline acks, client input prediction/reconciliation, interpolation, event deduplication, tick estimator |
| `Tedd.Quicly.Testing` | `net11.0`, `net10.0` | Deterministic `SimulatedNetwork` / `SimulatedTransport` driven by `VirtualClock` (loss, jitter, reorder, bandwidth, disconnect), 28-scenario `TransportConformance` suite, self-signed test certificates, in-process `FakeAcmeServer` |

---

## 2. Channels & Six Delivery Modes

Every connection agrees on one immutable `ChannelTable` verified at handshake time via a 64-bit
canonical `TableHash` (xxHash64). Channel IDs `2..63` encode in 1 byte (`64..16383` in 2 bytes);
channel `0` is control and channel `1` is the packed-datagram container.

| Mode | Wire carrier | Guarantees | Best used for |
|---|---|---|---|
| `UnreliableUnordered` | QUIC DATAGRAM | Lossy, unordered, 1-byte header minimum | Bullets, hit markers, sparks, one-shot audio triggers, reflex pings |
| `UnreliableSequenced` | QUIC DATAGRAM + 16/32-bit sequence | Lossy, per-key newest-wins using a 64-bit channel sequence clock (idle keys never wrap stale) | Positions, orientation, aim, animation state at 20–120 Hz |
| `ReliableOrdered` | Persistent unidirectional QUIC stream | Guaranteed, FIFO per channel; optional `RequestResponse` correlation | RPCs, chat, inventory, lobby/matchmaking, authoritative commands |
| `ReliableUnordered` | Unidirectional QUIC stream per flush group | Guaranteed, independent groups eliminate cross-group head-of-line blocking | Independent gameplay events, combat triggers, loot notifications |
| `ReliableLatest` | Versioned DATAGRAMs + coalesced `LatestAck` + retries (large values auto-upgrade to per-key abortable stream) | Intermediate values dropped/superseded; latest value guaranteed to arrive while epoch lives | Health bars, match scores, replicated entity state, UI sync |
| `Bulk` | Dedicated low-priority QUIC stream(s) | Chunked, congestion-window capped (`BulkShareOfCongestionWindow`), per-range xxHash64 checksum, progress, cancel, resume | Maps, patches, assets, world snapshots up to $2^{62}-1$ bytes |

### Key Spaces, Compression, Fragmentation & Bulk Objects

* **Keyed channels (`Keyed = true`):** choose `KeySpace.Dense(maxKey)` for O(1) array indexing or
  `KeySpace.Hashed` (default, open-addressed fmix64 SoA table up to `MaxKeys`). Free per-key state on
  both endpoints with `peer.RetireKey(channel, key)`.
* **LZ4 compression (`Compression = ChannelCompression.Lz4`):** payloads at or above `MinCompressSize`
  (default 64 B) compress automatically and fall back to uncompressed if LZ4 does not shrink them.
  Drained reliable channels decode **in place** (`Lz4Block.TryDecompressInPlace`) using stack-resident
  margin buffers so decode never stalls waiting for a second slab block.
* **Fragmentation (`Fragmentation = true`):** unreliable messages exceeding the dynamic path MTU split
  into up to 8 fragments with bounded per-channel reassembly (`MaxReassemblies`, default 16).
* **Arbitrary-size bulk objects (`SendBulkObjectAsync` / `BulkObjectRouter`):** objects larger than
  one transfer (`MaxMessageSize`, up to 16 MiB) are tiled into ascending ranges (`BulkObjectRangeBytes`)
  with a bounded window in flight (`BulkObjectRangesInFlight`). Each range carries an optional xxHash64
  trailer (`PeerOptions.BulkChecksum`); corrupt ranges retry individually without re-sending the object.

---

## 3. Send Scheduling & Low-Latency Modes

QUICLY separates **delivery semantics** (channel mode) from **transmission timing** (scheduling policy).
All seven sender-local scheduling options are **excluded from `CanonicalFlags`**, so sender and receiver
can tune batching, coalescing, auto-flush, expiry anchoring, and cancel-on-blocked independently without
changing the wire `TableHash` or breaking compatibility with peers on older versions.

### 3.1 The Full Scheduling Spectrum

| Pattern | How to configure | Behavior & Trade-off |
|---|---|---|
| **Tick-batched (`SendMode.Buffered`)** | Default (`FlushWindowMicros = 0`) | Queues messages until explicit `peer.Flush()` (or opportunistic piggyback on an `Immediate` send). Maximum container packing and minimum packet rate. |
| **Time-windowed batching (`SendMode.Windowed` / `FlushWindowMicros`)** | `ChannelOptions.FlushWindowMicros = 2_000` or `SendOptions.Windowed(TimeSpan.FromMilliseconds(2))` | Caches and packs messages for up to the bounded window, automatically arming `peer.NextFlushDeadlineMicros`. Flushes via `peer.FlushDue()` (auto-driven by `QuiclyClient.Poll` and `QuiclyServer`). |
| **Strict window hold (`HoldUntilFlushWindow = true`)** | `o.FlushWindowMicros = 2_000; o.HoldUntilFlushWindow = true;` | Prevents an `Immediate` send on *another* channel — or an early `FlushDue()` — from prematurely flushing this channel before its window expires, maximizing batching and coalescing. Explicit `Flush()`, an `Immediate` send on *this* channel, or `AutoFlushOnFull` still flush it immediately. |
| **Send-side coalescing (`CoalesceOnSend = true`)** | `o.Keyed = true; o.CoalesceOnSend = true;` (always on for `ReliableLatest`; opt-in for keyed `UnreliableSequenced`) | Overwriting a key already queued unsent replaces the old entry in O(1) (`Superseded` if tracked; immediate slot recycle if untracked). Combined with `HoldUntilFlushWindow`, 100 rapid updates per key collapse into **1 wire message** (**119.3 ns/update**, **8.38 M updates/s**, 0 B alloc). |
| **Auto-flush on full (`AutoFlushOnFull = true`)** | `o.AutoFlushOnFull = true; o.AutoFlushBytes = 1_150;` (0 = mode default) | Immediately flushes the channel as soon as queued bytes reach a transmission unit (MTU datagram, `GroupMaxBytes` sealed group, or 4 KiB ordered chunk) without waiting for the timer or tick (**227.1 ns/msg**, 0 B alloc). |
| **Immediate send (`SendMode.Immediate`)** | `SendOptions.Immediate` or `SendOptions.ImmediateTracked` | Bypasses batching delay and hands straight to the transport inside `Send*`, setting `DGRAM_PRIORITY` on datagrams and opening group streams immediately even when `GroupMinInterval > 0`. |
| **Immediate RPCs** | `peer.SendRequestAsync(h, payload, timeout, SendOptions.Immediate, ct)` + `peer.Respond(in req, payload, SendOptions.Immediate)` | Both request and response flush straight onto the ordered stream with zero tick delay (**72.4 µs** real MsQuic p50 RTT; **54.8 µs** bare-metal; **1.46 µs** simulated, 0 B alloc). Also works from foreign threads when `PeerOptions.ThreadSafeSend = true`. |
| **Zero-hop direct reflex** | `RegisterTransportHandler` + `TrySendDatagramDirect` | Runs inline on the MsQuic worker thread with zero ring hand-off, zero `Poll`, zero `Flush`, and a lock-free 32-slot native pool (**57.7 µs** real MsQuic p50 RTT; **41.0 µs** bare-metal; **523 ns** simulated, 0 B alloc). |

### 3.2 Expiry Anchoring & Drop-When-Blocked Overrides

* **First-pass expiry (default, `ExpiryFromSend = false`):** expiry counts from the first scheduler
  pass after admission (PROTOCOL.md §4.5), so a slow game frame does not drop queued messages.
* **Creation-anchored expiry (`ChannelOptions.ExpiryFromSend = true` or `SendOptions.ExpiryFromSend = true`):**
  hard deadline counted from the exact `Send*` timestamp — ideal for latency-sensitive inputs, audio, or
  real-time telemetry where stale data must be discarded even before the first flush pass.
* **Per-channel / per-send `DropWhenBlocked`:** `PeerOptions.DropWhenBlocked` (default `true`) sets
  MsQuic `CANCEL_ON_BLOCKED` on unreliable datagrams so congested links shed stale datagrams instead of
  buffer-bloating. Override per channel (`ChannelOptions.DropWhenBlocked`) or per message
  (`SendOptions.DropWhenBlocked`) to keep specific unreliable messages queued through brief spikes while
  shedding high-rate position updates.

### 3.3 Low-Latency Presets

```csharp
var channels = ChannelTable.Create()
    // Zero-hop reflex / immediate hit registration
    .Add(2, "reflex", ChannelMode.UnreliableUnordered, o => o.Priority = 250)
    // High-rate position cache: coalesce per entity for 2 ms, auto-flush if a packet fills early
    .Add(3, "state", ChannelMode.UnreliableSequenced, o =>
    {
        o.Keyed = true;
        o.KeySpace = KeySpace.Dense(1023);
        o.CoalesceOnSend = true;
        o.CoalesceOnReceive = true;
        o.FlushWindowMicros = 2_000;
        o.HoldUntilFlushWindow = true;
        o.AutoFlushOnFull = true;
        o.ExpiryMicros = 30_000;
        o.ExpiryFromSend = true;
    })
    // Immediate request/response RPCs
    .Add(4, "rpc", ChannelMode.ReliableOrdered, o =>
    {
        o.RequestResponse = true;
        o.Priority = 200;
    })
    // Reliable state sync with zero ack-delay preset
    .Add(5, "sync", ChannelMode.ReliableLatest)
    // Background world assets
    .Add(6, "world", ChannelMode.Bulk, o => o.Priority = 32)
    .Build();

var peerOptions = PeerOptions.LowLatency();          // AckDelay=0, GroupMinInterval=0, FlushInterval=1 ms
var msQuicOptions = MsQuicTransportOptions.LowLatency(); // MaxAckDelay=1 ms, Pacing=false, SendBuffering=false
```

---

## 4. Ultra-Low-Latency Direct Transport Path

For reflex-critical unreliable channels (clock sync probes, echo/ping, HFT/telemetry ticks, or lockstep
relay forwarding) that cannot wait for a game-thread `Poll()` or `Flush()` cycle:

```csharp
// Server: handle on the MsQuic worker thread with zero ring hand-off and zero allocation
serverPeer.RegisterTransportHandler(2, static (QuiclyPeer peer, in ReceiveHeader header, ReadOnlySpan<byte> payload) =>
{
    // Forward or echo directly from any thread via the lock-free 32-slot native pool
    peer.TrySendDatagramDirect(new SendHeader(2), payload, priority: true);
    return true; // true = consumed inline; false = fall through to normal receive ring / Poll()
});
```

**Contract & Safety Rules:**
* `RegisterTransportHandler` / `UnregisterTransportHandler` work on `UnreliableUnordered` and
  `UnreliableSequenced` (unfragmented, uncompressed) channels.
* Returning `true` consumes the message inline with 0 B allocated and skips the receive ring; returning
  `false` falls back seamlessly to the normal game-thread `MessageHandler` or `Drain`.
* Callbacks execute on the transport worker thread: keep them lock-free, allocation-free, non-blocking
  (≤ 1 µs budget), and never call game-thread-only members (`Poll`, `Flush`, `SendCopy`) inside them —
  only `TrySendDatagramDirect` or atomic writes.
* `TrySendDatagramDirect` is safe from **any thread** (including inside a `TransportMessageHandler`),
  encodes into a lock-free 32-slot × 1,536 B `DirectDatagramPool` (`NativeMemory`), bypasses the
  scheduler/packer completely, and updates thread-safe `PeerStatistics.DatagramsSent` / `BytesSent`.
  Returns `SendStatus.TooLarge` if the payload exceeds `MaxDatagramPayload`, `OutOfBuffers` if all 32
  direct slots are in flight, or `NotSupported` on non-unreliable / compressed channels.

---

## 5. Memory Ownership, Zero-Copy APIs & Back-Pressure

All hot-path state lives in 64-byte-aligned native struct arrays (`NativeMemory.AlignedAlloc`) backed by
a hardware-adaptive lock-free sharded `SlabAllocator` (8–32 free-list shards scaled to CPU count; size
classes 64 B → 256 KiB). Exhaustion is always an explicit `SendStatus.OutOfBuffers`, never a GC spike.

### Send APIs

| Method | Copies | Best for |
|---|---|---|
| `SendCopy(header, ReadOnlySpan<byte>, opts)` | 1 copy into slab | Mutable / stack / locked game structs |
| `RentBuffer(size)` + `SendOwned(header, lease, len, opts)` | 0 copies | Serializing directly into QUICLY native memory |
| `SendPinned(header, byte* ptr, len, opts)` | 0 copies, no `GCHandle` | Native memory or `GC.AllocateArray(pinned: true)` |
| `SendBorrowed(header, ReadOnlyMemory<byte>, opts)` | 0 copies (pins until `BufferReleased`) | Ordinary managed buffers |
| `SendGather(header, ReadOnlySpan<BufferLease>, opts)` | 0 copies for 1 page (owned path); gathers up to 8 pages | Multi-page pre-serialized payloads |
| `SendShared(header, table, sharedLease, len, opts)` | 0 copies across N peers | Server fan-out (`QuiclyServer.SendShared(peerSet, ...)`) |
| `SendAsync(header, ReadOnlyMemory<byte>, opts, ct)` | Awaits admission if reliable queue is full | Async producers applying back-pressure |
| `TrySendDatagramDirect(header, ReadOnlySpan<byte>, priority)` | 1 copy into lock-free direct pool | Any-thread / inline transport-thread reflex datagrams |

* **Multi-producer sends (`PeerOptions.ThreadSafeSend = true`):** foreign threads enqueue 64-byte
  requests (including `SendCopy`, `SendOwned`, `SendGather`, and `Respond(..., SendOptions)`) into a
  lock-free Vyukov MPSC ring drained at the start of the owner's `Poll` or `Flush`.

### Receive Paths & Isolation

* **Handler mode (`RegisterHandler`):** invoked on the game thread during `Poll()`. Leases return via
  batched `[ThreadStatic]` `SlabAllocator.ReturnMany` unless retained via `peer.Retain(in header)` and
  later freed with `peer.Release(in lease)` (safe even after `peer.Dispose()` on shared pools).
* **Batch drain mode (`Drain(channel, Span<ReceivedMessage>)` + `Release`):** data-oriented ECS loop
  consumption without delegate callbacks.
* **Direct mode (`IReceiveRouter` / `IBulkObjectRouter`):** transport thread writes payload bytes
  straight into caller-owned `Memory<byte>` / `IBufferWriter<byte>` / `IBulkObjectSink`.
* **Per-channel receive credit (`ReceiveCredit`):** an unread `ReliableOrdered` or `ReliableUnordered`
  channel holds back **only its own QUIC streams** (`ChannelStatistics.BacklogHolds`) rather than
  stalling the receive ring for healthy channels. Undrained unreliable channels use bounded oldest-first
  eviction (`DrainQueueDrops`).
* **Diagnostics:** `peer.GetStatistics(out PeerStatistics)` and `peer.GetChannelStatistics(id, out ChannelStatistics)`
  are 0 B allocation fixed-layout structs covering transport/app RTT, jitter, cwnd, datagram outcomes
  (`Acknowledged`/`Lost`/`Canceled`), expiries, supersessions, backlog holds, and ring high-water marks.

---

## 6. Client Host (`Tedd.Quicly.Client`)

`QuiclyClient` manages the full client connection lifecycle on top of any `ITransportConnector`:

* **Connect & authenticate:** `await client.ConnectAsync(endPoint, clientOptions, ct)` with auth token
  delivery, SNI, and cancellation.
* **Resilient reconnect with in-place session resume:** `ReconnectPolicy` handles exponential backoff,
  jitter, and browser-suspend recovery. When the server accepts the session token, `QuiclyClient`
  reconnects the **same `QuiclyPeer` in place** (`Closed → Reconnecting → Handshaking → Connected`,
  `Epoch + 1`) so registered handlers, `Index`, `Tag`, and statistics survive transparently; refused
  resumes fall back cleanly to a fresh session.
* **Event-driven low-latency loop (`WaitForWorkAsync`):**
  * Automatically chains any user-provided `PeerOptions.WorkSignal` so both the client and host receive
    wakeups.
  * Exposes `NextPollDeadlineMicros`, `NextFlushDeadlineMicros`, `NextDeadlineMicros`, and `NextDeadline`.
  * `QuiclyClient.Poll()` automatically calls `peer.FlushDue()` whenever `now >= peer.NextFlushDeadlineMicros`,
    driving `FlushWindowMicros`, `SendMode.Windowed`, `AckDelay`, and retries with no manual timer code.

```csharp
while (!ct.IsCancellationRequested)
{
    await client.WaitForWorkAsync(TimeSpan.FromMilliseconds(50), ct);
    client.Poll(); // dispatches receives, completions, and auto-flushes due windows
}
```

---

## 7. Server Host (`Tedd.Quicly.Server`)

`QuiclyServer` scales from a single-threaded game server to multi-CCD, multi-hundred-peer deployments:

* **Admission & security:** two-stage `IAdmissionPolicy` (`PreHandshake` before TLS work + `Admit` after
  `Hello`), per-IP connection limits, `AuthFailureRateLimiter`, `SessionTokenAuthority`, and a
  grace-period `SessionReplayCache`.
* **Zero-copy fan-out:** `PeerSet` (bitset over dense peer indices) + `server.SendShared(set, header,
  sharedLease, len)` broadcasts one serialization to hundreds of peers without per-peer copies.
* **L3-aware adaptive multi-threaded sharding (`CpuTopology` + `AdaptiveShardExecutor`):**
  * Discovers physical cores and L3/LLC cache domains via Windows
    `GetLogicalProcessorInformationEx(RelationCache + RelationProcessorCore)` or Linux sysfs,
    intersected with `ProcessAffinityMask`.
  * Confines shard workers to the **last L3 domain** (avoiding Core 0 DPCs and cross-CCD coherence
    bouncing), spilling proportionally across L3 domains when shard counts exceed one L3 domain.
  * Dynamically scales active workers with hysteresis and automatically relaxes affinity if co-tenant
    CPU load creates straggler skew.
  * Dense per-shard SoA peer/deadline arrays with AVX2 `Vector256<long>` deadline scans.
* **Execution modes (`ServerShardOptions.Mode`):**
  * `SingleThreaded` — classic game-loop host driving `PollAll()` / `FlushAll()`.
  * `AdaptiveTickDriven` — game loop calls `PollAll()` / `FlushAll()`, executed in parallel across
    L3-confined shards.
  * `AdaptiveAutonomous` — shard workers `1..N-1` wake immediately on peer work and flush due windows
    without waiting for a game tick.
  * **`AutonomousCoordinator = true` (with `AdaptiveAutonomous`):** spawns a dedicated autonomous thread
    for Shard 0 as well, driving accept/admit, `PollSlot`, `FlushDue`, and lifecycle events with **zero
    manual polling loop** (**93.4 µs** real MsQuic reliable RPC p50 RTT; **76.2 µs** bare-metal).
* **High-resolution deadline waits (`HybridShardSignal.WaitUntilMicros`):**
  * Under 500 µs: adaptive spin-wait.
  * Beyond 500 µs on Windows: NativeAOT `[LibraryImport("kernel32.dll")]`
    `CREATE_WAITABLE_TIMER_HIGH_RESOLUTION` waitable timer combined with a manual-reset Win32 event via
    `WaitForMultipleObjects` — achieving **2.38 ms p50 (p99 2.58 ms)** end-to-end loopback precision on a
    2.0 ms `HoldUntilFlushWindow` vs **15.56 ms p50** with standard Windows `ManualResetEventSlim.Wait(2)`,
    without mutating process-wide `timeBeginPeriod`.
* **Fast clocks:** `CoarseMonotonicClock` (3.50 ns via Windows `QueryInterruptTime` `[SuppressGCTransition]`
  / Linux `CLOCK_MONOTONIC_COARSE`, 8.7× faster than QPC) stamps data-plane receives automatically, and
  `CachedClock` (0.58 ns, 52× faster) auto-refreshes once per `QuiclyServer` `PollAll`/`FlushAll` wave.

---

## 8. Transports, Carriers & Security

* **Raw QUIC (`MsQuicTransport`, ALPN `quicly/1`):**
  * Hand-written NativeAOT bindings validated against MsQuic 2.4+ / 2.5+.
  * **Low-latency presets:** `MsQuicSettings.LowLatency(client)` and `MsQuicTransportOptions.LowLatency()`
    set `MaxAckDelayMs = 1`, `PacingEnabled = false`, `SendBufferingEnabled = false`, and `LOW_LATENCY`
    execution profile.
  * **L3-ordered execution (`MsQuicExecutionConfig`):** auto-configured before the first registration
    across all non-Core-0 physical P-cores ordered with `L3[0]` first (`PollingIdleTimeoutUs = 250`,
    ideal-processor hints; safe no-op on `<4`-core hosts). Dedicated bare-metal servers can opt into
    `MsQuicExecutionConfig.CreateAdaptive(pollingIdleTimeoutUs: 500, affinitize: true)` for **41.0 µs**
    direct reflex RTT and **272–282 MiB/s** 64 KiB stream throughput.
  * **`ConnectionOpenInPartition`** (MsQuic 2.5+) and single-segment send fast paths.
  * **Zero-downtime certificate hot swap:** reference-counted `MsQuicConfiguration` swap on
    `MsQuicTransportListener` with grace-period disposal.
  * **Certificate validation modes:** `SystemRoots`, `PinnedSpki` (SHA-256 of SubjectPublicKeyInfo),
    `Callback` (`ServerCertificateValidator` with DER leaf/chain + platform status), and
    debug/env-gated `DangerousAcceptAnyServerCertificate`.
* **WebTransport over HTTP/3 (`WebTransportListener` / `WebTransportConnector`, ALPN `h3`):**
  * Implements the exact same `ITransport` interface over any raw-QUIC transport, prepending RFC 9297
    datagram and draft §4.2 stream preambles via zero-copy gather segments. Passes the full 28-scenario
    `TransportConformance` suite.

---

## 9. HTTP, ACME, Game Replication & Deterministic Testing

* **Hardened HTTP/1.1 side server (`Tedd.Quicly.Http`):** plain + TLS (`SslStream` with ClientHello
  ALPN peek for `acme-tls/1`), separate TLS handshake timeout, cached certificate contexts, static file
  hosting, and built-in ACME challenge responders.
* **RFC 8555 ACME v2 client (`Tedd.Quicly.Acme`):** works with any ACME directory URL (Let's Encrypt,
  ZeroSSL, Buypass, Google Trust Services, etc.), supports EAB, `http-01`, `tls-alpn-01`, and `dns-01`,
  key reuse for SPKI pinning, DPAPI/file account storage, and ARI-aware automatic renewal bound directly
  to `QuiclyServer` / `MsQuicTransportListener` via `CertificateProvisioner`.
* **Game replication toolkit (`Tedd.Quicly.Replication`):** `BitWriter`/`BitReader`, ZigZag +
  quantization (bounded floats, smallest-three quaternions), AVX2/SIMD delta encoding, `SnapshotHistory`
  with acknowledged baselines, `InputBuffer` + `PredictionHistory` for client-side prediction and
  reconciliation, `InterpolationBuffer`, `EventDeduplicator`, and `ServerTickEstimator`.
* **Deterministic simulation & test harness (`Tedd.Quicly.Testing`):** `SimulatedNetwork` +
  `SimulatedTransport` + `VirtualClock` simulate exact RTT, jitter, packet loss, reordering, bandwidth
  caps, ideal-send-buffer pacing, and disconnects deterministically on a single thread; includes
  `TestCertificates`, `FakeAcmeServer`, and the 28-scenario `TransportConformance` suite.

---

## 10. Configuration Recipes by Scenario

| Scenario | Recommended Setup |
|---|---|
| **Competitive FPS / Action (60–128 Hz)** | `PeerOptions.LowLatency()`, `MsQuicTransportOptions.LowLatency()`; inputs on `UnreliableSequenced` with `SendOptions.Immediate` + `ExpiryFromSend = true`; entity snapshots on `UnreliableSequenced` (`KeySpace.Dense`, `CoalesceOnSend = true`, `CoalesceOnReceive = true`, `FlushWindowMicros = 2_000`, `HoldUntilFlushWindow = true`, `AutoFlushOnFull = true`); combat triggers on `ReliableUnordered`; RPCs on `ReliableOrdered` (`RequestResponse = true`, `SendOptions.Immediate`). |
| **High-Peer MMO Server (256–1 024+ peers)** | `QuiclyServer` with `AdaptiveTickDriven` (auto L3 confinement + spillover), `CachedClock` on `ServerOptions.PeerOptions.Clock`, `PeerSet` + `SendShared` for zone broadcasts, lower per-peer `ReceiveRingCapacity` / `SendTableCapacity` via `ExpectedPeers`, `ChannelOptions.QueueLimitBytes` on client-writable reliable channels. |
| **Ultra-Low-Latency Reflex / Microservice RPC** | `QuiclyServer` with `AdaptiveAutonomous` + `AutonomousCoordinator = true`; `QuiclyClient` with `WaitForWorkAsync` + `Poll()`; `MsQuicTransportOptions.LowLatency()`; optional bare-metal `MsQuicExecutionConfig.CreateAdaptive(500, affinitize: true)`. Use `RegisterTransportHandler` + `TrySendDatagramDirect` for sub-60 µs datagram reflexes, or `SendRequestAsync(..., SendOptions.Immediate)` / `Respond(..., SendOptions.Immediate)` for ~55–93 µs reliable ordered RPCs. |
| **Large Assets / World Streaming** | Dedicated `Bulk` channel with low `Priority` (e.g. `16–32`), `SendBulkObjectAsync` + `BulkObjectRouter`, `BulkShareOfCongestionWindow = 0.5` so bulk traffic never starves interactive datagrams, optional LZ4 chunk compression for compressible assets, per-range xxHash64 checksum enabled. |
| **Browser / WebTransport Client** | `WebTransportListener.CreateMsQuic(...)` (ALPN `h3`) on the server with ACME-provisioned TLS certificate (`Tedd.Quicly.Acme` + `Tedd.Quicly.Http`); identical `ChannelTable` and session code above `ITransport`. |
