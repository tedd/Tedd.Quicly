namespace Tedd.Quicly.Server;

/// <summary>
/// How <see cref="QuiclyServer"/> executes its multi-threaded shard engine.
/// </summary>
public enum ShardExecutionMode : byte
{
    /// <summary>
    /// Single-threaded coordinator execution (default, backwards-compatible). Hosts may still call
    /// <see cref="QuiclyServer.ConfigureShards"/> for manual external shard threads.
    /// </summary>
    Disabled = 0,

    /// <summary>
    /// Host drives <see cref="QuiclyServer.PollAll"/>, <see cref="QuiclyServer.FlushAll"/>, and
    /// <see cref="QuiclyServer.SendShared"/> per tick; the server automatically fans work out across persistent
    /// L3-confined worker threads when load exceeds <see cref="ServerShardOptions.ParallelPeerThreshold"/> and runs
    /// inline on the caller thread at low load.
    /// </summary>
    AdaptiveTickDriven = 1,

    /// <summary>
    /// Dedicated persistent L3-confined worker threads continuously poll and flush shards <c>1..N-1</c> in response
    /// to transport wakeups and deadlines while Coordinator Shard 0 handles admission, lifecycle, and shard-0 work.
    /// </summary>
    AdaptiveAutonomous = 2,
}

/// <summary>
/// Configuration for <see cref="QuiclyServer"/>'s hardware- and load-adaptive multi-threaded sharding engine.
/// </summary>
public sealed class ServerShardOptions
{
    /// <summary>
    /// Execution mode. Defaults to <see cref="ShardExecutionMode.Disabled"/> to preserve single-threaded handler
    /// affinity for callers that do not opt into concurrent peer handlers.
    /// </summary>
    public ShardExecutionMode Mode { get; set; } = ShardExecutionMode.Disabled;

    /// <summary>Minimum active parallel workers when parallel execution engages (1..64). Default 1.</summary>
    public int MinShards { get; set; } = 1;

    /// <summary>
    /// Maximum logical shards / parallel workers (0 = auto-discover from <see cref="CpuTopology"/>, capped at 64).
    /// Default 0 (auto).
    /// </summary>
    public int MaxShards { get; set; }

    /// <summary>
    /// When <see langword="true"/> (default), discovers L3 cache domains via <see cref="CpuTopology"/> and confines
    /// shard threads to the last L3 domain whenever <c>BitOperations.PopCount(mask) &gt;= shardCount</c>, avoiding
    /// Core 0 DPCs and cross-CCD Infinity Fabric coherence bouncing.
    /// </summary>
    public bool ConfineToLastL3 { get; set; } = true;

    /// <summary>
    /// When <see langword="true"/> (default), prefers physical cores within the confined L3 domain when physical core
    /// count suffices for the active worker count, automatically widening to SMT logical threads in the same L3 before
    /// spilling across L3 domains.
    /// </summary>
    public bool PreferPhysicalCoresInL3 { get; set; } = true;

    /// <summary>
    /// When <see langword="true"/> (default), dynamically spills active workers across additional L3 domains (starting
    /// from the highest-indexed domains and avoiding Core 0 when spare CPUs remain) when active load exceeds the last
    /// L3 domain's capacity.
    /// </summary>
    public bool AllowCrossL3Spillover { get; set; } = true;

    /// <summary>
    /// On asymmetric L3 topologies (e.g., AMD 3D V-Cache dual-CCD), prefers the largest-cache L3 domain instead of
    /// the last (higher-boost) L3 domain. Default <see langword="false"/>.
    /// </summary>
    public bool PreferLargeCacheL3 { get; set; }

    /// <summary>
    /// Minimum admitted/target peers before <see cref="ShardExecutionMode.AdaptiveTickDriven"/> wakes parallel worker
    /// threads (below this threshold, work executes inline on the caller thread with zero synchronization overhead).
    /// Default 8.
    /// </summary>
    public int ParallelPeerThreshold { get; set; } = 8;

    /// <summary>
    /// Target peers per active worker thread used by the load controller to scale active worker concurrency smoothly
    /// between <see cref="MinShards"/> and <see cref="MaxShards"/>. Default 8 (fits 64 active peers on 8 physical cores
    /// inside a single L3 domain before widening to SMT or spilling across L3 domains).
    /// </summary>
    public int MinPeersPerShard { get; set; } = 8;

    /// <summary>
    /// When <see langword="true"/> (default), monitors worker dispatch-to-finish skew to detect external co-tenant
    /// saturation on the confined L3 domain, temporarily relaxing affinity and probing back with hysteresis.
    /// </summary>
    public bool AdaptAffinityToContention { get; set; } = true;

    /// <summary>
    /// Number of consecutive low-load waves required before reducing active worker count (prevents worker/affinity
    /// thrashing on fluctuating workloads). Default 32.
    /// </summary>
    public int ScaleDownHysteresisTicks { get; set; } = 32;

    /// <summary>
    /// Optional explicit <see cref="CpuTopology"/> override (defaults to <see cref="CpuTopology.Current"/>).
    /// </summary>
    public CpuTopology? Topology { get; set; }

    /// <summary>
    /// When <see langword="true"/> and <see cref="Mode"/> is <see cref="ShardExecutionMode.AdaptiveAutonomous"/>,
    /// Coordinator Shard 0 (admission, lifecycle events, and shard-0 peers) also runs on a dedicated autonomous worker
    /// thread so the host does not need to call <see cref="QuiclyServer.PollAll"/> or <see cref="QuiclyServer.FlushAll"/>
    /// manually. Default <see langword="false"/> (caller drives Coordinator Shard 0).
    /// </summary>
    public bool AutonomousCoordinator { get; set; }

    internal void Validate()
    {
        if (Mode > ShardExecutionMode.AdaptiveAutonomous)
        {
            throw new ArgumentException("Unknown shard execution mode.", nameof(Mode));
        }

        if (AutonomousCoordinator && Mode != ShardExecutionMode.AdaptiveAutonomous)
        {
            throw new ArgumentException("AutonomousCoordinator requires Mode == ShardExecutionMode.AdaptiveAutonomous.", nameof(AutonomousCoordinator));
        }

        OptionChecks.Range(MinShards, 1, 64, nameof(MinShards));
        OptionChecks.Range(MaxShards, 0, 64, nameof(MaxShards));
        if (MaxShards != 0 && MaxShards < MinShards)
        {
            throw new ArgumentException("MaxShards must be 0 (auto) or at least MinShards.", nameof(MaxShards));
        }

        OptionChecks.Range(ParallelPeerThreshold, 1, ServerOptions.PeerLimit, nameof(ParallelPeerThreshold));
        OptionChecks.Range(MinPeersPerShard, 1, ServerOptions.PeerLimit, nameof(MinPeersPerShard));
        OptionChecks.Range(ScaleDownHysteresisTicks, 1, 100_000, nameof(ScaleDownHysteresisTicks));
    }
}

/// <summary>
/// Live diagnostic snapshot of <see cref="QuiclyServer"/>'s adaptive multi-threaded shard engine.
/// </summary>
/// <param name="Mode">Configured execution mode.</param>
/// <param name="LogicalShards">Total logical peer shards configured on the server.</param>
/// <param name="ActiveWorkers">Current active concurrency (1 = inline single-threaded, &gt;1 = parallel workers).</param>
/// <param name="SpawnedWorkerThreads">Number of dedicated worker threads currently started (excludes caller thread).</param>
/// <param name="ConfinedToSingleL3">True when active workers are confined to a single L3 cache domain.</param>
/// <param name="PrimaryL3Index">Index of the primary L3 cache domain in <see cref="CpuTopology.L3Domains"/>, or -1.</param>
/// <param name="SpilledAcrossL3">True when active workers span multiple L3 cache domains.</param>
/// <param name="UsingPhysicalCoresOnly">True when confined strictly to physical cores within the L3 domain.</param>
/// <param name="ContentionRelaxed">True when affinity is temporarily widened due to detected external L3 contention.</param>
/// <param name="AffinityUpdates">Total number of worker thread affinity updates applied.</param>
/// <param name="ParallelWaves">Total parallel tick-driven waves executed.</param>
/// <param name="InlineWaves">Total low-load waves executed inline on the caller thread.</param>
/// <param name="LastWaveMicros">Elapsed duration in microseconds of the most recent parallel wave.</param>
public readonly record struct ServerShardTelemetry(
    ShardExecutionMode Mode,
    int LogicalShards,
    int ActiveWorkers,
    int SpawnedWorkerThreads,
    bool ConfinedToSingleL3,
    int PrimaryL3Index,
    bool SpilledAcrossL3,
    bool UsingPhysicalCoresOnly,
    bool ContentionRelaxed,
    long AffinityUpdates,
    long ParallelWaves,
    long InlineWaves,
    long LastWaveMicros);
