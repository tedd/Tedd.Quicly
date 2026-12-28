using System.Numerics;
using System.Runtime.InteropServices;

namespace Tedd.Quicly.Server;

/// <summary>
/// A processor affinity mask scoped to an OS processor group (supports Windows systems with more than 64 logical
/// processors via <c>GROUP_AFFINITY</c> as well as Linux CPU bitsets).
/// </summary>
/// <param name="Group">Zero-based processor group index (0 on systems with at most 64 logical processors).</param>
/// <param name="Mask">Bitmask of logical processors within <paramref name="Group"/>; 0 means unpinned / OS default.</param>
public readonly record struct ProcessorMask(ushort Group, ulong Mask)
{
    /// <summary>No explicit affinity (OS scheduler default).</summary>
    public static ProcessorMask None => default;

    /// <summary>True when at least one logical processor bit is set.</summary>
    public bool IsEmpty => Mask == 0;

    /// <summary>Number of logical processors in this mask.</summary>
    public int Count => BitOperations.PopCount(Mask);
}

/// <summary>
/// One last-level (L3 / LLC) cache domain intersected with the current process's allowed processor affinity.
/// </summary>
/// <param name="Index">Zero-based domain index ordered by <c>(Group, LowestLogicalCpu)</c>; the last domain is highest-indexed.</param>
/// <param name="Group">Processor group containing this L3 domain.</param>
/// <param name="LogicalMask">Allowed logical threads sharing this L3 cache.</param>
/// <param name="PhysicalMask">Primary logical thread of each allowed physical core in this L3 cache (excludes SMT siblings).</param>
/// <param name="PerformanceLogicalMask">Allowed logical threads belonging to the highest efficiency class (P-cores on hybrid CPUs).</param>
/// <param name="PerformancePhysicalMask">Primary physical threads of the highest efficiency class in this L3 cache.</param>
/// <param name="CacheSizeBytes">Reported L3 cache size in bytes (0 if unknown), used to detect asymmetric 3D V-Cache topologies.</param>
public readonly record struct L3Domain(
    int Index,
    ushort Group,
    ulong LogicalMask,
    ulong PhysicalMask,
    ulong PerformanceLogicalMask,
    ulong PerformancePhysicalMask,
    uint CacheSizeBytes)
{
    /// <summary>Allowed logical threads in this L3 domain.</summary>
    public int LogicalThreadCount => BitOperations.PopCount(LogicalMask);

    /// <summary>Allowed physical cores in this L3 domain.</summary>
    public int PhysicalCoreCount => BitOperations.PopCount(PhysicalMask);

    /// <summary>Allowed highest-efficiency (P-core) logical threads in this L3 domain.</summary>
    public int PerformanceLogicalCount => BitOperations.PopCount(PerformanceLogicalMask);

    /// <summary>Allowed highest-efficiency (P-core) physical cores in this L3 domain.</summary>
    public int PerformancePhysicalCount => BitOperations.PopCount(PerformancePhysicalMask);

    /// <summary>Returns this domain's logical mask as a <see cref="ProcessorMask"/>.</summary>
    public ProcessorMask ToLogicalProcessorMask() => new(Group, LogicalMask);

    /// <summary>Returns this domain's physical-core mask as a <see cref="ProcessorMask"/>.</summary>
    public ProcessorMask ToPhysicalProcessorMask() => new(Group, PhysicalMask);
}

/// <summary>
/// Selected per-shard thread affinity placement computed by <see cref="CpuTopology.SelectShardPlacement"/>.
/// </summary>
/// <param name="ShardMasks">Target affinity mask for each shard/worker slot (empty mask means unpinned).</param>
/// <param name="ConfinedToSingleL3">True when all shards share one L3 cache domain.</param>
/// <param name="PrimaryL3Index">Index of the primary L3 domain used, or -1 when unpinned / fallback.</param>
/// <param name="SpilledAcrossL3">True when shards were distributed across more than one L3 domain.</param>
/// <param name="UsingPhysicalCoresOnly">True when the placement restricts threads to physical cores (no SMT siblings).</param>
public readonly record struct ShardPlacement(
    ProcessorMask[] ShardMasks,
    bool ConfinedToSingleL3,
    int PrimaryL3Index,
    bool SpilledAcrossL3,
    bool UsingPhysicalCoresOnly);

/// <summary>
/// Cross-platform, NativeAOT-compatible hardware cache and core topology discovery.
/// </summary>
/// <remarks>
/// <para>On Windows, queries <c>GetLogicalProcessorInformationEx(RelationCache)</c> (Level 3) and
/// <c>GetLogicalProcessorInformationEx(RelationProcessorCore)</c> (<c>EfficiencyClass</c> and SMT siblings),
/// intersected with the process's allowed affinity across all processor groups.</para>
/// <para>On Linux, parses <c>/sys/devices/system/cpu/cpu*/cache/index3/shared_cpu_list</c>,
/// <c>topology/thread_siblings_list</c>, and <c>cpu_capacity</c>, intersected with <c>sched_getaffinity</c>.</para>
/// <para>Confines shard threads to the last L3 domain whenever <c>BitOperations.PopCount(mask) &gt;= shardCount</c>,
/// avoiding Core 0 DPC/IRQ jitter and cross-CCD Infinity Fabric coherence bouncing, while honoring hybrid Intel
/// P-core/E-core efficiency classes, asymmetric AMD X3D V-Cache sizes, and multi-L3 spillover under high concurrency.</para>
/// </remarks>
public sealed unsafe partial class CpuTopology
{
    private const int RelationProcessorCore = 0;
    private const int RelationCache = 2;
    private const int ErrorInsufficientBuffer = 122;

    private static readonly Lazy<CpuTopology> s_current = new(Discover, LazyThreadSafetyMode.ExecutionAndPublication);

    private readonly L3Domain[] _l3Domains;
    private readonly ProcessorMask[] _allowedGroupMasks;

    private CpuTopology(
        L3Domain[] l3Domains,
        ProcessorMask[] allowedGroupMasks,
        int logicalProcessorCount,
        int physicalCoreCount,
        bool isHybrid,
        bool isAsymmetricL3Cache,
        bool isFallback)
    {
        _l3Domains = l3Domains;
        _allowedGroupMasks = allowedGroupMasks;
        LogicalProcessorCount = logicalProcessorCount;
        PhysicalCoreCount = physicalCoreCount;
        IsHybrid = isHybrid;
        IsAsymmetricL3Cache = isAsymmetricL3Cache;
        IsFallback = isFallback;
    }

    /// <summary>Cached hardware topology of the current host and process.</summary>
    public static CpuTopology Current => s_current.Value;

    /// <summary>Discovered L3 cache domains, ordered by <c>(Group, LowestCpuIndex)</c>.</summary>
    public IReadOnlyList<L3Domain> L3Domains => _l3Domains;

    /// <summary>Allowed process affinity masks per processor group.</summary>
    public IReadOnlyList<ProcessorMask> AllowedGroupMasks => _allowedGroupMasks;

    /// <summary>Total allowed logical threads available to this process.</summary>
    public int LogicalProcessorCount { get; }

    /// <summary>Total allowed physical cores available to this process.</summary>
    public int PhysicalCoreCount { get; }

    /// <summary>True when cores expose distinct efficiency classes (e.g., Intel hybrid P-core / E-core).</summary>
    public bool IsHybrid { get; }

    /// <summary>True when L3 domains report different cache capacities (e.g., AMD 3D V-Cache dual-CCD).</summary>
    public bool IsAsymmetricL3Cache { get; }

    /// <summary>True when OS topology discovery was unavailable and a safe unpinned fallback was synthesized.</summary>
    public bool IsFallback { get; }

    /// <summary>Discovers the current host's L3 cache and core topology fresh.</summary>
    public static CpuTopology Discover()
    {
        try
        {
            if (OperatingSystem.IsWindows())
            {
                if (TryDiscoverWindows(out CpuTopology? windows))
                {
                    return windows!;
                }
            }
            else if (OperatingSystem.IsLinux())
            {
                if (TryDiscoverLinux(out CpuTopology? linux))
                {
                    return linux!;
                }
            }
        }
        catch
        {
            // Fall through cleanly to unpinned fallback on restricted environments / virtualized kernels.
        }

        return CreateFallback(Environment.ProcessorCount);
    }

    /// <summary>Creates a synthetic topology for deterministic unit testing of placement and adaptation policies.</summary>
    internal static CpuTopology CreateForTesting(
        L3Domain[] l3Domains,
        bool isHybrid = false,
        bool isAsymmetricL3Cache = false,
        bool isFallback = false)
    {
        ArgumentNullException.ThrowIfNull(l3Domains);
        if (l3Domains.Length == 0)
        {
            return CreateFallback(Math.Max(1, Environment.ProcessorCount));
        }

        var domains = new L3Domain[l3Domains.Length];
        var groupMap = new Dictionary<ushort, ulong>();
        int logical = 0;
        int physical = 0;
        for (int i = 0; i < l3Domains.Length; i++)
        {
            L3Domain d = l3Domains[i] with { Index = i };
            domains[i] = d;
            logical += d.LogicalThreadCount;
            physical += d.PhysicalCoreCount;
            groupMap[d.Group] = groupMap.TryGetValue(d.Group, out ulong existing) ? existing | d.LogicalMask : d.LogicalMask;
        }

        var allowed = new ProcessorMask[groupMap.Count];
        int gIdx = 0;
        foreach (KeyValuePair<ushort, ulong> kv in groupMap.OrderBy(static p => p.Key))
        {
            allowed[gIdx++] = new ProcessorMask(kv.Key, kv.Value);
        }

        return new CpuTopology(domains, allowed, logical, Math.Max(1, physical), isHybrid, isAsymmetricL3Cache, isFallback);
    }

    private static CpuTopology CreateFallback(int processorCount)
    {
        int clamped = Math.Max(1, processorCount);
        ulong mask = clamped >= 64 ? ulong.MaxValue : (1UL << clamped) - 1UL;
        var domain = new L3Domain(0, 0, mask, mask, mask, mask, 0);
        return new CpuTopology(
            [domain],
            [new ProcessorMask(0, mask)],
            clamped,
            clamped,
            isHybrid: false,
            isAsymmetricL3Cache: false,
            isFallback: true);
    }

    /// <summary>
    /// Computes the optimal shard thread placement for <paramref name="shardCount"/> shards on this hardware.
    /// </summary>
    /// <remarks>
    /// Confines all shard threads to the last L3 domain whenever <c>BitOperations.PopCount(mask) &gt;= shardCount</c>,
    /// avoiding Core 0 DPCs and cross-CCD Infinity Fabric coherence bouncing. On hybrid single-L3 CPUs (Intel P/E),
    /// prioritizes P-cores before E-cores. When <paramref name="shardCount"/> exceeds the primary L3 domain and
    /// <paramref name="allowCrossL3Spillover"/> is enabled, distributes shards across additional L3 domains in reverse
    /// order while avoiding Core 0 when spare threads remain.
    /// </remarks>
    public ShardPlacement SelectShardPlacement(
        int shardCount,
        bool confineToLastL3 = true,
        bool preferPhysicalCores = true,
        bool allowCrossL3Spillover = true,
        bool preferLargeCache = false)
    {
        ArgumentOutOfRangeException.ThrowIfLessThan(shardCount, 1);
        var masks = new ProcessorMask[shardCount];

        if (!confineToLastL3 || IsFallback || _l3Domains.Length == 0)
        {
            return new ShardPlacement(masks, ConfinedToSingleL3: false, PrimaryL3Index: -1, SpilledAcrossL3: false, UsingPhysicalCoresOnly: false);
        }

        int primaryIndex = SelectPrimaryDomainIndex(preferLargeCache);
        L3Domain primary = _l3Domains[primaryIndex];

        // On single-L3 hybrid CPUs (e.g. Intel 12th-15th Gen), prefer P-cores before spilling onto E-cores.
        bool usePerfFilter = IsHybrid && primary.PerformanceLogicalMask != 0 && primary.PerformanceLogicalMask != primary.LogicalMask;

        // Avoid logical CPU 0 (Core 0 DPCs) when the selected domain is Group 0 and contains CPU 0 and still has enough room.
        ulong primaryPhys = usePerfFilter ? primary.PerformancePhysicalMask : primary.PhysicalMask;
        ulong primaryLog = usePerfFilter ? primary.PerformanceLogicalMask : primary.LogicalMask;
        if (primaryPhys == 0)
        {
            primaryPhys = primaryLog;
        }

        ulong primaryPhysNoCore0 = ExcludeCore0IfPossible(primary.Group, primaryPhys, primary.LogicalMask, shardCount);
        ulong primaryLogNoCore0 = ExcludeCore0IfPossible(primary.Group, primaryLog, primary.LogicalMask, shardCount);

        // 1. Best case: fits inside physical cores of the last L3 domain (zero SMT contention + zero cross-CCD bouncing + zero Core 0 DPCs).
        if (preferPhysicalCores && BitOperations.PopCount(primaryPhysNoCore0) >= shardCount)
        {
            ProcessorMask pm = new(primary.Group, primaryPhysNoCore0);
            Array.Fill(masks, pm);
            return new ShardPlacement(masks, ConfinedToSingleL3: true, PrimaryL3Index: primaryIndex, SpilledAcrossL3: false, UsingPhysicalCoresOnly: true);
        }

        // 2. Fits inside logical threads of the last L3 domain: BitOperations.PopCount(mask) >= shardCount.
        if (BitOperations.PopCount(primaryLogNoCore0) >= shardCount)
        {
            ProcessorMask lm = new(primary.Group, primaryLogNoCore0);
            Array.Fill(masks, lm);
            return new ShardPlacement(masks, ConfinedToSingleL3: true, PrimaryL3Index: primaryIndex, SpilledAcrossL3: false, UsingPhysicalCoresOnly: false);
        }

        // 3. Hybrid single-L3 fallback: P-cores weren't enough, widen to all logical threads in the same L3 (P + E).
        if (usePerfFilter)
        {
            ulong fullPrimary = ExcludeCore0IfPossible(primary.Group, primary.LogicalMask, primary.LogicalMask, shardCount);
            if (BitOperations.PopCount(fullPrimary) >= shardCount)
            {
                ProcessorMask fm = new(primary.Group, fullPrimary);
                Array.Fill(masks, fm);
                return new ShardPlacement(masks, ConfinedToSingleL3: true, PrimaryL3Index: primaryIndex, SpilledAcrossL3: false, UsingPhysicalCoresOnly: false);
            }
        }

        // 4. Multi-L3 spillover: distribute shards across the minimum set of L3 domains that fits shardCount,
        // balanced proportionally by each domain's capacity so no CCD becomes a wave-barrier straggler (e.g., 24 shards
        // on dual-16T CCDs place 12 on L3[1] + 12 on L3[0] excluding Core 0, rather than 16 + 8).
        if (allowCrossL3Spillover && _l3Domains.Length > 1)
        {
            int[] domainOrder = BuildSpilloverOrder(primaryIndex);
            int domainsNeeded = 0;
            int totalCapacity = 0;
            int[] domainCaps = new int[domainOrder.Length];
            for (int oi = 0; oi < domainOrder.Length; oi++)
            {
                L3Domain d = _l3Domains[domainOrder[oi]];
                int cap = d.LogicalThreadCount;
                domainCaps[oi] = cap;
                if (cap > 0)
                {
                    domainsNeeded++;
                    totalCapacity += cap;
                    if (totalCapacity >= shardCount)
                    {
                        break;
                    }
                }
            }

            if (domainsNeeded > 0 && totalCapacity > 0)
            {
                int assigned = 0;
                int domainsUsed = 0;
                int remainingShards = shardCount;
                int remainingCap = totalCapacity;
                for (int oi = 0; oi < domainsNeeded && remainingShards > 0; oi++)
                {
                    L3Domain d = _l3Domains[domainOrder[oi]];
                    int cap = domainCaps[oi];
                    if (cap <= 0)
                    {
                        continue;
                    }

                    int take;
                    if (oi == domainsNeeded - 1 || remainingCap <= cap)
                    {
                        take = remainingShards;
                    }
                    else
                    {
                        // Proportional share (rounded up for the primary/higher-indexed L3 domain, capped to domain capacity).
                        take = (int)(((long)remainingShards * cap + remainingCap - 1) / remainingCap);
                        if (take > cap)
                        {
                            take = cap;
                        }
                        if (take < 1)
                        {
                            take = 1;
                        }
                        int otherCap = remainingCap - cap;
                        if (remainingShards - take > otherCap && otherCap > 0)
                        {
                            take = remainingShards - otherCap;
                        }
                    }

                    ulong chosenMask = ExcludeCore0IfPossible(d.Group, d.LogicalMask, d.LogicalMask, take);
                    if (preferPhysicalCores && take <= d.PhysicalCoreCount)
                    {
                        ulong phys = ExcludeCore0IfPossible(d.Group, d.PhysicalMask, d.LogicalMask, take);
                        if (BitOperations.PopCount(phys) >= take)
                        {
                            chosenMask = phys;
                        }
                    }

                    ProcessorMask pm = new(d.Group, chosenMask);
                    for (int k = 0; k < take; k++)
                    {
                        masks[assigned++] = pm;
                    }

                    remainingShards -= take;
                    remainingCap -= cap;
                    domainsUsed++;
                }

                if (assigned == shardCount)
                {
                    return new ShardPlacement(masks, ConfinedToSingleL3: domainsUsed == 1, PrimaryL3Index: primaryIndex, SpilledAcrossL3: domainsUsed > 1, UsingPhysicalCoresOnly: false);
                }
            }
        }

        // 5. Oversubscribed single-L3 or spillover disabled: leave unpinned within allowed process affinity (avoiding Core 0 if spare CPUs exist).
        ProcessorMask relaxed = GetRelaxedMaskAvoidingCore0();
        Array.Fill(masks, relaxed);
        return new ShardPlacement(masks, ConfinedToSingleL3: false, PrimaryL3Index: primaryIndex, SpilledAcrossL3: false, UsingPhysicalCoresOnly: false);
    }

    /// <summary>
    /// Returns a widened mask across all allowed CPUs in the primary group (excluding Core 0 when spare CPUs exist),
    /// used when dynamic contention adaptation detects co-tenant saturation on the confined L3 domain.
    /// </summary>
    public ProcessorMask GetRelaxedMaskAvoidingCore0()
    {
        if (IsFallback || _allowedGroupMasks.Length == 0)
        {
            return ProcessorMask.None;
        }

        // If the process spans multiple processor groups, return None so the OS can schedule across all groups freely.
        if (_allowedGroupMasks.Length > 1)
        {
            return ProcessorMask.None;
        }

        ProcessorMask g0 = _allowedGroupMasks[0];
        if (g0.Group == 0 && (g0.Mask & 1UL) != 0 && BitOperations.PopCount(g0.Mask & ~1UL) >= 2)
        {
            return new ProcessorMask(0, g0.Mask & ~1UL);
        }

        return g0;
    }

    /// <summary>
    /// Applies <paramref name="mask"/> to the current OS thread. Passing <see cref="ProcessorMask.None"/> restores
    /// the process's full allowed affinity mask on Group 0 (or no-op if unsupported).
    /// </summary>
    /// <remarks>Call ONLY on dedicated shard worker threads — never mutate shared ThreadPool worker affinity.</remarks>
    public bool TrySetCurrentThreadAffinity(ProcessorMask mask)
    {
        if (mask.IsEmpty)
        {
            if (_allowedGroupMasks.Length == 1)
            {
                mask = _allowedGroupMasks[0];
            }
            else
            {
                return false;
            }
        }

        try
        {
            if (OperatingSystem.IsWindows())
            {
                GroupAffinity ga = default;
                ga.Mask = (nuint)mask.Mask;
                ga.Group = mask.Group;
                return SetThreadGroupAffinity(GetCurrentThreadHandle(), in ga, out _);
            }

            if (OperatingSystem.IsLinux())
            {
                int cpuOffset = mask.Group * 64;
                int bytes = Math.Max(128, ((cpuOffset + 64 + 63) >> 6) * 8);
                byte* buf = stackalloc byte[bytes];
                new Span<byte>(buf, bytes).Clear();
                ulong bits = mask.Mask;
                while (bits != 0)
                {
                    int bit = BitOperations.TrailingZeroCount(bits);
                    bits &= bits - 1;
                    int cpu = cpuOffset + bit;
                    buf[cpu >> 3] |= (byte)(1 << (cpu & 7));
                }

                return SchedSetAffinity(0, (nuint)bytes, buf) == 0;
            }
        }
        catch
        {
            // Affinity is a best-effort performance hint; never fail correctness.
        }

        return false;
    }

    private int SelectPrimaryDomainIndex(bool preferLargeCache)
    {
        if (_l3Domains.Length <= 1)
        {
            return 0;
        }

        if (preferLargeCache && IsAsymmetricL3Cache)
        {
            int best = _l3Domains.Length - 1;
            uint bestSize = _l3Domains[best].CacheSizeBytes;
            for (int i = _l3Domains.Length - 2; i >= 0; i--)
            {
                if (_l3Domains[i].CacheSizeBytes > bestSize)
                {
                    bestSize = _l3Domains[i].CacheSizeBytes;
                    best = i;
                }
            }

            return best;
        }

        // Default: last (highest-indexed) L3 domain — avoids Core 0 DPCs and prefers the higher-boost CCD on X3D.
        return _l3Domains.Length - 1;
    }

    private int[] BuildSpilloverOrder(int primaryIndex)
    {
        int[] order = new int[_l3Domains.Length];
        int pos = 0;
        order[pos++] = primaryIndex;
        for (int i = _l3Domains.Length - 1; i >= 0; i--)
        {
            if (i != primaryIndex)
            {
                order[pos++] = i;
            }
        }

        return order;
    }

    private static ulong ExcludeCore0IfPossible(ushort group, ulong mask, ulong domainLogicalMask, int neededThreads)
    {
        if (group != 0 || (mask & 1UL) == 0)
        {
            return mask;
        }

        // Try dropping Core 0 and its SMT sibling (bit 1 if contiguous) first, then just logical CPU 0.
        ulong withoutCore0Pair = (domainLogicalMask & 0b11UL) == 0b11UL ? mask & ~0b11UL : mask & ~1UL;
        if (BitOperations.PopCount(withoutCore0Pair) >= neededThreads)
        {
            return withoutCore0Pair;
        }

        ulong withoutCpu0 = mask & ~1UL;
        return BitOperations.PopCount(withoutCpu0) >= neededThreads ? withoutCpu0 : mask;
    }

    // ------------------------------------------------------------------ Windows discovery

    private static bool TryDiscoverWindows(out CpuTopology? topology)
    {
        topology = null;
        Dictionary<ushort, ulong> allowedByGroup = QueryWindowsProcessAffinityByGroup();
        if (allowedByGroup.Count == 0)
        {
            return false;
        }

        // Step 1: Discover physical cores + EfficiencyClass via RelationProcessorCore.
        List<CoreInfo> cores = QueryWindowsCores(allowedByGroup);
        byte maxEfficiency = 0;
        byte minEfficiency = byte.MaxValue;
        int totalPhysical = 0;
        foreach (CoreInfo c in cores)
        {
            if (c.EfficiencyClass > maxEfficiency) maxEfficiency = c.EfficiencyClass;
            if (c.EfficiencyClass < minEfficiency) minEfficiency = c.EfficiencyClass;
            totalPhysical++;
        }

        bool isHybrid = cores.Count > 0 && maxEfficiency != minEfficiency;

        // Step 2: Discover L3 cache domains via RelationCache (Level == 3).
        List<RawCacheDomain> rawL3 = QueryWindowsL3Domains(allowedByGroup);
        if (rawL3.Count == 0)
        {
            // Synthesize one domain per allowed processor group if cache reporting is suppressed in a VM.
            foreach (KeyValuePair<ushort, ulong> kv in allowedByGroup.OrderBy(static p => p.Key))
            {
                rawL3.Add(new RawCacheDomain(kv.Key, kv.Value, 0));
            }
        }

        // Sort deterministically by (Group, LowestCpuBit) so L3Domains[^1] is strictly the last L3 domain.
        rawL3.Sort(static (a, b) =>
        {
            int g = a.Group.CompareTo(b.Group);
            return g != 0 ? g : BitOperations.TrailingZeroCount(a.Mask).CompareTo(BitOperations.TrailingZeroCount(b.Mask));
        });

        var domains = new L3Domain[rawL3.Count];
        int totalLogical = 0;
        uint firstCacheSize = 0;
        bool asymmetricCache = false;
        for (int i = 0; i < rawL3.Count; i++)
        {
            RawCacheDomain raw = rawL3[i];
            ulong physMask = 0;
            ulong perfLogMask = 0;
            ulong perfPhysMask = 0;

            if (cores.Count > 0)
            {
                foreach (CoreInfo core in cores)
                {
                    if (core.Group != raw.Group)
                    {
                        continue;
                    }

                    ulong overlap = core.LogicalMask & raw.Mask;
                    if (overlap == 0)
                    {
                        continue;
                    }

                    ulong primaryBit = 1UL << BitOperations.TrailingZeroCount(overlap);
                    physMask |= primaryBit;
                    if (!isHybrid || core.EfficiencyClass == maxEfficiency)
                    {
                        perfLogMask |= overlap;
                        perfPhysMask |= primaryBit;
                    }
                }
            }

            if (physMask == 0)
            {
                physMask = raw.Mask;
            }

            if (perfLogMask == 0)
            {
                perfLogMask = raw.Mask;
                perfPhysMask = physMask;
            }

            if (raw.CacheSizeBytes != 0)
            {
                if (firstCacheSize == 0)
                {
                    firstCacheSize = raw.CacheSizeBytes;
                }
                else if (raw.CacheSizeBytes != firstCacheSize)
                {
                    asymmetricCache = true;
                }
            }

            domains[i] = new L3Domain(i, raw.Group, raw.Mask, physMask, perfLogMask, perfPhysMask, raw.CacheSizeBytes);
            totalLogical += domains[i].LogicalThreadCount;
        }

        if (totalLogical == 0)
        {
            return false;
        }

        var allowedMasks = new ProcessorMask[allowedByGroup.Count];
        int idx = 0;
        foreach (KeyValuePair<ushort, ulong> kv in allowedByGroup.OrderBy(static p => p.Key))
        {
            allowedMasks[idx++] = new ProcessorMask(kv.Key, kv.Value);
        }

        int physCount = totalPhysical > 0 ? totalPhysical : domains.Sum(static d => d.PhysicalCoreCount);
        topology = new CpuTopology(domains, allowedMasks, totalLogical, Math.Max(1, physCount), isHybrid, asymmetricCache, isFallback: false);
        return true;
    }

    private static Dictionary<ushort, ulong> QueryWindowsProcessAffinityByGroup()
    {
        var result = new Dictionary<ushort, ulong>();
        nint hProc = GetCurrentProcessHandle();
        ushort groupCount = 0;
        GetProcessGroupAffinity(hProc, ref groupCount, null);
        if (groupCount > 0)
        {
            ushort* groups = stackalloc ushort[groupCount];
            if (GetProcessGroupAffinity(hProc, ref groupCount, groups))
            {
                if (groupCount == 1 && GetProcessAffinityMask(hProc, out nuint procMask, out _) && procMask != 0)
                {
                    result[groups[0]] = (ulong)procMask;
                    return result;
                }

                for (int i = 0; i < groupCount; i++)
                {
                    result[groups[i]] = ulong.MaxValue;
                }

                return result;
            }
        }

        if (GetProcessAffinityMask(hProc, out nuint mask, out _) && mask != 0)
        {
            result[0] = (ulong)mask;
        }

        return result;
    }

    private static List<CoreInfo> QueryWindowsCores(Dictionary<ushort, ulong> allowedByGroup)
    {
        var cores = new List<CoreInfo>(64);
        byte[]? buffer = QueryLogicalProcessorInfoEx(RelationProcessorCore);
        if (buffer is null)
        {
            return cores;
        }

        fixed (byte* basePtr = buffer)
        {
            int offset = 0;
            while (offset + 32 <= buffer.Length)
            {
                int relationship = *(int*)(basePtr + offset);
                int size = *(int*)(basePtr + offset + 4);
                if (size < 32 || offset + size > buffer.Length)
                {
                    break;
                }

                if (relationship == RelationProcessorCore)
                {
                    // PROCESSOR_RELATIONSHIP begins at offset 8:
                    // +8: Flags (1B), +9: EfficiencyClass (1B), +10..29: Reserved (20B), +30: GroupCount (2B), +32: GROUP_AFFINITY[]
                    byte efficiency = *(basePtr + offset + 9);
                    ushort groupCount = *(ushort*)(basePtr + offset + 30);
                    int gaOffset = offset + 32;
                    for (int g = 0; g < groupCount && gaOffset + sizeof(GroupAffinity) <= offset + size; g++)
                    {
                        GroupAffinity ga = *(GroupAffinity*)(basePtr + gaOffset);
                        gaOffset += sizeof(GroupAffinity);
                        if (allowedByGroup.TryGetValue(ga.Group, out ulong allowed))
                        {
                            ulong masked = (ulong)ga.Mask & allowed;
                            if (masked != 0)
                            {
                                cores.Add(new CoreInfo(ga.Group, masked, efficiency));
                            }
                        }
                    }
                }

                offset += size;
            }
        }

        return cores;
    }

    private static List<RawCacheDomain> QueryWindowsL3Domains(Dictionary<ushort, ulong> allowedByGroup)
    {
        var seen = new Dictionary<(ushort Group, ulong Mask), uint>();
        byte[]? buffer = QueryLogicalProcessorInfoEx(RelationCache);
        if (buffer is null)
        {
            return [];
        }

        fixed (byte* basePtr = buffer)
        {
            int offset = 0;
            while (offset + 40 + sizeof(GroupAffinity) <= buffer.Length)
            {
                int relationship = *(int*)(basePtr + offset);
                int size = *(int*)(basePtr + offset + 4);
                if (size < 40 + sizeof(GroupAffinity) || offset + size > buffer.Length)
                {
                    break;
                }

                if (relationship == RelationCache)
                {
                    // CACHE_RELATIONSHIP begins at offset 8:
                    // +8: Level (1B), +9: Associativity (1B), +10: LineSize (2B), +12: CacheSize (4B),
                    // +16: Type (4B), +20..37: Reserved (18B), +38: GroupCount (2B; 0 on Win10 means 1), +40: GROUP_AFFINITY[]
                    byte level = *(basePtr + offset + 8);
                    if (level == 3)
                    {
                        uint cacheSize = *(uint*)(basePtr + offset + 12);
                        ushort rawGroupCount = *(ushort*)(basePtr + offset + 38);
                        int groupCount = rawGroupCount == 0 ? 1 : rawGroupCount;
                        int gaOffset = offset + 40;
                        for (int g = 0; g < groupCount && gaOffset + sizeof(GroupAffinity) <= offset + size; g++)
                        {
                            GroupAffinity ga = *(GroupAffinity*)(basePtr + gaOffset);
                            gaOffset += sizeof(GroupAffinity);
                            if (allowedByGroup.TryGetValue(ga.Group, out ulong allowed))
                            {
                                ulong masked = (ulong)ga.Mask & allowed;
                                if (masked != 0)
                                {
                                    var key = (ga.Group, masked);
                                    if (!seen.TryGetValue(key, out uint prevSize) || cacheSize > prevSize)
                                    {
                                        seen[key] = cacheSize;
                                    }
                                }
                            }
                        }
                    }
                }

                offset += size;
            }
        }

        var result = new List<RawCacheDomain>(seen.Count);
        foreach (KeyValuePair<(ushort Group, ulong Mask), uint> kv in seen)
        {
            result.Add(new RawCacheDomain(kv.Key.Group, kv.Key.Mask, kv.Value));
        }

        return result;
    }

    private static byte[]? QueryLogicalProcessorInfoEx(int relationship)
    {
        uint length = 0;
        GetLogicalProcessorInformationEx(relationship, null, ref length);
        if (Marshal.GetLastPInvokeError() != ErrorInsufficientBuffer || length == 0 || length > 16 * 1024 * 1024)
        {
            return null;
        }

        byte[] buffer = new byte[length];
        fixed (byte* ptr = buffer)
        {
            if (!GetLogicalProcessorInformationEx(relationship, ptr, ref length))
            {
                return null;
            }
        }

        return buffer;
    }

    // ------------------------------------------------------------------ Linux discovery

    private static bool TryDiscoverLinux(out CpuTopology? topology)
    {
        topology = null;
        HashSet<int> allowedCpus = QueryLinuxAllowedCpus();
        if (allowedCpus.Count == 0)
        {
            return false;
        }

        // Read capacities (for hybrid P/E detection) and physical siblings.
        var capacityByCpu = new Dictionary<int, int>();
        int maxCap = 0;
        int minCap = int.MaxValue;
        var primarySiblingByCpu = new Dictionary<int, int>();

        foreach (int cpu in allowedCpus)
        {
            string capPath = $"/sys/devices/system/cpu/cpu{cpu}/cpu_capacity";
            if (File.Exists(capPath) && int.TryParse(File.ReadAllText(capPath).Trim(), out int cap) && cap > 0)
            {
                capacityByCpu[cpu] = cap;
                if (cap > maxCap) maxCap = cap;
                if (cap < minCap) minCap = cap;
            }

            string sibPath = $"/sys/devices/system/cpu/cpu{cpu}/topology/thread_siblings_list";
            if (File.Exists(sibPath))
            {
                int first = int.MaxValue;
                foreach (int s in ParseCpuList(File.ReadAllText(sibPath)))
                {
                    if (allowedCpus.Contains(s) && s < first)
                    {
                        first = s;
                    }
                }

                primarySiblingByCpu[cpu] = first == int.MaxValue ? cpu : first;
            }
            else
            {
                primarySiblingByCpu[cpu] = cpu;
            }
        }

        bool isHybrid = capacityByCpu.Count > 0 && maxCap != minCap;

        // Discover L3 cache domains via /sys/devices/system/cpu/cpu*/cache/index3/shared_cpu_list
        var domainGroups = new Dictionary<(ushort Group, ulong Mask), uint>();
        foreach (int cpu in allowedCpus)
        {
            string listPath = $"/sys/devices/system/cpu/cpu{cpu}/cache/index3/shared_cpu_list";
            if (!File.Exists(listPath))
            {
                continue;
            }

            uint sizeBytes = 0;
            string sizePath = $"/sys/devices/system/cpu/cpu{cpu}/cache/index3/size";
            if (File.Exists(sizePath))
            {
                sizeBytes = ParseLinuxCacheSize(File.ReadAllText(sizePath).Trim());
            }

            var perGroup = new Dictionary<ushort, ulong>();
            foreach (int member in ParseCpuList(File.ReadAllText(listPath)))
            {
                if (!allowedCpus.Contains(member))
                {
                    continue;
                }

                ushort g = (ushort)(member >> 6);
                ulong bit = 1UL << (member & 63);
                perGroup[g] = perGroup.TryGetValue(g, out ulong existing) ? existing | bit : bit;
            }

            foreach (KeyValuePair<ushort, ulong> kv in perGroup)
            {
                var key = (kv.Key, kv.Value);
                if (!domainGroups.TryGetValue(key, out uint prev) || sizeBytes > prev)
                {
                    domainGroups[key] = sizeBytes;
                }
            }
        }

        var allowedByGroup = new Dictionary<ushort, ulong>();
        foreach (int cpu in allowedCpus)
        {
            ushort g = (ushort)(cpu >> 6);
            ulong bit = 1UL << (cpu & 63);
            allowedByGroup[g] = allowedByGroup.TryGetValue(g, out ulong existing) ? existing | bit : bit;
        }

        if (domainGroups.Count == 0)
        {
            foreach (KeyValuePair<ushort, ulong> kv in allowedByGroup)
            {
                domainGroups[(kv.Key, kv.Value)] = 0;
            }
        }

        var rawList = domainGroups.Select(static kv => new RawCacheDomain(kv.Key.Group, kv.Key.Mask, kv.Value)).ToList();
        rawList.Sort(static (a, b) =>
        {
            int g = a.Group.CompareTo(b.Group);
            return g != 0 ? g : BitOperations.TrailingZeroCount(a.Mask).CompareTo(BitOperations.TrailingZeroCount(b.Mask));
        });

        var domains = new L3Domain[rawList.Count];
        int totalLogical = 0;
        int totalPhysical = 0;
        uint firstSize = 0;
        bool asymmetric = false;

        for (int i = 0; i < rawList.Count; i++)
        {
            RawCacheDomain raw = rawList[i];
            ulong phys = 0;
            ulong perfLog = 0;
            ulong perfPhys = 0;
            ulong bits = raw.Mask;
            while (bits != 0)
            {
                int bit = BitOperations.TrailingZeroCount(bits);
                bits &= bits - 1;
                int cpu = (raw.Group << 6) + bit;
                ulong bitMask = 1UL << bit;
                bool isPrimary = primarySiblingByCpu.TryGetValue(cpu, out int firstSib) ? firstSib == cpu : true;
                bool isPerf = !isHybrid || (capacityByCpu.TryGetValue(cpu, out int cap) && cap == maxCap);
                if (isPrimary) phys |= bitMask;
                if (isPerf) perfLog |= bitMask;
                if (isPrimary && isPerf) perfPhys |= bitMask;
            }

            if (phys == 0) phys = raw.Mask;
            if (perfLog == 0) { perfLog = raw.Mask; perfPhys = phys; }
            if (raw.CacheSizeBytes != 0)
            {
                if (firstSize == 0) firstSize = raw.CacheSizeBytes;
                else if (raw.CacheSizeBytes != firstSize) asymmetric = true;
            }

            domains[i] = new L3Domain(i, raw.Group, raw.Mask, phys, perfLog, perfPhys, raw.CacheSizeBytes);
            totalLogical += domains[i].LogicalThreadCount;
            totalPhysical += domains[i].PhysicalCoreCount;
        }

        ProcessorMask[] allowedMasks = allowedByGroup
            .OrderBy(static p => p.Key)
            .Select(static p => new ProcessorMask(p.Key, p.Value))
            .ToArray();

        topology = new CpuTopology(domains, allowedMasks, totalLogical, Math.Max(1, totalPhysical), isHybrid, asymmetric, isFallback: false);
        return true;
    }

    private static HashSet<int> QueryLinuxAllowedCpus()
    {
        var cpus = new HashSet<int>();
        const int maxBytes = 128; // up to 1024 CPUs
        byte* buf = stackalloc byte[maxBytes];
        new Span<byte>(buf, maxBytes).Clear();
        if (SchedGetAffinity(0, maxBytes, buf) == 0)
        {
            for (int byteIdx = 0; byteIdx < maxBytes; byteIdx++)
            {
                byte b = buf[byteIdx];
                while (b != 0)
                {
                    int bit = BitOperations.TrailingZeroCount((uint)b);
                    cpus.Add((byteIdx << 3) + bit);
                    b &= (byte)(b - 1);
                }
            }
        }

        return cpus;
    }

    private static IEnumerable<int> ParseCpuList(string text)
    {
        foreach (string part in text.Trim().Split(',', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries))
        {
            int dash = part.IndexOf('-');
            if (dash < 0)
            {
                if (int.TryParse(part, out int single))
                {
                    yield return single;
                }
            }
            else if (int.TryParse(part.AsSpan(0, dash), out int start) && int.TryParse(part.AsSpan(dash + 1), out int end))
            {
                for (int c = start; c <= end; c++)
                {
                    yield return c;
                }
            }
        }
    }

    private static uint ParseLinuxCacheSize(string text)
    {
        if (string.IsNullOrEmpty(text)) return 0;
        char last = text[^1];
        ulong mult = last switch
        {
            'K' or 'k' => 1024UL,
            'M' or 'm' => 1024UL * 1024UL,
            'G' or 'g' => 1024UL * 1024UL * 1024UL,
            _ => 1UL,
        };
        ReadOnlySpan<char> num = mult == 1UL ? text.AsSpan() : text.AsSpan(0, text.Length - 1);
        return ulong.TryParse(num, out ulong val) ? (uint)Math.Min(uint.MaxValue, val * mult) : 0;
    }

    // ------------------------------------------------------------------ Native interop (AOT-safe LibraryImport)

    private static nint GetCurrentProcessHandle() => (nint)(-1);
    private static nint GetCurrentThreadHandle() => (nint)(-2);

    [StructLayout(LayoutKind.Sequential)]
    private struct GroupAffinity
    {
        public nuint Mask;
        public ushort Group;
        public ushort Reserved0;
        public ushort Reserved1;
        public ushort Reserved2;
    }

    private readonly record struct CoreInfo(ushort Group, ulong LogicalMask, byte EfficiencyClass);
    private readonly record struct RawCacheDomain(ushort Group, ulong Mask, uint CacheSizeBytes);

    [LibraryImport("kernel32.dll", SetLastError = true)]
    [return: MarshalAs(UnmanagedType.Bool)]
    private static partial bool GetLogicalProcessorInformationEx(int relationshipType, byte* buffer, ref uint returnedLength);

    [LibraryImport("kernel32.dll", SetLastError = true)]
    [return: MarshalAs(UnmanagedType.Bool)]
    private static partial bool GetProcessAffinityMask(nint hProcess, out nuint lpProcessAffinityMask, out nuint lpSystemAffinityMask);

    [LibraryImport("kernel32.dll", SetLastError = true)]
    [return: MarshalAs(UnmanagedType.Bool)]
    private static partial bool GetProcessGroupAffinity(nint hProcess, ref ushort groupCount, ushort* groupArray);

    [LibraryImport("kernel32.dll", SetLastError = true)]
    [return: MarshalAs(UnmanagedType.Bool)]
    private static partial bool SetThreadGroupAffinity(nint hThread, in GroupAffinity groupAffinity, out GroupAffinity previousGroupAffinity);

    [LibraryImport("libc", EntryPoint = "sched_setaffinity", SetLastError = true)]
    private static partial int SchedSetAffinity(int pid, nuint cpusetsize, byte* mask);

    [LibraryImport("libc", EntryPoint = "sched_getaffinity", SetLastError = true)]
    private static partial int SchedGetAffinity(int pid, nuint cpusetsize, byte* mask);
}
