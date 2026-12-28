using System.Numerics;
using System.Runtime.InteropServices;
using Tedd.Quicly.Transport.MsQuic.Interop;

namespace Tedd.Quicly.Transport.MsQuic;

/// <summary>
/// Process-wide MsQuic datapath and worker execution configuration passed to
/// <c>QUIC_PARAM_GLOBAL_EXECUTION_CONFIG</c> before the first <see cref="MsQuicRegistration"/> opens.
/// </summary>
/// <remarks>
/// <para>On multi-core hosts (≥ 4 physical cores, &gt; 2 allowed logical processors), <see cref="CreateAdaptive"/>
/// assigns MsQuic worker/datapath partitions to <b>all physical performance cores excluding Core 0</b> using OS
/// ideal-processor hints (normal priority, without hard affinitization by default) and a short
/// <see cref="PollingIdleTimeoutUs"/> window (250 µs). On multi-L3 (dual-CCD / multi-socket) CPUs, non-Core-0
/// physical cores from <c>L3[0]</c> are ordered first (<see cref="UsedSeparateL3Domain"/> = true) before the
/// remaining L3 domains: low-to-medium peer counts keep QUIC/UDP I/O split off <c>QuiclyServer</c>'s last-L3
/// shard domain (<c>L3[^1]</c>), while high-peer bursts (64+ connections) and high-throughput streams seamlessly
/// scale across all physical cores without partition starvation or SMT sibling busy-poll contention. Dedicated
/// single-tenant servers may opt into single-L3 confinement (<c>singleL3DomainOnly: true</c>) or hard
/// affinitization (<c>affinitize: true</c>).</para>
/// <para>On tiny or heavily constrained hosts (fewer than 4 physical cores or at most 2 allowed logical processors),
/// <see cref="CreateAdaptive"/> returns <see cref="Default"/> (a no-op) so small VMs and CI runners are never
/// starved by affinitization or busy-polling.</para>
/// </remarks>
public sealed partial class MsQuicExecutionConfig
{
    /// <summary>Default short idle-poll window (microseconds) used by <see cref="CreateAdaptive"/> on hosts with at least 4 physical cores.</summary>
    public const uint DefaultPollingIdleTimeoutUs = 250;

    /// <summary>Default upper bound on the number of MsQuic worker partitions created by <see cref="CreateAdaptive"/>.</summary>
    public const int DefaultMaxProcessors = 32;

    /// <summary>A no-op configuration that leaves MsQuic's stock execution defaults untouched.</summary>
    public static MsQuicExecutionConfig Default { get; } = new()
    {
        Flags = QUIC_GLOBAL_EXECUTION_CONFIG_FLAGS.NONE,
        PollingIdleTimeoutUs = 0,
        Processors = [],
        SelectedL3Index = -1,
    };

    /// <summary>Execution flags (<c>QUIC_GLOBAL_EXECUTION_CONFIG_FLAG_*</c>). Default is normal-priority affinitization when created adaptively.</summary>
    public QUIC_GLOBAL_EXECUTION_CONFIG_FLAGS Flags { get; init; }

    /// <summary>Duration in microseconds that an idle MsQuic datapath thread polls before sleeping (0 disables busy polling).</summary>
    public uint PollingIdleTimeoutUs { get; init; }

    /// <summary>Flat MsQuic logical processor indices (<c>ProcessorList</c>) assigned to MsQuic partitions.</summary>
    public ushort[] Processors { get; init; } = [];

    /// <summary>True when <see cref="CreateAdaptive"/> placed MsQuic on a separate L3 domain from the last L3 domain.</summary>
    public bool UsedSeparateL3Domain { get; init; }

    /// <summary>Zero-based L3 domain index chosen by <see cref="CreateAdaptive"/>, or -1 for manual/default configurations.</summary>
    public int SelectedL3Index { get; init; } = -1;

    /// <summary>True when this configuration specifies no processors, flags, or polling timeout (a safe no-op).</summary>
    public bool IsEmpty => Processors.Length == 0 && Flags == QUIC_GLOBAL_EXECUTION_CONFIG_FLAGS.NONE && PollingIdleTimeoutUs == 0;

    /// <summary>Returns a deep copy of this configuration.</summary>
    public MsQuicExecutionConfig Clone() => new()
    {
        Flags = Flags,
        PollingIdleTimeoutUs = PollingIdleTimeoutUs,
        Processors = Processors.Length == 0 ? [] : (ushort[])Processors.Clone(),
        UsedSeparateL3Domain = UsedSeparateL3Domain,
        SelectedL3Index = SelectedL3Index,
    };

    /// <summary>
    /// Discovers the current host's L3 cache and physical-core topology (Windows <c>GetLogicalProcessorInformationEx</c>
    /// or Linux sysfs, intersected with the process affinity mask) and constructs a hardware-adaptive execution
    /// configuration for MsQuic.
    /// </summary>
    /// <param name="pollingIdleTimeoutUs">
    /// Idle-poll duration in microseconds before sleeping. Defaults to <see cref="DefaultPollingIdleTimeoutUs"/> (250 µs);
    /// automatically clamped to 0 on tiny or restricted hosts (&lt;4 physical cores or ≤2 allowed logical threads).
    /// </param>
    /// <param name="preferSeparateL3Domain">
    /// On multi-L3 CPUs (2+ CCDs / sockets), when <see langword="true"/> (default) orders <c>L3[0]</c> physical
    /// performance cores (excluding Core 0) first so low-to-medium peer counts stay split off <c>QuiclyServer</c>'s
    /// last-L3 (<c>L3[^1]</c>) shard workers; when <see langword="false"/> orders <c>L3[^1]</c> physical cores first.
    /// </param>
    /// <param name="affinitize">
    /// Set <see cref="QUIC_GLOBAL_EXECUTION_CONFIG_FLAGS.AFFINITIZE"/> (default <see langword="false"/>). Leaving this
    /// false uses OS ideal-processor placement so MsQuic stays on its target physical cores on quiet hosts without
    /// suffering hard-affinity preemption stalls on shared or heavily loaded hosts; dedicated bare-metal servers can
    /// pass <see langword="true"/>.
    /// </param>
    /// <param name="highPriority">
    /// Set <see cref="QUIC_GLOBAL_EXECUTION_CONFIG_FLAGS.HIGH_PRIORITY"/> (default <see langword="false"/>).
    /// Leaving this false prevents busy-polling MsQuic threads from preempting normal-priority shard workers under heavy bursts.
    /// </param>
    /// <param name="maxProcessors">Maximum processor entries to include (default <see cref="DefaultMaxProcessors"/>; ≤0 for uncapped).</param>
    /// <param name="singleL3DomainOnly">
    /// When <see langword="false"/> (default), includes physical performance cores across all L3 domains (ordered with
    /// the preferred L3 domain first) so high-connection-count bursts and streams scale across the whole CPU without
    /// partition starvation. Pass <see langword="true"/> to restrict MsQuic strictly to the single chosen L3 domain.
    /// </param>
    public static MsQuicExecutionConfig CreateAdaptive(
        uint pollingIdleTimeoutUs = DefaultPollingIdleTimeoutUs,
        bool preferSeparateL3Domain = true,
        bool affinitize = false,
        bool highPriority = false,
        int maxProcessors = DefaultMaxProcessors,
        bool singleL3DomainOnly = false)
    {
        HostTopologySnapshot topo = MsQuicHostTopology.Current;
        return CreateAdaptiveForTopology(in topo, pollingIdleTimeoutUs, preferSeparateL3Domain, affinitize, highPriority, maxProcessors, singleL3DomainOnly);
    }

    internal static MsQuicExecutionConfig CreateAdaptiveForTopology(
        in HostTopologySnapshot topo,
        uint pollingIdleTimeoutUs = DefaultPollingIdleTimeoutUs,
        bool preferSeparateL3Domain = true,
        bool affinitize = false,
        bool highPriority = false,
        int maxProcessors = DefaultMaxProcessors,
        bool singleL3DomainOnly = false)
    {
        // Guardrail: never affinitize or busy-poll tiny VMs, 2-core CI runners, or unknown fallback topologies.
        if (topo.IsFallback || topo.PhysicalCoreCount < 4 || topo.AllowedLogicalCount <= 2 || topo.L3Domains.Length == 0)
        {
            return Default;
        }

        int primaryIndex;
        bool separateL3 = false;
        if (topo.L3Domains.Length >= 2)
        {
            if (preferSeparateL3Domain)
            {
                primaryIndex = 0;
                separateL3 = true;
            }
            else
            {
                primaryIndex = topo.L3Domains.Length - 1;
            }
        }
        else
        {
            primaryIndex = 0;
        }

        var collected = new List<ushort>(32);
        int domainCount = topo.L3Domains.Length;

        if (singleL3DomainOnly || domainCount == 1)
        {
            AppendDomainProcessors(topo.L3Domains[primaryIndex], topo.IsHybrid, domainCount, separateL3, collected);
        }
        else
        {
            // Order preferred L3 domain first, then remaining domains in ascending order so low-to-medium peer
            // counts land on the preferred domain while high-peer bursts scale across all physical P-cores.
            AppendDomainProcessors(topo.L3Domains[primaryIndex], topo.IsHybrid, domainCount, separateL3, collected);
            for (int i = 0; i < domainCount; i++)
            {
                if (i == primaryIndex) continue;
                AppendDomainProcessors(topo.L3Domains[i], topo.IsHybrid, domainCount, separateL3: false, collected);
            }
        }

        if (collected.Count == 0)
        {
            return Default;
        }

        int cap = maxProcessors > 0 ? Math.Min(collected.Count, maxProcessors) : collected.Count;
        var processors = new ushort[cap];
        for (int i = 0; i < cap; i++)
        {
            processors[i] = collected[i];
        }

        QUIC_GLOBAL_EXECUTION_CONFIG_FLAGS flags = QUIC_GLOBAL_EXECUTION_CONFIG_FLAGS.NONE;
        if (affinitize)
        {
            flags |= QUIC_GLOBAL_EXECUTION_CONFIG_FLAGS.AFFINITIZE;
        }

        if (highPriority)
        {
            flags |= QUIC_GLOBAL_EXECUTION_CONFIG_FLAGS.HIGH_PRIORITY;
        }

        return new MsQuicExecutionConfig
        {
            Flags = flags,
            PollingIdleTimeoutUs = pollingIdleTimeoutUs,
            Processors = processors,
            UsedSeparateL3Domain = separateL3,
            SelectedL3Index = primaryIndex,
        };
    }

    private static void AppendDomainProcessors(
        in HostL3Domain domain,
        bool isHybrid,
        int domainCount,
        bool separateL3,
        List<ushort> destination)
    {
        ulong chosenMask = isHybrid && domain.PerformancePhysicalMask != 0
            ? domain.PerformancePhysicalMask
            : domain.PhysicalMask;
        if (chosenMask == 0)
        {
            chosenMask = domain.LogicalMask;
        }

        // Avoid logical CPU 0 (Core 0 DPCs/IRQs) whenever the chosen domain is Group 0 and enough cores remain.
        if (domain.Group == 0 && (chosenMask & 1UL) != 0)
        {
            ulong withoutCore0 = chosenMask & ~1UL;
            int minRemaining = domainCount >= 2 ? 2 : 3;
            if (BitOperations.PopCount(withoutCore0) >= minRemaining)
            {
                chosenMask = withoutCore0;
            }
            else if (separateL3)
            {
                ulong logicalNoCore0 = domain.LogicalMask & ~0b11UL;
                if (BitOperations.PopCount(logicalNoCore0) >= 2)
                {
                    chosenMask = logicalNoCore0;
                }
            }
        }

        int baseOffset = domain.FlatProcessorOffset;
        ulong bits = chosenMask;
        while (bits != 0)
        {
            int bit = BitOperations.TrailingZeroCount(bits);
            bits &= bits - 1;
            int flat = baseOffset + bit;
            if ((uint)flat <= ushort.MaxValue)
            {
                destination.Add((ushort)flat);
            }
        }
    }

    internal readonly record struct HostL3Domain(
        ushort Group,
        int FlatProcessorOffset,
        ulong LogicalMask,
        ulong PhysicalMask,
        ulong PerformancePhysicalMask);

    internal readonly record struct HostTopologySnapshot(
        HostL3Domain[] L3Domains,
        int AllowedLogicalCount,
        int PhysicalCoreCount,
        bool IsHybrid,
        bool IsFallback);

    /// <summary>NativeAOT-compatible L3/core topology probe scoped to <c>Tedd.Quicly.Transport.MsQuic</c>.</summary>
    internal static unsafe partial class MsQuicHostTopology
    {
        private const int RelationProcessorCore = 0;
        private const int RelationCache = 2;
        private const int ErrorInsufficientBuffer = 122;

        private static readonly Lazy<HostTopologySnapshot> s_current = new(Discover, LazyThreadSafetyMode.ExecutionAndPublication);

        public static HostTopologySnapshot Current => s_current.Value;

        public static HostTopologySnapshot Discover()
        {
            try
            {
                if (OperatingSystem.IsWindows() && TryDiscoverWindows(out HostTopologySnapshot win))
                {
                    return win;
                }

                if (OperatingSystem.IsLinux() && TryDiscoverLinux(out HostTopologySnapshot linux))
                {
                    return linux;
                }
            }
            catch
            {
                // Fall back safely on sandboxed / virtualized hosts.
            }

            return new HostTopologySnapshot([], Math.Max(1, Environment.ProcessorCount), Math.Max(1, Environment.ProcessorCount), IsHybrid: false, IsFallback: true);
        }

        private static bool TryDiscoverWindows(out HostTopologySnapshot snapshot)
        {
            snapshot = default;
            Dictionary<ushort, ulong> allowedByGroup = QueryWindowsAllowedByGroup();
            if (allowedByGroup.Count == 0)
            {
                return false;
            }

            List<CoreEntry> cores = QueryWindowsCores(allowedByGroup);
            byte maxEff = 0;
            byte minEff = byte.MaxValue;
            foreach (CoreEntry c in cores)
            {
                if (c.EfficiencyClass > maxEff) maxEff = c.EfficiencyClass;
                if (c.EfficiencyClass < minEff) minEff = c.EfficiencyClass;
            }

            bool isHybrid = cores.Count > 0 && maxEff != minEff;
            List<(ushort Group, ulong Mask)> rawL3 = QueryWindowsL3(allowedByGroup);
            if (rawL3.Count == 0)
            {
                foreach (KeyValuePair<ushort, ulong> kv in allowedByGroup.OrderBy(static p => p.Key))
                {
                    rawL3.Add((kv.Key, kv.Value));
                }
            }

            rawL3.Sort(static (a, b) =>
            {
                int g = a.Group.CompareTo(b.Group);
                return g != 0 ? g : BitOperations.TrailingZeroCount(a.Mask).CompareTo(BitOperations.TrailingZeroCount(b.Mask));
            });

            // Compute flat processor group offsets matching MsQuic's CxPlat processor numbering.
            var groupOffsets = new Dictionary<ushort, int>();
            int runningOffset = 0;
            ushort maxGroup = rawL3[^1].Group;
            for (ushort g = 0; g <= maxGroup; g++)
            {
                groupOffsets[g] = runningOffset;
                uint active = GetActiveProcessorCount(g);
                runningOffset += active > 0 ? (int)active : 64;
            }

            var domains = new HostL3Domain[rawL3.Count];
            int totalLogical = 0;
            int totalPhysical = 0;
            for (int i = 0; i < rawL3.Count; i++)
            {
                (ushort group, ulong logicalMask) = rawL3[i];
                ulong physMask = 0;
                ulong perfPhysMask = 0;
                foreach (CoreEntry core in cores)
                {
                    if (core.Group != group)
                    {
                        continue;
                    }

                    ulong overlap = core.LogicalMask & logicalMask;
                    if (overlap == 0)
                    {
                        continue;
                    }

                    ulong primaryBit = 1UL << BitOperations.TrailingZeroCount(overlap);
                    physMask |= primaryBit;
                    if (!isHybrid || core.EfficiencyClass == maxEff)
                    {
                        perfPhysMask |= primaryBit;
                    }
                }

                if (physMask == 0)
                {
                    physMask = logicalMask;
                }

                if (perfPhysMask == 0)
                {
                    perfPhysMask = physMask;
                }

                domains[i] = new HostL3Domain(group, groupOffsets[group], logicalMask, physMask, perfPhysMask);
                totalLogical += BitOperations.PopCount(logicalMask);
                totalPhysical += BitOperations.PopCount(physMask);
            }

            if (totalLogical == 0)
            {
                return false;
            }

            snapshot = new HostTopologySnapshot(domains, totalLogical, Math.Max(1, totalPhysical), isHybrid, IsFallback: false);
            return true;
        }

        private static Dictionary<ushort, ulong> QueryWindowsAllowedByGroup()
        {
            var result = new Dictionary<ushort, ulong>();
            nint hProc = (nint)(-1);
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

        private static List<CoreEntry> QueryWindowsCores(Dictionary<ushort, ulong> allowedByGroup)
        {
            var cores = new List<CoreEntry>(64);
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
                                    cores.Add(new CoreEntry(ga.Group, masked, efficiency));
                                }
                            }
                        }
                    }

                    offset += size;
                }
            }

            return cores;
        }

        private static List<(ushort Group, ulong Mask)> QueryWindowsL3(Dictionary<ushort, ulong> allowedByGroup)
        {
            var seen = new HashSet<(ushort Group, ulong Mask)>();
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
                        byte level = *(basePtr + offset + 8);
                        if (level == 3)
                        {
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
                                        seen.Add((ga.Group, masked));
                                    }
                                }
                            }
                        }
                    }

                    offset += size;
                }
            }

            return new List<(ushort Group, ulong Mask)>(seen);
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

        private static bool TryDiscoverLinux(out HostTopologySnapshot snapshot)
        {
            snapshot = default;
            var allowed = new HashSet<int>();
            const int maxBytes = 128;
            byte* buf = stackalloc byte[maxBytes];
            new Span<byte>(buf, maxBytes).Clear();
            if (SchedGetAffinity(0, maxBytes, buf) == 0)
            {
                for (int i = 0; i < maxBytes; i++)
                {
                    byte b = buf[i];
                    while (b != 0)
                    {
                        int bit = BitOperations.TrailingZeroCount((uint)b);
                        allowed.Add((i << 3) + bit);
                        b &= (byte)(b - 1);
                    }
                }
            }

            if (allowed.Count == 0)
            {
                return false;
            }

            var capByCpu = new Dictionary<int, int>();
            var primaryByCpu = new Dictionary<int, int>();
            int maxCap = 0;
            int minCap = int.MaxValue;
            foreach (int cpu in allowed)
            {
                string capPath = $"/sys/devices/system/cpu/cpu{cpu}/cpu_capacity";
                if (File.Exists(capPath) && int.TryParse(File.ReadAllText(capPath).Trim(), out int cap) && cap > 0)
                {
                    capByCpu[cpu] = cap;
                    if (cap > maxCap) maxCap = cap;
                    if (cap < minCap) minCap = cap;
                }

                string sibPath = $"/sys/devices/system/cpu/cpu{cpu}/topology/thread_siblings_list";
                if (File.Exists(sibPath))
                {
                    int first = int.MaxValue;
                    foreach (int s in ParseCpuList(File.ReadAllText(sibPath)))
                    {
                        if (allowed.Contains(s) && s < first) first = s;
                    }

                    primaryByCpu[cpu] = first == int.MaxValue ? cpu : first;
                }
                else
                {
                    primaryByCpu[cpu] = cpu;
                }
            }

            bool isHybrid = capByCpu.Count > 0 && maxCap != minCap;
            var seen = new HashSet<(ushort Group, ulong Mask)>();
            foreach (int cpu in allowed)
            {
                string listPath = $"/sys/devices/system/cpu/cpu{cpu}/cache/index3/shared_cpu_list";
                if (!File.Exists(listPath))
                {
                    continue;
                }

                var perGroup = new Dictionary<ushort, ulong>();
                foreach (int member in ParseCpuList(File.ReadAllText(listPath)))
                {
                    if (!allowed.Contains(member)) continue;
                    ushort g = (ushort)(member >> 6);
                    ulong bit = 1UL << (member & 63);
                    perGroup[g] = perGroup.TryGetValue(g, out ulong cur) ? cur | bit : bit;
                }

                foreach (KeyValuePair<ushort, ulong> kv in perGroup)
                {
                    seen.Add((kv.Key, kv.Value));
                }
            }

            if (seen.Count == 0)
            {
                var perGroup = new Dictionary<ushort, ulong>();
                foreach (int cpu in allowed)
                {
                    ushort g = (ushort)(cpu >> 6);
                    ulong bit = 1UL << (cpu & 63);
                    perGroup[g] = perGroup.TryGetValue(g, out ulong cur) ? cur | bit : bit;
                }

                foreach (KeyValuePair<ushort, ulong> kv in perGroup)
                {
                    seen.Add((kv.Key, kv.Value));
                }
            }

            var ordered = new List<(ushort Group, ulong Mask)>(seen);
            ordered.Sort(static (a, b) =>
            {
                int g = a.Group.CompareTo(b.Group);
                return g != 0 ? g : BitOperations.TrailingZeroCount(a.Mask).CompareTo(BitOperations.TrailingZeroCount(b.Mask));
            });

            var domains = new HostL3Domain[ordered.Count];
            int totalLogical = 0;
            int totalPhysical = 0;
            for (int i = 0; i < ordered.Count; i++)
            {
                (ushort group, ulong mask) = ordered[i];
                ulong phys = 0;
                ulong perfPhys = 0;
                ulong bits = mask;
                while (bits != 0)
                {
                    int bit = BitOperations.TrailingZeroCount(bits);
                    bits &= bits - 1;
                    int cpu = (group << 6) + bit;
                    ulong bitMask = 1UL << bit;
                    bool isPrimary = !primaryByCpu.TryGetValue(cpu, out int first) || first == cpu;
                    bool isPerf = !isHybrid || (capByCpu.TryGetValue(cpu, out int cap) && cap == maxCap);
                    if (isPrimary)
                    {
                        phys |= bitMask;
                        if (isPerf) perfPhys |= bitMask;
                    }
                }

                if (phys == 0) phys = mask;
                if (perfPhys == 0) perfPhys = phys;
                domains[i] = new HostL3Domain(group, group * 64, mask, phys, perfPhys);
                totalLogical += BitOperations.PopCount(mask);
                totalPhysical += BitOperations.PopCount(phys);
            }

            snapshot = new HostTopologySnapshot(domains, totalLogical, Math.Max(1, totalPhysical), isHybrid, IsFallback: false);
            return totalLogical > 0;
        }

        private static IEnumerable<int> ParseCpuList(string text)
        {
            foreach (string part in text.Trim().Split(',', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries))
            {
                int dash = part.IndexOf('-');
                if (dash < 0)
                {
                    if (int.TryParse(part, out int single)) yield return single;
                }
                else if (int.TryParse(part.AsSpan(0, dash), out int start) && int.TryParse(part.AsSpan(dash + 1), out int end))
                {
                    for (int c = start; c <= end; c++) yield return c;
                }
            }
        }

        [StructLayout(LayoutKind.Sequential)]
        private struct GroupAffinity
        {
            public nuint Mask;
            public ushort Group;
            public ushort Reserved0;
            public ushort Reserved1;
            public ushort Reserved2;
        }

        private readonly record struct CoreEntry(ushort Group, ulong LogicalMask, byte EfficiencyClass);

        [LibraryImport("kernel32.dll", SetLastError = true)]
        [return: MarshalAs(UnmanagedType.Bool)]
        private static partial bool GetLogicalProcessorInformationEx(int relationshipType, byte* buffer, ref uint returnedLength);

        [LibraryImport("kernel32.dll", SetLastError = true)]
        [return: MarshalAs(UnmanagedType.Bool)]
        private static partial bool GetProcessAffinityMask(nint hProcess, out nuint lpProcessAffinityMask, out nuint lpSystemAffinityMask);

        [LibraryImport("kernel32.dll", SetLastError = true)]
        [return: MarshalAs(UnmanagedType.Bool)]
        private static partial bool GetProcessGroupAffinity(nint hProcess, ref ushort groupCount, ushort* groupArray);

        [LibraryImport("kernel32.dll")]
        private static partial uint GetActiveProcessorCount(ushort groupNumber);

        [LibraryImport("libc", EntryPoint = "sched_getaffinity", SetLastError = true)]
        private static partial int SchedGetAffinity(int pid, nuint cpusetsize, byte* mask);
    }
}
