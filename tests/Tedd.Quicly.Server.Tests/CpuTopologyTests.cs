using System.Numerics;

namespace Tedd.Quicly.Server.Tests;

public class CpuTopologyTests
{
    [Fact]
    public void Current_And_Discover_Return_Valid_Host_Topology()
    {
        CpuTopology current = CpuTopology.Current;
        CpuTopology discovered = CpuTopology.Discover();

        Assert.True(current.LogicalProcessorCount >= 1);
        Assert.True(current.PhysicalCoreCount >= 1);
        Assert.True(current.PhysicalCoreCount <= current.LogicalProcessorCount);
        Assert.NotEmpty(current.L3Domains);
        Assert.NotEmpty(current.AllowedGroupMasks);
        Assert.Equal(current.LogicalProcessorCount, discovered.LogicalProcessorCount);

        foreach (L3Domain d in current.L3Domains)
        {
            Assert.NotEqual(0UL, d.LogicalMask);
            Assert.True(d.LogicalThreadCount >= 1);
            Assert.True(d.PhysicalCoreCount >= 1);
            Assert.True(d.PhysicalCoreCount <= d.LogicalThreadCount);
            Assert.Equal(d.LogicalMask, d.LogicalMask | d.PhysicalMask);
        }

        foreach (int shards in new[] { 1, 2, 4, 8, 16, 32 })
        {
            ShardPlacement placement = current.SelectShardPlacement(shards);
            Assert.Equal(shards, placement.ShardMasks.Length);
        }
    }

    [Fact]
    public void DualCcd_Ryzen_Confines_To_Last_L3_When_PopCount_Suffices_And_Spills_Proportionally()
    {
        // Dual-CCD AMD Ryzen 9 5950X shape: 2 x 32 MiB L3 domains, 8C/16T each.
        CpuTopology ryzen = CpuTopology.CreateForTesting(
        [
            new L3Domain(0, Group: 0, LogicalMask: 0x0000_FFFFUL, PhysicalMask: 0x0000_5555UL, PerformanceLogicalMask: 0x0000_FFFFUL, PerformancePhysicalMask: 0x0000_5555UL, CacheSizeBytes: 32u * 1024 * 1024),
            new L3Domain(1, Group: 0, LogicalMask: 0xFFFF_0000UL, PhysicalMask: 0x5555_0000UL, PerformanceLogicalMask: 0xFFFF_0000UL, PerformancePhysicalMask: 0x5555_0000UL, CacheSizeBytes: 32u * 1024 * 1024),
        ]);

        // <= 8 shards: confined to physical cores of last L3 (L3[1]), avoiding Core 0 & SMT siblings.
        ShardPlacement p8 = ryzen.SelectShardPlacement(8, confineToLastL3: true, preferPhysicalCores: true, allowCrossL3Spillover: true);
        Assert.True(p8.ConfinedToSingleL3);
        Assert.Equal(1, p8.PrimaryL3Index);
        Assert.False(p8.SpilledAcrossL3);
        Assert.True(p8.UsingPhysicalCoresOnly);
        Assert.All(p8.ShardMasks, m =>
        {
            Assert.Equal((ushort)0, m.Group);
            Assert.Equal(0x5555_0000UL, m.Mask);
            Assert.Equal(0UL, m.Mask & 1UL); // Core 0 excluded
            Assert.True(BitOperations.PopCount(m.Mask) >= 8);
        });

        // 9..16 shards: PopCount(lastL3.LogicalMask) == 16 >= shardCount -> stays confined to last L3 logical threads.
        ShardPlacement p16 = ryzen.SelectShardPlacement(16, confineToLastL3: true, preferPhysicalCores: true, allowCrossL3Spillover: true);
        Assert.True(p16.ConfinedToSingleL3);
        Assert.Equal(1, p16.PrimaryL3Index);
        Assert.False(p16.SpilledAcrossL3);
        Assert.False(p16.UsingPhysicalCoresOnly);
        Assert.All(p16.ShardMasks, m =>
        {
            Assert.Equal(0xFFFF_0000UL, m.Mask);
            Assert.Equal(0UL, m.Mask & 1UL);
            Assert.True(BitOperations.PopCount(m.Mask) >= 16);
        });

        // 24 shards (> 16): spills proportionally across both CCDs (12 on L3[1] + 12 on L3[0] avoiding Core 0/1).
        ShardPlacement p24 = ryzen.SelectShardPlacement(24, confineToLastL3: true, preferPhysicalCores: true, allowCrossL3Spillover: true);
        Assert.False(p24.ConfinedToSingleL3);
        Assert.Equal(1, p24.PrimaryL3Index);
        Assert.True(p24.SpilledAcrossL3);
        int onCcd1 = p24.ShardMasks.Count(m => m.Mask == 0xFFFF_0000UL);
        int onCcd0 = p24.ShardMasks.Count(m => (m.Mask & 0x0000_FFFFUL) != 0 && (m.Mask & 0xFFFF_0000UL) == 0);
        Assert.Equal(12, onCcd1);
        Assert.Equal(12, onCcd0);
        Assert.All(p24.ShardMasks, m => Assert.Equal(0UL, m.Mask & 0b11UL)); // Core 0 + SMT sibling excluded!

        // 32 shards: 16 on L3[1] + 16 on L3[0].
        ShardPlacement p32 = ryzen.SelectShardPlacement(32, confineToLastL3: true, preferPhysicalCores: true, allowCrossL3Spillover: true);
        Assert.True(p32.SpilledAcrossL3);
        Assert.Equal(16, p32.ShardMasks.Count(m => m.Mask == 0xFFFF_0000UL));
        Assert.Equal(16, p32.ShardMasks.Count(m => m.Mask == 0x0000_FFFFUL));

        // Spillover disabled with shardCount > 16: falls back to relaxed allowed mask avoiding Core 0.
        ShardPlacement pNoSpill = ryzen.SelectShardPlacement(24, confineToLastL3: true, preferPhysicalCores: true, allowCrossL3Spillover: false);
        Assert.False(pNoSpill.ConfinedToSingleL3);
        Assert.False(pNoSpill.SpilledAcrossL3);
        Assert.All(pNoSpill.ShardMasks, m => Assert.Equal(0xFFFF_FFFEUL, m.Mask));

        // Confinement disabled: unpinned OS default.
        ShardPlacement pUnpinned = ryzen.SelectShardPlacement(8, confineToLastL3: false);
        Assert.False(pUnpinned.ConfinedToSingleL3);
        Assert.Equal(-1, pUnpinned.PrimaryL3Index);
        Assert.All(pUnpinned.ShardMasks, m => Assert.True(m.IsEmpty));
    }

    [Fact]
    public void Intel_Hybrid_SingleL3_Prefers_PCores_And_Widens_To_ECores_Only_When_Needed()
    {
        // Intel hybrid 8P (16T, bits 0..15) + 8E (8T, bits 16..23) sharing one unified L3 domain.
        CpuTopology hybrid = CpuTopology.CreateForTesting(
        [
            new L3Domain(
                Index: 0,
                Group: 0,
                LogicalMask: 0x00FF_FFFFUL,
                PhysicalMask: 0x00FF_5555UL,
                PerformanceLogicalMask: 0x0000_FFFFUL,
                PerformancePhysicalMask: 0x0000_5555UL,
                CacheSizeBytes: 30u * 1024 * 1024),
        ], isHybrid: true);

        // 4 shards fit on P-core physical cores excluding Core 0 (0x5554 = 7 physical P-cores, zero E-cores!).
        ShardPlacement p4 = hybrid.SelectShardPlacement(4);
        Assert.True(p4.ConfinedToSingleL3);
        Assert.True(p4.UsingPhysicalCoresOnly);
        Assert.All(p4.ShardMasks, m =>
        {
            Assert.Equal(0x0000_5554UL, m.Mask);
            Assert.Equal(0UL, m.Mask & 0x00FF_0000UL); // zero E-cores!
            Assert.Equal(0UL, m.Mask & 1UL); // Core 0 excluded
        });

        // 12 shards fit on P-core logical threads excluding Core 0/1 (0xFFFC = 14 P-core threads, zero E-cores!).
        ShardPlacement p12 = hybrid.SelectShardPlacement(12);
        Assert.True(p12.ConfinedToSingleL3);
        Assert.False(p12.UsingPhysicalCoresOnly);
        Assert.All(p12.ShardMasks, m =>
        {
            Assert.Equal(0x0000_FFFCUL, m.Mask);
            Assert.Equal(0UL, m.Mask & 0x00FF_0000UL); // still zero E-cores!
        });

        // 20 shards exceed 16 P-core threads -> widens to P + E inside the single L3 (excluding Core 0/1).
        ShardPlacement p20 = hybrid.SelectShardPlacement(20);
        Assert.True(p20.ConfinedToSingleL3);
        Assert.All(p20.ShardMasks, m => Assert.Equal(0x00FF_FFFCUL, m.Mask));
    }

    [Fact]
    public void Asymmetric_X3D_DualCcd_Respects_PreferLargeCache()
    {
        // AMD Ryzen 9 7950X3D / 9950X3D shape: CCD0 has 96 MiB 3D V-Cache, CCD1 has 32 MiB higher-boost L3.
        CpuTopology x3d = CpuTopology.CreateForTesting(
        [
            new L3Domain(0, Group: 0, LogicalMask: 0x0000_FFFFUL, PhysicalMask: 0x0000_5555UL, PerformanceLogicalMask: 0x0000_FFFFUL, PerformancePhysicalMask: 0x0000_5555UL, CacheSizeBytes: 96u * 1024 * 1024),
            new L3Domain(1, Group: 0, LogicalMask: 0xFFFF_0000UL, PhysicalMask: 0x5555_0000UL, PerformanceLogicalMask: 0xFFFF_0000UL, PerformancePhysicalMask: 0x5555_0000UL, CacheSizeBytes: 32u * 1024 * 1024),
        ], isAsymmetricL3Cache: true);

        // Default (preferLargeCache = false): selects last L3 (CCD1, higher boost, off Core 0).
        ShardPlacement pBoost = x3d.SelectShardPlacement(6, preferLargeCache: false);
        Assert.Equal(1, pBoost.PrimaryL3Index);
        Assert.All(pBoost.ShardMasks, m => Assert.Equal(0x5555_0000UL, m.Mask));

        // preferLargeCache = true: selects 96 MiB V-Cache CCD0, still excluding Core 0 when room permits!
        ShardPlacement pVCache = x3d.SelectShardPlacement(6, preferLargeCache: true);
        Assert.Equal(0, pVCache.PrimaryL3Index);
        Assert.True(pVCache.ConfinedToSingleL3);
        Assert.All(pVCache.ShardMasks, m =>
        {
            Assert.Equal(0x0000_5554UL, m.Mask);
            Assert.Equal(0UL, m.Mask & 1UL);
        });
    }

    [Fact]
    public void MultiGroup_Over64Cpus_Preserves_GroupAffinity_Without_Truncation()
    {
        // Dual-socket / >64-CPU Windows topology spanning Group 0 (64T) and Group 1 (64T).
        CpuTopology multiGroup = CpuTopology.CreateForTesting(
        [
            new L3Domain(0, Group: 0, LogicalMask: 0xFFFF_FFFF_FFFF_FFFFUL, PhysicalMask: 0x5555_5555_5555_5555UL, PerformanceLogicalMask: 0xFFFF_FFFF_FFFF_FFFFUL, PerformancePhysicalMask: 0x5555_5555_5555_5555UL, CacheSizeBytes: 64u * 1024 * 1024),
            new L3Domain(1, Group: 1, LogicalMask: 0xFFFF_FFFF_FFFF_FFFFUL, PhysicalMask: 0x5555_5555_5555_5555UL, PerformanceLogicalMask: 0xFFFF_FFFF_FFFF_FFFFUL, PerformancePhysicalMask: 0x5555_5555_5555_5555UL, CacheSizeBytes: 64u * 1024 * 1024),
        ]);

        // 16 shards fit in Group 1 physical cores (bit 0 of Group 1 is NOT Core 0 of Group 0!).
        ShardPlacement p16 = multiGroup.SelectShardPlacement(16);
        Assert.True(p16.ConfinedToSingleL3);
        Assert.Equal(1, p16.PrimaryL3Index);
        Assert.All(p16.ShardMasks, m =>
        {
            Assert.Equal((ushort)1, m.Group);
            Assert.Equal(0x5555_5555_5555_5555UL, m.Mask);
        });

        // Multi-group relaxed mask returns ProcessorMask.None so OS can schedule freely across both groups.
        Assert.True(multiGroup.GetRelaxedMaskAvoidingCore0().IsEmpty);
    }

    [Fact]
    public void Restricted_Container_Mask_And_Fallback_Topology_Degrade_Gracefully()
    {
        // Container capped to 4 logical CPUs (2 physical cores) with 8 requested shards (PopCount < shardCount).
        CpuTopology container = CpuTopology.CreateForTesting(
        [
            new L3Domain(0, Group: 0, LogicalMask: 0x0FUL, PhysicalMask: 0x05UL, PerformanceLogicalMask: 0x0FUL, PerformancePhysicalMask: 0x05UL, CacheSizeBytes: 16u * 1024 * 1024),
        ]);

        ShardPlacement p8 = container.SelectShardPlacement(8);
        Assert.False(p8.ConfinedToSingleL3);
        Assert.False(p8.SpilledAcrossL3);
        Assert.All(p8.ShardMasks, m => Assert.Equal(0x0EUL, m.Mask)); // Core 0 excluded while 3 CPUs remain

        // Single-CPU container: keeps CPU 0 so mask is never empty.
        CpuTopology singleCpu = CpuTopology.CreateForTesting(
        [
            new L3Domain(0, Group: 0, LogicalMask: 0x01UL, PhysicalMask: 0x01UL, PerformanceLogicalMask: 0x01UL, PerformancePhysicalMask: 0x01UL, CacheSizeBytes: 0),
        ]);
        ShardPlacement p1 = singleCpu.SelectShardPlacement(1);
        Assert.True(p1.ConfinedToSingleL3);
        Assert.Equal(0x01UL, p1.ShardMasks[0].Mask);

        // Fallback topology returns unpinned masks.
        CpuTopology fallback = CpuTopology.CreateForTesting([], isFallback: true);
        Assert.True(fallback.IsFallback);
        ShardPlacement pFb = fallback.SelectShardPlacement(4);
        Assert.False(pFb.ConfinedToSingleL3);
        Assert.All(pFb.ShardMasks, m => Assert.True(m.IsEmpty));
    }
}
