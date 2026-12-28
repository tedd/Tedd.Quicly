using System.Numerics;
using Tedd.Quicly.Core.Memory;

namespace Tedd.Quicly.Core.Tests.Memory;

public unsafe class SlabAllocatorAdaptiveTests
{
    [Fact]
    public void DefaultFreeListShards_Is_PowerOfTwo_In_Range_8_To_32()
    {
        int shards = SlabAllocatorOptions.DefaultFreeListShards;
        Assert.InRange(shards, 8, 32);
        Assert.True(BitOperations.IsPow2(shards));
        Assert.Equal(shards, new SlabAllocatorOptions().FreeListShards);
    }

    [Fact]
    public void TryRentWithPointer_Matches_GetPointer_Across_All_Classes()
    {
        using var allocator = new SlabAllocator(new SlabAllocatorOptions
        {
            FreeListShards = 8,
            SizeClasses = [new(64, 64), new(256, 32), new(1536, 16), new(4096, 8)],
            ValidateLeases = true,
        });

        int[] requests = [0, 1, 64, 65, 256, 1000, 1536, 4096];
        var rented = new List<BufferLease>();
        foreach (int req in requests)
        {
            Assert.True(allocator.TryRentWithPointer(req, out BufferLease lease, out byte* ptr));
            Assert.False(lease.IsEmpty);
            Assert.True(ptr == allocator.GetPointer(in lease));
            ptr[0] = 0xAB;
            Assert.Equal((byte)0xAB, allocator.GetSpan(in lease)[0]);
            rented.Add(lease);
        }

        allocator.ReturnMany(rented.ToArray());
        Assert.Equal(0, allocator.GetStatistics().TotalRentedBytes);
    }

    [Fact]
    public void ReturnMany_Handles_Mixed_Classes_Shards_Large_Batches_And_Invalid_Rollback()
    {
        using var allocator = new SlabAllocator(new SlabAllocatorOptions
        {
            FreeListShards = 8,
            SizeClasses = [new(64, 256), new(256, 128)],
            ValidateLeases = true,
        });

        // Rent 96 mixed-size blocks across shards on a single producer (also exercises TryRentSlow empty-shard migration!).
        BufferLease[] leases = new BufferLease[96];
        for (int i = 0; i < leases.Length; i++)
        {
            int size = (i % 3 == 0) ? 200 : 48;
            Assert.True(allocator.TryRentWithPointer(size, out leases[i], out byte* p));
            Assert.True(p != null);
        }

        Assert.Equal(32 * 256 + 64 * 64, allocator.GetStatistics().TotalRentedBytes);

        // Include a fabricated stale lease in the same (class, shard) run -> ReturnMany validates the run
        // before pushing and throws InvalidOperationException without mutating the valid lease in that run.
        BufferLease bogus = new(
            classIndex: (byte)leases[0].ClassIndex,
            shard: (byte)leases[0].Shard,
            generation: (ushort)(leases[0].Generation + 77),
            blockIndex: leases[0].BlockIndex,
            offset: leases[0].Offset,
            length: leases[0].Length);
        BufferLease[] badBatch = [leases[0], bogus];
        Assert.Throws<InvalidOperationException>(() => allocator.ReturnMany(badBatch));

        // Because the bad run was rejected before pushing, ALL 96 valid leases remain rented and return cleanly!
        allocator.ReturnMany(leases);
        Assert.Equal(0, allocator.GetStatistics().TotalRentedBytes);
        Assert.Equal(0, allocator.GetStatistics().TotalExhaustions);

        // Fresh allocator for clean all-valid mixed-batch ReturnMany test (>32 items across classes & shards).
        using var cleanAlloc = new SlabAllocator(new SlabAllocatorOptions
        {
            FreeListShards = 8,
            SizeClasses = [new(64, 256), new(256, 128)],
            ValidateLeases = true,
        });

        BufferLease[] mixed = new BufferLease[80];
        for (int i = 0; i < mixed.Length; i++)
        {
            Assert.True(cleanAlloc.TryRent((i & 1) == 0 ? 32 : 128, out mixed[i]));
        }

        cleanAlloc.ReturnMany(mixed);
        Assert.Equal(0, cleanAlloc.GetStatistics().TotalRentedBytes);
        Assert.Equal(0, cleanAlloc.GetStatistics().TotalExhaustions);
    }

    [Fact]
    public void EmptyShard_Migration_Under_SingleProducer_Burst_Recovers_Without_Exhaustion()
    {
        // 16 shards x 4 blocks/shard = 64 blocks total. Single thread renting all 64 blocks forces stealing across
        // all 15 other shards via TryRentSlow and migrating t_shardSlot away from empty shards.
        using var allocator = new SlabAllocator(new SlabAllocatorOptions
        {
            FreeListShards = 16,
            SizeClasses = [new(64, 64)],
            ValidateLeases = true,
        });

        BufferLease[] all = new BufferLease[64];
        for (int i = 0; i < all.Length; i++)
        {
            Assert.True(allocator.TryRentWithPointer(64, out all[i], out byte* ptr));
            Assert.True(ptr != null);
        }

        Assert.False(allocator.TryRentWithPointer(64, out BufferLease empty, out byte* nullPtr));
        Assert.True(empty.IsEmpty);
        Assert.True(nullPtr == null);

        allocator.ReturnMany(all);
        Assert.Equal(0, allocator.GetStatistics().TotalRentedBytes);

        // Rent all 64 again cleanly after batched return.
        for (int i = 0; i < all.Length; i++)
        {
            Assert.True(allocator.TryRent(64, out all[i]));
        }
        allocator.ReturnMany(all);
        Assert.Equal(0, allocator.GetStatistics().TotalRentedBytes);
    }
}
