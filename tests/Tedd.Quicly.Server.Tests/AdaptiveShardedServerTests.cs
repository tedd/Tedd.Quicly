using System.Collections.Concurrent;
using Tedd.Quicly.Core.Control;
using Tedd.Quicly.Core.Memory;
using Tedd.Quicly.Core.Session;

namespace Tedd.Quicly.Server.Tests;

public class AdaptiveShardedServerTests
{
    private const long Tick = 4_000;

    private static CpuTopology SyntheticDualCcd() => CpuTopology.CreateForTesting(
    [
        new L3Domain(0, Group: 0, LogicalMask: 0x0000_FFFFUL, PhysicalMask: 0x0000_5555UL, PerformanceLogicalMask: 0x0000_FFFFUL, PerformancePhysicalMask: 0x0000_5555UL, CacheSizeBytes: 32u * 1024 * 1024),
        new L3Domain(1, Group: 0, LogicalMask: 0xFFFF_0000UL, PhysicalMask: 0x5555_0000UL, PerformanceLogicalMask: 0xFFFF_0000UL, PerformancePhysicalMask: 0x5555_0000UL, CacheSizeBytes: 32u * 1024 * 1024),
    ]);

    [Fact]
    public async Task AdaptiveTickDriven_Delivers_All_Messages_And_Scales_With_Hysteresis()
    {
        await using ServerFixture f = new(o =>
        {
            o.ExpectedPeers = 32;
            o.MaxPeers = 64;
            o.Sharding.Mode = ShardExecutionMode.AdaptiveTickDriven;
            o.Sharding.MinShards = 1;
            o.Sharding.MaxShards = 8;
            o.Sharding.ParallelPeerThreshold = 8;
            o.Sharding.MinPeersPerShard = 4;
            o.Sharding.ScaleDownHysteresisTicks = 4;
            o.Sharding.ConfineToLastL3 = false; // Avoid pinning threads in synthetic unit test
            o.Sharding.Topology = SyntheticDualCcd();
        });

        const int peerCount = 24;
        var clients = new QuiclyPeer[peerCount];
        var serverReceived = new int[peerCount];
        var clientReceived = new int[peerCount];

        for (int i = 0; i < peerCount; i++)
        {
            int idx = i;
            clients[idx] = f.ConnectAdmitted();
            clients[idx].RegisterHandler(2, (QuiclyPeer _, in ReceiveHeader _, ReadOnlySpan<byte> _) => Interlocked.Increment(ref clientReceived[idx]));
            clients[idx].RegisterHandler(4, (QuiclyPeer _, in ReceiveHeader _, ReadOnlySpan<byte> _) => Interlocked.Increment(ref clientReceived[idx]));

            QuiclyPeer sp = f.ServerPeerOf(clients[idx]);
            sp.RegisterHandler(2, (QuiclyPeer p, in ReceiveHeader h, ReadOnlySpan<byte> data) =>
            {
                Interlocked.Increment(ref serverReceived[idx]);
                p.SendCopy(new SendHeader(h.Channel), data);
            });
            sp.RegisterHandler(4, (QuiclyPeer p, in ReceiveHeader h, ReadOnlySpan<byte> data) =>
            {
                Interlocked.Increment(ref serverReceived[idx]);
                p.SendCopy(new SendHeader(h.Channel), data);
            });
        }

        byte[] payload = [10, 20, 30, 40, 50, 60, 70, 80];
        int peakActiveWorkers = 1;

        // Phase 1: Burst across all 24 peers -> engages parallel waves.
        for (int round = 0; round < 6; round++)
        {
            for (int i = 0; i < peerCount; i++)
            {
                Assert.True(clients[i].SendCopy(new SendHeader(2), payload).IsAdmitted);
                Assert.True(clients[i].SendCopy(new SendHeader(4), payload).IsAdmitted);
            }

            for (int step = 0; step < 6; step++)
            {
                f.Network.Advance(Tick);
                f.PumpClients();
                f.Server.PollAll();
                f.Server.FlushAll((uint)(round * 6 + step + 1));
                int w = f.Server.GetShardTelemetry().ActiveWorkers;
                if (w > peakActiveWorkers)
                {
                    peakActiveWorkers = w;
                }
            }
        }

        for (int i = 0; i < peerCount; i++)
        {
            Assert.Equal(12, serverReceived[i]);
            Assert.Equal(12, clientReceived[i]);
        }

        ServerShardTelemetry burstTel = f.Server.GetShardTelemetry();
        Assert.Equal(ShardExecutionMode.AdaptiveTickDriven, burstTel.Mode);
        Assert.True(burstTel.ParallelWaves > 0);
        Assert.True(peakActiveWorkers > 1);

        // Phase 2: Sustained idle cool-down -> contracts back smoothly to inline waves.
        long inlineBefore = burstTel.InlineWaves;
        for (int step = 0; step < 40; step++)
        {
            f.Network.Advance(Tick);
            f.Server.PollAll();
            f.Server.FlushAll((uint)(100 + step));
        }

        ServerShardTelemetry idleTel = f.Server.GetShardTelemetry();
        Assert.True(idleTel.InlineWaves > inlineBefore);
        Assert.Equal(1, idleTel.ActiveWorkers);
    }

    [Fact]
    public async Task AdaptiveTickDriven_SendShared_Dense_And_Subset_And_Concurrent_Close_Finalization()
    {
        await using ServerFixture f = new(o =>
        {
            o.ExpectedPeers = 24;
            o.MaxPeers = 48;
            o.Sharding.Mode = ShardExecutionMode.AdaptiveTickDriven;
            o.Sharding.MinShards = 2;
            o.Sharding.MaxShards = 4;
            o.Sharding.ParallelPeerThreshold = 4;
            o.Sharding.MinPeersPerShard = 4;
            o.Sharding.ConfineToLastL3 = false;
        });

        const int peerCount = 20;
        var clients = new QuiclyPeer[peerCount];
        var serverPeers = new QuiclyPeer[peerCount];
        var recvCounts = new int[peerCount];

        for (int i = 0; i < peerCount; i++)
        {
            int idx = i;
            clients[idx] = f.ConnectAdmitted();
            clients[idx].RegisterHandler(2, (QuiclyPeer _, in ReceiveHeader _, ReadOnlySpan<byte> payload) =>
            {
                if (payload.Length == 64 && payload[0] == 0x5A)
                {
                    Interlocked.Increment(ref recvCounts[idx]);
                }
            });
            serverPeers[idx] = f.ServerPeerOf(clients[idx]);
        }

        // 1. Dense broadcast via server.AdmittedPeers
        Assert.True(f.Server.Allocator.TryRent(64, out BufferLease block1));
        f.Server.Allocator.GetSpan(in block1).Slice(0, 64).Fill(0x5A);
        SharedLease shared1 = f.Server.SharedLeases.Share(in block1, 1);

        SharedSendResult denseResult = f.Server.SendShared(f.Server.AdmittedPeers, new SendHeader(2), shared1, 64);
        Assert.Equal(peerCount, denseResult.AdmittedCount);
        Assert.Equal(0, denseResult.RejectedCount);
        Assert.True(denseResult.AllAdmitted);
        f.Server.SharedLeases.Release(in shared1);

        // 2. Partial subset PeerSet including an empty/free slot (exercises non-dense fallback + rejected status)
        PeerSet subset = f.Server.CreateSet();
        for (int i = 0; i < peerCount; i += 2)
        {
            subset.Add(serverPeers[i]);
        }
        subset.Add(45); // free slot

        Assert.True(f.Server.Allocator.TryRent(64, out BufferLease block2));
        f.Server.Allocator.GetSpan(in block2).Slice(0, 64).Fill(0x5A);
        SharedLease shared2 = f.Server.SharedLeases.Share(in block2, 1);

        SharedSendResult subsetResult = f.Server.SendShared(subset, new SendHeader(2), shared2, 64);
        Assert.Equal(peerCount / 2, subsetResult.AdmittedCount);
        Assert.Equal(1, subsetResult.RejectedCount);
        Assert.Equal(SendStatus.NotConnected, subsetResult.GetStatus(45));
        f.Server.SharedLeases.Release(in shared2);

        for (int step = 0; step < 12; step++)
        {
            f.Network.Advance(Tick);
            f.Server.PollAll();
            f.Server.FlushAll((uint)(step + 1));
            f.PumpClients();
        }

        for (int i = 0; i < peerCount; i++)
        {
            int expected = (i & 1) == 0 ? 2 : 1;
            Assert.Equal(expected, recvCounts[i]);
        }

        Assert.Equal(0, f.Server.SharedLeases.GetReferenceCount(in shared1));
        Assert.Equal(0, f.Server.SharedLeases.GetReferenceCount(in shared2));

        // 3. Concurrent close across shards + SIMD deadline scans: close half the peers at once.
        for (int i = 0; i < peerCount; i += 2)
        {
            clients[i].Close(CloseReason.Normal);
        }

        for (int step = 0; step < 30 && f.Closed.Count < peerCount / 2; step++)
        {
            f.Network.Advance(Tick);
            f.PumpClients();
            f.Server.PollAll();
            f.Server.FlushAll((uint)(50 + step));
        }

        Assert.Equal(peerCount / 2, f.Closed.Count);
        Assert.Equal(peerCount / 2, f.Server.AdmittedCount);
    }

    [Fact]
    public async Task AdaptiveTickDriven_Simd_PollDue_Handles_SwapRemove_Inside_Deadline_Callback()
    {
        // Put >12 peers across 2 shards (>4 per shard so Vector256<long> SIMD deadline loop + scalar tail both execute).
        await using ServerFixture f = new(o =>
        {
            o.ExpectedPeers = 24;
            o.MaxPeers = 32;
            o.PeerOptions.PingInterval = TimeSpan.FromMilliseconds(20);
            o.PeerOptions.HeartbeatTimeout = TimeSpan.FromMilliseconds(100);
            o.Sharding.Mode = ShardExecutionMode.AdaptiveTickDriven;
            o.Sharding.MinShards = 2;
            o.Sharding.MaxShards = 2;
            o.Sharding.ParallelPeerThreshold = 4;
            o.Sharding.MinPeersPerShard = 4;
            o.Sharding.ConfineToLastL3 = false;
        });

        const int peerCount = 16;
        for (int i = 0; i < peerCount; i++)
        {
            f.ConnectAdmitted();
        }

        // Advance past HeartbeatTimeout without pumping clients -> every peer's poll deadline triggers timeout & close!
        for (int step = 0; step < 40 && f.Closed.Count < peerCount; step++)
        {
            f.Network.Advance(10_000); // +10 ms per step
            f.Server.PollAll();
            f.Server.FlushAll((uint)(step + 1));
        }

        Assert.Equal(peerCount, f.Closed.Count);
        Assert.Equal(0, f.Server.AdmittedCount);
    }

    [Fact]
    public async Task AdaptiveAutonomous_Workers_Process_Traffic_And_Dispose_Cleanly()
    {
        // Use thread-safe SimulatedNetwork pumping on coordinator while autonomous shard workers run concurrently.
        var received = new ConcurrentDictionary<int, int>();
        await using ServerFixture f = new(o =>
        {
            o.ExpectedPeers = 12;
            o.MaxPeers = 16;
            o.Sharding.Mode = ShardExecutionMode.AdaptiveAutonomous;
            o.Sharding.MinShards = 3;
            o.Sharding.MaxShards = 3;
            o.Sharding.ConfineToLastL3 = false;
        });

        const int peerCount = 6;
        var clients = new QuiclyPeer[peerCount];
        for (int i = 0; i < peerCount; i++)
        {
            int idx = i;
            clients[idx] = f.ConnectAdmitted();
            QuiclyPeer sp = f.ServerPeerOf(clients[idx]);
            sp.RegisterHandler(4, (QuiclyPeer _, in ReceiveHeader _, ReadOnlySpan<byte> payload) =>
            {
                if (payload.Length == 4)
                {
                    received.AddOrUpdate(idx, 1, static (_, c) => c + 1);
                }
            });
        }

        ServerShardTelemetry tel = f.Server.GetShardTelemetry();
        Assert.Equal(ShardExecutionMode.AdaptiveAutonomous, tel.Mode);
        Assert.Equal(3, tel.LogicalShards);
        Assert.Equal(2, tel.SpawnedWorkerThreads);

        byte[] data = [1, 2, 3, 4];
        for (int i = 0; i < peerCount; i++)
        {
            Assert.True(clients[i].SendCopy(new SendHeader(4), data).IsAdmitted);
        }

        long deadline = Environment.TickCount64 + 3_000;
        while (received.Values.Sum() < peerCount && Environment.TickCount64 < deadline)
        {
            f.Network.Advance(Tick);
            f.PumpClients();
            f.Server.PollAll();
            f.Server.FlushAll();
            Thread.Sleep(5);
        }

        Assert.Equal(peerCount, received.Values.Sum());
    }

    [Fact]
    public async Task QuiclyServer_AutoRefreshes_CachedClock_On_PollAll_And_FlushAll()
    {
        var inner = new Tedd.Quicly.Core.Time.VirtualClock(10_000);
        var cached = new Tedd.Quicly.Core.Time.CachedClock(inner);
        await using ServerFixture f = new(o =>
        {
            o.PeerOptions.Clock = cached;
        });

        Assert.Equal(10_000, cached.NowMicros);
        inner.AdvanceMicros(5_000);
        Assert.Equal(10_000, cached.NowMicros);

        f.Server.PollAll();
        Assert.Equal(15_000, cached.NowMicros);

        inner.AdvanceMicros(7_500);
        Assert.Equal(15_000, cached.NowMicros);

        f.Server.FlushAll();
        Assert.Equal(22_500, cached.NowMicros);
    }
}
