using System.Diagnostics;
using Tedd.Quicly.Core.Channels;
using Tedd.Quicly.Core.Session;
using Tedd.Quicly.Core.Time;

namespace Tedd.Quicly.Server.Tests;

/// <summary>
/// Tests for <see cref="QuiclyServer"/> low-latency features: <see cref="ChannelOptions.HoldUntilFlushWindow"/> during
/// deadline-driven <see cref="QuiclyServer.PollAll"/> vs explicit <see cref="QuiclyServer.FlushAll"/>,
/// <see cref="ServerShardOptions.AutonomousCoordinator"/>, and high-resolution microsecond waits in
/// <see cref="HybridShardSignal"/>.
/// </summary>
public sealed class LowLatencyServerTests
{
    [Fact]
    public void AutonomousCoordinator_Option_Requires_AdaptiveAutonomous_Mode()
    {
        ServerShardOptions opts = new() { Mode = ShardExecutionMode.Disabled, AutonomousCoordinator = true };
        Assert.Throws<ArgumentException>(() => opts.Validate());

        opts.Mode = ShardExecutionMode.AdaptiveTickDriven;
        Assert.Throws<ArgumentException>(() => opts.Validate());

        opts.Mode = ShardExecutionMode.AdaptiveAutonomous;
        opts.Validate(); // valid
    }

    [Fact]
    public async Task PollAll_FlushDue_Respects_HoldUntilFlushWindow_While_FlushAll_Overrides_It()
    {
        ChannelTable table = ChannelTable.Create()
            .Add(2, "fast", ChannelMode.UnreliableUnordered, o =>
            {
                o.FlushWindowMicros = 3_000;
                o.HoldUntilFlushWindow = true;
            })
            .Add(3, "slow", ChannelMode.UnreliableUnordered, o =>
            {
                o.FlushWindowMicros = 15_000;
                o.HoldUntilFlushWindow = true;
            })
            .Build();

        await using ServerFixture f = new(o => o.Channels = table);
        using QuiclyPeer client = QuiclyPeer.Connect(f.Connector, f.SimListener.LocalEndPoint, "test", table, new PeerOptions { Clock = f.Clock });
        Assert.True(f.RunUntil(() =>
        {
            client.Poll();
            client.Flush();
            return client.State == PeerState.Connected && f.Server.AdmittedCount == 1;
        }));
        QuiclyPeer serverPeer = f.ServerPeerOf(client);

        List<ushort> received = [];
        client.RegisterHandler(2, (QuiclyPeer _, in ReceiveHeader h, ReadOnlySpan<byte> _) => received.Add(h.Channel));
        client.RegisterHandler(3, (QuiclyPeer _, in ReceiveHeader h, ReadOnlySpan<byte> _) => received.Add(h.Channel));

        long t0 = f.Clock.NowMicros;
        Assert.True(serverPeer.SendCopy(new SendHeader(2), [1]).IsAdmitted);
        Assert.True(serverPeer.SendCopy(new SendHeader(3), [2]).IsAdmitted);
        // Trigger deadline tracking via PollAll at t0 + 3_000: ch 2 must flush, ch 3 must stay held until t0 + 15_000!
        f.Server.PollAll();
        f.Network.Advance(3_000);
        f.Server.PollAll(); // calls FlushDue -> flushes ch 2 ONLY!
        f.Network.Advance(2_000);
        client.Poll();

        Assert.Single(received, (ushort)2);
        Assert.Equal(t0 + 15_000, serverPeer.NextFlushDeadlineMicros);

        // Explicit FlushAll acts as an unconditional barrier and flushes ch 3 early!
        f.Server.FlushAll();
        f.Network.Advance(2_000);
        client.Poll();
        Assert.Equal(new ushort[] { 2, 3 }, received);
    }

    [Fact]
    public async Task AdaptiveAutonomous_With_AutonomousCoordinator_Runs_EndToEnd_Without_Manual_PollAll()
    {
        ChannelTable table = ChannelTable.Create()
            .Add(2, "events", ChannelMode.UnreliableUnordered)
            .Add(3, "coalesce-win", ChannelMode.UnreliableSequenced, o =>
            {
                o.Keyed = true;
                o.CoalesceOnSend = true;
                o.FlushWindowMicros = 2_000;
                o.HoldUntilFlushWindow = true;
                o.ExpiryMicros = 0;
            })
            .Add(4, "rpc", ChannelMode.ReliableOrdered, o => o.RequestResponse = true)
            .Build();

        // Use real MonotonicClock so autonomous threads and simulated network share wall clock smoothly, OR drive simulated network from test thread!
        await using ServerFixture f = new(o =>
        {
            o.Channels = table;
            o.ExpectedPeers = 8;
            o.MaxPeers = 16;
            o.PeerOptions.ThreadSafeSend = true;
            o.Sharding.Mode = ShardExecutionMode.AdaptiveAutonomous;
            o.Sharding.AutonomousCoordinator = true;
            o.Sharding.MinShards = 2;
            o.Sharding.MaxShards = 2;
            o.Sharding.ConfineToLastL3 = false;
        });

        int serverAdmitted = 0;
        int serverRpcCount = 0;
        f.Server.PeerAdmitted += peer =>
        {
            Interlocked.Increment(ref serverAdmitted);
            peer.RegisterHandler(2, (QuiclyPeer p, in ReceiveHeader _, ReadOnlySpan<byte> data) =>
            {
                p.SendCopy(new SendHeader(2), data, SendOptions.Immediate);
            });
            peer.RegisterHandler(4, (QuiclyPeer p, in ReceiveHeader req, ReadOnlySpan<byte> data) =>
            {
                Interlocked.Increment(ref serverRpcCount);
                p.Respond(in req, data, SendOptions.Immediate);
            });
        };

        // Connect 4 clients WITHOUT ever calling f.Server.PollAll() or f.Server.FlushAll() manually!
        const int ClientCount = 4;
        QuiclyPeer[] clients = new QuiclyPeer[ClientCount];
        int[] clientEchoes = new int[ClientCount];
        for (int i = 0; i < ClientCount; i++)
        {
            int idx = i;
            QuiclyPeer c = QuiclyPeer.Connect(f.Connector, f.SimListener.LocalEndPoint, "test", table, new PeerOptions { Clock = f.Clock });
            c.RegisterHandler(2, (QuiclyPeer _, in ReceiveHeader _, ReadOnlySpan<byte> _) => Interlocked.Increment(ref clientEchoes[idx]));
            clients[i] = c;
        }

        // Advance simulated network while autonomous coordinator + shard worker admit and poll everyone automatically!
        Stopwatch sw = Stopwatch.StartNew();
        while (sw.Elapsed < TimeSpan.FromSeconds(5))
        {
            f.Network.Advance(1_000);
            bool allConnected = true;
            for (int i = 0; i < ClientCount; i++)
            {
                clients[i].Poll();
                clients[i].Flush();
                if (clients[i].State != PeerState.Connected) allConnected = false;
            }

            if (allConnected && Volatile.Read(ref serverAdmitted) == ClientCount)
            {
                break;
            }

            Thread.Sleep(1);
        }

        Assert.Equal(ClientCount, Volatile.Read(ref serverAdmitted));
        Assert.True(f.Server.GetShardTelemetry().SpawnedWorkerThreads >= 2);

        // Send immediate datagrams and immediate RPCs from every client.
        var rpcs = new ValueTask<ReceiveLease>[ClientCount];
        for (int i = 0; i < ClientCount; i++)
        {
            Assert.True(clients[i].SendCopy(new SendHeader(2), [(byte)(i + 1)], SendOptions.Immediate).IsAdmitted);
            rpcs[i] = clients[i].SendRequestAsync(new SendHeader(4), new byte[] { (byte)(i + 10), 0xAB }, TimeSpan.FromSeconds(5), SendOptions.Immediate);
        }

        sw.Restart();
        while (sw.Elapsed < TimeSpan.FromSeconds(5))
        {
            f.Network.Advance(1_000);
            bool done = true;
            for (int i = 0; i < ClientCount; i++)
            {
                clients[i].Poll();
                clients[i].Flush();
                if (Volatile.Read(ref clientEchoes[i]) < 1 || !rpcs[i].IsCompleted) done = false;
            }

            if (done) break;
            Thread.Sleep(1);
        }

        for (int i = 0; i < ClientCount; i++)
        {
            Assert.Equal(1, Volatile.Read(ref clientEchoes[i]));
            Assert.True(rpcs[i].IsCompletedSuccessfully);
            ReceiveLease lease = await rpcs[i];
            Assert.Equal(new byte[] { (byte)(i + 10), 0xAB }, lease.Payload.ToArray());
            clients[i].Release(in lease);
            clients[i].Dispose();
        }

        Assert.Equal(ClientCount, Volatile.Read(ref serverRpcCount));
    }

    [Fact]
    public void HybridShardSignal_WaitUntilMicros_Wakes_On_Signal_And_Completes_Short_Deadlines_Promptly()
    {
        using HybridShardSignal signal = new(initialSpinBudget: 16);
        MonotonicClock clock = MonotonicClock.Instance;

        // 1. Sub-millisecond 300 µs wait completes promptly (well below 10 ms).
        long start = clock.NowMicros;
        bool signaled = signal.WaitUntilMicros(start + 300, clock, maxSpinIterations: 16);
        long elapsed = clock.NowMicros - start;
        Assert.False(signaled);
        Assert.True(elapsed >= 250, $"Returned too early: {elapsed} us");
        Assert.True(elapsed < 10_000, $"Sub-ms wait overshot excessively: {elapsed} us");

        // 2. 2 ms high-resolution wait completes well below the 15.6 ms default Windows system timer tick (take best of 3 under parallel CPU load).
        long best2Ms = long.MaxValue;
        for (int attempt = 0; attempt < 3; attempt++)
        {
            long start2 = clock.NowMicros;
            bool signaled2 = signal.WaitUntilMicros(start2 + 2_000, clock, maxSpinIterations: 16);
            long elapsed2 = clock.NowMicros - start2;
            Assert.False(signaled2);
            Assert.True(elapsed2 >= 1_500, $"Returned too early: {elapsed2} us");
            if (elapsed2 < best2Ms) best2Ms = elapsed2;
        }

        Assert.True(best2Ms < 12_000, $"2 ms high-res wait overshot to coarse tick: best of 3 was {best2Ms} us");

        // 3. Cross-thread Signal() wakes a long WaitUntilMicros immediately (measure actual wake latency after Signal()).
        using ManualResetEventSlim waiting = new(false);
        long wokeAt = 0;
        bool wasSignaled = false;
        Thread waiter = new(() =>
        {
            long t = clock.NowMicros;
            waiting.Set();
            wasSignaled = signal.WaitUntilMicros(t + 2_000_000, clock, maxSpinIterations: 8, maxWaitMicros: 2_000_000);
            Volatile.Write(ref wokeAt, clock.NowMicros);
        });
        waiter.Start();
        Assert.True(waiting.Wait(TimeSpan.FromSeconds(2)));
        Thread.Sleep(2);
        long signaledAt = clock.NowMicros;
        signal.Signal();
        Assert.True(waiter.Join(TimeSpan.FromSeconds(2)));
        Assert.True(wasSignaled);
        long wakeLatency = Volatile.Read(ref wokeAt) - signaledAt;
        Assert.True(wakeLatency < 50_000, $"Cross-thread signal wake latency took too long: {wakeLatency} us");
    }
}
