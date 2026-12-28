// Purpose: verify multi-threaded sharded polling, flushing, and close-finalization handoff in QuiclyServer.
// Responsibilities: exercise ConfigureShards, AssignPeerShard, PollShard, FlushShard, StopSharding, and non-zero shard PeerClosed handoff.
// Design intent: ensure sharded ownership delivers every message across shards and cleanly finalizes closed peers on Coordinator Shard 0.
using System.Collections.Concurrent;
using Tedd.Quicly.Core.Control;
using Tedd.Quicly.Core.Session;

namespace Tedd.Quicly.Server.Tests;

public class ShardedServerTests
{
    private const long Tick = 4_000;

    [Fact]
    public async Task Sharded_Peers_Exchange_Messages_And_Finalize_Close_On_Coordinator()
    {
        await using ServerFixture f = new(o =>
        {
            o.ExpectedPeers = 8;
            o.MaxPeers = 8;
        }, start: false);

        var wokenShards = new ConcurrentDictionary<int, int>();
        f.Server.ConfigureShards(4, shard => wokenShards.AddOrUpdate(shard, 1, (_, c) => c + 1));

        var closedPeers = new List<QuiclyPeer>();
        f.Server.PeerClosed += (peer, _) => closedPeers.Add(peer);
        await f.Server.StartAsync();

        var clients = new QuiclyPeer[4];
        var serverPeers = new QuiclyPeer[4];
        var serverReceived = new int[4];
        var clientReceived = new int[4];

        for (int i = 0; i < 4; i++)
        {
            int idx = i;
            clients[idx] = f.ConnectAdmitted();
            clients[idx].RegisterHandler(4, (QuiclyPeer _, in ReceiveHeader _, ReadOnlySpan<byte> payload) =>
            {
                if (payload.Length == 8) Interlocked.Increment(ref clientReceived[idx]);
            });
            serverPeers[idx] = f.ServerPeerOf(clients[idx]);
            serverPeers[idx].RegisterHandler(4, (QuiclyPeer p, in ReceiveHeader h, ReadOnlySpan<byte> payload) =>
            {
                Interlocked.Increment(ref serverReceived[idx]);
                p.SendCopy(new SendHeader(h.Channel), payload);
            });
            if (idx > 0)
            {
                f.Server.AssignPeerShard(serverPeers[idx], idx);
            }
        }

        byte[] msg = [1, 2, 3, 4, 5, 6, 7, 8];
        for (int round = 0; round < 5; round++)
        {
            for (int i = 0; i < 4; i++)
            {
                Assert.True(clients[i].SendCopy(new SendHeader(4), msg).IsAdmitted);
            }

            for (int step = 0; step < 8; step++)
            {
                f.Network.Advance(Tick);
                f.PumpClients();
                f.Server.PollAll();
                f.Server.FlushAll();
                for (int s = 1; s < 4; s++)
                {
                    f.Server.PollShard(s);
                    f.Server.FlushShard(s);
                }
            }
        }

        for (int i = 0; i < 4; i++)
        {
            Assert.Equal(5, serverReceived[i]);
            Assert.Equal(5, clientReceived[i]);
        }

        // Non-zero shards must have been woken when traffic arrived.
        Assert.True(wokenShards.ContainsKey(1));
        Assert.True(wokenShards.ContainsKey(2));
        Assert.True(wokenShards.ContainsKey(3));

        // Closing a peer owned by Shard 2 must hand off finalization to Coordinator Shard 0.
        clients[2].Close(CloseReason.Normal);
        for (int step = 0; step < 30 && closedPeers.Count == 0; step++)
        {
            f.Network.Advance(Tick);
            f.PumpClients();
            for (int s = 1; s < 4; s++)
            {
                f.Server.PollShard(s);
                f.Server.FlushShard(s);
            }
            f.Server.PollAll();
            f.Server.FlushAll();
        }

        Assert.Contains(serverPeers[2], closedPeers);

        // StopSharding reverts remaining peers back to Shard 0 before fixture StopAsync.
        f.Server.StopSharding();
        Assert.Equal(1, f.Server.ShardCount);
    }
}
