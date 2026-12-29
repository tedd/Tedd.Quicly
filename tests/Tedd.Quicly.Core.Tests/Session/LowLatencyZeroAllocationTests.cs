using Tedd.Quicly.Core.Channels;
using Tedd.Quicly.Core.Session;
using Tedd.Quicly.Testing.Simulation;

namespace Tedd.Quicly.Core.Tests.Session;

/// <summary>
/// Zero-allocation guards (ADR 0008) for every new low-latency path: <see cref="ChannelOptions.CoalesceOnSend"/>,
/// <see cref="SendMode.Windowed"/> + <see cref="QuiclyPeer.FlushDue"/>, <see cref="ChannelOptions.AutoFlushOnFull"/>,
/// immediate RPCs, and <see cref="TransportMessageHandler"/> + <see cref="QuiclyPeer.TrySendDatagramDirect"/>.
/// </summary>
public sealed class LowLatencyZeroAllocationTests
{
    [Fact]
    public void Windowed_CoalesceOnSend_And_AutoFlushOnFull_Allocate_Zero_Bytes_In_Steady_State()
    {
        ChannelTable table = ChannelTable.Create()
            .Add(2, "auto-dg", ChannelMode.UnreliableUnordered, o =>
            {
                o.AutoFlushOnFull = true;
                o.AutoFlushBytes = 256;
                o.ExpiryFromSend = true;
                o.ExpiryMicros = 50_000;
            })
            .Add(3, "coalesce-win", ChannelMode.UnreliableSequenced, o =>
            {
                o.Keyed = true;
                o.CoalesceOnSend = true;
                o.FlushWindowMicros = 4_000;
                o.HoldUntilFlushWindow = true;
                o.ExpiryMicros = 0;
            })
            .Build();

        using SessionHarness h = new(table: table, client: DatagramKit.Quiet, server: DatagramKit.Quiet);
        QuiclyPeer client = h.Client;
        QuiclyPeer server = h.Server!;
        long received = 0;
        MessageHandler count = (QuiclyPeer _, in ReceiveHeader _, ReadOnlySpan<byte> _) => received++;
        server.RegisterHandler(2, count);
        server.RegisterHandler(3, count);
        byte[] payload = new byte[64];

        void Iteration()
        {
            // 8 updates per key on ch 3 -> 7 coalesced on send, 1 flushed when window elapses.
            for (int r = 0; r < 8; r++)
            {
                for (ulong k = 0; k < 4; k++)
                {
                    client.SendCopy(new SendHeader(3, k), payload);
                }
            }

            // 5 x 64B on ch 2 -> crosses 256B AutoFlushBytes automatically while holding ch 3!
            for (int i = 0; i < 5; i++)
            {
                client.SendCopy(new SendHeader(2), payload);
            }

            h.Network.Advance(4_000);
            client.FlushDue();
            h.Network.Advance(2_000);
            server.Poll();
            server.FlushDue();
            client.Poll();
        }

        for (int i = 0; i < 200; i++) Iteration();

        WindowedAllocation.AssertNone(() =>
        {
            for (int i = 0; i < 100; i++) Iteration();
        });

        Assert.True(received > 200 * 6);
        Assert.Equal(0, DatagramKit.Statistics(client).SendEntriesInUse);
    }

    [Fact]
    public void TransportMessageHandler_And_TrySendDatagramDirect_Allocate_Zero_Bytes_In_Steady_State()
    {
        ChannelTable table = ChannelTable.Create()
            .Add(2, "reflex", ChannelMode.UnreliableUnordered)
            .Build();

        using SessionHarness h = new(table: table, client: DatagramKit.Quiet, server: DatagramKit.Quiet);
        QuiclyPeer client = h.Client;
        QuiclyPeer server = h.Server!;
        long echoed = 0;

        server.RegisterTransportHandler(2, static (QuiclyPeer p, in ReceiveHeader _, ReadOnlySpan<byte> payload) =>
        {
            p.TrySendDatagramDirect(new SendHeader(2), payload, priority: true);
            return true;
        });

        client.RegisterTransportHandler(2, (QuiclyPeer _, in ReceiveHeader _, ReadOnlySpan<byte> _) =>
        {
            echoed++;
            return true;
        });

        byte[] payload = new byte[48];
        void RoundTrip()
        {
            client.TrySendDatagramDirect(new SendHeader(2), payload, priority: true);
            h.Network.Advance(2_000);
        }

        // Warm up lazy DirectDatagramPool allocation on both peers.
        for (int i = 0; i < 64; i++) RoundTrip();

        WindowedAllocation.AssertNone(() =>
        {
            for (int i = 0; i < 200; i++) RoundTrip();
        });

        Assert.True(echoed >= 264);
    }

    [Fact]
    public void Immediate_Rpc_SendRequestAsync_And_Respond_Allocate_Zero_Bytes_In_Steady_State()
    {
        ChannelTable table = ChannelTable.Create()
            .Add(4, "rpc", ChannelMode.ReliableOrdered, o => o.RequestResponse = true)
            .Build();

        using SessionHarness h = new(table: table, client: DatagramKit.Quiet, server: DatagramKit.Quiet);
        QuiclyPeer client = h.Client;
        QuiclyPeer server = h.Server!;
        byte[] reqPayload = new byte[32];
        long completed = 0;

        server.RegisterHandler(4, static (QuiclyPeer p, in ReceiveHeader req, ReadOnlySpan<byte> payload) =>
        {
            p.Respond(in req, payload, SendOptions.Immediate);
        });

        void Rpc()
        {
            ValueTask<ReceiveLease> vt = client.SendRequestAsync(new SendHeader(4), reqPayload, TimeSpan.FromSeconds(1), SendOptions.Immediate);
            h.Network.Advance(1_000);
            server.Poll();
            h.Network.Advance(1_000);
            client.Poll();
            ReceiveLease lease = vt.GetAwaiter().GetResult();
            client.Release(in lease);
            completed++;
        }

        // Warm up stream startup + RequestSlot pool.
        for (int i = 0; i < 32; i++)
        {
            ValueTask<ReceiveLease> vt = client.SendRequestAsync(new SendHeader(4), reqPayload, TimeSpan.FromSeconds(1), SendOptions.Immediate);
            Assert.True(h.RunUntil(() => vt.IsCompleted));
            ReceiveLease lease = vt.GetAwaiter().GetResult();
            client.Release(in lease);
        }

        WindowedAllocation.AssertNone(() =>
        {
            for (int i = 0; i < 120; i++) Rpc();
        });

        Assert.True(completed >= 120);
    }
}
