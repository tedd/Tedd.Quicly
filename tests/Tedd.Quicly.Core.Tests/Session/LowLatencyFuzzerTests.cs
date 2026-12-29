using System.Buffers.Binary;
using Tedd.Quicly.Core.Channels;
using Tedd.Quicly.Core.Session;
using Tedd.Quicly.Core.Threading;
using Tedd.Quicly.Testing.Simulation;

namespace Tedd.Quicly.Core.Tests.Session;

/// <summary>
/// Deterministic seeded fuzzers exercising randomized combinations of <see cref="SendMode.Buffered"/>,
/// <see cref="SendMode.Immediate"/>, <see cref="SendMode.Windowed"/>, <see cref="ChannelOptions.HoldUntilFlushWindow"/>,
/// <see cref="ChannelOptions.CoalesceOnSend"/>, <see cref="ChannelOptions.AutoFlushOnFull"/>,
/// <see cref="ChannelOptions.ExpiryFromSend"/>, per-channel/per-send <c>DropWhenBlocked</c> overrides,
/// <see cref="QuiclyPeer.TryCancel"/>, <see cref="QuiclyPeer.SendRequestAsync(in SendHeader, ReadOnlyMemory{byte}, TimeSpan, SendOptions, CancellationToken)"/>,
/// <see cref="QuiclyPeer.TrySendDatagramDirect"/>, and <see cref="TransportMessageHandler"/> under loss, jitter,
/// reordering, bandwidth caps, and reconnects. Verifies zero memory/slot leaks and strict payload/ordering invariants.
/// </summary>
public sealed class LowLatencyFuzzerTests
{
    private static readonly ChannelTable FuzzTable = ChannelTable.Create()
        .Add(2, "dg-direct", ChannelMode.UnreliableUnordered, o =>
        {
            o.FlushWindowMicros = 3_000;
            o.HoldUntilFlushWindow = true;
            o.AutoFlushOnFull = true;
            o.AutoFlushBytes = 600;
            o.ExpiryMicros = 25_000;
            o.ExpiryFromSend = true;
        })
        .Add(3, "seq-coalesce", ChannelMode.UnreliableSequenced, o =>
        {
            o.Keyed = true;
            o.CoalesceOnSend = true;
            o.CoalesceOnReceive = true;
            o.FlushWindowMicros = 4_000;
            o.HoldUntilFlushWindow = true;
            o.ExpiryMicros = 30_000;
            o.ExpiryFromSend = true;
            o.DropWhenBlocked = true;
        })
        .Add(4, "seq-frag-coalesce", ChannelMode.UnreliableSequenced, o =>
        {
            o.Keyed = true;
            o.KeySpace = KeySpace.Dense(15);
            o.Fragmentation = true;
            o.MaxMessageSize = 3_500;
            o.CoalesceOnSend = true;
            o.FlushWindowMicros = 6_000;
            o.ExpiryMicros = 40_000;
        })
        .Add(5, "ord-rpc", ChannelMode.ReliableOrdered, o =>
        {
            o.RequestResponse = true;
            o.FlushWindowMicros = 2_000;
            o.AutoFlushOnFull = true;
            o.AutoFlushBytes = 1_024;
            o.ExpiryFromSend = true;
        })
        .Add(6, "grp-auto", ChannelMode.ReliableUnordered, o =>
        {
            o.GroupMaxBytes = 512;
            o.AutoFlushOnFull = true;
            o.FlushWindowMicros = 5_000;
            o.HoldUntilFlushWindow = true;
        })
        .Add(7, "latest-win", ChannelMode.ReliableLatest, o =>
        {
            o.FlushWindowMicros = 4_000;
            o.AutoFlushOnFull = true;
            o.AutoFlushBytes = 400;
        })
        .Build();

    [Theory]
    [InlineData(101, 0.0, 0)]
    [InlineData(202, 0.05, 3_000)]
    [InlineData(303, 0.12, 8_000)]
    [InlineData(404, 0.02, 1_500)]
    public void Randomized_Scheduling_And_Coalescing_Fuzzer_Maintains_All_Invariants(int seed, double lossRate, long jitterMicros)
    {
        Random rng = new(seed);
        LinkOptions link = new()
        {
            DelayMicros = 4_000,
            JitterMicros = jitterMicros,
            LossPercent = lossRate * 100.0,
            BandwidthBitsPerSecond = seed == 404 ? 256 * 1024 * 8 : 0,
        };

        using SessionHarness h = new(
            link: link,
            table: FuzzTable,
            client: o =>
            {
                DatagramKit.Quiet(o);
                OrderedKit.Roomy(o);
                o.DropWhenBlocked = (seed & 1) == 0;
                o.MaxSendBytesPerSecond = seed == 303 ? 128 * 1024 : 0;
            },
            server: o =>
            {
                DatagramKit.Quiet(o);
                OrderedKit.Roomy(o);
                o.DropWhenBlocked = (seed & 1) != 0;
            },
            seed: seed);

        QuiclyPeer client = h.Client;
        QuiclyPeer server = h.Server!;

        // Per-key monotonic sequence verification on coalesced sequenced channels.
        long[] lastKeyValCh3 = new long[32];
        long[] lastKeyValCh4 = new long[16];
        Array.Fill(lastKeyValCh3, -1);
        Array.Fill(lastKeyValCh4, -1);
        int integrityErrors = 0;
        int directInlineReceived = 0;
        int serverReceived = 0;
        int clientReceived = 0;

        static bool VerifyPayload(ReadOnlySpan<byte> payload)
        {
            if (payload.Length < 8) return false;
            int id = BinaryPrimitives.ReadInt32LittleEndian(payload);
            int expectedLen = BinaryPrimitives.ReadInt32LittleEndian(payload.Slice(4));
            if (expectedLen != payload.Length) return false;
            byte tag = (byte)((id * 31) ^ expectedLen);
            for (int i = 8; i < payload.Length; i++)
            {
                if (payload[i] != (byte)(tag + i)) return false;
            }

            return true;
        }

        static byte[] BuildPayload(int id, int len)
        {
            byte[] buf = new byte[len];
            BinaryPrimitives.WriteInt32LittleEndian(buf, id);
            BinaryPrimitives.WriteInt32LittleEndian(buf.AsSpan(4), len);
            byte tag = (byte)((id * 31) ^ len);
            for (int i = 8; i < len; i++) buf[i] = (byte)(tag + i);
            return buf;
        }

        server.RegisterTransportHandler(2, (QuiclyPeer peer, in ReceiveHeader header, ReadOnlySpan<byte> payload) =>
        {
            if (!VerifyPayload(payload))
            {
                Interlocked.Increment(ref integrityErrors);
                return true;
            }

            if (payload.Length <= 128 && (BinaryPrimitives.ReadInt32LittleEndian(payload) & 1) == 0)
            {
                Interlocked.Increment(ref directInlineReceived);
                peer.TrySendDatagramDirect(new SendHeader(2), payload, priority: true);
                return true;
            }

            return false; // fall through to Poll
        });

        server.RegisterHandler(2, (QuiclyPeer _, in ReceiveHeader _, ReadOnlySpan<byte> payload) =>
        {
            if (!VerifyPayload(payload)) integrityErrors++;
            serverReceived++;
        });
        server.RegisterHandler(3, (QuiclyPeer _, in ReceiveHeader hdr, ReadOnlySpan<byte> payload) =>
        {
            if (!VerifyPayload(payload)) { integrityErrors++; return; }
            int id = BinaryPrimitives.ReadInt32LittleEndian(payload);
            if (hdr.Key < (ulong)lastKeyValCh3.Length)
            {
                if (id < lastKeyValCh3[hdr.Key]) integrityErrors++;
                lastKeyValCh3[hdr.Key] = id;
            }

            serverReceived++;
        });
        server.RegisterHandler(4, (QuiclyPeer _, in ReceiveHeader hdr, ReadOnlySpan<byte> payload) =>
        {
            if (!VerifyPayload(payload)) { integrityErrors++; return; }
            int id = BinaryPrimitives.ReadInt32LittleEndian(payload);
            if (hdr.Key < (ulong)lastKeyValCh4.Length)
            {
                if (id < lastKeyValCh4[hdr.Key]) integrityErrors++;
                lastKeyValCh4[hdr.Key] = id;
            }

            serverReceived++;
        });
        server.RegisterHandler(5, (QuiclyPeer p, in ReceiveHeader hdr, ReadOnlySpan<byte> payload) =>
        {
            if (!VerifyPayload(payload)) integrityErrors++;
            serverReceived++;
            if (hdr.RequestId != 0 && (hdr.RequestId & 1) != 0)
            {
                SendOptions opts = (hdr.RequestId & 2) != 0 ? SendOptions.Immediate : SendOptions.Windowed(1_500);
                p.Respond(in hdr, payload, opts);
            }
        });
        server.RegisterHandler(6, (QuiclyPeer _, in ReceiveHeader _, ReadOnlySpan<byte> payload) =>
        {
            if (!VerifyPayload(payload)) integrityErrors++;
            serverReceived++;
        });
        server.RegisterHandler(7, (QuiclyPeer _, in ReceiveHeader _, ReadOnlySpan<byte> payload) =>
        {
            if (!VerifyPayload(payload)) integrityErrors++;
            serverReceived++;
        });
        client.RegisterHandler(2, (QuiclyPeer _, in ReceiveHeader _, ReadOnlySpan<byte> payload) =>
        {
            if (!VerifyPayload(payload)) integrityErrors++;
            clientReceived++;
        });

        List<SendToken> trackedTokens = [];
        List<ValueTask<ReceiveLease>> pendingRpcs = [];
        int nextId = 1;

        for (int step = 0; step < 300; step++)
        {
            int ops = rng.Next(1, 10);
            for (int op = 0; op < ops; op++)
            {
                int id = nextId++;
                int action = rng.Next(100);
                SendMode mode = (rng.Next(3)) switch
                {
                    0 => SendMode.Buffered,
                    1 => SendMode.Immediate,
                    _ => SendMode.Windowed,
                };
                SendOptions opts = new()
                {
                    Mode = mode,
                    Track = rng.Next(4) == 0,
                    MaxDelayMicros = mode == SendMode.Windowed ? rng.Next(500, 8_000) : 0,
                    ExpiryMicros = rng.Next(5) == 0 ? rng.Next(1_000, 30_000) : 0,
                    ExpiryFromSend = rng.Next(2) == 0,
                };

                if (action < 20)
                {
                    // Channel 2 (datagram or direct datagram)
                    int len = rng.Next(8, 300);
                    byte[] data = BuildPayload(id, len);
                    if (rng.Next(3) == 0)
                    {
                        client.TrySendDatagramDirect(new SendHeader(2), data, priority: rng.Next(2) == 0, dropWhenBlocked: rng.Next(3) switch { 0 => null, 1 => true, _ => false });
                    }
                    else
                    {
                        SendOptions dgOpts = opts with { DropWhenBlocked = rng.Next(3) switch { 0 => null, 1 => true, _ => false } };
                        SendResult res = client.SendCopy(new SendHeader(2), data, dgOpts);
                        if (res.IsAdmitted && res.Token.IsValid) trackedTokens.Add(res.Token);
                    }
                }
                else if (action < 45)
                {
                    // Channel 3 (CoalesceOnSend hashed keys)
                    ulong key = (ulong)rng.Next(0, 24);
                    int len = rng.Next(8, 180);
                    SendOptions seqOpts = opts with { DropWhenBlocked = rng.Next(3) switch { 0 => null, 1 => true, _ => false } };
                    SendResult res = client.SendCopy(new SendHeader(3, key), BuildPayload(id, len), seqOpts);
                    if (res.IsAdmitted && res.Token.IsValid) trackedTokens.Add(res.Token);
                }
                else if (action < 60)
                {
                    // Channel 4 (CoalesceOnSend dense keys + fragmentation)
                    ulong key = (ulong)rng.Next(0, 16);
                    int len = rng.Next(2) == 0 ? rng.Next(8, 200) : rng.Next(1_300, 2_800);
                    SendResult res = client.SendCopy(new SendHeader(4, key), BuildPayload(id, len), opts);
                    if (res.IsAdmitted && res.Token.IsValid) trackedTokens.Add(res.Token);
                }
                else if (action < 75)
                {
                    // Channel 5 (ReliableOrdered + Immediate/Windowed RPC)
                    int len = rng.Next(8, 400);
                    byte[] data = BuildPayload(id, len);
                    if (rng.Next(2) == 0 && pendingRpcs.Count < 16)
                    {
                        SendOptions rpcOpts = new() { Mode = mode, MaxDelayMicros = mode == SendMode.Windowed ? 2_000 : 0 };
                        pendingRpcs.Add(client.SendRequestAsync(new SendHeader(5), data, TimeSpan.FromMilliseconds(200), rpcOpts));
                    }
                    else
                    {
                        SendResult res = client.SendCopy(new SendHeader(5), data, opts);
                        if (res.IsAdmitted && res.Token.IsValid) trackedTokens.Add(res.Token);
                    }
                }
                else if (action < 88)
                {
                    // Channel 6 (GroupStream with AutoFlushOnFull & HoldUntilFlushWindow)
                    int len = rng.Next(8, 300);
                    SendResult res = client.SendCopy(new SendHeader(6), BuildPayload(id, len), opts);
                    if (res.IsAdmitted && res.Token.IsValid) trackedTokens.Add(res.Token);
                }
                else if (action < 96)
                {
                    // Channel 7 (ReliableLatest with AutoFlushOnFull & FlushWindow)
                    ulong key = (ulong)rng.Next(0, 8);
                    int len = rng.Next(8, 240);
                    SendResult res = client.SendCopy(new SendHeader(7, key), BuildPayload(id, len), opts);
                    if (res.IsAdmitted && res.Token.IsValid) trackedTokens.Add(res.Token);
                }
                else if (trackedTokens.Count > 0)
                {
                    // Random cancel
                    int idx = rng.Next(trackedTokens.Count);
                    client.TryCancel(trackedTokens[idx]);
                }
            }

            // Randomly choose FlushDue, full Flush, or skip flush (simulating deadline-driven host).
            long advance = rng.Next(500, 5_000);
            h.Network.Advance(advance);
            client.Poll();
            server.Poll();
            if (rng.Next(4) == 0)
            {
                client.Flush();
                server.Flush();
            }
            else
            {
                if (h.Clock.NowMicros >= client.NextFlushDeadlineMicros || rng.Next(2) == 0)
                {
                    client.FlushDue();
                }

                if (h.Clock.NowMicros >= server.NextFlushDeadlineMicros || rng.Next(2) == 0)
                {
                    server.FlushDue();
                }
            }

            // Drain completed RPCs to release leases back to the pool.
            for (int i = pendingRpcs.Count - 1; i >= 0; i--)
            {
                if (pendingRpcs[i].IsCompleted)
                {
                    try
                    {
                        ReceiveLease lease = pendingRpcs[i].GetAwaiter().GetResult();
                        if (!VerifyPayload(lease.Payload)) integrityErrors++;
                        client.Release(in lease);
                    }
                    catch (TimeoutException)
                    {
                        // Acceptable under heavy loss/bandwidth cap.
                    }

                    pendingRpcs.RemoveAt(i);
                }
            }
        }

        // Drain everything cleanly and verify zero leaks and zero faults.
        client.Flush();
        server.Flush();
        h.Run(500_000, step: 2_000);

        for (int i = 0; i < pendingRpcs.Count; i++)
        {
            if (pendingRpcs[i].IsCompleted)
            {
                try
                {
                    ReceiveLease lease = pendingRpcs[i].GetAwaiter().GetResult();
                    client.Release(in lease);
                }
                catch (TimeoutException)
                {
                }
            }
        }

        Assert.Equal(0, integrityErrors);
        Assert.Null(client.LastCallbackFault);
        Assert.Null(server.LastCallbackFault);
        Assert.Equal(PeerState.Connected, client.State);
        Assert.Equal(PeerState.Connected, server.State);
        Assert.True(serverReceived + directInlineReceived > 0);
        Assert.True(clientReceived > 0 || lossRate > 0);

        PeerStatistics cs = DatagramKit.Statistics(client);
        PeerStatistics ss = DatagramKit.Statistics(server);
        Assert.Equal(0, cs.CallbackFaults);
        Assert.Equal(0, ss.CallbackFaults);
        Assert.Equal(0, cs.SendEntriesInUse);
        Assert.Equal(0, cs.SendBytesOutstanding);
        Assert.Equal(0, ss.SendEntriesInUse);
        Assert.Equal(0, ss.SendBytesOutstanding);
    }

    [Fact]
    public void Reconnect_Mid_Windowed_And_Coalesced_Traffic_Resets_Deadlines_And_Leaks_Nothing()
    {
        ChannelTable table = FuzzTable;
        using SessionHarness h = new(table: table, client: o => { DatagramKit.Quiet(o); OrderedKit.Roomy(o); }, server: o => { DatagramKit.Quiet(o); OrderedKit.Roomy(o); }, seed: 77);
        int receivedAfter = 0;

        for (int i = 0; i < 40; i++)
        {
            h.Client.SendCopy(new SendHeader(2), new byte[32]);
            h.Client.SendCopy(new SendHeader(3, (ulong)(i % 6)), new byte[32]);
            h.Client.TrySendDatagramDirect(new SendHeader(2), new byte[24]);
        }

        Assert.NotEqual(long.MaxValue, h.Client.NextFlushDeadlineMicros);

        // Sever link, poll to Closed, and reconnect in place.
        DatagramKit.TransportOf(h.Client).Close(0, default);
        Assert.True(h.RunUntil(() => h.Client.State == PeerState.Closed && h.Client.CanReconnect));

        h.Client.Reconnect(h.Connector, h.Listener.LocalEndPoint, "test", default);
        Assert.True(h.RunUntilConnected());
        h.Server!.RegisterHandler(3, (QuiclyPeer _, in ReceiveHeader _, ReadOnlySpan<byte> _) => receivedAfter++);

        // After reconnect, channel flush windows and direct pool work cleanly.
        long t0 = h.Clock.NowMicros;
        Assert.True(h.Client.SendCopy(new SendHeader(3, 1), [1, 2, 3, 4]).IsAdmitted);
        Assert.Equal(t0 + 4_000, h.Client.NextFlushDeadlineMicros);
        h.Network.Advance(4_000);
        h.Client.FlushDue();
        Assert.True(h.RunUntil(() => receivedAfter == 1));

        Assert.Equal(SendStatus.Admitted, h.Client.TrySendDatagramDirect(new SendHeader(2), [5, 6, 7, 8]).Status);
        h.Run(20_000);
        PeerStatistics cs = DatagramKit.Statistics(h.Client);
        Assert.Equal(0, cs.SendEntriesInUse);
        Assert.Equal(0, cs.SendBytesOutstanding);
    }
}
