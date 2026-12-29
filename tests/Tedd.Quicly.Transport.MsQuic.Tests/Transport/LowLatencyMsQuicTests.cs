using System.Buffers.Binary;
using System.Diagnostics;
using Tedd.Quicly.Core.Channels;
using Tedd.Quicly.Core.Session;
using Tedd.Quicly.Core.Time;
using Tedd.Quicly.Core.Transport;
using Tedd.Quicly.Transport.MsQuic.Interop;

namespace Tedd.Quicly.Transport.MsQuic.Tests.Transport;

/// <summary>
/// Real MsQuic loopback tests for <see cref="MsQuicSettings.LowLatency"/>, <see cref="MsQuicTransportOptions.LowLatency"/>,
/// zero-hop <see cref="TransportMessageHandler"/> + <see cref="QuiclyPeer.TrySendDatagramDirect"/> reflex echo,
/// immediate RPCs (<see cref="SendOptions.Immediate"/>), and <see cref="ChannelOptions.CoalesceOnSend"/> over real UDP.
/// </summary>
[Collection(MsQuicCollection.Name)]
public sealed class LowLatencyMsQuicTests
{
    private sealed class AcceptAll : IPeerAdmission
    {
        public AdmissionResult Admit(in HelloInfo hello, QuiclyPeer peer) => AdmissionResult.Accept();
    }

    private sealed class TrackingConnector(MsQuicTransportHarness harness, ITransportConnector inner) : ITransportConnector
    {
        public ITransport Connect(System.Net.EndPoint endpoint, string? serverName, ITransportSink sink) =>
            harness.Track((MsQuicTransport)inner.Connect(endpoint, serverName, sink));
    }

    [Fact]
    public void LowLatency_Settings_And_TransportOptions_Presets_Configure_Expected_Values()
    {
        MsQuicSettings srv = MsQuicSettings.LowLatency(client: false);
        Assert.Equal(1u, srv.MaxAckDelayMs);
        Assert.False(srv.PacingEnabled);
        Assert.False(srv.SendBufferingEnabled);
        Assert.Equal(TimeSpan.Zero, srv.KeepAliveInterval);

        MsQuicSettings cli = MsQuicSettings.LowLatency(client: true);
        Assert.Equal(1u, cli.MaxAckDelayMs);
        Assert.False(cli.PacingEnabled);
        Assert.Equal(TimeSpan.FromSeconds(10), cli.KeepAliveInterval);

        MsQuicTransportOptions to = MsQuicTransportOptions.LowLatency(clientPeerUnidiStreamCount: 24);
        Assert.Equal(QUIC_EXECUTION_PROFILE.LOW_LATENCY, to.ExecutionProfile);
        Assert.Equal((ushort)24, to.ClientPeerUnidiStreamCount);
        MsQuicSettings builtServer = to.CreateServerSettings();
        MsQuicSettings builtClient = to.CreateClientSettings();
        Assert.Equal(1u, builtServer.MaxAckDelayMs);
        Assert.False(builtServer.PacingEnabled);
        Assert.Equal(1u, builtClient.MaxAckDelayMs);
        Assert.False(builtClient.PacingEnabled);
        Assert.Equal((ushort)24, builtClient.PeerUnidiStreamCount);
    }

    [Fact]
    public async Task Real_MsQuic_Loopback_Direct_Reflex_Immediate_Rpc_And_Windowed_Coalesce_Work_EndToEnd()
    {
        if (!MsQuicApi.TryGetInstance(out _, out _))
        {
            Assert.Skip("MsQuic is not available on this host.");
        }

        ChannelTable table = ChannelTable.Create()
            .Add(2, "reflex", ChannelMode.UnreliableUnordered)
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

        using MsQuicTransportHarness harness = new();
        MsQuicTransportOptions serverTransportOpts = MsQuicTransportOptions.LowLatency();
        MsQuicTransportOptions clientTransportOpts = MsQuicTransportOptions.LowLatency();
        clientTransportOpts.ServerCertificateValidation = ServerCertificateValidationMode.PinnedSpki;
        clientTransportOpts.PinnedSpkiSha256.Add(harness.Pin);

        QuiclyPeer? serverPeer = null;
        AcceptAll admission = new();
        PeerOptions serverPeerOpts = PeerOptions.LowLatency();
        MsQuicTransportListener listener = harness.StartListener(
            serverTransportOpts,
            static (in NewConnectionInfo _) => PreHandshakeDecision.Accept,
            (ITransport transport, in NewConnectionInfo info) =>
            {
                harness.Track((MsQuicTransport)transport);
                QuiclyPeer peer = QuiclyPeer.CreateServerPeer(transport, in info, table, serverPeerOpts, admission);
                Volatile.Write(ref serverPeer, peer);
                return peer.TransportSink;
            });

        using MsQuicTransportConnector connector = new(clientTransportOpts);
        using QuiclyPeer client = QuiclyPeer.Connect(new TrackingConnector(harness, connector), listener.LocalEndPoint, "localhost", table, PeerOptions.LowLatency());

        // Handshake over real MsQuic loopback.
        Stopwatch sw = Stopwatch.StartNew();
        while (sw.Elapsed < TimeSpan.FromSeconds(5))
        {
            client.Poll();
            client.Flush();
            QuiclyPeer? sp = Volatile.Read(ref serverPeer);
            sp?.Poll();
            sp?.Flush();
            if (client.State == PeerState.Connected && sp is { State: PeerState.Connected })
            {
                break;
            }

            Thread.Sleep(1);
        }

        QuiclyPeer server = Volatile.Read(ref serverPeer)!;
        Assert.NotNull(server);
        try
        {
            Assert.Equal(PeerState.Connected, client.State);
            Assert.Equal(PeerState.Connected, server.State);

            // 1. Zero-hop TransportMessageHandler + TrySendDatagramDirect reflex echo over REAL MsQuic UDP!
            using ManualResetEventSlim reflexDone = new(false);
            int reflexCount = 0;
            const int ReflexIterations = 50;
            byte[] reflexBuf = new byte[16];

            server.RegisterTransportHandler(2, static (QuiclyPeer p, in ReceiveHeader _, ReadOnlySpan<byte> payload) =>
            {
                p.TrySendDatagramDirect(new SendHeader(2), payload, priority: true);
                return true;
            });

            client.RegisterTransportHandler(2, (QuiclyPeer p, in ReceiveHeader _, ReadOnlySpan<byte> payload) =>
            {
                int seq = BinaryPrimitives.ReadInt32LittleEndian(payload);
                int count = Interlocked.Increment(ref reflexCount);
                if (count >= ReflexIterations)
                {
                    reflexDone.Set();
                }
                else
                {
                    Span<byte> next = stackalloc byte[16];
                    BinaryPrimitives.WriteInt32LittleEndian(next, seq + 1);
                    p.TrySendDatagramDirect(new SendHeader(2), next, priority: true);
                }

                return true;
            });

            // Kick off a 50-RTT ping-pong chain strictly on MsQuic worker threads (ZERO game-thread Poll/Flush!).
            BinaryPrimitives.WriteInt32LittleEndian(reflexBuf, 1);
            Assert.Equal(SendStatus.Admitted, client.TrySendDatagramDirect(new SendHeader(2), reflexBuf, priority: true).Status);
            Assert.True(reflexDone.Wait(TimeSpan.FromSeconds(5)), $"Only completed {Volatile.Read(ref reflexCount)}/{ReflexIterations} direct reflex RTTs.");
            Assert.Equal(ReflexIterations, Volatile.Read(ref reflexCount));

            // 2. Immediate RPC (SendRequestAsync(..., Immediate) + Respond(..., Immediate)) over real MsQuic!
            server.RegisterHandler(4, static (QuiclyPeer p, in ReceiveHeader req, ReadOnlySpan<byte> data) =>
            {
                p.Respond(in req, data, SendOptions.Immediate);
            });

            for (int i = 0; i < 10; i++)
            {
                byte[] msg = [(byte)i, 0xCA, 0xFE, 0x42];
                ValueTask<ReceiveLease> rpc = client.SendRequestAsync(new SendHeader(4), msg, TimeSpan.FromSeconds(5), SendOptions.Immediate);
                sw.Restart();
                while (!rpc.IsCompleted && sw.Elapsed < TimeSpan.FromSeconds(5))
                {
                    server.Poll();
                    if (server.NextFlushDeadlineMicros <= MonotonicClock.Instance.NowMicros) server.FlushDue();
                    client.Poll();
                    if (client.NextFlushDeadlineMicros <= MonotonicClock.Instance.NowMicros) client.FlushDue();
                    Thread.Yield();
                }

                Assert.True(rpc.IsCompletedSuccessfully, $"RPC {i} did not complete.");
                ReceiveLease lease = await rpc;
                Assert.Equal(msg, lease.Payload.ToArray());
                client.Release(in lease);
            }

            // 3. CoalesceOnSend + FlushWindowMicros over real MsQuic!
            int latestReceived = -1;
            int ch3Count = 0;
            server.RegisterHandler(3, (QuiclyPeer _, in ReceiveHeader _, ReadOnlySpan<byte> data) =>
            {
                latestReceived = BinaryPrimitives.ReadInt32LittleEndian(data);
                ch3Count++;
            });

            byte[] val = new byte[8];
            for (int i = 1; i <= 100; i++)
            {
                BinaryPrimitives.WriteInt32LittleEndian(val, i);
                Assert.True(client.SendCopy(new SendHeader(3, 1), val).IsAdmitted);
            }

            // Wait for 2 ms window + FlushDue -> delivers only the final coalesced value (100)!
            Thread.Sleep(5);
            client.FlushDue();
            sw.Restart();
            while (ch3Count == 0 && sw.Elapsed < TimeSpan.FromSeconds(5))
            {
                server.Poll();
                client.Poll();
                Thread.Sleep(1);
            }

            Assert.Equal(1, ch3Count);
            Assert.Equal(100, latestReceived);
        }
        finally
        {
            server.Dispose();
        }
    }
}
