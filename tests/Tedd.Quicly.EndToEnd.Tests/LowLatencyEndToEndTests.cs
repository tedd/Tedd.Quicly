using System.Buffers.Binary;
using System.Diagnostics;
using System.Net;
using System.Security.Cryptography;
using System.Security.Cryptography.X509Certificates;
using Tedd.Quicly.Client;
using Tedd.Quicly.Core.Channels;
using Tedd.Quicly.Core.Session;
using Tedd.Quicly.EndToEnd.Tests.Infrastructure;
using Tedd.Quicly.Server;
using Tedd.Quicly.Testing.Certificates;
using Tedd.Quicly.Transport.MsQuic;

namespace Tedd.Quicly.EndToEnd.Tests;

/// <summary>
/// Full-stack real-MsQuic end-to-end test combining <see cref="QuiclyServer"/> in
/// <see cref="ShardExecutionMode.AdaptiveAutonomous"/> with <see cref="ServerShardOptions.AutonomousCoordinator"/> = true,
/// <see cref="MsQuicTransportOptions.LowLatency"/>, <see cref="PeerOptions.LowLatency"/>,
/// <see cref="QuiclyClient.WaitForWorkAsync(TimeSpan, CancellationToken)"/>, immediate RPCs, windowed coalescing, and
/// zero-hop <see cref="TransportMessageHandler"/> + <see cref="QuiclyPeer.TrySendDatagramDirect"/>.
/// </summary>
[Collection(EndToEndCollection.Name)]
public sealed class LowLatencyEndToEndTests
{
    [Fact(Timeout = 20_000)]
    public async Task Autonomous_LowLatency_Server_And_Multiple_Clients_Over_Real_MsQuic()
    {
        Requires.MsQuic();
        using CancellationTokenSource timeoutCts = CancellationTokenSource.CreateLinkedTokenSource(TestContext.Current.CancellationToken);
        timeoutCts.CancelAfter(TimeSpan.FromSeconds(12));
        CancellationToken ct = timeoutCts.Token;

        ChannelTable table = ChannelTable.Create()
            .Add(2, "reflex", ChannelMode.UnreliableUnordered)
            .Add(3, "state", ChannelMode.UnreliableSequenced, o =>
            {
                o.Keyed = true;
                o.CoalesceOnSend = true;
                o.FlushWindowMicros = 2_000;
                o.HoldUntilFlushWindow = true;
                o.ExpiryMicros = 0;
            })
            .Add(4, "rpc", ChannelMode.ReliableOrdered, o => o.RequestResponse = true)
            .Build();

        using X509Certificate2 cert = TestCertificates.CreateSelfSigned("CN=localhost", TimeSpan.FromDays(1), dnsNames: "localhost");
        byte[] pin = SHA256.HashData(cert.GetECDsaPublicKey()!.ExportSubjectPublicKeyInfo());

        MsQuicTransportOptions listenerOpts = MsQuicTransportOptions.LowLatency();
        MsQuicTransportListener listener = new(new IPEndPoint(IPAddress.Loopback, 0), cert, listenerOpts);

        ServerOptions serverOpts = new()
        {
            Channels = table,
            ExpectedPeers = 16,
            MaxPeers = 32,
            PeerOptions = PeerOptions.LowLatency(),
            ShutdownTimeout = TimeSpan.FromSeconds(2),
        };
        serverOpts.Sharding.Mode = ShardExecutionMode.AdaptiveAutonomous;
        serverOpts.Sharding.AutonomousCoordinator = true;
        serverOpts.Sharding.MinShards = 2;
        serverOpts.Sharding.MaxShards = 4;
        serverOpts.Sharding.ConfineToLastL3 = false;

        int serverStateCount = 0;
        await using QuiclyServer server = new(serverOpts, listener);
        server.PeerAdmitted += peer =>
        {
            // Zero-hop reflex echo on channel 2.
            peer.RegisterTransportHandler(2, static (QuiclyPeer p, in ReceiveHeader _, ReadOnlySpan<byte> payload) =>
            {
                p.TrySendDatagramDirect(new SendHeader(2), payload, priority: true);
                return true;
            });

            // Coalesced state updates on channel 3.
            peer.RegisterHandler(3, (QuiclyPeer _, in ReceiveHeader _, ReadOnlySpan<byte> _) =>
            {
                Interlocked.Increment(ref serverStateCount);
            });

            // Immediate RPC responder on channel 4.
            peer.RegisterHandler(4, static (QuiclyPeer p, in ReceiveHeader req, ReadOnlySpan<byte> payload) =>
            {
                p.Respond(in req, payload, SendOptions.Immediate);
            });
        };

        await server.StartAsync(ct);

        MsQuicTransportOptions connectorOpts = MsQuicTransportOptions.LowLatency();
        connectorOpts.ServerCertificateValidation = ServerCertificateValidationMode.PinnedSpki;
        connectorOpts.PinnedSpkiSha256.Add(pin);
        using MsQuicTransportConnector connector = new(connectorOpts);

        const int ClientCount = 4;
        Task[] clientTasks = new Task[ClientCount];
        for (int c = 0; c < ClientCount; c++)
        {
            int clientId = c;
            clientTasks[c] = Task.Run(async () =>
            {
                using QuiclyClient client = new(connector);
                ClientOptions clientOpts = new()
                {
                    Channels = table,
                    ServerName = "localhost",
                    PeerOptions = PeerOptions.LowLatency(),
                };

                QuiclyPeer peer = await client.ConnectAsync(server.LocalEndPoint, clientOpts, ct);

                // 1. Direct reflex echo (20 RTTs)
                using ManualResetEventSlim reflexDone = new(false);
                int reflexGot = 0;
                peer.RegisterTransportHandler(2, (QuiclyPeer _, in ReceiveHeader _, ReadOnlySpan<byte> _) =>
                {
                    if (Interlocked.Increment(ref reflexGot) >= 20)
                    {
                        reflexDone.Set();
                    }

                    return true;
                });

                byte[] ping = new byte[12];
                BinaryPrimitives.WriteInt32LittleEndian(ping, clientId);
                for (int i = 0; i < 20; i++)
                {
                    BinaryPrimitives.WriteInt32LittleEndian(ping.AsSpan(4), i);
                    int before = Volatile.Read(ref reflexGot);
                    Assert.Equal(SendStatus.Admitted, peer.TrySendDatagramDirect(new SendHeader(2), ping).Status);
                    Stopwatch waitSw = Stopwatch.StartNew();
                    while (Volatile.Read(ref reflexGot) == before && waitSw.Elapsed < TimeSpan.FromSeconds(2))
                    {
                        Thread.Yield();
                    }
                }

                Assert.True(reflexDone.Wait(TimeSpan.FromSeconds(3)), $"Client {clientId}: got {reflexGot}/20 direct echoes.");

                // 2. Immediate RPCs driven with QuiclyClient.WaitForWorkAsync + Poll (zero Flush calls!)
                for (int r = 0; r < 10; r++)
                {
                    byte[] req = [(byte)clientId, (byte)r, 0x55, 0xAA];
                    ValueTask<ReceiveLease> rpc = peer.SendRequestAsync(new SendHeader(4), req, TimeSpan.FromSeconds(5), SendOptions.Immediate, ct);
                    while (!rpc.IsCompleted)
                    {
                        await client.WaitForWorkAsync(TimeSpan.FromMilliseconds(5), ct);
                        client.Poll();
                    }

                    ReceiveLease lease = await rpc;
                    Assert.Equal(req, lease.Payload.ToArray());
                    peer.Release(in lease);
                }

                // 3. Coalesced windowed state sends flushed automatically by Poll() when 2 ms window elapses!
                byte[] stateBuf = new byte[8];
                for (int s = 0; s < 50; s++)
                {
                    BinaryPrimitives.WriteInt32LittleEndian(stateBuf, s);
                    Assert.True(peer.SendCopy(new SendHeader(3, 1), stateBuf).IsAdmitted);
                }

                Stopwatch winSw = Stopwatch.StartNew();
                while (winSw.Elapsed < TimeSpan.FromMilliseconds(50))
                {
                    await client.WaitForWorkAsync(TimeSpan.FromMilliseconds(5), ct);
                    client.Poll();
                    if (client.NextFlushDeadlineMicros == long.MaxValue)
                    {
                        break;
                    }
                }

                client.Close();
            }, ct);
        }

        await Task.WhenAll(clientTasks);

        // Give autonomous server a brief moment to receive the last windowed state datagrams.
        Stopwatch finalSw = Stopwatch.StartNew();
        while (Volatile.Read(ref serverStateCount) < ClientCount && finalSw.Elapsed < TimeSpan.FromSeconds(2))
        {
            await Task.Delay(5, ct);
        }

        Assert.True(Volatile.Read(ref serverStateCount) >= ClientCount, $"Expected >= {ClientCount} coalesced state packets, got {serverStateCount}.");
        await server.StopAsync(ct);
        Assert.Equal(0, server.PeerCount);
    }
}
