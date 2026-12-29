using BenchmarkDotNet.Attributes;
using Tedd.Quicly.Core.Channels;
using Tedd.Quicly.Core.Session;
using Tedd.Quicly.Core.Time;
using Tedd.Quicly.Core.Transport;
using Tedd.Quicly.Testing.Simulation;

namespace Tedd.Quicly.Benchmarks.Session;

/// <summary>
/// Benchmarks for the low-latency scheduling, send-side coalescing, auto-flush, immediate RPC, and zero-hop direct
/// datagram paths over a zero-delay <see cref="SimulatedTransport"/> link.
/// </summary>
[Config(typeof(InProcessShortRunConfig))]
public class LowLatencyBench
{
    private const int Batch = 100;
    private const int CoalesceKeys = 8;
    private const int CoalesceUpdates = 100;

    private static readonly ChannelTable Table = ChannelTable.Create()
        .Add(2, "reflex", ChannelMode.UnreliableUnordered)
        .Add(3, "coalesce-win", ChannelMode.UnreliableSequenced, o =>
        {
            o.Keyed = true;
            o.KeySpace = KeySpace.Dense(CoalesceKeys - 1);
            o.CoalesceOnSend = true;
            o.FlushWindowMicros = 2_000;
            o.HoldUntilFlushWindow = true;
            o.ExpiryMicros = 0;
        })
        .Add(4, "rpc", ChannelMode.ReliableOrdered, o => o.RequestResponse = true)
        .Add(5, "auto-dg", ChannelMode.UnreliableUnordered, o =>
        {
            o.AutoFlushOnFull = true;
            o.AutoFlushBytes = 640;
        })
        .Build();

    private sealed class AcceptAll : IPeerAdmission
    {
        public AdmissionResult Admit(in HelloInfo hello, QuiclyPeer peer) => AdmissionResult.Accept();
    }

    private readonly byte[] _small = new byte[64];
    private VirtualClock _clock = null!;
    private SimulatedNetwork _network = null!;
    private SimulatedListener _listener = null!;
    private QuiclyPeer _client = null!;
    private QuiclyPeer _server = null!;
    private long _received;
    private long _directEchoed;

    [GlobalSetup]
    public void Setup()
    {
        _clock = new VirtualClock();
        _network = new SimulatedNetwork(_clock, 1);
        _listener = new SimulatedListener(_network);
        AcceptAll admission = new();
        PeerOptions opts = PeerOptions.LowLatency();
        opts.Clock = _clock;
        opts.PingInterval = TimeSpan.FromHours(1);
        opts.FastPingInterval = TimeSpan.FromHours(1);
        opts.FastLockDuration = TimeSpan.Zero;
        opts.HeartbeatTimeout = TimeSpan.Zero;

        _listener.Start(static (in NewConnectionInfo _) => PreHandshakeDecision.Accept, (ITransport t, in NewConnectionInfo info) =>
        {
            _server = QuiclyPeer.CreateServerPeer(t, in info, Table, opts.Clone(), admission);
            return _server.TransportSink;
        });

        SimulatedConnector connector = new(_network);
        _client = QuiclyPeer.Connect(connector, _listener.LocalEndPoint, "bench", Table, opts.Clone());
        while (_client.State != PeerState.Connected || _server is not { State: PeerState.Connected })
        {
            _network.Advance(1_000);
            _client.Poll();
            _client.Flush();
            _server?.Poll();
            _server?.Flush();
        }

        _server.RegisterTransportHandler(2, static (QuiclyPeer p, in ReceiveHeader _, ReadOnlySpan<byte> payload) =>
        {
            p.TrySendDatagramDirect(new SendHeader(2), payload, priority: true);
            return true;
        });
        _client.RegisterTransportHandler(2, (QuiclyPeer _, in ReceiveHeader _, ReadOnlySpan<byte> _) =>
        {
            _directEchoed++;
            return true;
        });
        _server.RegisterHandler(3, (QuiclyPeer _, in ReceiveHeader _, ReadOnlySpan<byte> _) => _received++);
        _server.RegisterHandler(4, static (QuiclyPeer p, in ReceiveHeader req, ReadOnlySpan<byte> payload) =>
        {
            p.Respond(in req, payload, SendOptions.Immediate);
        });
        _server.RegisterHandler(5, (QuiclyPeer _, in ReceiveHeader _, ReadOnlySpan<byte> _) => _received++);

        // Warm up Tier 1 JIT and lazy direct/request pools.
        for (int i = 0; i < 200; i++)
        {
            DirectReflexRoundTrip();
            CoalesceOnSendWindowed();
            ImmediateRpcRoundTrip();
            AutoFlushDatagrams();
        }
    }

    [GlobalCleanup]
    public void Cleanup()
    {
        _client.Dispose();
        _server.Dispose();
        _network.RunUntilIdle(60_000_000);
        _network.Dispose();
        _listener.Dispose();
    }

    [Benchmark(OperationsPerInvoke = Batch)]
    public void DirectReflexRoundTrip()
    {
        for (int i = 0; i < Batch; i++)
        {
            _client.TrySendDatagramDirect(new SendHeader(2), _small, priority: true);
            _network.Advance(0);
        }
    }

    [Benchmark(OperationsPerInvoke = CoalesceUpdates * CoalesceKeys)]
    public void CoalesceOnSendWindowed()
    {
        for (int u = 0; u < CoalesceUpdates; u++)
        {
            for (ulong k = 0; k < CoalesceKeys; k++)
            {
                _client.SendCopy(new SendHeader(3, k), _small);
            }
        }

        _network.Advance(2_000);
        _client.FlushDue();
        _network.Advance(0);
        _server.Poll();
        _client.Poll();
    }

    [Benchmark(OperationsPerInvoke = 16)]
    public void ImmediateRpcRoundTrip()
    {
        for (int i = 0; i < 16; i++)
        {
            ValueTask<ReceiveLease> rpc = _client.SendRequestAsync(new SendHeader(4), _small, TimeSpan.FromSeconds(5), SendOptions.Immediate);
            _network.Advance(0);
            _server.Poll();
            _network.Advance(0);
            _client.Poll();
            ReceiveLease lease = rpc.GetAwaiter().GetResult();
            _client.Release(in lease);
        }
    }

    [Benchmark(OperationsPerInvoke = Batch)]
    public void AutoFlushDatagrams()
    {
        for (int i = 0; i < Batch; i++)
        {
            _client.SendCopy(new SendHeader(5), _small);
        }

        _client.Flush();
        _network.Advance(0);
        _server.Poll();
        _client.Poll();
    }
}
