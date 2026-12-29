using Tedd.Quicly.Core.Channels;
using Tedd.Quicly.Core.Session;

namespace Tedd.Quicly.Client.Tests;

/// <summary>
/// Tests for <see cref="QuiclyClient"/> low-latency enhancements: preserving caller-supplied
/// <see cref="PeerOptions.WorkSignal"/>, exposing poll/flush deadlines, <see cref="QuiclyClient.WaitForWorkAsync(TimeSpan, CancellationToken)"/>,
/// and automatic <see cref="QuiclyPeer.FlushDue"/> inside <see cref="QuiclyClient.Poll"/>.
/// </summary>
public sealed class LowLatencyClientTests
{
    private sealed class CountingWorkSignal : IPeerWorkSignal
    {
        public int Count;
        public void OnWork(QuiclyPeer peer) => Interlocked.Increment(ref Count);
    }

    [Fact]
    public async Task ConnectAsync_Preserves_And_Chains_Caller_WorkSignal()
    {
        await using ClientFixture f = new();
        QuiclyClient client = f.CreateClient();
        CountingWorkSignal userSignal = new();
        ClientOptions opts = f.Options();
        opts.PeerOptions.WorkSignal = userSignal;

        QuiclyPeer peer = await client.ConnectAsync(f.EndPoint, opts, TestContext.Current.CancellationToken);
        Assert.True(Volatile.Read(ref userSignal.Count) > 0);

        // Drain handshake work so the edge-triggered WorkSignal is re-armed before the next incoming packet.
        client.Poll();
        int before = Volatile.Read(ref userSignal.Count);
        QuiclyPeer sp = f.ServerPeerOf(peer);
        Assert.True(sp.SendCopy(new SendHeader(2), [1, 2, 3, 4], SendOptions.Immediate).IsAdmitted);
        f.Step(5_000);

        Assert.True(Volatile.Read(ref userSignal.Count) > before);
    }

    [Fact]
    public async Task Poll_AutoFlushes_Due_Channel_Windows_While_Respecting_HoldUntilFlushWindow()
    {
        ChannelTable table = ChannelTable.Create()
            .Add(2, "fast-win", ChannelMode.UnreliableUnordered, o =>
            {
                o.FlushWindowMicros = 3_000;
                o.HoldUntilFlushWindow = true;
            })
            .Add(3, "slow-win", ChannelMode.UnreliableUnordered, o =>
            {
                o.FlushWindowMicros = 12_000;
                o.HoldUntilFlushWindow = true;
            })
            .Build();

        await using ClientFixture f = new(s => s.Channels = table);
        QuiclyClient client = f.CreateClient();
        QuiclyPeer peer = await client.ConnectAsync(f.EndPoint, f.Options(table: table), TestContext.Current.CancellationToken);
        QuiclyPeer serverPeer = f.ServerPeerOf(peer);

        List<ushort> receivedChannels = [];
        serverPeer.RegisterHandler(2, (QuiclyPeer _, in ReceiveHeader h, ReadOnlySpan<byte> _) => receivedChannels.Add(h.Channel));
        serverPeer.RegisterHandler(3, (QuiclyPeer _, in ReceiveHeader h, ReadOnlySpan<byte> _) => receivedChannels.Add(h.Channel));

        long t0 = f.Clock.NowMicros;
        Assert.True(peer.SendCopy(new SendHeader(2), [1]).IsAdmitted);
        Assert.True(peer.SendCopy(new SendHeader(3), [2]).IsAdmitted);
        Assert.Equal(t0 + 3_000, client.NextFlushDeadlineMicros);
        Assert.True(client.NextDeadline <= TimeSpan.FromMilliseconds(3));

        // Before 3 ms: Poll() does not flush either channel.
        f.Step(2_000);
        client.Poll();
        f.Step(2_000); // now t0 + 4_000: deliver any packets -> still none before Poll ran at t0+4000
        Assert.Empty(receivedChannels);

        // At t0 + 4_000: Poll() automatically runs FlushDue(), sending ch 2 while holding ch 3 until t0 + 12_000!
        client.Poll();
        f.Step(1_000); // t0 + 5_000
        Assert.Single(receivedChannels, (ushort)2);
        Assert.Equal(t0 + 12_000, client.NextFlushDeadlineMicros);

        // Advance past 12 ms: Poll() runs FlushDue() and sends ch 3!
        f.Step(8_000); // t0 + 13_000
        client.Poll();
        f.Step(1_000);
        Assert.Equal(new ushort[] { 2, 3 }, receivedChannels);
    }

    [Fact]
    public async Task WaitForWorkAsync_Returns_Immediately_When_Work_Or_Deadline_Is_Due_And_Wakes_On_Arrival()
    {
        await using ClientFixture f = new();
        // Use a client without WaitOverride after connect so WaitForWorkAsync uses real WorkSignal.
        QuiclyClient client = f.CreateClient();
        QuiclyPeer peer = await client.ConnectAsync(f.EndPoint, f.Options(), TestContext.Current.CancellationToken);
        client.WaitOverride = null;

        // Clear any pending work first.
        client.Poll();
        client.Flush();

        // 1. Incoming packet wakes WaitForWorkAsync before maxWait expires.
        QuiclyPeer serverPeer = f.ServerPeerOf(peer);
        ValueTask waitTask = client.WaitForWorkAsync(TimeSpan.FromSeconds(5), TestContext.Current.CancellationToken);
        Assert.False(waitTask.IsCompleted);

        Assert.True(serverPeer.SendCopy(new SendHeader(2), [7, 8, 9], SendOptions.Immediate).IsAdmitted);
        f.Step(1_000);

        await waitTask.AsTask().WaitAsync(TimeSpan.FromSeconds(2), TestContext.Current.CancellationToken);

        // 2. While work is still pending, WaitForWorkAsync completes synchronously with zero await.
        ValueTask immediate = client.WaitForWorkAsync(TimeSpan.FromSeconds(5), TestContext.Current.CancellationToken);
        Assert.True(immediate.IsCompletedSuccessfully);
        client.Poll();

        // 3. Past-due flush window completes WaitForWorkAsync synchronously.
        Assert.True(peer.SendCopy(new SendHeader(2), [1], SendOptions.Windowed(1_000)).IsAdmitted);
        f.Clock.Advance(TimeSpan.FromMilliseconds(2));
        Assert.Equal(TimeSpan.Zero, client.NextDeadline);
        ValueTask dueWait = client.WaitForWorkAsync(TimeSpan.FromSeconds(5), TestContext.Current.CancellationToken);
        Assert.True(dueWait.IsCompletedSuccessfully);
    }
}
