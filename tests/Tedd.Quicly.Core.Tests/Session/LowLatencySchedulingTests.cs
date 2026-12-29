using System.Buffers.Binary;
using Tedd.Quicly.Core.Channels;
using Tedd.Quicly.Core.Session;
using Tedd.Quicly.Core.Session.Engines;
using Tedd.Quicly.Core.Threading;
using Tedd.Quicly.Core.Transport;
using Tedd.Quicly.Testing.Simulation;

namespace Tedd.Quicly.Core.Tests.Session;

/// <summary>
/// Unit tests covering the low-latency scheduling, bounded caching/windowing, send-side coalescing, auto-flush-on-full,
/// creation-anchored expiry, per-channel/per-send <c>DropWhenBlocked</c> overrides, immediate RPCs, stream-start/credit
/// wakeups, and direct transport-thread receive/send paths.
/// </summary>
public sealed class LowLatencySchedulingTests
{
    [Fact]
    public void Sender_Local_LowLatency_Options_Do_Not_Change_ChannelTable_Wire_Hash()
    {
        ChannelTable plain = ChannelTable.Create()
            .Add(2, "events", ChannelMode.UnreliableUnordered)
            .Add(3, "moves", ChannelMode.UnreliableSequenced, o => { o.Keyed = true; o.CoalesceOnReceive = true; })
            .Add(4, "chat", ChannelMode.ReliableOrdered, o => o.RequestResponse = true)
            .Add(5, "group", ChannelMode.ReliableUnordered)
            .Add(6, "latest", ChannelMode.ReliableLatest)
            .Build();

        ChannelTable tuned = ChannelTable.Create()
            .Add(2, "events", ChannelMode.UnreliableUnordered, o =>
            {
                o.FlushWindowMicros = 2_000;
                o.HoldUntilFlushWindow = true;
                o.AutoFlushOnFull = true;
                o.AutoFlushBytes = 900;
                o.ExpiryFromSend = true;
                o.DropWhenBlocked = true;
            })
            .Add(3, "moves", ChannelMode.UnreliableSequenced, o =>
            {
                o.Keyed = true;
                o.CoalesceOnReceive = true;
                o.CoalesceOnSend = true;
                o.FlushWindowMicros = 5_000;
                o.HoldUntilFlushWindow = true;
                o.DropWhenBlocked = false;
            })
            .Add(4, "chat", ChannelMode.ReliableOrdered, o =>
            {
                o.RequestResponse = true;
                o.FlushWindowMicros = 1_000;
                o.AutoFlushOnFull = true;
                o.AutoFlushBytes = 1024;
                o.ExpiryFromSend = true;
            })
            .Add(5, "group", ChannelMode.ReliableUnordered, o =>
            {
                o.FlushWindowMicros = 3_000;
                o.AutoFlushOnFull = true;
            })
            .Add(6, "latest", ChannelMode.ReliableLatest, o =>
            {
                o.FlushWindowMicros = 4_000;
                o.AutoFlushOnFull = true;
                o.AutoFlushBytes = 512;
            })
            .Build();

        Assert.Equal(plain.Hash, tuned.Hash);
    }

    [Fact]
    public void ChannelTableBuilder_Validates_Sender_Local_LowLatency_Options()
    {
        // CoalesceOnSend requires keyed UnreliableSequenced or ReliableLatest.
        Assert.Throws<ArgumentException>(() => ChannelTable.Create()
            .Add(2, "u", ChannelMode.UnreliableUnordered, o => o.CoalesceOnSend = true)
            .Build());
        Assert.Throws<ArgumentException>(() => ChannelTable.Create()
            .Add(2, "s", ChannelMode.UnreliableSequenced, o => o.CoalesceOnSend = true) // unkeyed
            .Build());
        Assert.Throws<ArgumentException>(() => ChannelTable.Create()
            .Add(2, "l", ChannelMode.ReliableLatest, o => o.CoalesceOnSend = false) // cannot disable on ReliableLatest
            .Build());

        // DropWhenBlocked override only applies to unreliable datagram channels.
        Assert.Throws<ArgumentException>(() => ChannelTable.Create()
            .Add(2, "o", ChannelMode.ReliableOrdered, o => o.DropWhenBlocked = true)
            .Build());

        // Negative window or auto-flush bytes rejected.
        Assert.Throws<ArgumentException>(() => ChannelTable.Create()
            .Add(2, "u", ChannelMode.UnreliableUnordered, o => o.FlushWindowMicros = -1)
            .Build());
        Assert.Throws<ArgumentException>(() => ChannelTable.Create()
            .Add(2, "u", ChannelMode.UnreliableUnordered, o => o.AutoFlushBytes = -1)
            .Build());
    }

    [Fact]
    public void Windowed_Send_Arms_FlushDeadline_And_FlushDue_Transmits_When_Due()
    {
        ChannelTable table = ChannelTable.Create()
            .Add(2, "windowed", ChannelMode.UnreliableUnordered, o =>
            {
                o.FlushWindowMicros = 5_000;
                o.HoldUntilFlushWindow = true;
            })
            .Add(3, "urgent", ChannelMode.UnreliableUnordered)
            .Build();

        FlagRecordingConnector? recorder = null;
        using SessionHarness h = new(table: table, client: DatagramKit.Quiet, server: DatagramKit.Quiet, connector: c => recorder = new FlagRecordingConnector(c));
        FlagRecordingTransport transport = recorder!.Transport!;
        List<(ReceiveHeader Header, byte[] Payload)> got = [];
        h.Server!.RegisterHandler(2, Handlers.Collect(got));
        h.Server.RegisterHandler(3, Handlers.Collect(got));
        h.Run(10_000);
        transport.Datagrams.Clear();

        long t0 = h.Clock.NowMicros;
        Assert.True(h.Client.SendCopy(new SendHeader(2), [1, 2, 3]).IsAdmitted);
        Assert.Empty(transport.Datagrams);
        Assert.Equal(t0 + 5_000, h.Client.NextFlushDeadlineMicros);

        // Sending Immediate on channel 3 transmits ch 3 immediately while holding ch 2 until t0 + 5_000.
        h.Network.Advance(1_000);
        Assert.True(h.Client.SendCopy(new SendHeader(3), [9, 9], SendOptions.Immediate).IsAdmitted);
        Assert.Single(transport.Datagrams);
        Assert.Equal(t0 + 5_000, h.Client.NextFlushDeadlineMicros);

        // FlushDue before the window elapses still holds ch 2.
        h.Network.Advance(2_000); // t0 + 3_000
        h.Client.FlushDue();
        Assert.Single(transport.Datagrams);
        Assert.Equal(t0 + 5_000, h.Client.NextFlushDeadlineMicros);

        // Second message on ch 2 batches into the same window.
        Assert.True(h.Client.SendCopy(new SendHeader(2), [4, 5, 6]).IsAdmitted);
        Assert.Single(transport.Datagrams);

        // Once the window elapses, FlushDue packs both ch 2 messages into one container and clears the deadline.
        h.Network.Advance(2_000); // t0 + 5_000
        h.Client.FlushDue();
        Assert.Equal(2, transport.Datagrams.Count);
        Assert.Equal(long.MaxValue, h.Client.NextFlushDeadlineMicros);

        Assert.True(h.RunUntil(() => got.Count == 3));
        Assert.Equal(3, got[0].Header.Channel);
        Assert.Equal(2, got[1].Header.Channel);
        Assert.Equal(2, got[2].Header.Channel);
    }

    [Fact]
    public void Opportunistic_Windowed_Channel_Piggybacks_On_Immediate_Send_When_Not_Held()
    {
        ChannelTable table = ChannelTable.Create()
            .Add(2, "piggyback", ChannelMode.UnreliableUnordered, o =>
            {
                o.FlushWindowMicros = 10_000;
                o.HoldUntilFlushWindow = false;
            })
            .Add(3, "urgent", ChannelMode.UnreliableUnordered)
            .Build();

        FlagRecordingConnector? recorder = null;
        using SessionHarness h = new(table: table, client: DatagramKit.Quiet, server: DatagramKit.Quiet, connector: c => recorder = new FlagRecordingConnector(c));
        FlagRecordingTransport transport = recorder!.Transport!;
        List<(ReceiveHeader Header, byte[] Payload)> got = [];
        h.Server!.RegisterHandler(2, Handlers.Collect(got));
        h.Server.RegisterHandler(3, Handlers.Collect(got));
        h.Run(10_000);
        transport.Datagrams.Clear();

        long t0 = h.Clock.NowMicros;
        Assert.True(h.Client.SendCopy(new SendHeader(2), [11]).IsAdmitted);
        Assert.Equal(t0 + 10_000, h.Client.NextFlushDeadlineMicros);

        // Immediate on ch 3 piggybacks ch 2 in the SAME packed datagram!
        h.Network.Advance(500);
        Assert.True(h.Client.SendCopy(new SendHeader(3), [22], SendOptions.Immediate).IsAdmitted);
        Assert.Single(transport.Datagrams);

        Assert.True(h.RunUntil(() => got.Count == 2));
        Assert.Contains(got, m => m.Header.Channel == 2 && m.Payload.SequenceEqual(new byte[] { 11 }));
        Assert.Contains(got, m => m.Header.Channel == 3 && m.Payload.SequenceEqual(new byte[] { 22 }));
    }

    [Fact]
    public void Explicit_Flush_Overrides_HoldUntilFlushWindow_And_PerSend_MaxDelayMicros_Tightens_Window()
    {
        ChannelTable table = ChannelTable.Create()
            .Add(2, "held", ChannelMode.UnreliableUnordered, o =>
            {
                o.FlushWindowMicros = 20_000;
                o.HoldUntilFlushWindow = true;
            })
            .Build();

        FlagRecordingConnector? recorder = null;
        using SessionHarness h = new(table: table, client: DatagramKit.Quiet, server: DatagramKit.Quiet, connector: c => recorder = new FlagRecordingConnector(c));
        FlagRecordingTransport transport = recorder!.Transport!;
        h.Run(10_000);
        transport.Datagrams.Clear();

        long t0 = h.Clock.NowMicros;
        Assert.True(h.Client.SendCopy(new SendHeader(2), [1]).IsAdmitted);
        Assert.Equal(t0 + 20_000, h.Client.NextFlushDeadlineMicros);

        // Per-send MaxDelayMicros tightens the channel's window from 20 ms down to 2 ms.
        Assert.True(h.Client.SendCopy(new SendHeader(2), [2], SendOptions.Windowed(2_000)).IsAdmitted);
        Assert.Equal(t0 + 2_000, h.Client.NextFlushDeadlineMicros);

        // Explicit Flush() always acts as a barrier and flushes immediately despite HoldUntilFlushWindow.
        h.Client.Flush();
        Assert.Single(transport.Datagrams);
        Assert.Equal(long.MaxValue, h.Client.NextFlushDeadlineMicros);
    }

    [Fact]
    public void CoalesceOnSend_Supersedes_Queued_Key_Untracked_Without_Exhausting_SendTable_And_Tracks_Superseded()
    {
        ChannelTable table = ChannelTable.Create()
            .Add(3, "moves", ChannelMode.UnreliableSequenced, o =>
            {
                o.Keyed = true;
                o.CoalesceOnSend = true;
                o.ExpiryMicros = 0;
            })
            .Add(4, "dense-moves", ChannelMode.UnreliableSequenced, o =>
            {
                o.Keyed = true;
                o.KeySpace = KeySpace.Dense(7);
                o.CoalesceOnSend = true;
                o.ExpiryMicros = 0;
            })
            .Build();

        using SessionHarness h = new(table: table, client: o =>
        {
            DatagramKit.Quiet(o);
            o.SendTableCapacity = 64; // much smaller than 500 writes!
        }, server: DatagramKit.Quiet);

        List<(ReceiveHeader Header, byte[] Payload)> got = [];
        h.Server!.RegisterHandler(3, Handlers.Collect(got));
        h.Server.RegisterHandler(4, Handlers.Collect(got));
        h.Run(10_000); // settle handshake control entries before asserting exact SendEntriesInUse

        // 500 rapid untracked updates for 4 keys on a 64-entry send table: superseded entries recycle immediately!
        byte[] buf = new byte[8];
        for (int iter = 0; iter < 500; iter++)
        {
            for (ulong key = 1; key <= 4; key++)
            {
                BinaryPrimitives.WriteInt32LittleEndian(buf, iter);
                BinaryPrimitives.WriteInt32LittleEndian(buf.AsSpan(4), (int)key);
                Assert.True(h.Client.SendCopy(new SendHeader(3, key), buf).IsAdmitted);
                Assert.True(h.Client.SendCopy(new SendHeader(4, key), buf).IsAdmitted);
            }
        }

        PeerStatistics beforeFlush = DatagramKit.Statistics(h.Client);
        Assert.Equal(8, beforeFlush.SendEntriesInUse); // only 4 keys * 2 channels live!
        Assert.Equal(499 * 4, DatagramKit.ChannelStats(h.Client, 3).SendSuperseded);
        Assert.Equal(499 * 4, DatagramKit.ChannelStats(h.Client, 4).SendSuperseded);

        // Tracked send gets Superseded when replaced before Flush.
        SendResult trackedOld = h.Client.SendCopy(new SendHeader(3, 99), [1, 2], SendOptions.Tracked);
        Assert.True(trackedOld.IsAdmitted);
        SendResult trackedNew = h.Client.SendCopy(new SendHeader(3, 99), [3, 4], SendOptions.Tracked);
        Assert.True(trackedNew.IsAdmitted);

        h.Client.Flush();
        Assert.True(h.RunUntil(() => got.Count == 9)); // 4 + 4 + key 99

        Assert.Equal(DeliveryStatus.Superseded, h.Client.GetDeliveryStatus(trackedOld.Token));
        Assert.Equal(DeliveryStatus.Delivered, h.Client.GetDeliveryStatus(trackedNew.Token));

        // Every delivered message for keys 1..4 must carry the final value (499).
        foreach (var (hdr, payload) in got.Where(x => x.Header.Key is >= 1 and <= 4))
        {
            Assert.Equal(499, BinaryPrimitives.ReadInt32LittleEndian(payload));
        }

        // Key 99 received the newer value [3, 4].
        var k99 = Assert.Single(got, x => x.Header.Key == 99);
        Assert.Equal(new byte[] { 3, 4 }, k99.Payload);

        // Zero leaks after settling.
        h.Run(20_000);
        PeerStatistics after = DatagramKit.Statistics(h.Client);
        Assert.Equal(0, after.SendEntriesInUse);
        Assert.Equal(0, after.SendBytesOutstanding);
    }

    [Fact]
    public void CoalesceOnSend_Handles_Fragmented_Supersede_And_TryCancel_Cleanly()
    {
        ChannelTable table = ChannelTable.Create()
            .Add(3, "frag-seq", ChannelMode.UnreliableSequenced, o =>
            {
                o.Keyed = true;
                o.Fragmentation = true;
                o.MaxMessageSize = 4000;
                o.CoalesceOnSend = true;
                o.ExpiryMicros = 0;
            })
            .Build();

        using SessionHarness h = new(table: table, client: DatagramKit.Quiet, server: DatagramKit.Quiet);
        List<(ReceiveHeader Header, byte[] Payload)> got = [];
        h.Server!.RegisterHandler(3, Handlers.Collect(got));

        byte[] first = DatagramKit.Payload(1, 2500);
        byte[] second = DatagramKit.Payload(2, 2600);
        SendResult r1 = h.Client.SendCopy(new SendHeader(3, 7), first, SendOptions.Tracked);
        SendResult r2 = h.Client.SendCopy(new SendHeader(3, 7), second, SendOptions.Tracked);
        SendResult r3 = h.Client.SendCopy(new SendHeader(3, 8), first, SendOptions.Tracked);
        Assert.True(r1.IsAdmitted && r2.IsAdmitted && r3.IsAdmitted);
        Assert.True(h.Client.TryCancel(r3.Token));

        h.Client.Flush();
        Assert.True(h.RunUntil(() => got.Count == 1));
        h.Run(20_000);

        Assert.Equal(DeliveryStatus.Superseded, h.Client.GetDeliveryStatus(r1.Token));
        Assert.Equal(DeliveryStatus.Canceled, h.Client.GetDeliveryStatus(r3.Token));
        Assert.Equal(7UL, got[0].Header.Key);
        Assert.Equal(second, got[0].Payload);

        PeerStatistics stats = DatagramKit.Statistics(h.Client);
        Assert.Equal(0, stats.SendEntriesInUse);
        Assert.Equal(0, stats.SendBytesOutstanding);
    }

    [Fact]
    public void AutoFlushOnFull_Flushes_Datagram_Group_Ordered_And_Latest_When_Threshold_Reached()
    {
        ChannelTable table = ChannelTable.Create()
            .Add(2, "dg", ChannelMode.UnreliableUnordered, o =>
            {
                o.AutoFlushOnFull = true;
                o.AutoFlushBytes = 200;
            })
            .Add(4, "ord", ChannelMode.ReliableOrdered, o =>
            {
                o.AutoFlushOnFull = true;
                o.AutoFlushBytes = 300;
            })
            .Add(5, "grp", ChannelMode.ReliableUnordered, o =>
            {
                o.GroupMaxBytes = 256;
                o.AutoFlushOnFull = true;
            })
            .Add(6, "lat", ChannelMode.ReliableLatest, o =>
            {
                o.AutoFlushOnFull = true;
                o.AutoFlushBytes = 200;
            })
            .Build();

        FlagRecordingConnector? recorder = null;
        using SessionHarness h = new(table: table, client: DatagramKit.Quiet, server: DatagramKit.Quiet, connector: c => recorder = new FlagRecordingConnector(c));
        FlagRecordingTransport transport = recorder!.Transport!;
        h.Run(10_000);
        transport.Datagrams.Clear();

        // 1. Datagram AutoFlushBytes = 200: 100 bytes buffered, second 120 bytes triggers immediate flush without calling Flush()!
        byte[] p100 = new byte[100];
        byte[] p120 = new byte[120];
        Assert.True(h.Client.SendCopy(new SendHeader(2), p100).IsAdmitted);
        Assert.Empty(transport.Datagrams);
        Assert.True(h.Client.SendCopy(new SendHeader(2), p120).IsAdmitted);
        Assert.Single(transport.Datagrams);

        // 2. ReliableOrdered AutoFlushBytes = 300: 2 x 160 bytes triggers stream send without calling Flush()!
        long streamSendsBefore = DatagramKit.Statistics(h.Client).StreamSends;
        Assert.True(h.Client.SendCopy(new SendHeader(4), new byte[160]).IsAdmitted);
        Assert.Equal(streamSendsBefore, DatagramKit.Statistics(h.Client).StreamSends);
        Assert.True(h.Client.SendCopy(new SendHeader(4), new byte[160]).IsAdmitted);
        Assert.True(DatagramKit.Statistics(h.Client).StreamSends > streamSendsBefore);

        // 3. ReliableUnordered GroupMaxBytes = 256: sealing a group triggers immediate group-stream flush!
        long grpSendsBefore = DatagramKit.Statistics(h.Client).StreamSends;
        Assert.True(h.Client.SendCopy(new SendHeader(5), new byte[140]).IsAdmitted);
        Assert.Equal(grpSendsBefore, DatagramKit.Statistics(h.Client).StreamSends);
        Assert.True(h.Client.SendCopy(new SendHeader(5), new byte[140]).IsAdmitted); // seals first group -> auto-flush!
        Assert.True(DatagramKit.Statistics(h.Client).StreamSends > grpSendsBefore);

        // 4. ReliableLatest AutoFlushBytes = 200: crossing 200 queued bytes flushes datagram immediately!
        transport.Datagrams.Clear();
        Assert.True(h.Client.SendCopy(new SendHeader(6, 1), new byte[100]).IsAdmitted);
        Assert.Empty(transport.Datagrams);
        Assert.True(h.Client.SendCopy(new SendHeader(6, 2), new byte[120]).IsAdmitted);
        Assert.NotEmpty(transport.Datagrams);
    }

    [Fact]
    public void ExpiryFromSend_Anchors_Deadline_At_Send_Time_Instead_Of_First_Pass()
    {
        ChannelTable table = ChannelTable.Create()
            .Add(2, "from-pass", ChannelMode.UnreliableUnordered, o => o.ExpiryMicros = 5_000)
            .Add(3, "from-send", ChannelMode.UnreliableUnordered, o => { o.ExpiryMicros = 5_000; o.ExpiryFromSend = true; })
            .Add(4, "ord-from-send", ChannelMode.ReliableOrdered, o => { o.ExpiryMicros = 5_000; o.ExpiryFromSend = true; })
            .Build();

        using SessionHarness h = new(table: table, client: DatagramKit.Quiet, server: DatagramKit.Quiet);
        List<(ReceiveHeader Header, byte[] Payload)> got = [];
        h.Server!.RegisterHandler(2, Handlers.Collect(got));
        h.Server.RegisterHandler(3, Handlers.Collect(got));
        h.Server.RegisterHandler(4, Handlers.Collect(got));

        SendResult rPass = h.Client.SendCopy(new SendHeader(2), [1], SendOptions.Tracked);
        SendResult rSend = h.Client.SendCopy(new SendHeader(3), [2], SendOptions.Tracked);
        SendResult rOpt = h.Client.SendCopy(new SendHeader(2), [3], new SendOptions { Track = true, ExpiryMicros = 5_000, ExpiryFromSend = true });
        SendResult rOrd = h.Client.SendCopy(new SendHeader(4), [4], SendOptions.Tracked);

        // Advance 10 ms BEFORE the first Flush!
        h.Network.Advance(10_000);
        h.Client.Flush();
        h.Run(10_000);

        // Default (from-pass) survived its first pass; all three ExpiryFromSend sends expired before transmission!
        Assert.Equal(DeliveryStatus.Delivered, h.Client.GetDeliveryStatus(rPass.Token));
        Assert.Equal(DeliveryStatus.Expired, h.Client.GetDeliveryStatus(rSend.Token));
        Assert.Equal(DeliveryStatus.Expired, h.Client.GetDeliveryStatus(rOpt.Token));
        Assert.Equal(DeliveryStatus.Expired, h.Client.GetDeliveryStatus(rOrd.Token));

        var only = Assert.Single(got);
        Assert.Equal(2, only.Header.Channel);
        Assert.Equal(new byte[] { 1 }, only.Payload);
    }

    [Fact]
    public void DropWhenBlocked_Channel_And_PerSend_Overrides_Work_In_Both_Directions()
    {
        ChannelTable table = ChannelTable.Create()
            .Add(2, "inherit", ChannelMode.UnreliableUnordered)
            .Add(3, "force-drop", ChannelMode.UnreliableUnordered, o => o.DropWhenBlocked = true)
            .Add(4, "force-queue", ChannelMode.UnreliableUnordered, o => o.DropWhenBlocked = false)
            .Build();

        // Case 1: PeerOptions.DropWhenBlocked = false, ch 3 overrides to true, ch 2 per-send overrides to true.
        {
            FlagRecordingConnector? recorder = null;
            using SessionHarness h = new(table: table, client: o =>
            {
                DatagramKit.Quiet(o);
                o.DropWhenBlocked = false;
            }, server: DatagramKit.Quiet, connector: c => recorder = new FlagRecordingConnector(c));
            FlagRecordingTransport transport = recorder!.Transport!;
            h.Run(10_000);
            transport.Datagrams.Clear();

            Assert.True(h.Client.SendCopy(new SendHeader(2), [1]).IsAdmitted);
            h.Client.Flush();
            Assert.Equal(TransportSendFlags.None, transport.Datagrams[^1].Flags & TransportSendFlags.CancelOnBlocked);

            Assert.True(h.Client.SendCopy(new SendHeader(3), [2]).IsAdmitted);
            h.Client.Flush();
            Assert.Equal(TransportSendFlags.CancelOnBlocked, transport.Datagrams[^1].Flags & TransportSendFlags.CancelOnBlocked);

            Assert.True(h.Client.SendCopy(new SendHeader(2), [3], new SendOptions { DropWhenBlocked = true }).IsAdmitted);
            h.Client.Flush();
            Assert.Equal(TransportSendFlags.CancelOnBlocked, transport.Datagrams[^1].Flags & TransportSendFlags.CancelOnBlocked);
        }

        // Case 2: PeerOptions.DropWhenBlocked = true, ch 4 overrides to false, ch 3 per-send overrides to false.
        {
            FlagRecordingConnector? recorder = null;
            using SessionHarness h = new(table: table, client: o =>
            {
                DatagramKit.Quiet(o);
                o.DropWhenBlocked = true;
            }, server: DatagramKit.Quiet, connector: c => recorder = new FlagRecordingConnector(c));
            FlagRecordingTransport transport = recorder!.Transport!;
            h.Run(10_000);
            transport.Datagrams.Clear();

            Assert.True(h.Client.SendCopy(new SendHeader(2), [1]).IsAdmitted);
            h.Client.Flush();
            Assert.Equal(TransportSendFlags.CancelOnBlocked, transport.Datagrams[^1].Flags & TransportSendFlags.CancelOnBlocked);

            Assert.True(h.Client.SendCopy(new SendHeader(4), [2]).IsAdmitted);
            h.Client.Flush();
            Assert.Equal(TransportSendFlags.None, transport.Datagrams[^1].Flags & TransportSendFlags.CancelOnBlocked);

            Assert.True(h.Client.SendCopy(new SendHeader(3), [3], new SendOptions { DropWhenBlocked = false }).IsAdmitted);
            h.Client.Flush();
            Assert.Equal(TransportSendFlags.None, transport.Datagrams[^1].Flags & TransportSendFlags.CancelOnBlocked);
        }
    }

    [Fact]
    public async Task Immediate_SendRequestAsync_And_Immediate_Respond_Transmit_Without_Explicit_Flush()
    {
        ChannelTable table = ChannelTable.Create()
            .Add(4, "rpc", ChannelMode.ReliableOrdered, o => o.RequestResponse = true)
            .Build();

        using SessionHarness h = new(table: table, client: DatagramKit.Quiet, server: DatagramKit.Quiet);
        // Warm up the ordered stream once so StreamPhase is Open on both sides (first stream open waits for OnStreamStarted).
        h.Server!.RegisterHandler(4, (QuiclyPeer p, in ReceiveHeader req, ReadOnlySpan<byte> data) =>
        {
            byte[] reply = new byte[data.Length];
            for (int i = 0; i < data.Length; i++) reply[i] = (byte)(data[i] ^ 0xFF);
            Assert.True(p.Respond(in req, reply, SendOptions.Immediate).IsAdmitted);
        });

        ValueTask<ReceiveLease> warm = h.Client.SendRequestAsync(new SendHeader(4), new byte[] { 0x01 }, TimeSpan.FromSeconds(1), SendOptions.Immediate);
        Assert.True(h.RunUntil(() => warm.IsCompleted));
        ReceiveLease wl = await warm;
        Assert.Equal(new byte[] { 0xFE }, wl.Payload.ToArray());
        h.Client.Release(in wl);

        // Now measure a round-trip WITHOUT calling client.Flush() or server.Flush() at all!
        byte[] reqBytes = [0x10, 0x20, 0x30, 0x40];
        long clientStreamSendsBefore = DatagramKit.Statistics(h.Client).StreamSends;
        long serverStreamSendsBefore = DatagramKit.Statistics(h.Server).StreamSends;

        ValueTask<ReceiveLease> rpc = h.Client.SendRequestAsync(new SendHeader(4), reqBytes, TimeSpan.FromSeconds(1), SendOptions.Immediate);
        // Request left the client immediately without calling h.Client.Flush()!
        Assert.Equal(clientStreamSendsBefore + 1, DatagramKit.Statistics(h.Client).StreamSends);

        // Deliver packet to server and Poll ONLY (no server.Flush()!).
        h.Network.Advance(5_000);
        h.Server.Poll();
        // Response left the server immediately from inside Respond(..., SendOptions.Immediate)!
        Assert.Equal(serverStreamSendsBefore + 1, DatagramKit.Statistics(h.Server).StreamSends);

        // Deliver response to client and Poll ONLY (no client.Flush()!).
        h.Network.Advance(5_000);
        h.Client.Poll();
        Assert.True(rpc.IsCompletedSuccessfully);
        ReceiveLease lease = await rpc;
        Assert.Equal(new byte[] { 0xEF, 0xDF, 0xCF, 0xBF }, lease.Payload.ToArray());
        h.Client.Release(in lease);
    }

    [Fact]
    public void Stream_Startup_And_Stream_Credit_Wake_Peer_HasPendingWork_And_Lower_FlushDeadline()
    {
        ChannelTable table = ChannelTable.Create()
            .Add(4, "ord", ChannelMode.ReliableOrdered)
            .Build();

        using SessionHarness h = new(table: table, client: DatagramKit.Quiet, server: DatagramKit.Quiet);
        int received = 0;
        h.Server!.RegisterHandler(4, (QuiclyPeer _, in ReceiveHeader _, ReadOnlySpan<byte> _) => received++);

        // Message 1 opens the ordered stream (StreamPhase.Starting); Message 2 queues behind Starting.
        Assert.True(h.Client.SendCopy(new SendHeader(4), [1], SendOptions.Immediate).IsAdmitted);
        Assert.Equal(ReliableOrderedEngine.StreamPhase.Starting, OrderedKit.Phase(h.Client, 4));
        Assert.True(h.Client.SendCopy(new SendHeader(4), [2], SendOptions.Immediate).IsAdmitted);

        // Deliver OnStreamStarted callback on client; verify HasPendingWork is true and Poll lowers NextFlushDeadlineMicros <= now!
        h.Network.Advance(1_000);
        Assert.True(h.Client.HasPendingWork);
        long nowBeforePoll = h.Clock.NowMicros;
        h.Client.Poll();
        Assert.True(h.Client.NextFlushDeadlineMicros <= nowBeforePoll, $"Expected flush deadline <= {nowBeforePoll}, got {h.Client.NextFlushDeadlineMicros}");

        // Flushing due immediately sends message 2!
        h.Client.FlushDue();
        Assert.True(h.RunUntil(() => received == 2));
    }

    [Fact]
    public void TransportMessageHandler_Handles_Datagram_And_Stream_Inline_And_Supports_TrySendDatagramDirect_Reflex_Echo()
    {
        ChannelTable table = ChannelTable.Create()
            .Add(2, "reflex", ChannelMode.UnreliableUnordered)
            .Add(3, "keyed-seq", ChannelMode.UnreliableSequenced, o => { o.Keyed = true; o.ExpiryMicros = 0; })
            .Add(4, "ord", ChannelMode.ReliableOrdered)
            .Add(5, "grp", ChannelMode.ReliableUnordered)
            .Add(6, "lz4", ChannelMode.UnreliableUnordered, o => { o.Compression = ChannelCompression.Lz4; o.MinCompressSize = 8; })
            .Add(7, "latest", ChannelMode.ReliableLatest)
            .Build();

        using SessionHarness h = new(table: table, client: DatagramKit.Quiet, server: DatagramKit.Quiet);

        // Reject unsupported modes cleanly.
        Assert.Throws<NotSupportedException>(() => h.Server!.RegisterTransportHandler(7, static (QuiclyPeer _, in ReceiveHeader _, ReadOnlySpan<byte> _) => true));

        int serverPollHandled = 0;
        int serverTransportHandled = 0;
        int clientDirectReplies = 0;
        byte[]? lastEcho = null;

        h.Server!.RegisterHandler(2, (QuiclyPeer _, in ReceiveHeader _, ReadOnlySpan<byte> _) => serverPollHandled++);
        h.Server.RegisterTransportHandler(2, (QuiclyPeer peer, in ReceiveHeader header, ReadOnlySpan<byte> payload) =>
        {
            if (payload.Length > 0 && payload[0] == 0xAA)
            {
                serverTransportHandled++;
                // Reflex reply straight from transport callback thread — zero Poll/Flush hop!
                SendResult sent = peer.TrySendDatagramDirect(new SendHeader(2), payload, priority: true);
                Assert.Equal(SendStatus.Admitted, sent.Status);
                return true; // consumed inline; do NOT deliver to Poll handler
            }

            return false; // fall through to normal Poll handler
        });

        h.Client.RegisterTransportHandler(2, (QuiclyPeer _, in ReceiveHeader _, ReadOnlySpan<byte> payload) =>
        {
            clientDirectReplies++;
            lastEcho = payload.ToArray();
            return true;
        });

        // 1. Direct send -> server TransportMessageHandler -> direct reflex reply -> client TransportMessageHandler (ZERO Poll or Flush!).
        byte[] ping = [0xAA, 0x01, 0x02, 0x03];
        Assert.Equal(SendStatus.Admitted, h.Client.TrySendDatagramDirect(new SendHeader(2), ping).Status);
        h.Network.Advance(20_000); // delivers both directions through simulated network WITHOUT polling either peer!
        Assert.Equal(1, serverTransportHandled);
        Assert.Equal(0, serverPollHandled);
        Assert.Equal(1, clientDirectReplies);
        Assert.Equal(ping, lastEcho);

        // 2. Fallthrough (payload[0] != 0xAA) reaches normal Poll handler.
        Assert.Equal(SendStatus.Admitted, h.Client.TrySendDatagramDirect(new SendHeader(2), [0xBB, 0x09]).Status);
        h.Network.Advance(10_000);
        Assert.Equal(0, serverPollHandled);
        h.Server.Poll();
        Assert.Equal(1, serverPollHandled);

        // 3. ReliableOrdered & ReliableUnordered whole-message inline TransportMessageHandler.
        int ordInline = 0, grpInline = 0, ordPoll = 0;
        h.Server.RegisterHandler(4, (QuiclyPeer _, in ReceiveHeader _, ReadOnlySpan<byte> _) => ordPoll++);
        h.Server.RegisterTransportHandler(4, (QuiclyPeer _, in ReceiveHeader _, ReadOnlySpan<byte> payload) =>
        {
            if (payload.Length == 2 && payload[0] == 7) { ordInline++; return true; }
            return false;
        });
        h.Server.RegisterTransportHandler(5, (QuiclyPeer _, in ReceiveHeader _, ReadOnlySpan<byte> _) => { grpInline++; return true; });

        Assert.True(h.Client.SendCopy(new SendHeader(4), [7, 8], SendOptions.Immediate).IsAdmitted);
        Assert.True(h.Client.SendCopy(new SendHeader(4), [9, 10], SendOptions.Immediate).IsAdmitted);
        Assert.True(h.Client.SendCopy(new SendHeader(5), [11, 12], SendOptions.Immediate).IsAdmitted);
        Assert.True(h.RunUntil(() => ordInline == 1 && ordPoll == 1 && grpInline == 1));

        // 4. Compressed channel falls through to Poll so decompression stays on game thread.
        int lz4Transport = 0, lz4Poll = 0;
        h.Server.RegisterTransportHandler(6, (QuiclyPeer _, in ReceiveHeader _, ReadOnlySpan<byte> _) => { lz4Transport++; return true; });
        h.Server.RegisterHandler(6, (QuiclyPeer _, in ReceiveHeader _, ReadOnlySpan<byte> _) => lz4Poll++);
        byte[] compressible = new byte[128];
        compressible.AsSpan().Fill(0x42);
        Assert.True(h.Client.SendCopy(new SendHeader(6), compressible, SendOptions.Immediate).IsAdmitted);
        Assert.True(h.RunUntil(() => lz4Poll == 1));
        Assert.Equal(0, lz4Transport);

        // 5. TrySendDatagramDirect validation checks.
        Assert.Equal(SendStatus.InvalidChannel, h.Client.TrySendDatagramDirect(new SendHeader(99), ping).Status);
        Assert.Equal(SendStatus.NotSupported, h.Client.TrySendDatagramDirect(new SendHeader(3, 1), ping).Status); // sequenced not supported
        Assert.Equal(SendStatus.NotSupported, h.Client.TrySendDatagramDirect(new SendHeader(4), ping).Status); // stream not supported
        Assert.Equal(SendStatus.NotSupported, h.Client.TrySendDatagramDirect(new SendHeader(6), ping).Status); // compressed not supported
        Assert.Equal(SendStatus.TooLarge, h.Client.TrySendDatagramDirect(new SendHeader(2), new byte[2000]).Status);

        // 6. Unregister works cleanly.
        Assert.True(h.Server.UnregisterTransportHandler(2));
        Assert.False(h.Server.UnregisterTransportHandler(2));
    }

    [Fact]
    public void PeerOptions_LowLatency_Preset_Is_Valid_And_Tuned()
    {
        PeerOptions opts = PeerOptions.LowLatency();
        opts.Validate();
        Assert.Equal(TimeSpan.FromMilliseconds(1), opts.FlushInterval);
        Assert.Equal(TimeSpan.Zero, opts.AckDelay);
        Assert.Equal(TimeSpan.Zero, opts.GroupMinInterval);
        Assert.True(opts.DropWhenBlocked);
    }
}
