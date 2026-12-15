using System.Buffers.Binary;
using Tedd.Quicly.Core.Channels;
using Tedd.Quicly.Core.Control;
using Tedd.Quicly.Core.Framing;
using Tedd.Quicly.Core.Primitives;
using Tedd.Quicly.Core.Session;
using Tedd.Quicly.Core.Session.Engines;
using Tedd.Quicly.Core.State;
using Tedd.Quicly.Core.Transport;
using Tedd.Quicly.Testing.Simulation;

namespace Tedd.Quicly.Core.Tests.Session;

/// <summary>
/// The bulk engine's own checks and the branches peer input cannot reach: argument validation, the transport-thread
/// guards that exist as defence in depth, the epoch and teardown paths, and the shapes a transfer takes when a source
/// runs dry or a body does not compress. The delivery and stream suites cover what the two peers do to each other; this
/// one calls the engine directly where that is the only way in.
/// </summary>
public class BulkEngineTests
{
    [Fact]
    public async Task Flush_Reads_Transport_Statistics_Only_While_Sending_Bulk()
    {
        BulkRefusalConnector? connector = null;
        using SessionHarness h = new(
            table: BulkTables.Main,
            client: BulkKit.Quiet,
            server: BulkKit.Receiver(AcceptRouter.Pattern()),
            connector: inner => connector = new BulkRefusalConnector(inner));
        BulkRefusalTransport transport = connector!.Transport!;
        int reads = transport.StatisticsReads;
        h.Client.Flush();
        Assert.Equal(reads, transport.StatisticsReads);

        BulkTransfer transfer = await h.Client.BeginBulkSendAsync(new BulkDescriptor(5, 1, 1, 1024), new PatternSource(1024));
        h.Client.Flush();
        Assert.Equal(reads + 1, transport.StatisticsReads);
        Assert.True(h.RunUntil(() => transfer.IsFinished && BulkKit.SendTransfers(h.Client, 5) == 0));
        Assert.Equal(BulkStatus.Completed, transfer.Status);

        reads = transport.StatisticsReads;
        h.Client.Flush();
        Assert.Equal(reads, transport.StatisticsReads);
    }

    [Fact]
    public void A_Transfer_Object_Finishes_Exactly_Once()
    {
        BulkTransfer transfer = new(new BulkDescriptor(5, 1, 1, 10), transferId: 1, length: 10);

        // Running is not a terminal state, so it is not an outcome and does not complete anything.
        transfer.Finish(new BulkResult(BulkStatus.Running, 5, QuiclyErrorCode.NoError));
        Assert.Equal(BulkStatus.Running, transfer.Status);
        Assert.False(transfer.Completion.IsCompleted);

        transfer.Advance(4);
        Assert.Equal(4, transfer.BytesTransferred);
        Assert.Equal(0.4, transfer.Progress);

        transfer.Finish(new BulkResult(BulkStatus.Completed, 10, QuiclyErrorCode.NoError));
        Assert.Equal(BulkStatus.Completed, transfer.Status);
        Assert.Equal(10, transfer.BytesTransferred);
        Assert.Equal(QuiclyErrorCode.NoError, transfer.Result.Code);

        // A second outcome — a close path arriving after the completion — leaves the first one exactly as it was.
        transfer.Finish(new BulkResult(BulkStatus.Failed, 0, QuiclyErrorCode.BulkCanceled));
        Assert.Equal(BulkStatus.Completed, transfer.Status);
        Assert.Equal(10, transfer.BytesTransferred);
        Assert.Equal(QuiclyErrorCode.NoError, transfer.Result.Code);

        // A transfer with no engine behind it still records the request, so a later Cancel is inert rather than a throw.
        transfer.Cancel();
        Assert.True(transfer.CancelRequested);
    }

    [Fact]
    public async Task A_Peer_Cancel_Ends_The_Transfer_This_End_Is_Sending()
    {
        AcceptRouter router = AcceptRouter.Pattern();
        using SessionHarness h = new(
            link: new LinkOptions { DelayMicros = 5_000, BandwidthBitsPerSecond = 4_000_000 },
            table: BulkTables.Main,
            client: BulkKit.Quiet,
            server: BulkKit.Receiver(router));

        BulkTransfer transfer = await h.Client.BeginBulkSendAsync(new BulkDescriptor(5, 1, 1, 4 * 1024 * 1024), new PatternSource(4 * 1024 * 1024));
        Assert.True(h.RunUntil(() => transfer.BytesTransferred > 0), "the transfer never started moving");

        // PROTOCOL.md §3.4: the peer may cancel a transfer it is receiving. A cancel for an id that is not running is
        // well formed and ignored; the one that names this transfer ends it Canceled and gives its record back.
        BulkEngine engine = BulkKit.Engine(h.Client);
        Assert.True(engine.OnControl(ControlType.BulkCancel, Cancel(9999, QuiclyErrorCode.BulkCanceled), onStream: true, 0));
        h.Run(2_000);
        Assert.Equal(BulkStatus.Running, transfer.Status);

        Assert.True(engine.OnControl(ControlType.BulkCancel, Cancel(transfer.TransferId, QuiclyErrorCode.BulkCanceled), onStream: true, 0));
        Assert.True(h.RunUntil(() => transfer.IsFinished), "the peer's cancel did not end the transfer");

        Assert.Equal(BulkStatus.Canceled, transfer.Status);
        Assert.Equal(QuiclyErrorCode.BulkCanceled, transfer.Result.Code);
        Assert.True(h.RunUntil(() => BulkKit.SendTransfers(h.Client, 5) == 0), "the record was not released");
        Assert.Equal(PeerState.Connected, h.Client.State);

        static byte[] Cancel(ulong transferId, QuiclyErrorCode code)
        {
            byte[] body = new byte[16];
            int position = VarInt.Write(body, transferId);
            BinaryPrimitives.WriteUInt32LittleEndian(body.AsSpan(position), (uint)code);
            return body.AsSpan(0, position + 4).ToArray();
        }
    }

    [Fact]
    public void Closing_The_Session_Releases_A_Range_Request_That_Was_Never_Answered()
    {
        DenyRouter router = new();
        using SessionHarness h = new(
            table: BulkTables.Main,
            client: o =>
            {
                BulkKit.Quiet(o);
                o.BulkRouter = router;
            },
            server: BulkKit.Quiet);

        // Closed before the request could be answered: a request that is not resumable is dropped and the router is told,
        // rather than being kept for a resume that will never come (PROTOCOL.md §4.1).
        h.Client.RequestBulk(new BulkRangeRequest(5, 1, 1, 0, 1000));
        Assert.Equal(1, BulkKit.Engine(h.Client).PendingRequests);

        h.Client.Close(CloseReason.Normal);
        Assert.True(h.RunUntilClosed(), "the session did not close");

        Assert.NotEmpty(router.Rejections);
        Assert.Equal(1UL, router.Rejections[0].Request.ObjectId);
        Assert.Equal(0, BulkKit.Engine(h.Client).PendingRequests);
    }

    [Fact]
    public void A_Router_Need_Not_Handle_A_Rejected_Request()
    {
        // The default interface method exists so a router that only selects targets still compiles and is callable.
        IBulkRouter router = new TargetOnlyRouter();
        router.OnRequestRejected(new BulkRangeRequest(5, 1, 1, 0, 10), QuiclyErrorCode.BulkRejected);
        Assert.True(router.SelectTarget(default).Accepted);
    }

    private sealed class TargetOnlyRouter : IBulkRouter
    {
        public BulkReceiveDecision SelectTarget(in BulkTransferInfo info) => BulkReceiveDecision.Accept(new CountingSink());
    }

    [Fact]
    public void A_Corrupt_Compressed_Chunk_Resets_Its_Stream()
    {
        AcceptRouter router = AcceptRouter.Memory(4096);
        using ServerHarness h = new(link: new LinkOptions { DelayMicros = 1_000 }, table: BulkTables.Main, server: BulkKit.Receiver(router));
        Assert.True(h.Admit(), "the raw client was not admitted");

        // A chunk that claims to decode to 4 096 bytes but is not a valid LZ4 block: the staged bytes are consumed, so the
        // transfer's stream is reset rather than pended, and both its leases go back (PROTOCOL.md §6).
        BulkHeader header = new()
        {
            TransferId = 1,
            ObjectId = 1,
            ObjectVersion = 1,
            TotalLength = 4096,
            Offset = 0,
            Length = 4096,
            Flags = BulkFlags.Chunked,
        };
        byte[] garbage = [0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF];
        byte[] body = new byte[16 + garbage.Length];
        int position = StreamFraming.WriteBulkChunkHeader(body, garbage.Length, 4096);
        garbage.CopyTo(body.AsSpan(position));

        long resets = h.Statistics().StreamsReset;
        Assert.Equal(TransportStatus.Success, h.Raw.OpenUni(BulkKit.BulkStream(5, in header, body.AsSpan(0, position + garbage.Length)), out _));
        Assert.True(h.RunUntil(() => h.Statistics().StreamsReset > resets), "the corrupt chunk was not reset");

        Assert.Single(router.Accepted);
        Assert.Equal(BulkStatus.Failed, router.Sink<MemorySink>().Result!.Value.Status);
        Assert.Equal(0, h.Statistics().ReceiveBytesOutstanding);
        Assert.Equal(PeerState.Connected, h.Server!.State);
    }

    [Fact]
    public void A_Chunk_Longer_Than_Its_Header_Promised_Resets_Its_Stream()
    {
        AcceptRouter router = AcceptRouter.Memory(4096);
        using ServerHarness h = new(link: new LinkOptions { DelayMicros = 1_000 }, table: BulkTables.Main, server: BulkKit.Receiver(router));
        Assert.True(h.Admit(), "the raw client was not admitted");

        // Two uncompressed chunks whose decoded sizes exceed the transfer's Length: the second is more than the header
        // promised, which the engine refuses even though the parser bounds it too.
        BulkHeader header = new()
        {
            TransferId = 2,
            ObjectId = 1,
            ObjectVersion = 1,
            TotalLength = 8,
            Offset = 0,
            Length = 8,
            Flags = BulkFlags.Chunked,
        };
        byte[] body = BulkKit.RawChunks(new byte[8], new byte[8]);

        long resets = h.Statistics().StreamsReset;
        Assert.Equal(TransportStatus.Success, h.Raw.OpenUni(BulkKit.BulkStream(5, in header, body), out _));
        Assert.True(h.RunUntil(() => h.Statistics().StreamsReset > resets), "the overlong body was not reset");

        Assert.Equal(0, h.Statistics().ReceiveBytesOutstanding);
        Assert.Equal(PeerState.Connected, h.Server!.State);
    }

    [Fact]
    public async Task Beginning_A_Transfer_Validates_Its_Descriptor()
    {
        using SessionHarness h = new(table: BulkTables.Main, client: BulkKit.Quiet, server: BulkKit.Quiet);

        // A channel that is not in the table at all is rejected by the peer; one of another mode reaches *that* channel's
        // engine, whose ChannelEngine default answers NotSupportedException, so the Bulk engine never sees it.
        Assert.Throws<ArgumentException>(() => h.Client.BeginBulkSendAsync(new BulkDescriptor(99, 1, 1, 10), new EmptySource()));
        Assert.Throws<ArgumentNullException>(() => h.Client.BeginBulkSendAsync(new BulkDescriptor(5, 1, 1, 10), null!));
        Assert.True(h.Client.BeginBulkSendAsync(new BulkDescriptor(2, 1, 1, 10), new EmptySource()).IsFaulted);

        // The engine's own guard, which only a direct call can reach: it owns Bulk channels alone.
        BulkEngine engine = BulkKit.Engine(h.Client);
        Assert.Throws<ArgumentException>(() => engine.BeginBulkSendAsync(h.Table[2]!, new BulkDescriptor(2, 1, 1, 10), new EmptySource(), default));

        // Ranges: PROTOCOL.md §3.3 wants Length > 0 and Offset + Length <= TotalLength <= 2^62-1.
        Assert.Throws<ArgumentOutOfRangeException>(() => h.Client.BeginBulkSendAsync(new BulkDescriptor(5, 1, 1, -1), new EmptySource()));
        Assert.Throws<ArgumentOutOfRangeException>(() => h.Client.BeginBulkSendAsync(new BulkDescriptor(5, 1, 1, 10, 11), new EmptySource()));
        Assert.Throws<ArgumentOutOfRangeException>(() => h.Client.BeginBulkSendAsync(new BulkDescriptor(5, 1, 1, 10, 0, 11), new EmptySource()));
        Assert.Throws<ArgumentOutOfRangeException>(() => h.Client.BeginBulkSendAsync(new BulkDescriptor(5, 1, 1, 10, 0, -1), new EmptySource()));
        Assert.Throws<ArgumentOutOfRangeException>(
            () => h.Client.BeginBulkSendAsync(new BulkDescriptor(5, 1, 1, (long)VarInt.MaxValue + 1), new EmptySource()));

        // PROTOCOL.md §8: the channel's MaxMessageSize bounds one transfer's Length (channel 7 carries 4 096 bytes).
        Assert.Throws<ArgumentOutOfRangeException>(() => h.Client.BeginBulkSendAsync(new BulkDescriptor(7, 1, 1, 5000), new EmptySource()));
        Assert.Equal(1, BulkKit.Stats(h.Client, 7).TooLarge);

        using CancellationTokenSource canceled = new();
        await canceled.CancelAsync();
        Assert.True(h.Client.BeginBulkSendAsync(new BulkDescriptor(5, 1, 1, 10), new EmptySource(), canceled.Token).IsCanceled);
    }

    [Fact]
    public void A_Transfer_Is_Refused_When_The_Session_Is_Not_Connected()
    {
        using SessionHarness h = new(table: BulkTables.Main, client: BulkKit.Quiet, server: BulkKit.Quiet, connect: false);
        BulkTransfer transfer = h.Client.BeginBulkSendAsync(new BulkDescriptor(5, 1, 1, 10), new EmptySource())
            .AsTask().GetAwaiter().GetResult();

        Assert.Equal(BulkStatus.Rejected, transfer.Status);
        Assert.Equal(QuiclyErrorCode.BulkRejected, transfer.Result.Code);
        Assert.Equal(0, transfer.BytesTransferred);
        Assert.True(transfer.Completion.IsCompleted);
    }

    [Fact]
    public void Requesting_A_Range_Validates_It_And_Bounds_The_Requests_In_Flight()
    {
        using SessionHarness h = new(table: BulkTables.Main, client: BulkKit.Quiet, server: BulkKit.Quiet);

        // As above: an unknown channel is the peer's check, another mode is that engine's default, and the Bulk engine's
        // own guard needs a direct call.
        Assert.Throws<ArgumentException>(() => h.Client.RequestBulk(new BulkRangeRequest(99, 1, 1, 0, 10)));
        Assert.Throws<NotSupportedException>(() => h.Client.RequestBulk(new BulkRangeRequest(2, 1, 1, 0, 10)));
        Assert.Throws<ArgumentException>(() => BulkKit.Engine(h.Client).RequestBulk(h.Table[2]!, new BulkRangeRequest(2, 1, 1, 0, 10)));
        Assert.Throws<ArgumentOutOfRangeException>(() => h.Client.RequestBulk(new BulkRangeRequest(5, 1, 1, -1, 10)));
        Assert.Throws<ArgumentOutOfRangeException>(() => h.Client.RequestBulk(new BulkRangeRequest(5, 1, 1, 0, 0)));
        Assert.Throws<ArgumentOutOfRangeException>(
            () => h.Client.RequestBulk(new BulkRangeRequest(5, 1, 1, (long)VarInt.MaxValue, 10)));

        // PROTOCOL.md §7 bounds the requests in flight; the extra one is counted and dropped, not queued.
        BulkEngine engine = BulkKit.Engine(h.Client);
        for (int i = 0; i < 8; i++)
        {
            h.Client.RequestBulk(new BulkRangeRequest(5, (ulong)i, 1, 0, 10));
        }

        Assert.True(engine.PendingRequests > 0);
        Assert.True(BulkKit.Stats(h.Client, 5).QueueFull > 0);
    }

    [Fact]
    public void The_Transport_Thread_Guards_Refuse_Input_They_Can_Never_Get()
    {
        using SessionHarness h = new(table: BulkTables.Main, client: BulkKit.Quiet, server: BulkKit.Quiet);
        BulkEngine engine = BulkKit.Engine(h.Client);

        // A datagram on a Bulk channel: the peer rejects it before the engine, so this only counts a drop.
        MessageHeader header = default;
        header.Channel = 5;
        engine.OnDatagram(in header, default, 0);
        Assert.Equal(1, BulkKit.Stats(h.Client, 5).Dropped);

        // A stream preamble naming a channel of another mode.
        Assert.Equal(StreamAcceptAction.Reset, engine.OnStreamOpened(new TransportStreamId(1, 1), 2, 0).Action);
        Assert.Equal(QuiclyErrorCode.UnsupportedChannel, engine.OnStreamOpened(new TransportStreamId(1, 1), 2, 0).ResetCode);

        // A cookie outside the record table, an undefined phase, and body events with no header before them.
        long cookie = 999;

        // `scoped`, like the peer's own receive loop: the context's ref field may then bind a local of this method.
        scoped StreamMessageContext context = default;
        context.Cookie = ref cookie;
        context.Channel = 5;
        context.ChannelIndex = h.Client.Core.ChannelIndexOf(5);
        Assert.Equal(StreamConsumeAction.ResetStream, engine.OnStreamMessage(ref context).Action);

        cookie = 0;
        context.Phase = (StreamMessagePhase)99;
        Assert.Equal(StreamConsumeAction.ResetStream, engine.OnStreamMessage(ref context).Action);

        context.Phase = StreamMessagePhase.Start;
        Assert.Equal(StreamConsumeAction.ResetStream, engine.OnStreamMessage(ref context).Action);

        context.Phase = StreamMessagePhase.Chunk;
        Assert.Equal(StreamConsumeAction.ResetStream, engine.OnStreamMessage(ref context).Action);

        context.Phase = StreamMessagePhase.End;
        Assert.Equal(StreamConsumeAction.Continue, engine.OnStreamMessage(ref context).Action);

        // A send entry is never cancelled through a token on a Bulk channel.
        Assert.False(engine.TryCancel(0));

        // A start of a stream this engine did not open, and one that failed for a reason other than the stream limit.
        engine.OnStreamStarted(default, PeerCore.MakeEngineStreamContext(ChannelMode.ReliableOrdered, 0, 1), TransportStatus.Success);
        engine.OnStreamStarted(new TransportStreamId(3, 1), PeerCore.MakeEngineStreamContext(ChannelMode.Bulk, 0, 1), TransportStatus.Failed);

        // A close of a stream nobody owns, and a cancel on a channel of another mode.
        engine.OnStreamClosed(new TransportStreamId(9, 9), aborted: true, (ulong)QuiclyErrorCode.BulkCanceled);
        engine.OnStreamClosed(default, aborted: false, 0);
        Assert.False(engine.CancelReceive(h.Client.Core.ChannelIndexOf(2), 1, QuiclyErrorCode.BulkCanceled));
        Assert.False(engine.CancelReceive(-1, 1, QuiclyErrorCode.BulkCanceled));

        Assert.Equal(PeerState.Connected, h.Client.State);
    }

    /// <summary>
    /// The receive side's defence in depth behind the stream parser (PROTOCOL.md §3.3): the parser never produces a second
    /// header on a bulk stream, more body bytes than the header declared, or more chunk bytes than the chunk header
    /// promised — but the engine does not rely on that, and each is a reset of the one stream. An empty body piece is
    /// nothing at all. The events are handed to the engine directly, the way the peer's receive loop hands them over.
    /// </summary>
    [Fact]
    public void The_Receive_Guards_Behind_The_Parser_Refuse_What_It_Never_Produces()
    {
        AcceptRouter router = new(_ => new CountingSink());
        using SessionHarness h = new(table: BulkTables.Main, client: BulkKit.Receiver(router), server: BulkKit.Quiet);
        BulkEngine engine = BulkKit.Engine(h.Client);
        int channelIndex = h.Client.Core.ChannelIndexOf(5);

        TransportStreamId raw = new(700, 1);
        StreamAccept accepted = engine.OnStreamOpened(raw, 5, 0);
        Assert.True(accepted.Accepted);
        long cookie = accepted.Cookie;
        scoped StreamMessageContext context = default;
        context.Id = raw;
        context.Cookie = ref cookie;
        context.Channel = 5;
        context.ChannelIndex = channelIndex;
        context.Phase = StreamMessagePhase.BulkHeader;
        context.Bulk = new BulkHeader { TransferId = 1, ObjectId = 1, ObjectVersion = 1, TotalLength = 100, Offset = 0, Length = 100 };
        Assert.Equal(StreamConsumeAction.Continue, engine.OnStreamMessage(ref context).Action);

        // A second header on the same stream.
        Assert.Equal(StreamConsumeAction.ResetStream, engine.OnStreamMessage(ref context).Action);

        // A raw body: an empty piece changes nothing, and one byte more than the header declared is refused.
        context.Phase = StreamMessagePhase.Start;
        context.Header = new StreamMessageHeader { Length = 100 };
        Assert.Equal(StreamConsumeAction.Continue, engine.OnStreamMessage(ref context).Action);
        context.Phase = StreamMessagePhase.Chunk;
        context.Chunk = default;
        Assert.Equal(StreamConsumeAction.Continue, engine.OnStreamMessage(ref context).Action);
        context.Chunk = new byte[101];
        Assert.Equal(StreamConsumeAction.ResetStream, engine.OnStreamMessage(ref context).Action);
        Assert.Equal(0, ((CountingSink)router.Sinks[0]).BytesWritten);

        // A compressed chunk being staged: one byte more than its chunk header promised is refused.
        TransportStreamId chunked = new(701, 1);
        accepted = engine.OnStreamOpened(chunked, 5, 0);
        Assert.True(accepted.Accepted);
        cookie = accepted.Cookie;
        context.Id = chunked;
        context.Phase = StreamMessagePhase.BulkHeader;
        context.Bulk = new BulkHeader { TransferId = 2, ObjectId = 2, ObjectVersion = 1, TotalLength = 20, Offset = 0, Length = 20, Flags = BulkFlags.Chunked };
        Assert.Equal(StreamConsumeAction.Continue, engine.OnStreamMessage(ref context).Action);
        context.Phase = StreamMessagePhase.Start;
        context.Header = new StreamMessageHeader { Length = 10, RawLength = 20 };
        Assert.Equal(StreamConsumeAction.Continue, engine.OnStreamMessage(ref context).Action);
        context.Phase = StreamMessagePhase.Chunk;
        context.Chunk = new byte[11];
        Assert.Equal(StreamConsumeAction.ResetStream, engine.OnStreamMessage(ref context).Action);

        // The peer resets both streams on those answers; their close notices finish the transfers and return the staging.
        engine.OnStreamClosed(raw, aborted: true, (ulong)QuiclyErrorCode.ProtocolViolation);
        engine.OnStreamClosed(chunked, aborted: true, (ulong)QuiclyErrorCode.ProtocolViolation);
        h.Run(10_000);
        Assert.All(router.Sinks, s => Assert.Equal(BulkStatus.Failed, ((CountingSink)s).Result!.Value.Status));
        Assert.Equal(0, engine.ReceiveTransfers);
        Assert.Equal(0, DatagramKit.Statistics(h.Client).ReceiveBytesOutstanding);
        Assert.Equal(PeerState.Connected, h.Client.State);
    }

    [Fact]
    public void The_Completion_Handler_Ignores_What_Is_Not_Its_Own()
    {
        using SessionHarness h = new(table: BulkTables.Main, client: BulkKit.Quiet, server: BulkKit.Quiet);
        BulkEngine engine = BulkKit.Engine(h.Client);
        PeerCore core = h.Client.Core;

        // The early notice carries no verdict for a bulk piece (its block goes back with the final completion), so the
        // entry is left exactly as it was.
        Assert.True(core.TryAllocateEntry(5, SendEntryFlags.None, out int slot));
        engine.OnSendCompleted(slot, new CompletionEntry { Slot = slot, Final = false });
        Assert.NotEqual(SendEntryState.Free, core.Entries.GetState(slot));

        // A tag whose record is outside the table: the slot is still freed, which is what stops a stray entry leaking.
        core.Entries[slot].Aux0 = 9999L << 24;
        engine.OnSendCompleted(slot, new CompletionEntry { Slot = slot, Generation = core.Entries[slot].Generation, Final = true });
        Assert.Equal(SendEntryState.Free, core.Entries.GetState(slot));

        // A serial no stream of that record ever had: the piece completes and the record itself is not touched.
        Assert.True(core.TryAllocateEntry(5, SendEntryFlags.None, out int stale));
        core.Entries[stale].Aux0 = 0xAB_CDEF;
        engine.OnSendCompleted(stale, new CompletionEntry { Slot = stale, Generation = core.Entries[stale].Generation, Final = true });
        Assert.Equal(SendEntryState.Free, core.Entries.GetState(stale));
        Assert.Equal(0, BulkKit.SendTransfers(h.Client, 5));
        Assert.Equal(PeerState.Connected, h.Client.State);
    }

    [Fact]
    public void Control_Messages_That_Name_Nothing_Are_Refused()
    {
        using SessionHarness h = new(table: BulkTables.Main, client: BulkKit.Quiet, server: BulkKit.Quiet);
        BulkEngine engine = BulkKit.Engine(h.Client);

        // PROTOCOL.md §3.4: 0x13-0x15 are control-stream only, and every body is validated before it is applied.
        Assert.False(engine.OnControl(ControlType.BulkCancel, [1, 0, 0, 0, 0], onStream: false, 0));
        Assert.False(engine.OnControl(ControlType.BulkReject, [1, 0, 0, 0, 0], onStream: false, 0));
        Assert.False(engine.OnControl(ControlType.BulkRequest, [1, 2, 1, 1, 0, 1], onStream: false, 0));
        Assert.False(engine.OnControl(ControlType.BulkProgress, [], onStream: false, 0));
        Assert.False(engine.OnControl(ControlType.BulkCancel, [], onStream: true, 0));
        Assert.False(engine.OnControl(ControlType.BulkReject, [], onStream: true, 0));
        Assert.False(engine.OnControl(ControlType.BulkRequest, [], onStream: true, 0));
        Assert.False(engine.OnControl(ControlType.KeyRetired, [], onStream: true, 0));

        // A request naming a channel that is not a Bulk channel of this session.
        Assert.False(engine.OnControl(ControlType.BulkRequest, Request(2, 1), onStream: true, 0));

        // A progress or cancel for a transfer that is not running is accepted and ignored.
        Assert.True(engine.OnControl(ControlType.BulkProgress, [9, 10], onStream: false, 0));
        h.Run(2_000);
        Assert.Equal(PeerState.Connected, h.Client.State);

        static byte[] Request(ushort channel, ulong objectId)
        {
            byte[] body = new byte[32];
            int position = VarInt.Write(body, 1);
            position += VarInt.Write(body.AsSpan(position), channel);
            position += VarInt.Write(body.AsSpan(position), objectId);
            position += VarInt.Write(body.AsSpan(position), 1);
            position += VarInt.Write(body.AsSpan(position), 0);
            position += VarInt.Write(body.AsSpan(position), 1);
            return body.AsSpan(0, position).ToArray();
        }
    }

    [Fact]
    public void The_Engine_Overflows_Its_Control_Ring_Without_Losing_The_Session()
    {
        using SessionHarness h = new(table: BulkTables.Main, client: BulkKit.Quiet, server: BulkKit.Quiet);
        BulkEngine engine = BulkKit.Engine(h.Client);

        // More progress frames between two passes than the hand-off ring holds: progress is cumulative, so the drops cost
        // nothing but are counted.
        for (int i = 0; i < 200; i++)
        {
            Assert.True(engine.OnControl(ControlType.BulkProgress, [1, 10], onStream: false, 0));
        }

        Assert.True(engine.ControlNoticesDropped > 0);
        h.Run(2_000);
        Assert.Equal(PeerState.Connected, h.Client.State);
    }

    [Fact]
    public async Task A_Body_That_Does_Not_Compress_Is_Stored_Uncompressed()
    {
        // PROTOCOL.md §3.3: RawLength = 0 means the chunk is stored as it is, which is what incompressible bytes produce.
        byte[] payload = new byte[200_000];
        Random random = new(7);
        random.NextBytes(payload);

        AcceptRouter router = AcceptRouter.Memory(payload.Length);
        using SessionHarness h = new(
            link: new LinkOptions { DelayMicros = 1_000 },
            table: BulkTables.Main,
            client: BulkKit.Quiet,
            server: BulkKit.Receiver(router));

        BulkTransfer transfer = await h.Client.BeginBulkSendAsync(
            new BulkDescriptor(5, 1, 1, payload.Length, 0, 0, Compress: true), new MemorySource(payload));
        Assert.True(h.RunUntil(() => transfer.IsFinished), "the transfer did not finish");

        Assert.Equal(BulkStatus.Completed, transfer.Status);
        Assert.Equal(payload, router.Sink<MemorySink>().Bytes);

        // Nothing shrank, so the wire carried the object plus its chunk headers.
        h.Client.GetStatistics(out PeerStatistics statistics);
        Assert.True(statistics.StreamBytesSent >= payload.Length, $"the wire carried {statistics.StreamBytesSent} bytes");
    }

    [Fact]
    public async Task A_Compressed_Source_That_Runs_Dry_Fails_Its_Transfer()
    {
        using SessionHarness h = new(
            link: new LinkOptions { DelayMicros = 1_000 },
            table: BulkTables.Main,
            client: BulkKit.Quiet,
            server: BulkKit.Receiver(AcceptRouter.Memory(100_000)));

        BulkTransfer transfer = await h.Client.BeginBulkSendAsync(
            new BulkDescriptor(5, 1, 1, 100_000, 0, 0, Compress: true), new ShortSource(0));
        Assert.True(h.RunUntil(() => transfer.IsFinished), "the transfer did not finish");

        Assert.Equal(BulkStatus.Failed, transfer.Status);
        Assert.Equal(PeerState.Connected, h.Client.State);
        Assert.Equal(0, BulkKit.SendTransfers(h.Client, 5));
    }

    [Fact]
    public async Task Closing_The_Session_Finishes_A_Transfer_That_Never_Sent_A_Byte()
    {
        using SessionHarness h = new(table: BulkTables.Main, client: BulkKit.Quiet, server: BulkKit.Quiet);

        // Registered and never flushed, so the engine's own close path is what finishes it.
        BulkTransfer transfer = await h.Client.BeginBulkSendAsync(new BulkDescriptor(5, 1, 1, 400_000), new PatternSource(400_000));
        Assert.Equal(BulkStatus.Running, transfer.Status);
        Assert.Single(BulkKit.SendPhases(h.Client, 5));

        h.Client.Close(CloseReason.Normal);
        Assert.True(h.RunUntilClosed(), "the session did not close");

        Assert.Equal(BulkStatus.Disconnected, transfer.Status);
        Assert.Equal(0, transfer.BytesTransferred);
    }

    [Fact]
    public async Task A_Transfer_That_Finishes_Out_Of_Order_Leaves_The_Channel_List_Intact()
    {
        // Two transfers at once, the second far smaller: it finishes first and leaves the list from the middle.
        AcceptRouter router = AcceptRouter.Pattern();
        using SessionHarness h = new(
            link: new LinkOptions { DelayMicros = 2_000, BandwidthBitsPerSecond = 8_000_000 },
            table: BulkTables.Main,
            client: BulkKit.Quiet,
            server: BulkKit.Receiver(router));

        BulkTransfer big = await h.Client.BeginBulkSendAsync(new BulkDescriptor(5, 1, 1, 1024 * 1024), new PatternSource(1024 * 1024));
        BulkTransfer small = await h.Client.BeginBulkSendAsync(new BulkDescriptor(5, 2, 1, 2048), new PatternSource(2048));
        Assert.Equal(2, BulkKit.SendTransfers(h.Client, 5));

        Assert.True(h.RunUntil(() => small.IsFinished, 60_000_000), "the small transfer did not finish");
        Assert.Equal(BulkStatus.Completed, small.Status);

        Assert.True(h.RunUntil(() => big.IsFinished, 60_000_000), "the large transfer did not finish");
        Assert.Equal(BulkStatus.Completed, big.Status);
        Assert.True(h.RunUntil(() => BulkKit.SendTransfers(h.Client, 5) == 0), "the records were not released");
        Assert.Equal(0, router.Sinks.Sum(s => ((PatternSink)s).Mismatches));
    }

    [Fact]
    public async Task A_New_Epoch_Forgets_The_Transfers_Of_The_One_That_Ended()
    {
        AcceptRouter router = AcceptRouter.Pattern();
        using SessionHarness h = new(
            link: new LinkOptions { DelayMicros = 5_000, BandwidthBitsPerSecond = 4_000_000 },
            table: BulkTables.Main,
            client: BulkKit.Quiet,
            server: BulkKit.Receiver(router));

        BulkTransfer transfer = await h.Client.BeginBulkSendAsync(new BulkDescriptor(5, 1, 1, 4 * 1024 * 1024), new PatternSource(4 * 1024 * 1024));
        Assert.True(h.RunUntil(() => router.Sinks.Count == 1 && router.Sink<PatternSink>().BytesWritten > 0), "nothing arrived");
        Assert.Equal(1, BulkKit.ReceiveStreams(h.Server!, 5));

        // PROTOCOL.md §4.1: transfer ids are scoped to the epoch, so the receive side forgets what it was holding. The
        // request is consumed at the next receive entry point, whichever it is.
        BulkEngine server = BulkKit.Engine(h.Server!);
        server.OnEpochReset(resumed: true);
        Assert.Equal(StreamAcceptAction.Reset, server.OnStreamOpened(new TransportStreamId(99, 1), 2, 0).Action);

        Assert.Equal(0, BulkKit.ReceiveStreams(h.Server!, 5));
        Assert.Equal(0, server.ReceiveTransfers);
        Assert.True(router.Sink<PatternSink>().IsFinished);
        Assert.Equal(BulkStatus.Disconnected, router.Sink<PatternSink>().Result!.Value.Status);

        transfer.Cancel();
        h.Run(10_000);
    }

    [Fact]
    public async Task An_Open_The_Stream_Limit_Refuses_Waits_For_Credit()
    {
        byte[] payload = new byte[60_000];
        AcceptRouter router = AcceptRouter.Memory(payload.Length);
        BulkRefusalConnector? connector = null;
        using SessionHarness h = new(
            link: new LinkOptions { DelayMicros = 1_000 },
            table: BulkTables.Main,
            client: BulkKit.Quiet,
            server: BulkKit.Receiver(router),
            connector: inner => connector = new BulkRefusalConnector(inner));

        connector!.Transport!.RefuseOpens = 1;
        BulkTransfer transfer = await h.Client.BeginBulkSendAsync(new BulkDescriptor(5, 1, 1, payload.Length), new MemorySource(payload));
        h.Run(20_000);

        // The open was refused, so nothing reached the peer and the transfer waits for the credit it was denied.
        Assert.Equal(1, connector.Transport!.RefusedOpens);
        Assert.Equal(BulkStatus.Running, transfer.Status);
        Assert.Equal(0, transfer.BytesTransferred);
        Assert.True(BulkKit.Engine(h.Client).StreamsRefused > 0);
        Assert.Equal([BulkEngine.BulkPhase.Waiting], BulkKit.SendPhases(h.Client, 5));

        connector.Transport!.GrantCredit();
        Assert.True(h.RunUntil(() => transfer.IsFinished, 30_000_000), "the transfer did not go out after credit returned");
        Assert.Equal(BulkStatus.Completed, transfer.Status);
        Assert.Equal(payload, router.Sink<MemorySink>().Bytes);
    }

    [Fact]
    public async Task A_Start_That_Fails_For_Another_Reason_Opens_A_New_Stream_At_Once()
    {
        byte[] payload = new byte[60_000];
        AcceptRouter router = AcceptRouter.Memory(payload.Length);
        BulkRefusalConnector? connector = null;
        using SessionHarness h = new(
            link: new LinkOptions { DelayMicros = 1_000 },
            table: BulkTables.Main,
            client: BulkKit.Quiet,
            server: BulkKit.Receiver(router),
            connector: inner => connector = new BulkRefusalConnector(inner));

        // The open succeeds and only the send fails, so no stream limit turned this transfer away: it must not park on the
        // current credit generation, because nothing took credit and no credit event is coming. No GrantCredit here.
        connector!.Transport!.FailStarts = 1;
        connector.Transport!.StartStatus = TransportStatus.OutOfMemory;
        BulkTransfer transfer = await h.Client.BeginBulkSendAsync(new BulkDescriptor(5, 1, 1, payload.Length), new MemorySource(payload));
        Assert.True(h.RunUntil(() => transfer.IsFinished, 30_000_000), "the transfer never went out on a new stream");

        Assert.Equal(1, connector.Transport!.FailedStarts);
        Assert.Equal(BulkStatus.Completed, transfer.Status);
        Assert.Equal(payload, router.Sink<MemorySink>().Bytes);
        Assert.Equal(PeerState.Connected, h.Client.State);
    }

    [Fact]
    public async Task Disposing_A_Peer_Mid_Transfer_Releases_What_It_Was_Staging()
    {
        AcceptRouter router = AcceptRouter.Pattern();
        using SessionHarness h = new(
            link: new LinkOptions { DelayMicros = 5_000, BandwidthBitsPerSecond = 4_000_000 },
            table: BulkTables.Main,
            client: BulkKit.Quiet,
            server: BulkKit.Receiver(router));

        BulkTransfer transfer = await h.Client.BeginBulkSendAsync(
            new BulkDescriptor(5, 1, 1, 4 * 1024 * 1024, 0, 0, Compress: true), new PatternSource(4 * 1024 * 1024));
        Assert.True(h.RunUntil(() => router.Sinks.Count == 1), "the transfer did not start");

        // The server is disposed while a chunk may be half staged: its lease goes back with the engine.
        h.DisposeServer();
        h.Run(5_000);
        Assert.Equal(0, DatagramKit.Statistics(h.Client).ReceiveBytesOutstanding);

        transfer.Cancel();
        h.Run(5_000);
    }
}
