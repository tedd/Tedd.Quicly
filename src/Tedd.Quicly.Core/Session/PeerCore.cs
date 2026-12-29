using System.Diagnostics;
using System.Numerics;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using Tedd.Quicly.Core.Channels;
using Tedd.Quicly.Core.Control;
using Tedd.Quicly.Core.Memory;
using Tedd.Quicly.Core.Primitives;
using Tedd.Quicly.Core.Session.Engines;
using Tedd.Quicly.Core.State;
using Tedd.Quicly.Core.Threading;
using Tedd.Quicly.Core.Time;
using Tedd.Quicly.Core.Transport;

namespace Tedd.Quicly.Core.Session;

/// <summary>
/// The engine-facing façade of one peer (docs/design/session-layer.md §7): every table and service the delivery engines
/// share — send entries with their header blocks and cold side tables, the segment arena, send and receive leases with
/// their budgets, the completion ring and completion table, the receive ring (with reservations) and mailboxes, the stream
/// table, the transport, per-peer and per-channel counters, the clock, and close requests. The peer owns it; engines get
/// it in <see cref="ChannelEngine.Initialize"/>.
/// </summary>
/// <remarks>
/// <para><b>Threads.</b> Each member documents its thread. Game thread: entry allocation/fill/submit/complete, send leases,
/// counters of <see cref="SendCounters"/>, the segment arena, mailbox creation (construction time only). Transport thread:
/// receive leases (rent), the receive ring producer side and its reservations, <see cref="RecvCounters"/>, the stream table,
/// <see cref="CurrentSenderTick"/>, <see cref="OnTransportDatagramState"/>/<see cref="OnTransportStreamCompleted"/>.
/// Any thread: <see cref="RequestClose"/>, <see cref="ReturnReceive"/>, read-only accessors.</para>
/// <para><b>Send entry protocol</b> (ADR 0008 invariants 1-3): <see cref="TryAllocateEntry"/> → fill (header block via
/// <see cref="SendEntryTable.GetHeaderBlock"/>/<see cref="SendEntryTable.SetHeaderLength"/>, payload via
/// <see cref="AttachLease"/>/<see cref="SetPayload"/>, optional <see cref="TryTrack"/>) → <see cref="SubmitDatagram"/> or
/// <see cref="SubmitStream"/> (publish, then call the transport; on failure the entry is back in <c>Filling</c> and still
/// owned by the caller) → the completion arrives through the completion ring in <see cref="ChannelEngine.OnSendCompleted"/>
/// → <see cref="CompleteEntry"/> (token stages, lease/pin release, slot free). An entry that is never submitted is
/// unwound with <see cref="DiscardEntry"/>.</para>
/// </remarks>
internal sealed unsafe class PeerCore : IDisposable
{
    /// <summary>Channel id carried by send entries of the peer's own control traffic (pings, handshake, close).</summary>
    public const ushort ControlChannelId = 0;

    /// <summary>Channel id carried by packed-container send entries (owned by the packer; see <see cref="OnContainerCompleted"/>).</summary>
    public const ushort ContainerChannelId = 1;

    /// <summary>Upper bound of the unidirectional stream allowance given to the peer after admission (ARCHITECTURE.md §7).</summary>
    public const int MaxPeerUnidirectionalStreams = 4096;

    /// <summary><see cref="ITransport.OpenStream"/> context of the control stream; engines must use other values.</summary>
    public const ulong ControlStreamContext = 1UL << 63;

    /// <summary>
    /// Tag bit of the <see cref="ITransport.OpenStream"/> context of a stream an engine opened
    /// (<see cref="MakeEngineStreamContext"/>): the peer routes its <see cref="ITransportSink.OnStreamStarted"/> to the
    /// engine of the encoded mode (<see cref="ChannelEngine.OnStreamStarted"/>).
    /// </summary>
    public const ulong EngineStreamContextTag = 1UL << 62;

    /// <summary>Mask of the stream serial carried in an engine stream context (24 bits; it wraps).</summary>
    public const uint EngineStreamSerialMask = 0xFF_FFFF;

    /// <summary>
    /// Base of an expiry deadline that has not met its first scheduler pass yet (<see cref="StampExpiry"/>): the entry's
    /// <see cref="SendEntryTable.Deadlines"/> value is this plus the relative expiry until <see cref="ResolveExpiry"/> turns
    /// it into clock micros. It is above every clock value the peer can see, so a check that runs before the resolve
    /// (<c>now &gt; deadline</c>) never expires the entry.
    /// </summary>
    internal const long UnresolvedDeadline = 1L << 62;

    /// <summary>
    /// A relative expiry at or above this is "never" (<see cref="StampExpiry"/> leaves the deadline at 0): it keeps
    /// <see cref="UnresolvedDeadline"/> plus the expiry inside a signed 64-bit value, and no clock reaches it (about 73 000
    /// years of microseconds).
    /// </summary>
    internal const long MaxRelativeExpiryMicros = 1L << 61;

    private readonly SlabAllocator _allocator;
    private TransportCallbackState _callback;
    private readonly bool _ownsAllocator;
    private readonly int[] _indexById;
    private readonly ChannelDefinition[] _channels;
    private readonly ChannelEngine?[] _engineByMode = new ChannelEngine?[ChannelEngines.ModeCount];
    private readonly ChannelEngine[] _engineByIndex;
    private readonly TransportMessageHandler?[] _transportHandlers;
    private int _transportHandlerCount;
    private ChannelEngine[] _activeEngines = [];
    private readonly NativeArray<ChannelSendCounters> _sendCounters;
    // Cold: written only when the game thread drains a datagram the transport dropped (CountTransportDrop).
    private readonly NativeArray<ChannelSendOutcomeCounters> _sendOutcomes;
    private readonly NativeArray<ChannelRecvCounters> _recvCounters;
    private readonly NativeArray<SendToken> _tokens;
    private readonly NativeArray<ulong> _userContexts;
    private readonly int[] _entryOfToken;
    private readonly ReceiveMailbox?[] _mailboxByIndex;
    private ReceiveMailbox[] _mailboxes = [];
    private SpscRing<PendedStream> _pendedStreams;
    // Rings SetTransportPeerStreams replaced: kept until Dispose, because the game thread may still be reading one.
    private SpscRing<PendedStream>[]? _retiredPendedStreams;
    // Cold, by slot: the shared payload an entry holds one reference on (SendShared), released in ReleasePayload.
    private readonly SharedLeaseTable?[] _sharedTables;
    private readonly SharedLease[] _sharedLeases;
    private readonly long _sendBudget;
    private readonly long _receiveBudget;
    private readonly bool _signalFromTransport;
    private ITransport? _transport;
    private long _sendBytes;
    private long _receiveBytes;
    private int _receiveReserved;
    private long _closeRequest;
    private int _streamCredit;
    private volatile int _maxDatagramPayload;
    private volatile bool _datagramsEnabled;
    private volatile bool _datagramCapabilityKnown;
    private volatile bool _datagramStatesReported;
    private volatile bool _cancelOnBlocked;
    private volatile bool _admitted;
    private volatile bool _transportClosing;
    private volatile bool _transportClosed;
    private bool _disposed;
    private readonly int[] _scheduleOrder;
    private readonly CompletionEntry[] _localCompletions;
    private readonly NativeArray<long> _stamps;
    private readonly bool _atomicSendBudget;
    // Why: [ALG-01][JIT-02] Track channels with queued sends in a 64-bit mask so QuiclyPeer.FlushEngines skips
    // empty channels without 14 virtual FlushChannel dispatches per pass on active 1-channel RTT/burst traffic.
    private readonly bool _useDirtyChannelMask;
    private ulong _dirtyChannels;
    // Game thread: one bit per send-entry slot whose expiry deadline waits for its first scheduler pass (StampExpiry,
    // ResolveExpiry), and the range of words that may hold one: the highest (-1 = none, the only thing a pass reads when
    // nothing waits) and the lowest. Both ends, because the entry table hands out the slot freed last: after a burst has
    // completed, a lone send sits at the top of the range the burst used, and a scan from word 0 would walk all of it.
    private readonly NativeArray<ulong> _expiryPending;
    private int _expiryWordHigh = -1;
    private int _expiryWordLow = int.MaxValue;
    private long _passMicros;
    private long _stamp;
    private int _localHead;
    private int _localTail;
    private int _localCount;

    /// <summary>Creates the shared state of <paramref name="peer"/>. Engines are created by <see cref="InitializeEngines"/>.</summary>
    /// <param name="peer">The owning peer.</param>
    /// <param name="role">Client or server.</param>
    /// <param name="table">The channel table.</param>
    /// <param name="options">Validated options.</param>
    public PeerCore(QuiclyPeer peer, PeerRole role, ChannelTable table, PeerOptions options)
    {
        Peer = peer;
        Role = role;
        Table = table;
        Clock = options.Clock;
        CompletionMode = options.CompletionMode;
        _signalFromTransport = options.CompletionMode == CompletionMode.ThreadPool;
        _channels = table.All.ToArray();
        _indexById = new int[table.MaxId + 1];
        Array.Fill(_indexById, -1);
        for (int i = 0; i < _channels.Length; i++)
        {
            _indexById[_channels[i].Id] = i;
        }

        _engineByIndex = new ChannelEngine[_channels.Length];
        _transportHandlers = new TransportMessageHandler?[_channels.Length];
        _mailboxByIndex = new ReceiveMailbox?[_channels.Length];
        if (options.Allocator is { } shared)
        {
            _allocator = shared;
        }
        else
        {
            _allocator = new SlabAllocator(options.AllocatorOptions ?? CreateCompactAllocatorOptions());
            _ownsAllocator = true;
        }

        _sendBudget = options.SendBudgetBytes;
        _receiveBudget = options.ReceiveBudgetBytes;
        Entries = new SendEntryTable(options.SendTableCapacity);
        int capacity = Entries.Capacity;
        Segments = new SegmentArena(options.SegmentArenaCapacity);
        _tokens = new NativeArray<SendToken>(capacity);
        _stamps = new NativeArray<long>(capacity);
        _expiryPending = new NativeArray<ulong>((capacity + 63) >> 6); // zeroed by NativeArray
        _atomicSendBudget = options.ThreadSafeSend;
        _useDirtyChannelMask = _channels.Length <= 64 && options.EngineFactory is null;
        _userContexts = new NativeArray<ulong>(capacity);
        _entryOfToken = new int[capacity];
        Array.Fill(_entryOfToken, -1);
        _sharedTables = new SharedLeaseTable?[capacity];
        _sharedLeases = new SharedLease[capacity];
        Completions = new CompletionTable(capacity, _signalFromTransport);
        // Two completions per entry at most (one early Sent notice plus one final completion), and capacity is already
        // a power of two, so this is exactly the bound: asking for one more would double the ring (ADR 0008 §5).
        CompletionRing = new SpscRing<CompletionEntry>(2 * capacity);
        ReceiveRing = new SpscRing<ReceiveEntry>(options.ReceiveRingCapacity);
        _sendCounters = new NativeArray<ChannelSendCounters>(Math.Max(1, _channels.Length));
        _sendOutcomes = new NativeArray<ChannelSendOutcomeCounters>(Math.Max(1, _channels.Length)); // zeroed by NativeArray
        _recvCounters = new NativeArray<ChannelRecvCounters>(Math.Max(1, _channels.Length));
        PeerUnidirectionalStreamLimit = ComputeUnidirectionalLimit(_channels);
        PeerStreamCapacity = PeerUnidirectionalStreamLimit;
        _pendedStreams = new SpscRing<PendedStream>(PeerStreamCapacity + 2);

        // What a reliable channel nobody reads may have waiting is what the drain queues keep for it: the nodes the layout
        // reserves per reliable channel, and an equal share of a quarter of the receive budget, counted in the pool's
        // blocks. One the application drains: the ring, and half the budget shared by the channels no handler reads.
        ReceiveQueueLayout queueLayout = ReceiveQueueLayout.Compute(_channels, options.ReceiveRingCapacity, options.ReceiveBudgetBytes);
        ReadOnlySpan<SizeClassDefinition> sizeClasses = _allocator.SizeClasses;
        Span<int> blockSizes = stackalloc int[sizeClasses.Length];
        for (int i = 0; i < sizeClasses.Length; i++)
        {
            blockSizes[i] = sizeClasses[i].BlockSize;
        }

        // The largest block a message can be staged in: a pool block that the receive budget can hold.
        long stageCap = Math.Min(_receiveBudget, _allocator.MaxBlockSize);
        for (int i = 0; i < blockSizes.Length; i++)
        {
            if (blockSizes[i] <= stageCap)
            {
                MaxStageLength = Math.Max(MaxStageLength, blockSizes[i]);
            }
        }

        int reliableChannels = CountReliableQueueChannels(_channels);
        Credit = new ReceiveCredit(
            _channels.Length,
            PeerStreamCapacity + 2,
            queueLayout.ReliableNodes,
            ReceiveCredit.ByteLimitFor(options.ReceiveBudgetBytes, reliableChannels),
            ReceiveRing.Capacity,
            ReceiveCredit.DrainedByteLimitFor(options.ReceiveBudgetBytes),
            blockSizes);
        Streams = new StreamTable();
        SessionMaxMessageSize = role == PeerRole.Server ? options.MaxMessageSize : 0;
        FlushIntervalMicros = Math.Max(1, PeerOptions.ToMicros(options.FlushInterval));
        GroupMinIntervalMicros = PeerOptions.ToMicros(options.GroupMinInterval);
        DropWhenBlockedDefault = options.DropWhenBlocked;
        _maxDatagramPayload = 0;
        _scheduleOrder = ComputeScheduleOrder(_channels);
        _localCompletions = new CompletionEntry[capacity];
        _passMicros = Clock.NowMicros;
        AckDelayMicros = Math.Max(0, PeerOptions.ToMicros(options.AckDelay));
        RetryShareOfEstimatedBandwidth = options.RetryShareOfEstimatedBandwidth;
        MaxRetryBytesPerSecond = options.MaxRetryBytesPerSecond;
        MaxSendBytesPerSecond = options.MaxSendBytesPerSecond;
        BulkTransfersPerDirection = options.BulkTransfersPerDirection;
        BulkSendWindowBytes = options.BulkSendWindowBytes;
        BulkShareOfCongestionWindow = options.BulkShareOfCongestionWindow;
        BulkShareOfEstimatedBandwidth = options.BulkShareOfEstimatedBandwidth;
        BulkMaxBytesPerSecond = options.BulkMaxBytesPerSecond;
        BulkChunkBytes = options.BulkChunkBytes;
        BulkMaxChunk = options.BulkMaxChunk;
        BulkObjectsPerDirection = options.BulkObjectsPerDirection;
        BulkObjectRangesInFlight = options.BulkObjectRangesInFlight > 0
            ? Math.Min(options.BulkObjectRangesInFlight, options.BulkTransfersPerDirection)
            : options.BulkTransfersPerDirection;
        BulkObjectRangeBytes = options.BulkObjectRangeBytes;
        BulkObjectProgressBytes = options.BulkObjectProgressBytes;
        BulkObjectRangeRetries = options.BulkObjectRangeRetries;
        BulkChecksum = options.BulkChecksum;

        // The object driver is the engine's router when it is present: it turns the per-transfer view into a per-object one
        // (PeerOptions.Validate refuses both at once).
        BulkObjectIdleMicros = Math.Max(0, PeerOptions.ToMicros(options.BulkObjectIdleTimeout));
        BulkObjectReceiver = options.BulkObjectRouter is { } objectRouter
            ? new BulkObjectReceiver(
                objectRouter,
                Clock,

                // An object delivers nothing without a transfer slot, so more object slots than slots would only reserve
                // reorder shadows that can never be used.
                Math.Min(options.BulkObjectsPerDirection, options.BulkTransfersPerDirection),
                options.BulkTransfersPerDirection + 2,
                options.BulkObjectProgressBytes,
                NoteObjectCallbackFault)
            : null;
        BulkRouter = BulkObjectReceiver ?? options.BulkRouter;
        BulkAuthorizer = options.BulkAuthorizer;
        BulkProvider = options.BulkProvider;
        Packer = new DatagramPacker(this);
    }

    // ------------------------------------------------------------------ scheduler support (game thread)

    /// <summary>The per-peer datagram packer (engines hand it entries from <see cref="ChannelEngine.FlushChannel"/>).</summary>
    public DatagramPacker Packer { get; }

    /// <summary>Dense channel indices in scheduling order (PROTOCOL.md §4.5): highest <see cref="ChannelDefinition.Priority"/> first,
    /// ascending id among channels of equal priority. Precomputed at construction.</summary>
    public ReadOnlySpan<int> ScheduleOrder => _scheduleOrder;

    internal bool UseDirtyChannelMask => _useDirtyChannelMask;
    internal ulong DirtyChannels => _dirtyChannels;

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    internal void MarkChannelDirty(int channelIndex)
    {
        if (_useDirtyChannelMask)
        {
            _dirtyChannels |= 1UL << channelIndex;
        }
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    internal void ClearChannelDirty(int channelIndex)
    {
        if (_useDirtyChannelMask)
        {
            _dirtyChannels &= ~(1UL << channelIndex);
        }
    }

    internal void MarkAllChannelsDirty()
    {
        if (_useDirtyChannelMask)
        {
            _dirtyChannels = _channels.Length == 64 ? ulong.MaxValue : ((1UL << _channels.Length) - 1UL);
        }
    }

    /// <summary>The admission stamp of the most recently admitted message (0 before the first; game thread).</summary>
    public long LastAdmissionStamp => _stamp;

    /// <summary>
    /// Clock micros of the current game-thread pass: read once at the start of every <see cref="QuiclyPeer.Poll"/>,
    /// <see cref="QuiclyPeer.Flush"/> and <see cref="SendMode.Immediate"/> pass (ADR 0008 invariant 9), and at
    /// construction. The ReliableLatest engine arms its version budgets and retry timers from it instead of reading the
    /// clock per admitted value. Message expiry does <em>not</em> use it: a stamp can be arbitrarily old by the time a
    /// message is admitted (a long frame, a quiet server peer), so an expiry counted from it could be over before the
    /// message met the scheduler once — see <see cref="StampExpiry"/>.
    /// </summary>
    public long CurrentPassMicros => _passMicros;

    /// <summary>Records the clock stamp of a game-thread pass (game thread; <paramref name="nowMicros"/> read once by the caller).</summary>
    /// <param name="nowMicros">Clock micros.</param>
    public void NotePass(long nowMicros) => _passMicros = nowMicros;

    /// <summary>
    /// Whether any entry's expiry still waits for its first scheduler pass (game thread; tests). A bit of an entry that was
    /// cancelled before that pass counts until the pass clears it.
    /// </summary>
    internal bool HasPendingExpiry => _expiryWordHigh >= 0;

    /// <summary>
    /// How many words of the pending bitmap the next <see cref="ResolveExpiry"/> reads (game thread; tests): the range
    /// between the lowest and the highest slot stamped since the last pass, 0 when nothing waits.
    /// </summary>
    internal int PendingExpiryWords => _expiryWordHigh < 0 ? 0 : _expiryWordHigh - _expiryWordLow + 1;

    /// <summary>
    /// Gives an admitted entry a relative expiry (game thread, after the engine's commit point). The expiry clock starts at
    /// the first scheduler pass after admission (PROTOCOL.md §4.5): the deadline is stored as
    /// <see cref="UnresolvedDeadline"/> + <paramref name="expiryMicros"/> and the slot is marked, and
    /// <see cref="ResolveExpiry"/> at the start of that pass turns it into <c>pass now + expiry</c>. Admission reads no
    /// clock (ADR 0008 invariant 9), and the pass that first offers the message can never expire it.
    /// </summary>
    /// <remarks>
    /// An expiry of <see cref="MaxRelativeExpiryMicros"/> or more is "never": the deadline stays 0, which is what
    /// <see cref="SendEntryTable.TryAllocate"/> left there.
    /// </remarks>
    /// <param name="slot">The entry (allocated by the caller, not submitted).</param>
    /// <param name="expiryMicros">The relative expiry in microseconds; must be positive.</param>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public void StampExpiry(int slot, long expiryMicros)
    {
        Debug.Assert(expiryMicros > 0, "a relative expiry is positive");
        Debug.Assert((uint)slot < (uint)Entries.Capacity, "slot");
        if (expiryMicros >= MaxRelativeExpiryMicros)
        {
            return;
        }

        Entries.Deadlines.Pointer[slot] = UnresolvedDeadline + expiryMicros;
        int word = slot >> 6;
        _expiryPending.Pointer[word] |= 1UL << (slot & 63);
        if (word > _expiryWordHigh)
        {
            _expiryWordHigh = word;
        }

        if (word < _expiryWordLow)
        {
            _expiryWordLow = word;
        }
    }

    /// <summary>
    /// Gives an admitted entry an already-resolved absolute expiry deadline (game thread; used when
    /// <see cref="SendOptions.ExpiryFromSend"/> or <see cref="ChannelDefinition.ExpiryFromSend"/> anchors expiry at the
    /// <c>Send*</c> call rather than at the first scheduler pass).
    /// </summary>
    /// <param name="slot">The entry.</param>
    /// <param name="absoluteDeadlineMicros">Absolute deadline in clock micros (clamped below <see cref="UnresolvedDeadline"/>).</param>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public void StampExpiryAbsolute(int slot, long absoluteDeadlineMicros)
    {
        Debug.Assert((uint)slot < (uint)Entries.Capacity, "slot");
        if (absoluteDeadlineMicros <= 0)
        {
            absoluteDeadlineMicros = 1;
        }
        else if (absoluteDeadlineMicros >= UnresolvedDeadline)
        {
            return;
        }

        Entries.Deadlines.Pointer[slot] = absoluteDeadlineMicros;
    }

    /// <summary>
    /// The scheduler pass's first step (game thread, <see cref="QuiclyPeer"/>'s <c>FlushEngines</c>): every entry stamped by
    /// <see cref="StampExpiry"/> since the previous pass gets its absolute deadline, <paramref name="nowMicros"/> plus its
    /// relative expiry. It runs before any engine looks at a deadline and covers entries no engine visits in this pass
    /// (behind a blocked head, in a stream that is still starting, in a group that is not sealed), so their clocks start
    /// here too. One compare when nothing is pending; otherwise it reads the bitmap words between the lowest and the
    /// highest slot stamped since the last pass, so a single message costs one word wherever its slot lies.
    /// </summary>
    /// <remarks>
    /// A marked slot whose entry was freed before the pass (a cancel) is harmless: a free slot's deadline is rewritten at
    /// allocation, and a slot already reallocated holds 0 or an absolute value below <see cref="UnresolvedDeadline"/>, which
    /// is left alone.
    /// </remarks>
    /// <param name="nowMicros">The pass's clock micros.</param>
    public void ResolveExpiry(long nowMicros)
    {
        int high = _expiryWordHigh;
        if (high < 0)
        {
            return;
        }

        int low = _expiryWordLow;
        _expiryWordHigh = -1;
        _expiryWordLow = int.MaxValue;
        ulong* words = _expiryPending.Pointer;
        long* deadlines = Entries.Deadlines.Pointer;
        for (int word = low; word <= high; word++)
        {
            ulong bits = words[word];
            if (bits == 0)
            {
                continue;
            }

            words[word] = 0;
            do
            {
                int slot = (word << 6) + BitOperations.TrailingZeroCount(bits);
                bits &= bits - 1;
                long deadline = deadlines[slot];
                if (deadline >= UnresolvedDeadline)
                {
                    long resolved = nowMicros + (deadline - UnresolvedDeadline);
                    Debug.Assert(resolved > 0 && resolved < UnresolvedDeadline, "the clock is outside the range an expiry deadline can hold");
                    deadlines[slot] = resolved;
                }
            }
            while (bits != 0);
        }
    }

    /// <summary>
    /// Gives an admitted entry the next peer-wide admission number (game thread, at commit). Engines keep every channel
    /// queue in admission order, so the stamp of a queue's head is the oldest of the queue; <see cref="QuiclyPeer.FlushAsync"/>
    /// waits until no queue holds a stamp at or below its mark (<see cref="ChannelEngine.OldestQueuedStamp"/>).
    /// </summary>
    /// <param name="slot">The entry.</param>
    public void StampAdmission(int slot) => _stamps[slot] = ++_stamp;

    /// <summary>The admission stamp of an entry (<see cref="StampAdmission"/>; game thread).</summary>
    /// <param name="slot">The entry.</param>
    /// <returns>The stamp.</returns>
    public long GetAdmissionStamp(int slot) => _stamps[slot];

    /// <summary>
    /// The <see cref="ITransport.OpenStream"/> context of a stream an engine opens: <see cref="EngineStreamContextTag"/>, the
    /// mode (bits 56-61), the stream serial (bits 32-55) and the dense channel index (bits 0-31). Never equal to
    /// <see cref="ControlStreamContext"/>.
    /// </summary>
    /// <param name="mode">The engine's mode.</param>
    /// <param name="channelIndex">Dense channel index.</param>
    /// <param name="serial">The engine's serial of the stream (masked to <see cref="EngineStreamSerialMask"/>).</param>
    /// <returns>The context.</returns>
    public static ulong MakeEngineStreamContext(ChannelMode mode, int channelIndex, uint serial) =>
        EngineStreamContextTag | ((ulong)((byte)mode & 0x3F) << 56) | ((ulong)(serial & EngineStreamSerialMask) << 32) | (uint)channelIndex;

    /// <summary>Decodes a context made by <see cref="MakeEngineStreamContext"/> (any thread).</summary>
    /// <param name="context">A stream context.</param>
    /// <param name="mode">The engine's mode.</param>
    /// <param name="channelIndex">Dense channel index.</param>
    /// <param name="serial">The stream serial.</param>
    /// <returns><see langword="false"/> for any other context (the control stream, a test engine's own values).</returns>
    public static bool TryDecodeEngineStreamContext(ulong context, out ChannelMode mode, out int channelIndex, out uint serial)
    {
        if ((context & (ControlStreamContext | EngineStreamContextTag)) != EngineStreamContextTag)
        {
            mode = default;
            channelIndex = -1;
            serial = 0;
            return false;
        }

        mode = (ChannelMode)(byte)((context >> 56) & 0x3F);
        channelIndex = (int)(uint)context;
        serial = (uint)(context >> 32) & EngineStreamSerialMask;
        return true;
    }

    // ------------------------------------------------------------------ wave C2 engine seams (one region, see session-layer.md §7.5)

    /// <summary>
    /// Sends a control message an engine built (game thread): a coalesced LatestAck/LatestReject batch as a high-priority
    /// control datagram, or any control message on the control stream when no datagram fits (PROTOCOL.md §2.3, §3.4).
    /// </summary>
    /// <param name="frame">The encoded frame, framed for <paramref name="carrier"/>.</param>
    /// <param name="carrier">Datagram or control stream.</param>
    /// <returns><see langword="false"/> when the frame could not be handed to the transport.</returns>
    public bool SendControlFrame(ReadOnlySpan<byte> frame, ControlCarrier carrier) => Peer.SendEngineControl(frame, carrier);

    /// <summary>
    /// Application-level smoothed RTT in micros (PROTOCOL.md §4.6; 0 before the first Pong), the input of the ReliableLatest
    /// retry timer <c>clamp(1.5 × RTT, MinRetry, MaxRetry)</c>. Game thread.
    /// </summary>
    public long ApplicationRttMicros => Peer.ApplicationRttMicros;

    /// <summary>Longest delay before a coalesced LatestAck/LatestReject goes out (<see cref="PeerOptions.AckDelay"/>, PROTOCOL.md §2.3).</summary>
    public long AckDelayMicros { get; }

    /// <summary>ReliableLatest retransmissions' share of the estimated bandwidth (<see cref="PeerOptions.RetryShareOfEstimatedBandwidth"/>).</summary>
    public double RetryShareOfEstimatedBandwidth { get; }

    /// <summary>Absolute cap on ReliableLatest retransmission bytes per second (<see cref="PeerOptions.MaxRetryBytesPerSecond"/>; 0 = derive).</summary>
    public long MaxRetryBytesPerSecond { get; }

    /// <summary>
    /// The peer's send cap in bytes per second (<see cref="PeerOptions.MaxSendBytesPerSecond"/>; 0 = none), which is the
    /// bandwidth estimate the ReliableLatest retry budget falls back to when the transport reports no congestion window.
    /// </summary>
    public long MaxSendBytesPerSecond { get; }

    /// <summary>Completions queued with <see cref="QueueLocalCompletion"/> and not yet routed.</summary>
    public int LocalCompletionsQueued => _localCount;

    /// <summary>
    /// Queues a completion the game thread decided itself: the entry was never handed to the transport, or the transport
    /// refused it (expiry at scheduling time, a cancellation, a refused submission). It is routed like a transport
    /// completion — to the channel's engine, the packer's fan-out or the peer's control traffic — with
    /// <see cref="CompletionKind.Local"/> and <paramref name="status"/>, at the end of the current scheduler pass or at the
    /// start of the next Poll or Flush; never inline, so no continuation runs inside a pass. Queue an entry at most once,
    /// after it left every queue. Game thread.
    /// </summary>
    /// <param name="slot">The entry (normally <c>Filling</c>).</param>
    /// <param name="status">How the send ends.</param>
    public void QueueLocalCompletion(int slot, DeliveryStatus status)
    {
        CompletionEntry[] queue = _localCompletions;
        Debug.Assert(_localCount < queue.Length, "an entry is queued for local completion at most once");
        queue[_localTail] = new CompletionEntry
        {
            Slot = slot,
            Generation = Entries[slot].Generation,
            Kind = CompletionKind.Local,
            Canceled = true,
            Final = true,
            Status = status,
        };
        _localTail = _localTail + 1 == queue.Length ? 0 : _localTail + 1;
        _localCount++;
        NoteWork();
    }

    /// <summary>Takes the oldest completion queued with <see cref="QueueLocalCompletion"/> (game thread).</summary>
    /// <param name="completion">The completion.</param>
    /// <returns><see langword="false"/> when none is queued.</returns>
    public bool TryDequeueLocalCompletion(out CompletionEntry completion)
    {
        if (_localCount == 0)
        {
            completion = default;
            return false;
        }

        CompletionEntry[] queue = _localCompletions;
        completion = queue[_localHead];
        _localHead = _localHead + 1 == queue.Length ? 0 : _localHead + 1;
        _localCount--;
        return true;
    }

    /// <summary>
    /// The default delivery status of a final completion: the queued status of a <see cref="CompletionKind.Local"/> one,
    /// otherwise <see cref="MapDatagramState"/> or <see cref="MapStreamCompletion"/>.
    /// </summary>
    /// <param name="completion">A final completion.</param>
    /// <returns>The status.</returns>
    public DeliveryStatus MapCompletion(in CompletionEntry completion) => completion.Kind switch
    {
        CompletionKind.Local => completion.Status,
        CompletionKind.Datagram => MapDatagramState(completion.DatagramState),
        _ => MapStreamCompletion(completion.Canceled),
    };

    /// <summary>The delivery status of a send the transport refused synchronously (no completion follows).</summary>
    /// <param name="status">The refusal.</param>
    /// <returns><see cref="DeliveryStatus.Disconnected"/> while the connection is closing, otherwise <see cref="DeliveryStatus.Failed"/>.</returns>
    public DeliveryStatus MapSubmitFailure(TransportStatus status) =>
        _transportClosing || (status == TransportStatus.InvalidState && Transport is null) ? DeliveryStatus.Disconnected : DeliveryStatus.Failed;

    private static int[] ComputeScheduleOrder(ChannelDefinition[] channels)
    {
        int[] order = new int[channels.Length];
        for (int i = 0; i < order.Length; i++)
        {
            order[i] = i;
        }

        // Highest priority first; channels of equal priority keep the table's (ascending id) order.
        Array.Sort(order, (a, b) => channels[a].Priority != channels[b].Priority ? channels[b].Priority.CompareTo(channels[a].Priority) : a.CompareTo(b));
        return order;
    }

    /// <summary>The owning peer.</summary>
    public QuiclyPeer Peer { get; }

    /// <summary>Client or server.</summary>
    public PeerRole Role { get; }

    /// <summary>The channel table.</summary>
    public ChannelTable Table { get; }

    /// <summary>The clock of every timestamp and deadline.</summary>
    public IClock Clock { get; }

    /// <summary>Where tracked completions are signalled.</summary>
    public CompletionMode CompletionMode { get; }

    /// <summary>Peer-wide default for <see cref="PeerOptions.DropWhenBlocked"/> (overridable per channel and per send).</summary>
    public bool DropWhenBlockedDefault { get; }

    /// <summary>True when at least one channel has a direct transport-thread receive handler registered (any thread).</summary>
    public bool HasTransportHandlers => Volatile.Read(ref _transportHandlerCount) != 0;

    /// <summary>Registers a direct transport-thread receive handler for dense channel <paramref name="channelIndex"/> (game thread).</summary>
    public bool RegisterTransportHandler(int channelIndex, TransportMessageHandler handler)
    {
        if (Volatile.Read(ref _transportHandlers[channelIndex]) is not null)
        {
            return false;
        }

        Volatile.Write(ref _transportHandlers[channelIndex], handler);
        Interlocked.Increment(ref _transportHandlerCount);
        return true;
    }

    /// <summary>Removes a direct transport-thread receive handler for dense channel <paramref name="channelIndex"/> (game thread).</summary>
    public bool UnregisterTransportHandler(int channelIndex)
    {
        if (Volatile.Read(ref _transportHandlers[channelIndex]) is null)
        {
            return false;
        }

        Volatile.Write(ref _transportHandlers[channelIndex], null);
        Interlocked.Decrement(ref _transportHandlerCount);
        return true;
    }

    /// <summary>Reads the direct transport-thread handler for <paramref name="channelIndex"/>, if any (transport thread).</summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public bool TryGetTransportHandler(int channelIndex, out TransportMessageHandler? handler)
    {
        if (Volatile.Read(ref _transportHandlerCount) == 0)
        {
            handler = null;
            return false;
        }

        handler = Volatile.Read(ref _transportHandlers[channelIndex]);
        return handler is not null;
    }

    /// <summary>The flush interval in micros (resolves <see cref="ChannelDefinition.ExpiryTwiceFlushInterval"/>).</summary>
    public long FlushIntervalMicros { get; }

    // ---- seam added by wave C2b (ReliableUnordered group streams)

    /// <summary>
    /// Shortest time between two group streams of one channel in micros (<see cref="PeerOptions.GroupMinInterval"/>,
    /// PROTOCOL.md §3.2 <c>GroupMinIntervalMicros</c>); 0 = no bound.
    /// </summary>
    public long GroupMinIntervalMicros { get; }

    // ---- end of the wave C2b seam

    // ---- seam added by wave C2c (Bulk transfers; docs/design/session-layer.md §7.7)

    /// <summary>Concurrent bulk transfers per direction per peer (<see cref="PeerOptions.BulkTransfersPerDirection"/>, PROTOCOL.md §7).</summary>
    public int BulkTransfersPerDirection { get; }

    /// <summary>Fixed bulk send window in bytes when the transport reports no ideal send buffer size (<see cref="PeerOptions.BulkSendWindowBytes"/>).</summary>
    public int BulkSendWindowBytes { get; }

    /// <summary>Bulk's share of the transport's congestion window (<see cref="PeerOptions.BulkShareOfCongestionWindow"/>, ARCHITECTURE.md §7).</summary>
    public double BulkShareOfCongestionWindow { get; }

    /// <summary>Bulk traffic's share of the estimated bandwidth (<see cref="PeerOptions.BulkShareOfEstimatedBandwidth"/>, PROTOCOL.md §4.5).</summary>
    public double BulkShareOfEstimatedBandwidth { get; }

    /// <summary>Absolute cap on bulk bytes per second (<see cref="PeerOptions.BulkMaxBytesPerSecond"/>; 0 = derive from the share).</summary>
    public long BulkMaxBytesPerSecond { get; }

    /// <summary>Object payload bytes one bulk stream send carries (<see cref="PeerOptions.BulkChunkBytes"/>).</summary>
    public int BulkChunkBytes { get; }

    /// <summary>Largest bulk chunk sent and staged (<see cref="PeerOptions.BulkMaxChunk"/>, PROTOCOL.md §3.3).</summary>
    public int BulkMaxChunk { get; }

    /// <summary>Where a peer-initiated bulk transfer's bytes go; <see langword="null"/> refuses every one (PROTOCOL.md §3.3).</summary>
    public IBulkRouter? BulkRouter { get; }

    /// <summary>Whether the peer may have a range it asked for; <see langword="null"/> refuses every request.</summary>
    public IBulkAuthorizer? BulkAuthorizer { get; }

    /// <summary>Supplies the object of an authorised request; <see langword="null"/> refuses every request.</summary>
    public IBulkProvider? BulkProvider { get; }

    // ---- end of the wave C2c seam

    /// <summary>The object-assembling router installed as <see cref="BulkRouter"/>, or null without <see cref="PeerOptions.BulkObjectRouter"/>.</summary>
    internal BulkObjectReceiver? BulkObjectReceiver { get; }

    /// <summary>Bulk objects per direction (<see cref="PeerOptions.BulkObjectsPerDirection"/>).</summary>
    public int BulkObjectsPerDirection { get; }

    /// <summary>Ranges of one object in flight, already clamped to <see cref="BulkTransfersPerDirection"/>.</summary>
    public int BulkObjectRangesInFlight { get; }

    /// <summary>Largest range one transfer of an object carries; 0 means the channel's own <c>MaxMessageSize</c>.</summary>
    public int BulkObjectRangeBytes { get; }

    /// <summary>Whether bulk transfers append a checksum trailer by default (<see cref="PeerOptions.BulkChecksum"/>).</summary>
    public bool BulkChecksum { get; }

    /// <summary>Ranges re-sent after a checksum failure before an object is given up on.</summary>
    public int BulkObjectRangeRetries { get; }

    /// <summary>Bytes between object progress reports (<see cref="PeerOptions.BulkObjectProgressBytes"/>).</summary>
    public long BulkObjectProgressBytes { get; }

    /// <summary>How long an assembling object may go quiet before it is given up on; 0 disables the sweep.</summary>
    public long BulkObjectIdleMicros { get; }

    /// <summary>Records what an application's bulk object progress callback threw, without taking the connection down.</summary>
    /// <param name="exception">What the callback threw.</param>
    private void NoteObjectCallbackFault(Exception exception) => Peer.NoteObjectFault(exception);

    /// <summary>The buffer pool (shared or private).</summary>
    public SlabAllocator Allocator => _allocator;

    /// <summary>Send entries (game thread, except the state word; see <see cref="SendEntryTable"/>).</summary>
    public SendEntryTable Entries { get; }

    /// <summary>Per-submission segment arrays for stream gathers (game thread).</summary>
    public SegmentArena Segments { get; }

    /// <summary>Tracked-send completion slots.</summary>
    public CompletionTable Completions { get; }

    /// <summary>Transport completions, transport thread → game thread (capacity 2 × the send table: two per entry).</summary>
    public SpscRing<CompletionEntry> CompletionRing { get; }

    /// <summary>Complete received messages, transport thread → game thread.</summary>
    public SpscRing<ReceiveEntry> ReceiveRing { get; }

    /// <summary>Streams whose receive returned Pending, transport thread → game thread (resumed in Poll).</summary>
    public SpscRing<PendedStream> PendedStreams => Volatile.Read(ref _pendedStreams);

    /// <summary>
    /// The rings <see cref="SetTransportPeerStreams"/> replaced, or null when there is none (any thread; the array is
    /// published whole and never changed). A stream that was held when the ring was replaced is still in one of them, so
    /// <see cref="QuiclyPeer.Poll"/> resumes from these as well: the replacement does not rest on the transport reporting
    /// its grant before any stream can be held.
    /// </summary>
    public SpscRing<PendedStream>[]? RetiredPendedStreams => Volatile.Read(ref _retiredPendedStreams);

    /// <summary>Whether a replaced ring still holds a stream to resume (any thread; part of the pending-work probe).</summary>
    public bool HasRetiredPendedStreams
    {
        get
        {
            SpscRing<PendedStream>[]? retired = Volatile.Read(ref _retiredPendedStreams);
            if (retired is null)
            {
                return false;
            }

            foreach (SpscRing<PendedStream> ring in retired)
            {
                if (!ring.IsEmpty)
                {
                    return true;
                }
            }

            return false;
        }
    }

    /// <summary>
    /// Unidirectional streams the peer can have open at once on this connection: <see cref="PeerUnidirectionalStreamLimit"/>,
    /// or what the transport granted by itself when that is more (<see cref="SetTransportPeerStreams"/>). Everything the
    /// session keeps per peer stream — <see cref="PendedStreams"/>, the engines' receive records — is sized from it, so a
    /// stream the transport admits always finds its place.
    /// </summary>
    public int PeerStreamCapacity { get; private set; }

    /// <summary>
    /// Makes room for the streams the transport admits by itself (transport thread, <see cref="ITransportSink.OnConnected"/>).
    /// A QUIC transport grants the peer an initial number of unidirectional streams in its own configuration — an MsQuic
    /// client whatever <c>ClientPeerUnidiStreamCount</c> says (0 by default, 1 024 in 0.2.1) — and never takes them back,
    /// whatever the session asks for after admission. When that is more
    /// than the session's limit, the streams a late receiver holds open can outnumber what the session was built for; a
    /// stream without a record would have to be reset, and its sender has long completed its messages as delivered.
    /// </summary>
    /// <remarks>
    /// Safe without a lock because of where it runs. No stream of a connection exists before its OnConnected, so the ring
    /// being replaced is empty and nothing is in flight to it; the engines' receive records belong to the transport thread,
    /// which is the caller. The game thread may still hold the old ring (a Poll in progress, the work probe of another
    /// thread): it finds it empty, and the ring stays allocated until the peer is disposed, so that read is never a use
    /// after free. The capacity only grows, so a reconnect to a transport with a smaller grant keeps what it has.
    /// </remarks>
    /// <param name="granted">The transport's own grant (<see cref="TransportCapabilities.PeerUnidirectionalStreams"/>).</param>
    public void SetTransportPeerStreams(int granted)
    {
        int capacity = Math.Min(Math.Max(PeerUnidirectionalStreamLimit, granted), ushort.MaxValue);
        if (capacity <= PeerStreamCapacity)
        {
            return;
        }

        PeerStreamCapacity = capacity;
        if (capacity + 2 > _pendedStreams.Capacity)
        {
            // The ring that is replaced stays allocated and stays readable: the game thread may be reading it, and streams
            // held before this call are still in it (published before the new ring, so whoever sees the new one sees it).
            ReplacePendedStreams(capacity + 2);
        }

        Credit.SetStreamCapacity(capacity + 2);
        foreach (ChannelEngine engine in _activeEngines)
        {
            engine.OnPeerStreamCapacity(capacity);
        }
    }

    /// <summary>Receive-side stream records (transport thread).</summary>
    public StreamTable Streams { get; }

    /// <summary>Peer-level counters.</summary>
    public PeerCounters Counters { get; } = new();

    /// <summary>The transport; <see langword="null"/> until a client's connector returned it (callbacks may arrive earlier).</summary>
    public ITransport? Transport
    {
        get => Volatile.Read(ref _transport);
        set => Volatile.Write(ref _transport, value);
    }

    /// <summary>Number of application channels.</summary>
    public int ChannelCount => _channels.Length;

    /// <summary>Every application channel, ascending id (the dense index is the position).</summary>
    public ReadOnlySpan<ChannelDefinition> Channels => _channels;

    /// <summary>One engine per mode present in the table.</summary>
    public ReadOnlySpan<ChannelEngine> ActiveEngines => _activeEngines;

    /// <summary>Mailboxes of coalescing channels, in creation order.</summary>
    public ReadOnlySpan<ReceiveMailbox> Mailboxes => _mailboxes;

    /// <summary>Unidirectional streams the peer may open after admission: Σ max(MaxGroups, 1) over stream-capable channels, capped at 4 096.</summary>
    public int PeerUnidirectionalStreamLimit { get; }

    /// <summary>
    /// The credit of the reliable stream channels: how much of a channel without a handler may wait for the application
    /// before its streams are held back (<see cref="ReceiveCredit"/>).
    /// </summary>
    public ReceiveCredit Credit { get; }

    /// <summary>Clock micros when the transport connected (connection-relative wire timestamps count from here).</summary>
    public long ConnectionStartMicros { get; set; }

    /// <summary>The session epoch (0 until admitted, then ≥ 1).</summary>
    public uint Epoch { get; set; }

    /// <summary>
    /// Session message size cap (<c>HelloAck.maxMessageSize</c>; 0 = only each channel's limit). A server knows it from its
    /// options; a client learns it on the transport thread from an accepted HelloAck before admission is published.
    /// </summary>
    public int SessionMaxMessageSize { get; set; }

    /// <summary>Tick of the packed container being dispatched (transport thread; 0 outside containers).</summary>
    public uint CurrentSenderTick { get; set; }

    /// <summary>True once the session is admitted: application datagrams and streams are accepted (any thread).</summary>
    public bool IsAdmitted
    {
        get => _admitted;
        set => _admitted = value;
    }

    /// <summary>Current maximum datagram payload (updated by the transport; read it at pack time).</summary>
    public int MaxDatagramPayload => _maxDatagramPayload;

    /// <summary>Datagrams are negotiated.</summary>
    public bool DatagramsEnabled => _datagramsEnabled;

    /// <summary>A positive connect snapshot or an explicit capability report established support or non-support.</summary>
    public bool DatagramCapabilityKnown => _datagramCapabilityKnown;

    /// <summary>The transport reports per-datagram acknowledgement and loss.</summary>
    public bool DatagramStatesReported => _datagramStatesReported;

    /// <summary>Incremented whenever the peer raised our stream limits (engines retry opens that hit the limit).</summary>
    public int StreamCreditGeneration => Volatile.Read(ref _streamCredit);

    /// <summary>A close of the transport was started (completions that are canceled from now on map to Disconnected).</summary>
    public bool IsTransportClosing => _transportClosing;

    /// <summary>The transport reported <c>OnClosed</c>; no further callback arrives.</summary>
    public bool IsTransportClosed => _transportClosed;

    /// <summary>Send lease bytes held now (game thread; any thread with <see cref="PeerOptions.ThreadSafeSend"/>).</summary>
    public long SendBytesOutstanding => Volatile.Read(ref _sendBytes);

    /// <summary>Receive lease bytes held now (any thread).</summary>
    public long ReceiveBytesOutstanding => Volatile.Read(ref _receiveBytes);

    /// <summary>The receive budget (<see cref="PeerOptions.ReceiveBudgetBytes"/>).</summary>
    public long ReceiveBudgetBytes => _receiveBudget;

    /// <summary>
    /// The largest block a received message can be staged in: the largest block of the pool that is not larger than the
    /// receive budget (0 when there is none). Fixed at construction; any thread.
    /// </summary>
    public int MaxStageLength { get; }

    /// <summary>
    /// The staging length of a message of a reliable stream channel that is limited when the transport thread takes it — no
    /// handler reads the channel (<see cref="ReceiveCredit.TryTake"/> answered <see cref="CreditTake.Limited"/>): for a
    /// compressed message, the block an in-place decode needs (<see cref="Lz4Block.GetInPlaceLength"/>: its decoded length,
    /// or its wire length if larger; the decode keeps the in-place margin on the stack, so the margin never moves the
    /// message into a larger size class), so that its decode needs no second buffer and can never wait for one
    /// (transport thread). A message whose decoded size does not fit <see cref="MaxStageLength"/> (the edge band) and
    /// an uncompressed one are staged at their wire length.
    /// </summary>
    /// <remarks>
    /// The decoded length is the peer's declaration, as the wire length is: a peer that declares a large raw length and
    /// stalls pins a block exactly as one that declares a large wire length does, under the same caps (MaxMessageSize, which
    /// bounds RawLength at parse; <see cref="MaxStageLength"/>; the channel's credit; the receive budget; the stream idle
    /// timeout).
    /// </remarks>
    /// <param name="length">The wire (compressed) length.</param>
    /// <param name="rawLength">The decoded length of a compressed message, else 0.</param>
    /// <returns>The length to rent the staging block for.</returns>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public int LimitedStagingLength(int length, int rawLength)
    {
        if (rawLength <= 0 || length <= 0)
        {
            return length; // uncompressed, or a compressed message without a payload (dropped when it is decoded)
        }

        // In long: RawLength is the peer's, bounded by MaxMessageSize at parse but not trusted to be small here.
        long need = Lz4Block.GetInPlaceLength(length, rawLength);
        return need <= MaxStageLength ? (int)need : length;
    }

    /// <summary>Whether a compressed message staged in a block of <paramref name="blockLength"/> bytes decodes in place in it.</summary>
    /// <param name="blockLength">The staging lease's block size.</param>
    /// <param name="length">The compressed length.</param>
    /// <param name="rawLength">The decoded length.</param>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public static bool FitsInPlace(int blockLength, int length, int rawLength) =>
        length > 0 && rawLength > 0 && Lz4Block.GetInPlaceLength(length, rawLength) <= blockLength;

    // ------------------------------------------------------------------ construction

    /// <summary>Creates one engine per mode present in the table and initialises it (constructor time, game thread).</summary>
    /// <param name="factory">Test hook: overrides the engine of a mode (null result = default).</param>
    /// <exception cref="InvalidOperationException">The factory returned an engine of another mode.</exception>
    public void InitializeEngines(Func<ChannelMode, ChannelEngine?>? factory)
    {
        List<ChannelEngine> active = [];
        for (int m = 0; m < ChannelEngines.ModeCount; m++)
        {
            ChannelMode mode = (ChannelMode)m;
            int count = 0;
            foreach (ChannelDefinition channel in _channels)
            {
                if (channel.Mode == mode)
                {
                    count++;
                }
            }

            if (count == 0)
            {
                continue;
            }

            ChannelDefinition[] ofMode = new ChannelDefinition[count];
            ChannelEngine engine = factory?.Invoke(mode) ?? ChannelEngines.Create(mode);
            if (engine.Mode != mode)
            {
                throw new InvalidOperationException($"The engine created for {mode} implements {engine.Mode}.");
            }

            int n = 0;
            for (int i = 0; i < _channels.Length; i++)
            {
                if (_channels[i].Mode == mode)
                {
                    ofMode[n++] = _channels[i];
                    _engineByIndex[i] = engine;
                }
            }

            _engineByMode[m] = engine;
            active.Add(engine);
            engine.Initialize(this, ofMode);
        }

        _activeEngines = active.ToArray();
    }

    /// <summary>
    /// Allocator options of a peer without a shared allocator: a compact set of size classes (about 1.8 MiB) that covers
    /// the default 256 KiB send and receive budgets. Servers with many peers should share one allocator
    /// (<see cref="PeerOptions.Allocator"/>).
    /// </summary>
    internal static SlabAllocatorOptions CreateCompactAllocatorOptions() => new()
    {
        FreeListShards = 2,
        SizeClasses =
        [
            new(64, 4096),
            new(256, 1024),
            new(1536, 192),
            new(4096, 64),
            new(16384, 16),
            new(65536, 4),
            new(262144, 1),
        ],
    };

    private static int ComputeUnidirectionalLimit(ChannelDefinition[] channels)
    {
        long total = 0;
        foreach (ChannelDefinition channel in channels)
        {
            if (channel.IsStreamMode)
            {
                total += Math.Max(channel.MaxGroups, 1);
            }
        }

        return (int)Math.Min(total, MaxPeerUnidirectionalStreams);
    }

    /// <summary>Channels of the drain queues' reliable class (ReliableOrdered, ReliableUnordered): the ones that share the credit.</summary>
    private static int CountReliableQueueChannels(ChannelDefinition[] channels)
    {
        int count = 0;
        foreach (ChannelDefinition channel in channels)
        {
            if (ReceiveQueueClass.Of(channel) == ReceiveQueueClass.Reliable)
            {
                count++;
            }
        }

        return count;
    }

    // ------------------------------------------------------------------ channels, engines, counters (any thread, read-only)

    /// <summary>Dense index of channel <paramref name="channelId"/>, or -1 when the table has no such channel.</summary>
    /// <param name="channelId">Channel id (any int).</param>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public int ChannelIndexOf(int channelId)
    {
        int[] map = _indexById;
        return (uint)channelId < (uint)map.Length ? map[channelId] : -1;
    }

    /// <summary>The channel at dense index <paramref name="channelIndex"/>.</summary>
    /// <param name="channelIndex">Dense index.</param>
    public ChannelDefinition GetChannel(int channelIndex) => _channels[channelIndex];

    /// <summary>The engine of the channel at dense index <paramref name="channelIndex"/>.</summary>
    /// <param name="channelIndex">Dense index.</param>
    public ChannelEngine GetEngine(int channelIndex) => _engineByIndex[channelIndex];

    /// <summary>The engine of <paramref name="mode"/>, or <see langword="null"/> when the table has no channel of that mode.</summary>
    /// <param name="mode">The mode.</param>
    public ChannelEngine? GetEngine(ChannelMode mode) => _engineByMode[(int)mode];

    /// <summary>
    /// Effective maximum raw message size of <paramref name="channel"/>: <c>min(channel.MaxMessageSize, session cap)</c>,
    /// except for Bulk channels whose limit is their own (PROTOCOL.md §8).
    /// </summary>
    /// <param name="channel">The channel.</param>
    public int EffectiveMaxMessageSize(ChannelDefinition channel)
    {
        int cap = SessionMaxMessageSize;
        return cap <= 0 || channel.Mode == ChannelMode.Bulk || cap >= channel.MaxMessageSize ? channel.MaxMessageSize : cap;
    }

    /// <summary>Send-side counters of a channel (game thread).</summary>
    /// <param name="channelIndex">Dense index.</param>
    public ref ChannelSendCounters SendCounters(int channelIndex) => ref _sendCounters[channelIndex];

    /// <summary>
    /// What the transport did with a channel's messages after they were handed to it (game thread: written when a final
    /// transport completion is drained, read by the statistics snapshot).
    /// </summary>
    /// <param name="channelIndex">Dense index.</param>
    public ref ChannelSendOutcomeCounters SendOutcomes(int channelIndex) => ref _sendOutcomes[channelIndex];

    /// <summary>
    /// True for a final completion by which the transport says a datagram was not delivered: it declared the datagram lost
    /// or dropped it before transmission. Never true for a completion the game thread queued itself
    /// (<see cref="CompletionKind.Local"/>: expiry, a cancellation, a refused submission) or for a stream completion.
    /// </summary>
    /// <param name="completion">A final completion.</param>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public static bool IsTransportDrop(in CompletionEntry completion) =>
        completion.Kind == CompletionKind.Datagram
        && (completion.DatagramState == DatagramSendState.LostDiscarded || completion.DatagramState == DatagramSendState.Canceled);

    /// <summary>
    /// Counts one message of <paramref name="channel"/> that a transport drop finished (game thread, from the completion
    /// routing). Call it only when <see cref="IsTransportDrop"/> is true for the completion, with the status the entry is
    /// then completed with (<see cref="MapCompletion"/>), so the counters and the tracked statuses cannot disagree:
    /// <see cref="DeliveryStatus.Lost"/> counts in <see cref="ChannelSendOutcomeCounters.TransportLost"/>,
    /// <see cref="DeliveryStatus.Expired"/> in <see cref="ChannelSendOutcomeCounters.TransportCanceled"/>, and
    /// <see cref="DeliveryStatus.Disconnected"/> — a cancel while the connection is closing, when the transport cancels
    /// everything it holds — in neither. Off the hot path: reached only for dropped datagrams.
    /// </summary>
    /// <param name="channel">The message's channel id.</param>
    /// <param name="status">The status the message's entry completes with.</param>
    [MethodImpl(MethodImplOptions.NoInlining)]
    public void CountTransportDrop(ushort channel, DeliveryStatus status)
    {
        int index = ChannelIndexOf(channel);
        if (index < 0)
        {
            return;
        }

        if (status == DeliveryStatus.Lost)
        {
            _sendOutcomes[index].TransportLost++;
        }
        else if (status == DeliveryStatus.Expired)
        {
            _sendOutcomes[index].TransportCanceled++;
        }
    }

    /// <summary>
    /// Counts the outcome of one application datagram (game thread). Call it exactly once per final
    /// <see cref="CompletionKind.Datagram"/> completion, where the completion ring is drained — not where completions are
    /// routed, because a container's completion is routed again for every member. Control datagrams (channel 0) are outside
    /// <see cref="PeerCounters.DatagramsSent"/> and are not counted; a final <see cref="DatagramSendState.Sent"/> (a carrier
    /// that reports no states) and a cancel while the connection is closing count nothing.
    /// </summary>
    /// <param name="entryChannel">The channel of the completion's entry (1 for a packed container).</param>
    /// <param name="state">The final state the transport reported.</param>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public void CountDatagramOutcome(ushort entryChannel, DatagramSendState state)
    {
        if (entryChannel == ControlChannelId)
        {
            return;
        }

        if (state is DatagramSendState.Acknowledged or DatagramSendState.AcknowledgedSpurious)
        {
            Counters.DatagramsAcknowledged++;
        }
        else if (state == DatagramSendState.LostDiscarded)
        {
            Counters.DatagramsLost++;
        }
        else if (state == DatagramSendState.Canceled && !_transportClosing)
        {
            Counters.DatagramsCanceled++;
        }
    }

    /// <summary>Receive-side counters of a channel (transport thread; the game thread may add decode drops).</summary>
    /// <param name="channelIndex">Dense index.</param>
    public ref ChannelRecvCounters RecvCounters(int channelIndex) => ref _recvCounters[channelIndex];

    /// <summary>Counts a dropped datagram message of <paramref name="channel"/> (transport thread).</summary>
    /// <param name="channel">Channel id.</param>
    public void CountDatagramDropped(ushort channel)
    {
        int index = ChannelIndexOf(channel);
        if (index >= 0)
        {
            _recvCounters[index].Dropped++;
        }
    }

    /// <summary>Creates a key table for <paramref name="channel"/> (dense or hashed; the engine owns and disposes it).</summary>
    /// <param name="channel">A keyed channel.</param>
    /// <returns>The key table.</returns>
    public static IKeyTable CreateKeyTable(ChannelDefinition channel) =>
        channel.KeySpace.IsDense ? new DenseKeyTable(channel.MaxKeys) : new KeyTable(channel.MaxKeys);

    // ------------------------------------------------------------------ transport state (transport thread writes)

    /// <summary>Records the datagram capability (transport thread).</summary>
    /// <param name="enabled">Datagrams negotiated.</param>
    /// <param name="maxPayload">Current maximum datagram payload.</param>
    /// <param name="known">False for a provisional negative connect snapshot; explicit reports are definitive.</param>
    public void SetDatagramCapability(bool enabled, int maxPayload, bool known = true)
    {
        _maxDatagramPayload = maxPayload;
        _datagramsEnabled = enabled;
        // Publish readiness last so the game thread sees the capability associated with this report.
        if (known) _datagramCapabilityKnown = true;
    }

    /// <summary>Records whether the transport reports datagram send states (transport thread, at connect).</summary>
    /// <param name="reported">The capability.</param>
    public void SetDatagramStatesReported(bool reported) => _datagramStatesReported = reported;

    /// <summary>
    /// Records whether the transport honours <see cref="TransportSendFlags.CancelOnBlocked"/> (transport thread: at connect and
    /// whenever the datagram capability changes, or game thread before publishing handshake capabilities).
    /// </summary>
    /// <param name="honoured">The capability (<see cref="TransportCapabilities.CancelOnBlocked"/>).</param>
    public void SetCancelOnBlocked(bool honoured) => _cancelOnBlocked = honoured;

    /// <summary>The transport honours <see cref="TransportSendFlags.CancelOnBlocked"/> (any thread).</summary>
    public bool CancelOnBlockedHonoured => _cancelOnBlocked;

    /// <summary>The peer raised our stream limits (transport thread): bumps generation and wakes the host to flush blocked streams.</summary>
    public void NoteStreamCredit()
    {
        Interlocked.Increment(ref _streamCredit);
        NoteTransportWork();
    }

    /// <summary>A transport close was started (game thread).</summary>
    public void MarkTransportClosing() => _transportClosing = true;

    /// <summary>The transport reported <c>OnClosed</c> (transport thread).</summary>
    public void MarkTransportClosed()
    {
        _transportClosing = true;
        _transportClosed = true;
    }

    /// <summary>Connection-relative 32-bit wire micros (PROTOCOL.md §2.3 Ping/Pong timestamps).</summary>
    /// <param name="nowMicros">Clock micros.</param>
    public uint ToWireMicros(long nowMicros) => (uint)(nowMicros - ConnectionStartMicros);

    /// <summary>Low 32 bits of a receive time (<see cref="ReceiveEntry.ReceivedMicrosDelta"/>).</summary>
    /// <param name="nowMicros">Clock micros of the receive callback.</param>
    public static uint StampReceive(long nowMicros) => (uint)nowMicros;

    /// <summary>Restores a receive time stamped with <see cref="StampReceive"/> (exact while the message waited less than 71 minutes).</summary>
    /// <param name="stamp">The stamp.</param>
    /// <param name="nowMicros">Clock micros, not earlier than the receive.</param>
    public static long RestoreReceive(uint stamp, long nowMicros) => nowMicros - (uint)((uint)nowMicros - stamp);

    // ------------------------------------------------------------------ close requests (any thread)

    /// <summary>
    /// Asks for the connection to be closed with <paramref name="code"/>; the game thread executes it in the next
    /// <see cref="QuiclyPeer.Poll"/> or <see cref="QuiclyPeer.Flush"/> (never <see cref="ITransport.Close"/> from a
    /// callback). The first request wins.
    /// </summary>
    /// <param name="code">The error code (PROTOCOL.md §6).</param>
    public void RequestClose(QuiclyErrorCode code)
    {
        if (Interlocked.CompareExchange(ref _closeRequest, (long)code + 1, 0) == 0)
        {
            Peer.Signal(QuiclyPeer.SignalCloseRequest);
        }
    }

    /// <summary>The pending close request, if any (game thread).</summary>
    /// <param name="code">The requested code.</param>
    /// <returns><see langword="true"/> when a close was requested.</returns>
    public bool TryGetCloseRequest(out QuiclyErrorCode code)
    {
        long value = Volatile.Read(ref _closeRequest);
        code = value > 0 ? (QuiclyErrorCode)(value - 1) : QuiclyErrorCode.NoError;
        return value > 0;
    }

    // ------------------------------------------------------------------ leases

    /// <summary>
    /// Rents a send lease of at least <paramref name="length"/> bytes within the send budget (game thread; any thread when
    /// <see cref="PeerOptions.ThreadSafeSend"/> is on, which makes the budget accounting atomic).
    /// </summary>
    /// <param name="length">Bytes needed.</param>
    /// <param name="lease">The lease, or empty.</param>
    /// <returns><see langword="false"/> when the budget or the pool is exhausted.</returns>
    public bool TryRentSend(int length, out BufferLease lease) =>
        TryRentSendWithPointer(length, out lease, out _);

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    internal bool TryRentSendWithPointer(int length, out BufferLease lease, out byte* pointer)
    {
        if (!_allocator.TryRentWithPointer(length, out lease, out pointer))
        {
            return false;
        }

        if (_atomicSendBudget)
        {
            if (Interlocked.Add(ref _sendBytes, lease.Length) > _sendBudget)
            {
                Interlocked.Add(ref _sendBytes, -lease.Length);
                _allocator.Return(in lease);
                lease = BufferLease.Empty;
                pointer = null;
                return false;
            }

            return true;
        }

        if (_sendBytes + lease.Length > _sendBudget)
        {
            _allocator.Return(in lease);
            lease = BufferLease.Empty;
            pointer = null;
            return false;
        }

        _sendBytes += lease.Length;
        return true;
    }

    /// <summary>Returns a send lease (the threads of <see cref="TryRentSend"/>). Empty leases are ignored.</summary>
    /// <param name="lease">The lease.</param>
    public void ReturnSend(in BufferLease lease)
    {
        if (lease.IsEmpty)
        {
            return;
        }

        if (_atomicSendBudget)
        {
            Interlocked.Add(ref _sendBytes, -lease.Length);
        }
        else
        {
            _sendBytes -= lease.Length;
        }

        _allocator.Return(in lease);
    }

    /// <summary>
    /// Releases the send budget of a lease whose bytes were copied away, exactly as <see cref="ReturnSend"/> would, while its
    /// block stays rented until <see cref="ReturnSendBlocks"/> gives it back to the pool together with others (the threads
    /// of <see cref="TryRentSend"/>). The lease must not be empty and must not be returned any other way.
    /// </summary>
    /// <param name="lease">The lease.</param>
    public void ReleaseSendBudget(in BufferLease lease)
    {
        if (_atomicSendBudget)
        {
            Interlocked.Add(ref _sendBytes, -lease.Length);
        }
        else
        {
            _sendBytes -= lease.Length;
        }
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public void ReleaseSendBudgetBytes(long bytes)
    {
        if (_atomicSendBudget)
        {
            Interlocked.Add(ref _sendBytes, -bytes);
        }
        else
        {
            _sendBytes -= bytes;
        }
    }

    /// <summary>
    /// Returns the blocks of send leases whose budget <see cref="ReleaseSendBudget"/> already released, with one pool push
    /// per run of blocks of one class and shard (<see cref="SlabAllocator.ReturnMany"/>; the threads of
    /// <see cref="TryRentSend"/>). No lease may be empty.
    /// </summary>
    /// <param name="leases">The leases.</param>
    public void ReturnSendBlocks(ReadOnlySpan<BufferLease> leases) => _allocator.ReturnMany(leases);

    /// <summary>
    /// Rents a receive lease of at least <paramref name="length"/> bytes within the receive budget (transport thread; the
    /// game thread when decoding). The caller counts a failure (<see cref="PeerCounters.OutOfReceiveBuffers"/>).
    /// </summary>
    /// <param name="length">Bytes needed.</param>
    /// <param name="lease">The lease, or empty.</param>
    /// <returns><see langword="false"/> when the budget or the pool is exhausted.</returns>
    public bool TryRentReceive(int length, out BufferLease lease) =>
        TryRentReceiveWithPointer(length, out lease, out _);

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    internal bool TryRentReceiveWithPointer(int length, out BufferLease lease, out byte* pointer)
    {
        if (!_allocator.TryRentWithPointer(length, out lease, out pointer))
        {
            return false;
        }

        if (Interlocked.Add(ref _receiveBytes, lease.Length) > _receiveBudget)
        {
            Interlocked.Add(ref _receiveBytes, -lease.Length);
            _allocator.Return(in lease);
            lease = BufferLease.Empty;
            pointer = null;
            return false;
        }

        return true;
    }

    /// <summary>
    /// Rents a second buffer for a compressed message that cannot be decoded in place in its own block (game thread): one
    /// staged at its wire length — while its channel had a handler, a response, a message of an unreliable channel, a
    /// mailbox or ReliableLatest value, or one whose decoded size does not fit <see cref="MaxStageLength"/> — whose block
    /// does not hold its decoded size (<see cref="FitsInPlace"/>). A compressed message of a reliable channel that no
    /// handler reads is staged in a block that does, and gets here only when its decoded size does not fit
    /// <see cref="MaxStageLength"/>; it then gets no buffer here either, since every block that holds it is larger than
    /// the budget.
    /// </summary>
    /// <remarks>
    /// Unlike <see cref="TryRentReceive"/> it may take the receive budget past its limit, by this one buffer: it succeeds
    /// whenever what is outstanding does not exceed the budget yet (the message's own block is given back straight after
    /// the decode). One that finds the budget already over its limit fails, so the budget is exceeded by at most one decode
    /// buffer at a time. A used-up size class is not the end: a block of a larger class within the budget is taken
    /// instead. It is tried once and never waited for: on <see langword="false"/> the caller drops the message and counts it
    /// in <see cref="PeerCounters.DecodeFailures"/>, as 0.2.1 did.
    /// </remarks>
    /// <param name="length">Bytes needed (the message's raw length).</param>
    /// <param name="lease">The lease, or empty.</param>
    /// <returns><see langword="false"/> when the budget is over its limit already or the pool has no block.</returns>
    public bool TryRentDecode(int length, out BufferLease lease)
    {
        lease = BufferLease.Empty;
        if (Volatile.Read(ref _receiveBytes) > _receiveBudget)
        {
            return false;
        }

        // The smallest class that holds the payload, or a larger one within the budget when that class is used up: the
        // messages that wait to be decoded may hold every block of the class their decoded payloads need.
        ReadOnlySpan<SizeClassDefinition> classes = _allocator.SizeClasses;
        for (int i = 0; i < classes.Length; i++)
        {
            int block = classes[i].BlockSize;
            if (block < length)
            {
                continue;
            }

            if (block > _receiveBudget)
            {
                // Larger than the whole budget: never, not even past it.
                return false;
            }

            if (_allocator.TryRent(block, out lease))
            {
                Interlocked.Add(ref _receiveBytes, lease.Length);
                return true;
            }
        }

        lease = BufferLease.Empty;
        return false;
    }

    /// <summary>Returns a receive lease (any thread; normally the game thread). Empty leases are ignored.</summary>
    /// <param name="lease">The lease.</param>
    public void ReturnReceive(in BufferLease lease)
    {
        if (lease.IsEmpty)
        {
            return;
        }

        Interlocked.Add(ref _receiveBytes, -lease.Length);
        _allocator.Return(in lease);
    }

    /// <summary>
    /// Returns a batch of non-empty receive leases in one budget update and one <see cref="SlabAllocator.ReturnMany"/>
    /// call (game thread). <paramref name="totalBytes"/> must equal the sum of <see cref="BufferLease.Length"/>.
    /// </summary>
    public void ReturnReceiveMany(ReadOnlySpan<BufferLease> leases, long totalBytes)
    {
        Interlocked.Add(ref _receiveBytes, -totalBytes);
        _allocator.ReturnMany(leases);
    }

    /// <summary>
    /// Returns a batch of non-empty receive leases after the peer was disposed (shared allocator only).
    /// </summary>
    public void ReturnReceiveManyAfterDispose(ReadOnlySpan<BufferLease> leases)
    {
        if (_ownsAllocator || _allocator.IsDisposed || leases.IsEmpty)
        {
            return;
        }

        try
        {
            _allocator.ReturnMany(leases);
        }
        catch (ObjectDisposedException)
        {
            // The owner of the shared allocator disposed it between the check and the return: the blocks went with it.
        }
    }

    /// <summary>
    /// Returns a receive lease the application still held when its peer was disposed
    /// (<see cref="QuiclyPeer.Release(in ReceiveLease)"/> after <see cref="QuiclyPeer.Dispose"/>; any thread, before or
    /// after the peer's native memory was freed).
    /// </summary>
    /// <remarks>
    /// A peer over its own private allocator has nothing to return to: the pool is freed with the peer (possibly on the
    /// transport thread, and <see cref="SlabAllocator.Dispose"/> must not race a <see cref="SlabAllocator.Return"/>), so the
    /// call does nothing, as it always did. A peer over a shared allocator (<see cref="PeerOptions.Allocator"/>: every
    /// server peer) must return the block, or the pool that outlives the peer loses it for good. Only two managed fields
    /// and the shared allocator are touched, never the peer's native tables, and the receive budget is left alone: the
    /// peer's accounting ended with it. A shared allocator that was disposed meanwhile makes the call a no-op.
    /// </remarks>
    /// <param name="lease">The lease.</param>
    public void ReturnReceiveAfterDispose(in BufferLease lease)
    {
        if (lease.IsEmpty || _ownsAllocator || _allocator.IsDisposed)
        {
            return;
        }

        try
        {
            _allocator.Return(in lease);
        }
        catch (ObjectDisposedException)
        {
            // The owner of the shared allocator disposed it between the check and the return: the block went with it.
        }
    }

    /// <summary>Native address of a lease's first byte.</summary>
    /// <param name="lease">A non-empty lease.</param>
    public byte* GetPointer(in BufferLease lease) => _allocator.GetPointer(in lease);

    /// <summary>The whole block of a lease as a span.</summary>
    /// <param name="lease">A non-empty lease.</param>
    public Span<byte> GetSpan(in BufferLease lease) => _allocator.GetSpan(in lease);

    // ------------------------------------------------------------------ receive ring (transport thread = producer)

    /// <summary>
    /// Publishes a complete message to the game thread (transport thread). The ring's lease ownership moves on success;
    /// on failure (ring full, counting reservations) the caller still owns the lease, drops the message and counts
    /// its channel's <c>RingDrops</c> (the peer-level drop counter is incremented here).
    /// </summary>
    /// <param name="entry">The message descriptor (<see cref="ReceiveEntry.ReceivedMicrosDelta"/> = <see cref="StampReceive"/>).</param>
    /// <returns><see langword="false"/> when the ring is full.</returns>
    public bool TryEnqueueReceive(in ReceiveEntry entry)
    {
        SpscRing<ReceiveEntry> ring = ReceiveRing;
        if (!ring.TryEnqueueReserving(in entry, _receiveReserved))
        {
            Counters.ReceiveRingDrops++;
            return false;
        }

        NoteRingUse(ring.CachedCount + _receiveReserved);
        NoteTransportWork();
        return true;
    }

    /// <summary>
    /// Tells the host that game-thread work was published (<see cref="PeerOptions.WorkSignal"/>): any thread,
    /// non-blocking, and at most once between two <see cref="QuiclyPeer.Poll"/> calls, so a burst costs one call.
    /// </summary>
    public void NoteWork() => Peer.NoteWork();

    /// <summary>
    /// Opens a transport callback (transport thread; nests, for callbacks MsQuic delivers re-entrantly): until the matching
    /// <see cref="EndTransportCallback"/>, the work the transport thread publishes through this core (received messages,
    /// pended streams, completions) tells the host once, at the end, instead of once per publication.
    /// </summary>
    /// <remarks>
    /// <see cref="QuiclyPeer.NoteWork"/> is an <see cref="Interlocked.Exchange(ref int, int)"/>: a full fence per published
    /// message, which also waits for the message's own stores (payload, ring slot) to leave the store buffer — on another
    /// core than the game thread's, for the lines the game thread last read. Deferring it to the end of the callback keeps
    /// the fence after every publication (the host still cannot miss work: the game thread clears the signal, fences, then
    /// drains), but pays it once per callback.
    /// </remarks>
    public void BeginTransportCallback() => _callback.Depth++;

    /// <summary>Closes a <see cref="BeginTransportCallback"/> and tells the host about work published inside it (transport thread).</summary>
    public void EndTransportCallback()
    {
        if (--_callback.Depth == 0 && _callback.WorkPending)
        {
            _callback.WorkPending = false;
            NoteWork();
        }
    }

    /// <summary>
    /// <see cref="NoteWork"/> for work the transport thread published: deferred to <see cref="EndTransportCallback"/> while
    /// a callback is open (transport thread only).
    /// </summary>
    public void NoteTransportWork()
    {
        if (_callback.Depth != 0)
        {
            _callback.WorkPending = true;
            return;
        }

        NoteWork();
    }

    /// <summary>
    /// Reserves one receive-ring slot for a message that is still arriving (a stream message), so that publishing it at its
    /// end with <see cref="PublishReserved"/> cannot fail (transport thread).
    /// </summary>
    /// <returns><see langword="false"/> when the ring (counting reservations) is full: apply back-pressure.</returns>
    public bool TryReserveReceive()
    {
        SpscRing<ReceiveEntry> ring = ReceiveRing;
        if (!ring.HasRoomFor(_receiveReserved))
        {
            return false;
        }

        _receiveReserved++;
        NoteRingUse(ring.CachedCount + _receiveReserved);
        return true;
    }

    /// <summary>Publishes a message into a slot reserved with <see cref="TryReserveReceive"/> (transport thread).</summary>
    /// <param name="entry">The message descriptor.</param>
    public void PublishReserved(in ReceiveEntry entry)
    {
        Debug.Assert(_receiveReserved > 0, "no receive reservation");
        _receiveReserved--;
        bool enqueued = ReceiveRing.TryEnqueue(in entry);
        Debug.Assert(enqueued, "a reserved receive slot must be free");
        NoteTransportWork();
    }

    /// <summary>Gives back a reservation that will not be published (transport thread).</summary>
    public void CancelReservation()
    {
        Debug.Assert(_receiveReserved > 0, "no receive reservation");
        _receiveReserved--;
    }

    /// <summary>
    /// Updates the ring's occupancy high-water mark from the producer's own view (transport thread). The consumer's
    /// index is read, and the shared counter written, only when this call suspects a new maximum — which can happen at
    /// most <c>Capacity</c> times in the peer's life — so a received message costs no coherence traffic
    /// (ADR 0008 invariant 5).
    /// </summary>
    /// <param name="used">Queued entries plus reservations as the producer's cached view sees them (an upper bound).</param>
    private void NoteRingUse(int used)
    {
        PeerCounters counters = Counters;
        if (used <= counters.ReceiveRingHighWater)
        {
            return;
        }

        int exact = ReceiveRing.RefreshedCount() + _receiveReserved;
        if (exact > counters.ReceiveRingHighWater)
        {
            counters.ReceiveRingHighWater = exact;
        }
    }

    /// <summary>
    /// Creates the mailboxes of a coalescing keyed channel (engine <see cref="ChannelEngine.Initialize"/>, construction
    /// time). <see cref="QuiclyPeer.Poll"/> dispatches it to the channel's handler; <see cref="QuiclyPeer.Drain"/> takes from it.
    /// </summary>
    /// <param name="channelIndex">Dense channel index.</param>
    /// <param name="keySlots">Key slots (the channel's key table capacity).</param>
    /// <returns>The mailboxes (owned by the core; disposed with it).</returns>
    public ReceiveMailbox CreateMailbox(int channelIndex, int keySlots)
    {
        ReceiveMailbox box = new(_channels[channelIndex].Id, channelIndex, keySlots);
        _mailboxByIndex[channelIndex] = box;
        Array.Resize(ref _mailboxes, _mailboxes.Length + 1);
        _mailboxes[^1] = box;
        return box;
    }

    /// <summary>The mailboxes of a channel, or <see langword="null"/>.</summary>
    /// <param name="channelIndex">Dense channel index.</param>
    public ReceiveMailbox? GetMailbox(int channelIndex) => _mailboxByIndex[channelIndex];

    /// <summary>
    /// Remembers a stream whose receive returned <see cref="ReceiveResult.PendingAfter"/> (transport thread);
    /// <see cref="QuiclyPeer.Poll"/> calls <see cref="ITransport.ResumeStreamReceive"/> for it after draining the ring.
    /// </summary>
    /// <remarks>
    /// The ring is sized for every stream the peer can have open (a live stream pends once until it is resumed), but a
    /// stream that ends while it is held leaves its entry until the game thread's next look, and its end gives the peer the
    /// stream back at once. A peer that resets the streams this end holds and opens new ones can therefore write more
    /// entries than it has streams. The ring grows for that, by doubling, up to <see cref="ReceiveCredit.ListGrowth"/>
    /// times its size, as the credit list does (the rings it replaced stay readable, oldest first). A peer that gets past
    /// that between two Polls is not one of this library's senders (none resets a stream it started on these channels).
    /// </remarks>
    /// <param name="id">The stream.</param>
    /// <param name="length">Payload length of the message the stream waits with (0 when it waits with none).</param>
    /// <returns>
    /// <see langword="false"/> when the stream could not be remembered, so nothing would ever resume it. The caller closes
    /// the connection.
    /// </returns>
    public bool NotePendedStream(TransportStreamId id, int length)
    {
        Counters.StreamReceivePends++;
        PendedStream pended = new() { Id = id, Need = ReceiveBlockSize(length) };
        bool listed = _pendedStreams.TryEnqueue(in pended) || TryEnqueuePendedGrowing(in pended);
        NoteTransportWork();
        return listed;
    }

    /// <summary>
    /// The pended-stream ring is full of entries the game thread has not collected (transport thread): some are of streams
    /// that ended while they were held. Doubles the ring while it is smaller than <see cref="ReceiveCredit.ListGrowth"/>
    /// times what the streams that can be open need.
    /// </summary>
    [MethodImpl(MethodImplOptions.NoInlining)]
    private bool TryEnqueuePendedGrowing(in PendedStream pended)
    {
        long limit = (long)SpscRing<PendedStream>.RoundUpCapacity(PeerStreamCapacity + 2) * ReceiveCredit.ListGrowth;
        SpscRing<PendedStream> current = _pendedStreams;
        if (current.Capacity >= limit)
        {
            return false;
        }

        ReplacePendedStreams((int)Math.Min(limit, 2L * current.Capacity));
        return _pendedStreams.TryEnqueue(in pended);
    }

    /// <summary>
    /// Puts a larger ring in place of the pended-stream ring (transport thread). The ring that is replaced stays allocated
    /// until the peer is disposed and stays readable — the game thread may be reading it, and what it holds is older than
    /// anything the new one will — and it is published before the new one, so whoever sees the new ring sees the old one.
    /// </summary>
    private void ReplacePendedStreams(int capacity)
    {
        SpscRing<PendedStream>[] retired = _retiredPendedStreams ?? [];
        SpscRing<PendedStream>[] grown = new SpscRing<PendedStream>[retired.Length + 1];
        retired.CopyTo(grown, 0);
        grown[^1] = _pendedStreams;
        Volatile.Write(ref _retiredPendedStreams, grown);
        Volatile.Write(ref _pendedStreams, new SpscRing<PendedStream>(capacity));
    }

    /// <summary>What a message of <paramref name="length"/> bytes takes of the receive budget: the smallest pool block that holds it.</summary>
    /// <param name="length">Payload bytes (0 or less: none).</param>
    public int ReceiveBlockSize(int length)
    {
        if (length <= 0)
        {
            return 0;
        }

        ReadOnlySpan<SizeClassDefinition> classes = _allocator.SizeClasses;
        for (int i = 0; i < classes.Length; i++)
        {
            if (classes[i].BlockSize >= length)
            {
                return classes[i].BlockSize;
            }
        }

        return length;
    }

    /// <summary>
    /// Remembers a stream whose receive was held back because its channel is out of credit (transport thread, the engine
    /// answered <see cref="StreamConsume.PendCredit"/>). Unlike <see cref="NotePendedStream"/> it is not resumed by the
    /// next Poll: the game thread resumes it when the application takes messages of the channel, or gives it a handler.
    /// </summary>
    /// <param name="id">The stream.</param>
    /// <param name="channelIndex">Dense index of its channel.</param>
    /// <param name="length">Payload length of the message the stream is held back with.</param>
    /// <returns>
    /// <see langword="false"/> when the stream could not be remembered, so nothing would ever resume it: the peer reset the
    /// streams this end held back and opened new ones, many times over, since the game thread last looked
    /// (<see cref="ReceiveCredit.ListGrowth"/>). The caller closes the connection.
    /// </returns>
    public bool NoteCreditPendedStream(TransportStreamId id, int channelIndex, int length)
    {
        Counters.StreamReceivePends++;
        bool listed = Credit.NotePended(id, channelIndex, length);

        // The Poll this asks for takes the stream off the list; after that a channel that stays out of credit is not work.
        NoteTransportWork();
        return listed;
    }

    /// <summary>
    /// Gives back the credit of a message that was being received when its stream ended (the engine's transport-thread
    /// release of a staged message; also the game thread while a reconnect clears the engines). The streams the channel
    /// holds back may go on now although the application took nothing, so the host is told: the next Poll resumes them.
    /// </summary>
    /// <param name="channelIndex">Dense index of the message's channel.</param>
    /// <param name="leaseBytes">The block size the message was counted with.</param>
    /// <param name="shared">Whether the message was taken while its channel was limited (<see cref="CreditTake.Limited"/>).</param>
    public void ReturnStagedCredit(int channelIndex, int leaseBytes, bool shared)
    {
        Credit.Untake(channelIndex, leaseBytes, shared);
        NoteTransportWork();
    }

    /// <summary>
    /// A stream ended while its receive was held back for credit (transport thread): the game thread must not keep a turn
    /// for it, so the host is told and the next Poll looks at the streams that wait (<see cref="ReceiveCredit.NoteGone"/>).
    /// </summary>
    public void NoteCreditStreamGone()
    {
        Credit.NoteGone();
        NoteTransportWork();
    }

    // ------------------------------------------------------------------ streams (game thread)

    /// <summary>Opens a local stream (game thread).</summary>
    /// <param name="kind">Stream kind.</param>
    /// <param name="context">Context reported by <see cref="ITransportSink.OnStreamStarted"/>.</param>
    /// <param name="priority">Stream priority (<c>channel priority × 257</c>, PROTOCOL.md §4.5).</param>
    /// <param name="id">The stream.</param>
    /// <returns>The transport status.</returns>
    public TransportStatus OpenStream(StreamKind kind, ulong context, ushort priority, out TransportStreamId id)
    {
        ITransport? transport = Transport;
        if (transport is null || _transportClosing)
        {
            id = TransportStreamId.None;
            return TransportStatus.InvalidState;
        }

        return transport.OpenStream(kind, context, priority, out id);
    }

    // ------------------------------------------------------------------ send entries (game thread)

    /// <summary>Allocates a send entry for <paramref name="channel"/> in state <c>Filling</c> (game thread).</summary>
    /// <param name="channel">Channel id (0 = control, 1 = container).</param>
    /// <param name="flags">Initial flags.</param>
    /// <param name="slot">The slot, or -1.</param>
    /// <returns><see langword="false"/> when the table is full (answer <see cref="SendStatus.QueueFull"/>).</returns>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public bool TryAllocateEntry(ushort channel, SendEntryFlags flags, out int slot) =>
        Entries.TryAllocateForPeer(channel, flags, out slot);

    /// <summary>
    /// Makes an entry tracked: allocates its <see cref="SendToken"/> and marks it <see cref="SendEntryFlags.Tracked"/>
    /// (game thread, while <c>Filling</c>). If admission then fails, call <see cref="DiscardEntry"/>, which releases the token.
    /// </summary>
    /// <param name="slot">The entry.</param>
    /// <param name="userContext">The application's <see cref="SendOptions.Context"/>.</param>
    /// <param name="token">The token.</param>
    /// <returns><see langword="false"/> when the completion table is full (answer <see cref="SendStatus.QueueFull"/>).</returns>
    public bool TryTrack(int slot, ulong userContext, out SendToken token)
    {
        if (!Completions.TryAllocate(out token))
        {
            return false;
        }

        _tokens[slot] = token;
        _userContexts[slot] = userContext;
        _entryOfToken[token.Slot] = slot;
        Entries[slot].Flags |= SendEntryFlags.Tracked;
        return true;
    }

    /// <summary>The token of a tracked entry.</summary>
    /// <param name="slot">The entry.</param>
    public SendToken GetToken(int slot) => _tokens[slot];

    /// <summary>The application context of a tracked entry.</summary>
    /// <param name="slot">The entry.</param>
    public ulong GetUserContext(int slot) => _userContexts[slot];

    /// <summary>The live entry of a token, or -1 (game thread).</summary>
    /// <param name="token">A token.</param>
    public int EntryOfToken(SendToken token)
    {
        if (!token.IsValid || (uint)token.Slot >= (uint)_entryOfToken.Length)
        {
            return -1;
        }

        int slot = _entryOfToken[token.Slot];
        return slot >= 0 && Entries.GetState(slot) != SendEntryState.Free && (Entries[slot].Flags & SendEntryFlags.Tracked) != 0 && _tokens[slot] == token ? slot : -1;
    }

    /// <summary>Points the entry's payload segment at a send lease and gives the lease to the entry (released at completion).</summary>
    /// <param name="slot">The entry.</param>
    /// <param name="lease">A send lease (<see cref="TryRentSend"/>).</param>
    /// <param name="length">Payload bytes at the start of the lease.</param>
    public void AttachLease(int slot, in BufferLease lease, int length)
    {
        Entries.Leases[slot] = lease;
        ref SendEntry entry = ref Entries[slot];
        entry.InternalFlags |= SendEntry.InternalHasLease;
        entry.Payload = new TransportSegment(_allocator.GetPointer(in lease), length);
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    internal void AttachLeaseWithPointer(int slot, in BufferLease lease, byte* pointer, int length)
    {
        Entries.Leases[slot] = lease;
        ref SendEntry entry = ref Entries[slot];
        entry.InternalFlags |= SendEntry.InternalHasLease;
        entry.Payload = new TransportSegment(pointer, length);
    }

    /// <summary>Points the entry's payload segment at caller memory (pinned or native; valid until the completion).</summary>
    /// <param name="slot">The entry.</param>
    /// <param name="data">The payload.</param>
    /// <param name="length">Payload bytes.</param>
    public void SetPayload(int slot, byte* data, int length) => Entries[slot].Payload = new TransportSegment(data, length);

    /// <summary>
    /// Takes one reference on a shared payload for the entry (<see cref="QuiclyPeer.SendShared"/>; game thread, while
    /// <c>Filling</c>): <see cref="SharedLeaseTable.Retain"/> now, and exactly one
    /// <see cref="SharedLeaseTable.Release"/> in <see cref="ReleasePayload"/> — when the transport released the payload,
    /// when the entry is discarded, when the session closes, or when the peer is disposed with the send in flight. The
    /// payload segment itself is set by <see cref="SetPayload"/>.
    /// </summary>
    /// <param name="slot">The entry.</param>
    /// <param name="table">The table that counts the lease's references.</param>
    /// <param name="lease">The shared payload.</param>
    public void AttachShared(int slot, SharedLeaseTable table, in SharedLease lease)
    {
        table.Retain(in lease);
        _sharedTables[slot] = table;
        _sharedLeases[slot] = lease;
        Entries[slot].InternalFlags |= SendEntry.InternalHasShared;
    }

    /// <summary>
    /// Publishes the entry and hands it to the transport as one datagram: header segment (when <c>HeaderLength</c> &gt; 0)
    /// plus payload segment (when not empty). Sets <see cref="SendEntryFlags.Datagram"/>. Game thread.
    /// </summary>
    /// <param name="slot">A <c>Filling</c> entry.</param>
    /// <param name="flags">Datagram flags: <c>Priority</c>; <c>CancelOnBlocked</c> only when the transport reports it, and no <c>DelaySend</c> for tick bursts (§7.1).</param>
    /// <returns>
    /// <see cref="TransportStatus.Success"/> (a completion will follow; do not touch the entry until it is drained), or the
    /// failure (no completion follows; the entry is <c>Filling</c> again and still owned by the caller).
    /// </returns>
    public TransportStatus SubmitDatagram(int slot, TransportSendFlags flags)
    {
        ITransport? transport = Transport;
        if (transport is null || _transportClosing)
        {
            return TransportStatus.InvalidState;
        }

        ref SendEntry entry = ref Entries[slot];
        TransportSegment* segments = Entries.GetSegments(slot);
        int count = 2;
        if (entry.HeaderLength == 0)
        {
            segments++;
            count = 1;
        }
        else if (entry.Payload.Length == 0)
        {
            count = 1;
        }

        entry.Flags |= SendEntryFlags.Datagram;
        ulong context = Entries.Contexts[slot];
        Entries.Publish(slot);
        TransportStatus status = transport.SendDatagram(segments, count, context, flags);
        if (status != TransportStatus.Success)
        {
            Unpublish(slot);
        }

        return status;
    }

    /// <summary>
    /// Publishes the entry and hands <paramref name="segments"/> to the transport as one stream send whose context is the
    /// entry's (game thread). The segments must stay valid until the completion (the entry's own pair, or a run from
    /// <see cref="Segments"/>).
    /// </summary>
    /// <param name="stream">The stream.</param>
    /// <param name="segments">Contiguous segment array.</param>
    /// <param name="count">Number of segments.</param>
    /// <param name="slot">The <c>Filling</c> entry whose context the completion carries.</param>
    /// <param name="flags">Stream flags (<c>Start</c>, <c>Fin</c>, <c>Priority</c>; no <c>DelaySend</c> for tick bursts).</param>
    /// <returns>As <see cref="SubmitDatagram"/>.</returns>
    public TransportStatus SubmitStream(TransportStreamId stream, TransportSegment* segments, int count, int slot, TransportSendFlags flags)
    {
        ITransport? transport = Transport;
        if (transport is null || _transportClosing)
        {
            return TransportStatus.InvalidState;
        }

        ulong context = Entries.Contexts[slot];
        Entries.Publish(slot);
        TransportStatus status = transport.SendStream(stream, segments, count, context, flags);
        if (status != TransportStatus.Success)
        {
            Unpublish(slot);
        }

        return status;
    }

    private void Unpublish(int slot)
    {
        // No completion follows a failed send call, so the entry is still ours.
        bool reverted = Entries.TryTransition(slot, SendEntryState.InFlight, SendEntryState.Filling);
        Debug.Assert(reverted, "a rejected send must leave the entry in flight");
    }

    /// <summary>Completes one stage of a tracked entry's token (game thread). Ignored for untracked entries.</summary>
    /// <param name="slot">The entry.</param>
    /// <param name="stage">The stage.</param>
    /// <param name="status">The status known now (<see cref="DeliveryStatus.Pending"/> keeps the current one).</param>
    public void CompleteStage(int slot, CompletionStage stage, DeliveryStatus status)
    {
        if ((Entries[slot].Flags & SendEntryFlags.Tracked) != 0)
        {
            Completions.Complete(_tokens[slot], stage, status);
        }
    }

    /// <summary>
    /// Finishes an entry (game thread): completes both stages of its token with <paramref name="status"/> (stages already
    /// completed are unaffected), releases its payload lease or pin, and frees the slot. Accepts an entry in any state:
    /// <c>Completed</c> (the normal case), <c>InFlight</c> (a gather member covered by another entry's completion) or
    /// <c>Filling</c> (never submitted).
    /// </summary>
    /// <param name="slot">The entry.</param>
    /// <param name="status">The final delivery status.</param>
    public void CompleteEntry(int slot, DeliveryStatus status)
    {
        if ((Entries[slot].Flags & SendEntryFlags.Tracked) != 0)
        {
            SendToken token = _tokens[slot];
            _tokens[slot] = default;
            Completions.Complete(token, CompletionStage.BufferReleased, status);
            Completions.Complete(token, CompletionStage.RemoteAccepted, status);
        }

        ReleasePayload(slot);
        RetireEntry(slot);
    }

    /// <summary>Unwinds an entry that was never submitted (game thread): releases its token (Canceled), payload and slot.</summary>
    /// <param name="slot">A <c>Filling</c> entry.</param>
    public void DiscardEntry(int slot)
    {
        if ((Entries[slot].Flags & SendEntryFlags.Tracked) != 0)
        {
            SendToken token = _tokens[slot];
            _tokens[slot] = default;
            Completions.Release(token);
        }

        ReleasePayload(slot);
        RetireEntry(slot);
    }

    /// <summary>
    /// Returns the entry's payload lease, frees its pin handle and drops its shared reference, if any (game thread).
    /// Idempotent: each of the three is cleared as it is released, so a <c>Sent</c> notice followed by the final completion
    /// releases the shared payload exactly once.
    /// </summary>
    /// <param name="slot">The entry.</param>
    public void ReleasePayload(int slot)
    {
        SendEntry* entry = Entries.Entries.Pointer + slot;
        byte internalFlags = entry->InternalFlags;
        if ((internalFlags & SendEntry.InternalHasLease) != 0)
        {
            entry->InternalFlags = (byte)(internalFlags & ~SendEntry.InternalHasLease);
            ReturnSend(in Entries.Leases.Pointer[slot]);
        }

        nint pin = Entries.PinHandles[slot];
        if (pin != 0)
        {
            ReleasePinSlow(slot, entry, pin);
        }

        if ((internalFlags & SendEntry.InternalHasShared) != 0)
        {
            ReleaseSharedSlow(slot, entry);
        }
    }

    /// <summary>
    /// Fast release for entries committed through <see cref="EnginePayload.Commit"/> whose send lease (if any) has
    /// already been detached into a batched <c>ReturnMany</c> run: checks only the already-hot <see cref="SendEntry"/>
    /// flags and touches cold <see cref="SendEntryTable.PinHandles"/> / <c>_sharedTables</c> arrays only when set.
    /// </summary>
    [MethodImpl(MethodImplOptions.NoInlining)]
    internal void ReleaseCommittedNonLeasePayload(int slot)
    {
        SendEntry* entry = Entries.Entries.Pointer + slot;
        if ((entry->Flags & SendEntryFlags.Pinned) != 0)
        {
            nint pin = Entries.PinHandles[slot];
            if (pin != 0)
            {
                ReleasePinSlow(slot, entry, pin);
            }
            else
            {
                entry->Flags &= ~SendEntryFlags.Pinned;
            }
        }

        if ((entry->InternalFlags & SendEntry.InternalHasShared) != 0)
        {
            ReleaseSharedSlow(slot, entry);
        }
    }

    [MethodImpl(MethodImplOptions.NoInlining)]
    private void ReleasePinSlow(int slot, SendEntry* entry, nint pin)
    {
        Entries.PinHandles[slot] = 0;
        entry->Flags &= ~SendEntryFlags.Pinned;
        GCHandle.FromIntPtr(pin).Free();
    }

    [MethodImpl(MethodImplOptions.NoInlining)]
    private void ReleaseSharedSlow(int slot, SendEntry* entry)
    {
        entry->InternalFlags &= unchecked((byte)~SendEntry.InternalHasShared);
        SharedLeaseTable? shared = _sharedTables[slot];
        if (shared is not null)
        {
            SharedLease sharedLease = _sharedLeases[slot];
            _sharedTables[slot] = null;
            _sharedLeases[slot] = default;
            shared.Release(in sharedLease);
        }
    }

    private void RetireEntry(int slot)
    {
        switch (Entries.GetState(slot))
        {
            case SendEntryState.Filling:
                Entries.Discard(slot);
                break;
            case SendEntryState.InFlight:
            case SendEntryState.Cancelling:
                if (!Entries.TryTransition(slot, SendEntryState.InFlight, SendEntryState.Completed))
                {
                    Entries.TryTransition(slot, SendEntryState.Cancelling, SendEntryState.Completed);
                }

                Entries.Free(slot);
                break;
            case SendEntryState.Completed:
                Entries.Free(slot);
                break;
        }
    }

    /// <summary>
    /// Completion routing for packed-container entries (channel 1, game thread): the packer's fan-out to the member entries
    /// (<see cref="DatagramPacker.OnContainerCompleted"/>).
    /// </summary>
    /// <param name="slot">The container entry.</param>
    /// <param name="completion">The completion.</param>
    public void OnContainerCompleted(int slot, in CompletionEntry completion) => Packer.OnContainerCompleted(slot, in completion);

    /// <summary>
    /// Default delivery status of a datagram's final send state (PROTOCOL.md §4.3). An acknowledgement is
    /// <see cref="DeliveryStatus.Delivered"/>; <see cref="DatagramSendState.Sent"/> is final only on a carrier that
    /// reports no per-datagram states (<see cref="DatagramStatesReported"/> false: WebTransport/browser, MsQuic without
    /// the capability), and such a send completes <see cref="DeliveryStatus.Sent"/> — the datagram reached the network
    /// and nothing more will ever be known about it, so it is never reported as delivered.
    /// </summary>
    /// <param name="state">A final state (or Sent when the transport does not report states).</param>
    /// <returns>The status (<see cref="DeliveryStatus.Disconnected"/> for a cancellation caused by the connection closing).</returns>
    public DeliveryStatus MapDatagramState(DatagramSendState state) => state switch
    {
        DatagramSendState.Acknowledged or DatagramSendState.AcknowledgedSpurious => DeliveryStatus.Delivered,
        DatagramSendState.Sent => DeliveryStatus.Sent,
        DatagramSendState.LostDiscarded => DeliveryStatus.Lost,
        _ => _transportClosing ? DeliveryStatus.Disconnected : DeliveryStatus.Expired,
    };

    /// <summary>Default delivery status of a stream send completion.</summary>
    /// <param name="canceled">The send was canceled.</param>
    /// <returns>The status.</returns>
    public DeliveryStatus MapStreamCompletion(bool canceled) =>
        !canceled ? DeliveryStatus.Delivered : _transportClosing ? DeliveryStatus.Disconnected : DeliveryStatus.Failed;

    // ------------------------------------------------------------------ transport completions (transport thread)

    /// <summary>
    /// A datagram send state (transport thread): validates the generation-tagged context, moves the entry to
    /// <c>Completed</c> on a final state and pushes the completion (and, for tracked/container entries, the early Sent
    /// notice) into the completion ring. In <see cref="Session.CompletionMode.ThreadPool"/> mode a tracked entry's token is
    /// also signalled here (unless <see cref="SendEntryFlags.EngineCompletes"/>).
    /// </summary>
    /// <param name="context">The entry context.</param>
    /// <param name="state">The reported state.</param>
    public void OnTransportDatagramState(ulong context, DatagramSendState state)
    {
        bool final = state.IsFinal() || (state == DatagramSendState.Sent && !_datagramStatesReported);
        if (!final)
        {
            if (state != DatagramSendState.Sent)
            {
                return; // LostSuspect: engines act on the final state
            }

            if (!Entries.TryResolveContext(context, out int sentSlot))
            {
                Counters.StaleCompletions++;
                return;
            }

            // Every datagram entry gets the notice: the payload block is released at Sent (ADR 0008 invariant 1,
            // ARCHITECTURE.md §2.1), tracked or not, and the ring holds two items per entry.
            SendEntryFlags flags = Entries[sentSlot].Flags;
            if (_signalFromTransport && (flags & (SendEntryFlags.Tracked | SendEntryFlags.Container | SendEntryFlags.EngineCompletes)) == SendEntryFlags.Tracked)
            {
                Completions.Complete(_tokens[sentSlot], CompletionStage.BufferReleased, DeliveryStatus.Pending);
            }

            PushCompletion(new CompletionEntry
            {
                Slot = sentSlot,
                Generation = (uint)(context >> 32),
                Kind = CompletionKind.Datagram,
                DatagramState = state,
            });
            return;
        }

        if (!TryComplete(context, out int slot))
        {
            return;
        }

        if (_signalFromTransport)
        {
            SignalFinal(slot, MapDatagramState(state));
        }

        PushCompletion(new CompletionEntry
        {
            Slot = slot,
            Generation = (uint)(context >> 32),
            Kind = CompletionKind.Datagram,
            DatagramState = state,
            Canceled = state == DatagramSendState.Canceled,
            Final = true,
        });
    }

    /// <summary>A stream send completion (transport thread); see <see cref="OnTransportDatagramState"/>.</summary>
    /// <param name="context">The entry context.</param>
    /// <param name="canceled">The data was not delivered.</param>
    public void OnTransportStreamCompleted(ulong context, bool canceled)
    {
        if (!TryComplete(context, out int slot))
        {
            return;
        }

        if (_signalFromTransport)
        {
            SignalFinal(slot, MapStreamCompletion(canceled));
        }

        PushCompletion(new CompletionEntry
        {
            Slot = slot,
            Generation = (uint)(context >> 32),
            Kind = CompletionKind.Stream,
            Canceled = canceled,
            Final = true,
        });
    }

    private bool TryComplete(ulong context, out int slot)
    {
        if (Entries.TryTransitionContext(context, SendEntryState.InFlight, SendEntryState.Completed, out slot)
            || Entries.TryTransitionContext(context, SendEntryState.Cancelling, SendEntryState.Completed, out slot))
        {
            return true;
        }

        Counters.StaleCompletions++;
        return false;
    }

    private void SignalFinal(int slot, DeliveryStatus status)
    {
        if ((Entries[slot].Flags & (SendEntryFlags.Tracked | SendEntryFlags.Container | SendEntryFlags.EngineCompletes)) == SendEntryFlags.Tracked)
        {
            SendToken token = _tokens[slot];
            Completions.Complete(token, CompletionStage.BufferReleased, status);
            Completions.Complete(token, CompletionStage.RemoteAccepted, status);
        }
    }

    private void PushCompletion(in CompletionEntry completion)
    {
        if (!CompletionRing.TryEnqueue(in completion))
        {
            // Cannot happen: at most two items per entry (one Sent notice, one final completion) and the ring holds
            // two per entry.
            Counters.CallbackFaults++;
        }

        NoteTransportWork();
    }

    // ------------------------------------------------------------------ reconnect (game thread)

    /// <summary>
    /// Clears everything bound to the transport that was lost, before <see cref="QuiclyPeer.Reconnect"/> attaches a new one
    /// (game thread, while no transport callback can arrive: the old transport reported its close and the new one is not
    /// attached yet). The engines forget their streams (<see cref="ChannelEngine.OnReconnecting"/>), any send entry still
    /// allocated completes <see cref="DeliveryStatus.Disconnected"/> and frees its slot, the hand-off rings, the container
    /// packer and the segment arena are emptied, and admission, the datagram capabilities and a client's session message cap
    /// go back to their pre-handshake values. Kept: the channel table, the engines themselves, every counter, the send and
    /// receive budgets and <see cref="Epoch"/> — the epoch is what the resumed Hello presents as <c>LastEpoch</c>
    /// (PROTOCOL.md §4.1).
    /// </summary>
    public void ResetForReconnect()
    {
        foreach (ChannelEngine engine in _activeEngines)
        {
            engine.OnReconnecting();
        }

        AbandonEntries();
        // Every entry is gone, so no deadline waits for a pass (a stale bit would be harmless; this keeps the state exact).
        _expiryPending.Clear();
        _expiryWordHigh = -1;
        _expiryWordLow = int.MaxValue;
        while (CompletionRing.TryDequeue(out _))
        {
        }

        while (PendedStreams.TryDequeue(out _))
        {
        }

        if (RetiredPendedStreams is { } retiredPended)
        {
            foreach (SpscRing<PendedStream> ring in retiredPended)
            {
                while (ring.TryDequeue(out _))
                {
                }
            }
        }

        // After the engines gave back what a half-received message had taken: the counts start over with the connection.
        Credit.Reset();
        _localHead = 0;
        _localTail = 0;
        _localCount = 0;
        Transport = null;
        _transportClosing = false;
        _transportClosed = false;
        _admitted = false;
        _datagramCapabilityKnown = false;
        _datagramsEnabled = false;
        _datagramStatesReported = false;
        _cancelOnBlocked = false;
        _maxDatagramPayload = 0;
        _closeRequest = 0;
        _receiveReserved = 0;
        _callback = default;
        CurrentSenderTick = 0;
        if (Role == PeerRole.Client)
        {
            // Learned again from the resumed HelloAck; a server keeps the cap from its own options.
            SessionMaxMessageSize = 0;
        }

        Streams.Clear();
        Packer.Reset();
        Segments.Reset();
    }

    /// <summary>
    /// Completes every send entry still allocated <see cref="DeliveryStatus.Disconnected"/> and frees its slot: what the
    /// lost connection left behind after its engines finished their own queues (a Close frame whose completion never came,
    /// a container of a refused pass). Game thread.
    /// </summary>
    private void AbandonEntries()
    {
        for (int slot = 0; slot < Entries.Capacity; slot++)
        {
            if (Entries.GetState(slot) != SendEntryState.Free)
            {
                CompleteEntry(slot, DeliveryStatus.Disconnected);
            }
        }
    }

    // ------------------------------------------------------------------ teardown

    /// <summary>
    /// Frees everything (after the transport can no longer call back): engines, mailboxes and queued receive leases,
    /// payloads of entries still allocated, native tables, and the private allocator. Idempotent.
    /// </summary>
    public void Dispose()
    {
        if (_disposed)
        {
            return;
        }

        _disposed = true;
        foreach (ChannelEngine engine in _activeEngines)
        {
            engine.Dispose();
        }

        foreach (ReceiveMailbox box in _mailboxes)
        {
            box.ReleaseAll(this);
            box.Dispose();
        }

        while (ReceiveRing.TryDequeue(out ReceiveEntry entry))
        {
            ReturnReceive(in entry.Lease);
        }

        Packer.ReturnCopied();
        for (int slot = 0; slot < Entries.Capacity; slot++)
        {
            if (Entries.GetState(slot) != SendEntryState.Free)
            {
                ReleasePayload(slot);
            }
        }

        Entries.Dispose();
        Segments.Dispose();
        ReceiveRing.Dispose();
        CompletionRing.Dispose();
        PendedStreams.Dispose();
        if (_retiredPendedStreams is not null)
        {
            foreach (SpscRing<PendedStream> retired in _retiredPendedStreams)
            {
                retired.Dispose();
            }
        }

        Credit.Dispose();
        Completions.Dispose();
        _tokens.Dispose();
        _stamps.Dispose();
        _expiryPending.Dispose();
        _userContexts.Dispose();
        _sendCounters.Dispose();
        _sendOutcomes.Dispose();
        _recvCounters.Dispose();
        if (_ownsAllocator)
        {
            _allocator.Dispose();
        }
    }

    /// <summary>Transport-thread state of <see cref="BeginTransportCallback"/>, padded off every game-thread line.</summary>
    [StructLayout(LayoutKind.Explicit, Size = CacheLine.Stride * 2)]
    private struct TransportCallbackState
    {
        /// <summary>Open callbacks (re-entrant nesting).</summary>
        [FieldOffset(CacheLine.Stride)] public int Depth;

        /// <summary>Work was published inside the open callback and the host was not told yet.</summary>
        [FieldOffset(CacheLine.Stride + 4)] public bool WorkPending;
    }
}

/// <summary>A stream held back for the receive ring or the receive budget (<see cref="PeerCore.NotePendedStream"/>).</summary>
[StructLayout(LayoutKind.Sequential)]
internal struct PendedStream
{
    /// <summary>The stream.</summary>
    public TransportStreamId Id;

    /// <summary>
    /// Block bytes of the message the stream waits with (0 for none): what it will take of the receive budget when it is
    /// resumed, which <see cref="QuiclyPeer.Poll"/> uses to resume no more streams than the budget can take.
    /// </summary>
    public int Need;
}
