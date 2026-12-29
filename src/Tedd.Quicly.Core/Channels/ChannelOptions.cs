namespace Tedd.Quicly.Core.Channels;

/// <summary>
/// Optional settings of one channel, filled in by the <c>configure</c> callback of
/// <see cref="ChannelTableBuilder.Add(int, string, ChannelMode, Action{ChannelOptions}?)"/>. A property left at
/// <see langword="null"/> takes the mode-dependent default of PROTOCOL.md §1/§4.5/§7; everything is validated by
/// <see cref="ChannelTableBuilder.Build"/>.
/// </summary>
public sealed class ChannelOptions
{
    /// <summary>Messages carry a key. Default: <see langword="true"/> for <see cref="ChannelMode.ReliableLatest"/>, otherwise <see langword="false"/>.</summary>
    public bool? Keyed { get; set; }

    /// <summary>Sequence width, 16 or 32. Default: 32 for keyed channels (and always for ReliableLatest), 16 for unkeyed ones.</summary>
    public byte? SequenceBits { get; set; }

    /// <summary>Unreliable messages larger than one datagram are fragmented (modes 0 and 1 only).</summary>
    public bool Fragmentation { get; set; }

    /// <summary>Payload compression codec.</summary>
    public ChannelCompression Compression { get; set; }

    /// <summary>Frames carry a request id and a response flag (ReliableOrdered only).</summary>
    public bool RequestResponse { get; set; }

    /// <summary>Receiver delivers only the newest queued version per key. Default: on for ReliableLatest (mandatory), off otherwise.</summary>
    public bool? CoalesceOnReceive { get; set; }

    /// <summary>Scheduling priority, 0 (lowest) … 255 (highest). Default 128.</summary>
    public byte Priority { get; set; } = ChannelDefinition.DefaultPriority;

    /// <summary>Largest raw payload in bytes. Default 1 200 (unreliable), 64 KiB (reliable), 16 MiB (Bulk).</summary>
    public int? MaxMessageSize { get; set; }

    /// <summary>Per-channel send queue limit in bytes; 0 (the default) means only the peer's send budget applies.</summary>
    public int? QueueLimitBytes { get; set; }

    /// <summary>
    /// Send expiry in microseconds; 0 = never. Default 0 except UnreliableSequenced, whose default is
    /// <see cref="ChannelDefinition.ExpiryTwiceFlushInterval"/>.
    /// </summary>
    /// <remarks>
    /// The expiry is the longest the scheduler may hold a message back (the send cap, datagrams unavailable, a blocked
    /// stream, the group interval), not the message's age since the send call: it is counted from the first scheduler pass
    /// after the send — the next Flush, or an Immediate send's own pass — and that pass never expires the message
    /// (PROTOCOL.md §4.5). A long frame or a slow server tick between the send and the Flush does not count against it.
    /// </remarks>
    public long? ExpiryMicros { get; set; }

    /// <summary>Keys per channel per peer. Default 4 096 (or max key + 1 for a dense key space).</summary>
    public int? MaxKeys { get; set; }

    /// <summary>Concurrent reassemblies per channel. Default 16.</summary>
    public int? MaxReassemblies { get; set; }

    /// <summary>Concurrent peer streams per channel. Default 8 (ReliableUnordered), 4 (ReliableLatest), 2 (Bulk), 1 (ReliableOrdered), 0 otherwise.</summary>
    public int? MaxGroups { get; set; }

    /// <summary>Bytes admitted into one group stream. Default 64 KiB.</summary>
    public int? GroupMaxBytes { get; set; }

    /// <summary>How per-key state is indexed. Default <see cref="KeySpace.Hashed"/>.</summary>
    public KeySpace KeySpace { get; set; }

    /// <summary>Payloads shorter than this are always sent uncompressed. Default 64.</summary>
    public int? MinCompressSize { get; set; }

    /// <summary>
    /// Sender-local flush window in microseconds; 0 (the default) transmits buffered sends only on an explicit
    /// <see cref="Session.QuiclyPeer.Flush"/>. When positive, the first buffered or <see cref="Session.SendMode.Windowed"/>
    /// send entering an empty channel queue arms <see cref="Session.QuiclyPeer.NextFlushDeadlineMicros"/> for
    /// <c>now + FlushWindowMicros</c> (not part of the wire table hash).
    /// </summary>
    public long FlushWindowMicros { get; set; }

    /// <summary>
    /// When <see langword="true"/>, an <see cref="Session.SendMode.Immediate"/> send on another channel — or a deadline-driven
    /// <see cref="Session.QuiclyPeer.FlushDue"/> before this channel's window elapses — does not prematurely flush this
    /// channel's cached queue, allowing coalescing and batching to accumulate for the full window. An explicit
    /// <see cref="Session.QuiclyPeer.Flush"/>, an <see cref="Session.SendMode.Immediate"/> send on this channel, or
    /// <see cref="AutoFlushOnFull"/> still transmits it immediately. Default <see langword="false"/> (opportunistic
    /// piggybacking; not part of the wire table hash).
    /// </summary>
    public bool HoldUntilFlushWindow { get; set; }

    /// <summary>
    /// Sender-side coalescing per key: admitting a newer message for a key that already has an unsent message queued on this
    /// channel replaces the older queued message (<see cref="Threading.DeliveryStatus.Superseded"/>) instead of transmitting
    /// both. Always <see langword="true"/> for <see cref="ChannelMode.ReliableLatest"/>; opt-in (<see langword="false"/> by
    /// default) for keyed <see cref="ChannelMode.UnreliableSequenced"/> channels. Requires <see cref="Keyed"/> (not part of
    /// the wire table hash).
    /// </summary>
    public bool? CoalesceOnSend { get; set; }

    /// <summary>
    /// When <see langword="true"/>, admitting a buffered or windowed message that fills a transmission unit automatically
    /// flushes this channel without waiting for the flush window or an explicit <see cref="Session.QuiclyPeer.Flush"/>:
    /// reaching <see cref="AutoFlushBytes"/> (or the current max datagram payload for datagram modes, <see cref="GroupMaxBytes"/>
    /// when a group seals for <see cref="ChannelMode.ReliableUnordered"/>, or 4 KiB for <see cref="ChannelMode.ReliableOrdered"/>).
    /// Default <see langword="false"/> (not part of the wire table hash).
    /// </summary>
    public bool AutoFlushOnFull { get; set; }

    /// <summary>
    /// Optional byte threshold for <see cref="AutoFlushOnFull"/> (0 or <see langword="null"/> uses the mode default:
    /// current max datagram payload for datagrams, <see cref="GroupMaxBytes"/> for group streams, 4 KiB for ordered streams).
    /// Not part of the wire table hash.
    /// </summary>
    public int? AutoFlushBytes { get; set; }

    /// <summary>
    /// When <see langword="true"/>, <see cref="ExpiryMicros"/> (and <see cref="Session.SendOptions.ExpiryMicros"/>) is counted
    /// from the <c>Send*</c> call itself rather than from the first scheduler pass after admission. Default <see langword="false"/>
    /// (PROTOCOL.md §4.5 first-pass anchor; not part of the wire table hash).
    /// </summary>
    public bool ExpiryFromSend { get; set; }

    /// <summary>
    /// Per-channel override of <see cref="Session.PeerOptions.DropWhenBlocked"/> for unreliable datagram channels
    /// (<see langword="null"/> inherits the peer option; not part of the wire table hash).
    /// </summary>
    public bool? DropWhenBlocked { get; set; }
}
