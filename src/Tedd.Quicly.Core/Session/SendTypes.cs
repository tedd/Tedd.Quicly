using Tedd.Quicly.Core.Threading;

namespace Tedd.Quicly.Core.Session;

/// <summary>Addresses a send: the channel and, for keyed channels, the key.</summary>
/// <param name="Channel">Application channel id (2 … 16383) from the peer's <see cref="Channels.ChannelTable"/>.</param>
/// <param name="Key">Key of the message on keyed channels (at most 2^62 − 1); ignored otherwise.</param>
public readonly record struct SendHeader(ushort Channel, ulong Key = 0);

/// <summary>When an admitted message becomes eligible for transmission (PROTOCOL.md §4.5).</summary>
public enum SendMode : byte
{
    /// <summary>Transmitted by the next <see cref="QuiclyPeer.Flush"/> (or when the channel's flush window or full threshold fires).</summary>
    Buffered = 0,

    /// <summary>Eligible now, together with whatever is already eligible for the peer; bypasses the batching delay.</summary>
    Immediate = 1,

    /// <summary>
    /// Cached for batching/coalescing and guaranteed to become eligible for transmission within a bounded time window
    /// (<see cref="SendOptions.MaxDelayMicros"/>, falling back to <see cref="Channels.ChannelDefinition.FlushWindowMicros"/>
    /// or <see cref="PeerOptions.FlushInterval"/>). Arms <see cref="QuiclyPeer.NextFlushDeadlineMicros"/> automatically.
    /// </summary>
    Windowed = 2,
}

/// <summary>Per-send options. The default value is a buffered, untracked send with the channel's own expiry.</summary>
public readonly struct SendOptions
{
    /// <summary>Buffered (default), immediate, or time-windowed.</summary>
    public SendMode Mode { get; init; }

    /// <summary>Allocate a <see cref="SendToken"/> so completion stages can be awaited (<see cref="QuiclyPeer.WaitAsync"/>).</summary>
    public bool Track { get; init; }

    /// <summary>Opaque application value carried with the send (reported with its completion).</summary>
    public ulong Context { get; init; }

    /// <summary>
    /// Expiry in microseconds; 0 = the channel's default (PROTOCOL.md §4.5). Unless <see cref="ExpiryFromSend"/> (or
    /// <see cref="Channels.ChannelDefinition.ExpiryFromSend"/>) is <see langword="true"/>, this is the longest the scheduler
    /// may hold the message back from its first scheduler pass; when <see cref="ExpiryFromSend"/> is <see langword="true"/>,
    /// it counts from this send call.
    /// </summary>
    public long ExpiryMicros { get; init; }

    /// <summary>
    /// Maximum batching delay in microseconds from this send call before the channel must be flushed (0 = use the channel's
    /// <see cref="Channels.ChannelDefinition.FlushWindowMicros"/>, or <see cref="PeerOptions.FlushInterval"/> when
    /// <see cref="Mode"/> is <see cref="SendMode.Windowed"/>). Setting a positive value arms or tightens
    /// <see cref="QuiclyPeer.NextFlushDeadlineMicros"/>.
    /// </summary>
    public long MaxDelayMicros { get; init; }

    /// <summary>
    /// When <see langword="true"/>, <see cref="ExpiryMicros"/> (or the channel default expiry) is counted from the moment
    /// this send is admitted rather than from the first scheduler pass after admission.
    /// </summary>
    public bool ExpiryFromSend { get; init; }

    /// <summary>
    /// Optional per-send override of <see cref="PeerOptions.DropWhenBlocked"/> and
    /// <see cref="Channels.ChannelDefinition.DropWhenBlocked"/> for unreliable datagrams (<see langword="null"/> inherits).
    /// </summary>
    public bool? DropWhenBlocked { get; init; }

    /// <summary>Options for an immediate, untracked send.</summary>
    public static SendOptions Immediate => new() { Mode = SendMode.Immediate };

    /// <summary>Options for an immediate, tracked send.</summary>
    public static SendOptions ImmediateTracked => new() { Mode = SendMode.Immediate, Track = true };

    /// <summary>Options for a buffered, tracked send.</summary>
    public static SendOptions Tracked => new() { Track = true };

    /// <summary>Options for a time-windowed send that must be transmitted within <paramref name="maxDelayMicros"/> microseconds.</summary>
    /// <param name="maxDelayMicros">Maximum batching delay in microseconds (must be ≥ 0).</param>
    public static SendOptions Windowed(long maxDelayMicros)
    {
        ArgumentOutOfRangeException.ThrowIfNegative(maxDelayMicros);
        return new SendOptions { Mode = SendMode.Windowed, MaxDelayMicros = maxDelayMicros };
    }

    /// <summary>Options for a time-windowed send that must be transmitted within <paramref name="maxDelay"/>.</summary>
    /// <param name="maxDelay">Maximum batching delay (must not be negative).</param>
    public static SendOptions Windowed(TimeSpan maxDelay)
    {
        ArgumentOutOfRangeException.ThrowIfLessThan(maxDelay, TimeSpan.Zero);
        return new SendOptions { Mode = SendMode.Windowed, MaxDelayMicros = PeerOptions.ToMicros(maxDelay) };
    }
}

/// <summary>Outcome of a send call.</summary>
/// <param name="Status">Whether the message was admitted, and why not otherwise.</param>
/// <param name="Token">The completion token of a tracked, admitted send; <see langword="default"/> otherwise.</param>
public readonly record struct SendResult(SendStatus Status, SendToken Token)
{
    /// <summary>True when <see cref="Status"/> is <see cref="SendStatus.Admitted"/>.</summary>
    public bool IsAdmitted => Status == SendStatus.Admitted;

    internal static SendResult Rejected(SendStatus status) => new(status, default);
}

/// <summary>Why a send was or was not admitted. Rejections are counters in the channel's statistics, never exceptions.</summary>
public enum SendStatus : byte
{
    /// <summary>The message was accepted; the library owns the payload (or its copy) until the completion.</summary>
    Admitted = 0,

    /// <summary>The channel queue, the send table or the completion table is full; retry after completions were polled.</summary>
    QueueFull = 1,

    /// <summary>The payload exceeds the channel's effective maximum message size.</summary>
    TooLarge = 2,

    /// <summary>No payload buffer is available (the peer's send budget or the pool is exhausted).</summary>
    OutOfBuffers = 3,

    /// <summary>The channel's stream failed or was closed for the rest of the epoch.</summary>
    ChannelClosed = 4,

    /// <summary>The peer is not <see cref="PeerState.Connected"/>.</summary>
    NotConnected = 5,

    /// <summary>The channel's key table is full.</summary>
    KeyTableFull = 6,

    /// <summary>The channel id is not in the channel table.</summary>
    InvalidChannel = 7,

    /// <summary>The operation is not supported for this channel's mode (or not implemented yet).</summary>
    NotSupported = 8,
}
