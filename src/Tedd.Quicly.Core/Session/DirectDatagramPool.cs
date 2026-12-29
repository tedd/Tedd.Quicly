using System.Runtime.CompilerServices;
using Tedd.Quicly.Core.Channels;
using Tedd.Quicly.Core.Framing;
using Tedd.Quicly.Core.State;
using Tedd.Quicly.Core.Transport;

namespace Tedd.Quicly.Core.Session;

/// <summary>
/// Lock-free, thread-safe fixed native buffer pool for immediate, zero-hop <see cref="ChannelMode.UnreliableUnordered"/>
/// datagram sends from any thread — including inline inside a <see cref="TransportMessageHandler"/> on the transport
/// callback thread (<see cref="QuiclyPeer.TrySendDatagramDirect"/>).
/// </summary>
/// <remarks>
/// Contexts are <c>(generation &lt;&lt; 32) | 0x4000_0000 | slot</c>, disjoint from send-entry contexts and from
/// <see cref="TransportControlPool"/> (<c>0x8000_0000</c>). Buffers and segments stay pinned in native memory until the
/// final datagram state (or <c>Sent</c> when the transport does not report states), and re-entrant completions delivered
/// inside <see cref="ITransport.SendDatagram"/> are handled idempotently (ADR 0008 invariants 1, 2 and 7).
/// </remarks>
internal sealed unsafe class DirectDatagramPool : IDisposable
{
    /// <summary>Number of concurrent direct datagrams in flight per peer.</summary>
    public const int SlotCount = 32;

    /// <summary>Bytes per native buffer (covers standard QUIC datagram MTU payloads).</summary>
    public const int SlotBytes = 1536;

    /// <summary>Tag bit in the low half of a direct pool context (disjoint from <see cref="TransportControlPool.ContextTag"/>).</summary>
    public const uint ContextTag = 0x4000_0000;

    private readonly NativeArray<byte> _buffers = new(SlotCount * SlotBytes);
    private readonly NativeArray<TransportSegment> _segments = new(SlotCount);
    private readonly uint[] _generation = new uint[SlotCount];
    // 0 = free, 1 = claimed/in-flight (owned by caller until published, then released by transport callback on generation match).
    private readonly int[] _busy = new int[SlotCount];
    private int _cursor;

    /// <summary>True for a context produced by this pool.</summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public static bool IsDirectContext(ulong context) => ((uint)context & ContextTag) != 0;

    /// <summary>
    /// Encodes a single <see cref="ChannelMode.UnreliableUnordered"/> message into a claimed native slot and submits it
    /// immediately to <paramref name="transport"/>. Safe from any thread; zero GC allocations.
    /// </summary>
    public SendStatus TrySend(
        ITransport transport,
        ChannelDefinition channel,
        ulong key,
        ReadOnlySpan<byte> payload,
        int maxPayload,
        TransportSendFlags flags,
        out int wireBytes)
    {
        wireBytes = 0;
        MessageHeader header = default;
        header.Channel = channel.Id;
        header.Key = channel.Keyed ? key : 0;
        header.FragCount = 1;
        header.RawLength = 0; // direct path sends uncompressed
        int headerLength = DatagramFraming.GetHeaderLength(channel, in header);
        int totalLength = headerLength + payload.Length;
        if (totalLength > maxPayload || totalLength > SlotBytes)
        {
            return SendStatus.TooLarge;
        }

        int start = (int)((uint)Interlocked.Increment(ref _cursor) & (SlotCount - 1));
        for (int probe = 0; probe < SlotCount; probe++)
        {
            int slot = (start + probe) & (SlotCount - 1);
            if (Interlocked.CompareExchange(ref _busy[slot], 1, 0) != 0)
            {
                continue;
            }

            uint generation = Volatile.Read(ref _generation[slot]) + 1;
            if (generation == 0)
            {
                generation = 1;
            }

            Volatile.Write(ref _generation[slot], generation);
            byte* buffer = _buffers.Pointer + (slot * SlotBytes);
            Span<byte> dst = new(buffer, SlotBytes);
            int written = DatagramFraming.WriteHeader(dst, channel, in header);
            if (!payload.IsEmpty)
            {
                payload.CopyTo(dst.Slice(written));
            }

            _segments.Pointer[slot] = new TransportSegment(buffer, totalLength);
            ulong context = ((ulong)generation << 32) | ContextTag | (uint)slot;
            TransportStatus status = transport.SendDatagram(_segments.Pointer + slot, 1, context, flags);
            if (status == TransportStatus.Success)
            {
                wireBytes = totalLength;
                return SendStatus.Admitted;
            }

            // No completion follows a refused send.
            Release(context);
            return status switch
            {
                TransportStatus.TooLarge => SendStatus.TooLarge,
                TransportStatus.InvalidState => SendStatus.NotConnected,
                TransportStatus.OutOfMemory => SendStatus.OutOfBuffers,
                _ => SendStatus.QueueFull,
            };
        }

        return SendStatus.OutOfBuffers;
    }

    /// <summary>Releases the slot of <paramref name="context"/> if it still holds that generation. Any thread; idempotent.</summary>
    public void Release(ulong context)
    {
        int slot = (int)((uint)context & ~ContextTag);
        if ((uint)slot >= SlotCount)
        {
            return;
        }

        if (Volatile.Read(ref _generation[slot]) == (uint)(context >> 32))
        {
            // Bump generation before clearing busy so any duplicate/late callback for this context is ignored.
            uint next = _generation[slot] + 1;
            if (next == 0)
            {
                next = 1;
            }

            Volatile.Write(ref _generation[slot], next);
            Volatile.Write(ref _busy[slot], 0);
        }
    }

    /// <summary>Clears every slot when reconnecting (game thread, no transport callbacks running).</summary>
    public void Reset()
    {
        for (int i = 0; i < SlotCount; i++)
        {
            uint next = _generation[i] + 1;
            _generation[i] = next == 0 ? 1 : next;
            Volatile.Write(ref _busy[i], 0);
        }
    }

    /// <summary>Frees the native buffers (after transport close and no callbacks running).</summary>
    public void Dispose()
    {
        _buffers.Dispose();
        _segments.Dispose();
    }
}
