using System.Runtime.CompilerServices;

namespace Tedd.Quicly.Core.Time;

/// <summary>
/// Wave-cached monotonic <see cref="IClock"/> backed by an inner <see cref="IClock"/> (default
/// <see cref="MonotonicClock.Instance"/>). Reads execute as a single volatile read
/// (~0.6 ns, zero syscalls) and advance whenever <see cref="Refresh"/> or <see cref="AdvanceTo"/> is called.
/// When configured on <c>ServerOptions.PeerOptions.Clock</c>, <c>QuiclyServer</c> automatically calls
/// <see cref="Refresh"/> once per <c>PollAll</c> and <c>FlushAll</c> wave.
/// </summary>
public sealed class CachedClock : IClock
{
    private readonly IClock _source;
    private long _nowMicros;

    /// <summary>Creates a cached clock backed by <paramref name="source"/> (or <see cref="MonotonicClock.Instance"/> when null).</summary>
    /// <param name="source">Underlying monotonic clock read on <see cref="Refresh"/>.</param>
    public CachedClock(IClock? source = null)
    {
        _source = source ?? MonotonicClock.Instance;
        _nowMicros = _source.NowMicros;
    }

    /// <summary>The underlying clock sampled by <see cref="Refresh"/>.</summary>
    public IClock Source => _source;

    /// <inheritdoc/>
    public long NowMicros
    {
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        get => Volatile.Read(ref _nowMicros);
    }

    /// <summary>Reads <see cref="Source"/> once and monotonically advances <see cref="NowMicros"/>.</summary>
    /// <returns>The updated cached time in microseconds.</returns>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public long Refresh() => AdvanceTo(_source.NowMicros);

    /// <summary>Monotonically advances <see cref="NowMicros"/> to at least <paramref name="nowMicros"/>.</summary>
    /// <param name="nowMicros">Candidate monotonic timestamp in microseconds.</param>
    /// <returns>The current cached time in microseconds (never less than the previous value).</returns>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public long AdvanceTo(long nowMicros)
    {
        long current = Volatile.Read(ref _nowMicros);
        if (nowMicros <= current)
        {
            return current;
        }

        while (nowMicros > current)
        {
            long seen = Interlocked.CompareExchange(ref _nowMicros, nowMicros, current);
            if (seen == current)
            {
                return nowMicros;
            }

            current = seen;
        }

        return current;
    }
}
