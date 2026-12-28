using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;

namespace Tedd.Quicly.Core.Time;

/// <summary>
/// Fast, low-overhead <see cref="IClock"/> epoch-locked to <see cref="MonotonicClock.Instance"/>.
/// Reads the OS coarse monotonic tick (~3–5 ns, no syscall on Windows/Linux) and refreshes its cached
/// <see cref="MonotonicClock.Instance"/> timestamp at most once per OS coarse tick (~0.5–15 ms on Windows,
/// ~1–4 ms on Linux). Thread-safe, allocation-free, NativeAOT-compatible, strictly monotonic, and guaranteed
/// to never exceed <see cref="MonotonicClock.Instance"/>.
/// </summary>
public sealed partial class CoarseMonotonicClock : IClock
{
    private const int LinuxClockMonotonicCoarse = 6;

    [StructLayout(LayoutKind.Sequential)]
    private struct LinuxTimespec
    {
        public long Seconds;
        public long Nanoseconds;
    }

    // Isolated on its own 128-byte block so occasional coarse-tick refreshes never false-share with unrelated statics,
    // while both fields live on the same cache line for a single L1 hit on the 99.99% read path.
    [StructLayout(LayoutKind.Explicit, Size = 128)]
    private struct ClockCache
    {
        [FieldOffset(64)] public ulong LastOsTick;
        [FieldOffset(72)] public long CachedMicros;
    }

    private static readonly bool s_useWindowsInterruptTime = OperatingSystem.IsWindows();
    private static readonly bool s_useLinuxCoarseClock = OperatingSystem.IsLinux() && TryReadLinuxCoarseTick(out _);
    private static ClockCache s_cache;

    /// <summary>The process-wide instance, sharing the same epoch as <see cref="MonotonicClock.Instance"/>.</summary>
    public static CoarseMonotonicClock Instance { get; } = new();

    static CoarseMonotonicClock()
    {
        // Seed before first read so NowMicros is valid and >= 0 immediately.
        s_cache.CachedMicros = MonotonicClock.Instance.NowMicros;
        s_cache.LastOsTick = ReadCoarseOsTick();
    }

    private CoarseMonotonicClock()
    {
    }

    /// <inheritdoc/>
    public long NowMicros
    {
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        get
        {
            ulong tick = ReadCoarseOsTick();
            if (tick == Volatile.Read(ref s_cache.LastOsTick))
            {
                return Volatile.Read(ref s_cache.CachedMicros);
            }

            return RefreshSlow(tick);
        }
    }

    /// <summary>
    /// Refreshes the cached timestamp from <see cref="MonotonicClock.Instance"/> immediately and returns the new value.
    /// Useful at coarse loop boundaries when sub-millisecond freshness is desired without paying a per-packet QPC.
    /// </summary>
    public static long Refresh() => RefreshSlow(ReadCoarseOsTick());

    [MethodImpl(MethodImplOptions.NoInlining)]
    private static long RefreshSlow(ulong tick)
    {
        long exact = MonotonicClock.Instance.NowMicros;

        // Advance CachedMicros monotonically so concurrent readers never observe time moving backwards
        // and never observe a value ahead of MonotonicClock.Instance.
        long prev = Volatile.Read(ref s_cache.CachedMicros);
        while (exact > prev)
        {
            long seen = Interlocked.CompareExchange(ref s_cache.CachedMicros, exact, prev);
            if (seen == prev)
            {
                prev = exact;
                break;
            }

            prev = seen;
        }

        ulong prevTick = Volatile.Read(ref s_cache.LastOsTick);
        while (tick > prevTick)
        {
            ulong seen = Interlocked.CompareExchange(ref s_cache.LastOsTick, tick, prevTick);
            if (seen == prevTick)
            {
                break;
            }

            prevTick = seen;
        }

        return prev;
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static ulong ReadCoarseOsTick()
    {
        if (s_useWindowsInterruptTime)
        {
            QueryInterruptTime(out ulong interruptTime);
            return interruptTime;
        }

        if (s_useLinuxCoarseClock && TryReadLinuxCoarseTick(out ulong linuxTick))
        {
            return linuxTick;
        }

        return (ulong)Environment.TickCount64;
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static bool TryReadLinuxCoarseTick(out ulong tick)
    {
        if (ClockGetTime(LinuxClockMonotonicCoarse, out LinuxTimespec ts) == 0)
        {
            tick = (ulong)(ts.Seconds * 1_000_000L + ts.Nanoseconds / 1_000L);
            return true;
        }

        tick = 0;
        return false;
    }

    [LibraryImport("kernelbase.dll")]
    [SuppressGCTransition]
    private static partial void QueryInterruptTime(out ulong interruptTime);

    [LibraryImport("libc", EntryPoint = "clock_gettime")]
    [SuppressGCTransition]
    private static partial int ClockGetTime(int clockId, out LinuxTimespec ts);
}
