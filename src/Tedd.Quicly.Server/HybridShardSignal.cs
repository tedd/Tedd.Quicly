using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using Tedd.Quicly.Core.Time;

namespace Tedd.Quicly.Server;

/// <summary>
/// Cache-line-isolated, zero-allocation adaptive wakeup primitive for dedicated shard worker threads.
/// </summary>
/// <remarks>
/// Fast-path signaling executes a single volatile read when the worker is already awake or signaled (zero atomic RMW).
/// Waiting uses an adaptive bounded <see cref="Thread.SpinWait"/> phase that yields sub-microsecond wakeups under burst
/// traffic and decays to 0 spins during quiet intervals so idle CPU drops to near zero before parking on
/// <see cref="ManualResetEventSlim"/> (or a Windows high-resolution waitable timer for sub-15 ms microsecond deadlines)
/// with a Dekker fence preventing missed wakeups.
/// </remarks>
[StructLayout(LayoutKind.Explicit)]
internal sealed partial class HybridShardSignal : IDisposable
{
    private const int StateIdle = 0;
    private const int StateSignaled = 1;
    private const int StateSleeping = 2;

    [FieldOffset(64)]
    private int _state;

    [FieldOffset(128)]
    private ManualResetEventSlim? _event;

    [FieldOffset(136)]
    private WinHighResWaiter? _winWaiter;

    [FieldOffset(144)]
    private int _spinBudget;

    [FieldOffset(148)]
    private int _disposed;

    [FieldOffset(152)]
    private int _winWaiterInitFailed;

    public HybridShardSignal(int initialSpinBudget = 64)
    {
        _event = new ManualResetEventSlim(false, spinCount: 0);
        _spinBudget = initialSpinBudget;
    }

    /// <summary>Signals the owning worker thread; never allocates and avoids atomic RMW when already signaled.</summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public void Signal()
    {
        if (Volatile.Read(ref _state) == StateSignaled)
        {
            return;
        }

        if (Interlocked.Exchange(ref _state, StateSignaled) == StateSleeping)
        {
            SetEventSlow();
        }
    }

    [MethodImpl(MethodImplOptions.NoInlining)]
    private void SetEventSlow()
    {
        if (Volatile.Read(ref _disposed) == 0)
        {
            try
            {
                _event?.Set();
            }
            catch (ObjectDisposedException)
            {
                // Racing Dispose during shutdown.
            }

            Volatile.Read(ref _winWaiter)?.Set();
        }
    }

    /// <summary>
    /// Waits until signaled or <paramref name="timeoutMilliseconds"/> elapses. Adapts internal spin budget up when
    /// woken rapidly and decays toward 0 when parking on the OS event.
    /// </summary>
    /// <returns><see langword="true"/> if signaled; <see langword="false"/> on timeout.</returns>
    public bool Wait(int timeoutMilliseconds, int maxSpinIterations = 128)
    {
        if (Interlocked.Exchange(ref _state, StateIdle) == StateSignaled)
        {
            _spinBudget = Math.Min(maxSpinIterations, _spinBudget + 16);
            return true;
        }

        // Phase 1: adaptive bounded PAUSE spin for sub-microsecond wave/packet wakeups under active load.
        int spins = Math.Min(_spinBudget, maxSpinIterations);
        for (int i = 0; i < spins; i++)
        {
            Thread.SpinWait(16);
            if (Volatile.Read(ref _state) == StateSignaled && Interlocked.Exchange(ref _state, StateIdle) == StateSignaled)
            {
                _spinBudget = Math.Min(maxSpinIterations, _spinBudget + 8);
                return true;
            }
        }

        if (timeoutMilliseconds == 0)
        {
            _spinBudget >>= 1;
            return false;
        }

        // Phase 2: Dekker handshake — publish StateSleeping, then check whether a signal raced in.
        ManualResetEventSlim? ev = _event;
        if (ev is null || Volatile.Read(ref _disposed) != 0)
        {
            return false;
        }

        ev.Reset();
        if (Interlocked.CompareExchange(ref _state, StateSleeping, StateIdle) == StateSignaled)
        {
            Interlocked.Exchange(ref _state, StateIdle);
            return true;
        }

        // Decay spin budget when parking so quiet servers consume ~0% idle CPU.
        _spinBudget >>= 1;
        bool signaled;
        try
        {
            signaled = timeoutMilliseconds < 0 ? WaitInfinite(ev) : ev.Wait(timeoutMilliseconds);
        }
        catch (ObjectDisposedException)
        {
            return false;
        }

        int prev = Interlocked.Exchange(ref _state, StateIdle);
        return signaled || prev == StateSignaled;
    }

    /// <summary>
    /// Waits with microsecond precision until signaled or <paramref name="deadlineMicros"/> arrives on a real monotonic
    /// <paramref name="clock"/> (bounded to at most 25 ms per wait). On Windows uses a high-resolution waitable timer
    /// (<c>CREATE_WAITABLE_TIMER_HIGH_RESOLUTION</c>) so 1–10 ms flush windows do not overshoot to the 15.6 ms system
    /// tick, and spins briefly for sub-500 µs tails.
    /// </summary>
    /// <returns><see langword="true"/> if signaled; <see langword="false"/> if the deadline elapsed.</returns>
    public bool WaitUntilMicros(long deadlineMicros, IClock clock, int maxSpinIterations = 64, long maxWaitMicros = 25_000)
    {
        if (Interlocked.Exchange(ref _state, StateIdle) == StateSignaled)
        {
            _spinBudget = Math.Min(maxSpinIterations, _spinBudget + 16);
            return true;
        }

        long now = clock.NowMicros;
        long remaining = deadlineMicros - now;
        if (remaining <= 0)
        {
            return false;
        }

        // Sub-500 µs window: bounded spin directly against the monotonic clock for sub-20 µs flush precision.
        if (remaining <= 500)
        {
            return SpinUntil(deadlineMicros, clock);
        }

        // On Windows, park on a manual-reset Win32 event + CREATE_WAITABLE_TIMER_HIGH_RESOLUTION timer so
        // 1..25 ms flush windows fire within ~0.5 ms instead of quantizing to the 15.6 ms default timer tick.
        if (OperatingSystem.IsWindows() && Volatile.Read(ref _disposed) == 0 && Volatile.Read(ref _winWaiterInitFailed) == 0)
        {
            WinHighResWaiter? waiter = GetOrCreateWinWaiter();
            if (waiter is not null)
            {
                long waitMicros = Math.Min(remaining, maxWaitMicros);
                // Wake ~200 µs early when waiting > 800 µs so the final tail completes accurately without overshoot.
                long timerMicros = waitMicros > 800 ? waitMicros - 200 : waitMicros;
                waiter.Reset();
                if (Interlocked.CompareExchange(ref _state, StateSleeping, StateIdle) == StateSignaled)
                {
                    Interlocked.Exchange(ref _state, StateIdle);
                    return true;
                }

                _spinBudget >>= 1;
                bool signaled = waiter.Wait(timerMicros);
                int prev = Interlocked.Exchange(ref _state, StateIdle);
                if (signaled || prev == StateSignaled)
                {
                    return true;
                }

                // Finish any tiny remaining tail (< 500 µs) before returning to the caller.
                if (clock.NowMicros < deadlineMicros && deadlineMicros - clock.NowMicros <= 500)
                {
                    return SpinUntil(deadlineMicros, clock);
                }

                return false;
            }
        }

        int waitMs = (int)Math.Clamp((remaining + 999) / 1000, 1, Math.Max(1, maxWaitMicros / 1000));
        return Wait(waitMs, maxSpinIterations);
    }

    private bool SpinUntil(long deadlineMicros, IClock clock)
    {
        int iter = 0;
        while (Volatile.Read(ref _disposed) == 0)
        {
            if (Volatile.Read(ref _state) == StateSignaled && Interlocked.Exchange(ref _state, StateIdle) == StateSignaled)
            {
                return true;
            }

            if (clock.NowMicros >= deadlineMicros)
            {
                return false;
            }

            if ((++iter & 63) == 0)
            {
                Thread.Yield();
            }
            else
            {
                Thread.SpinWait(16);
            }
        }

        return false;
    }

    [MethodImpl(MethodImplOptions.NoInlining)]
    private WinHighResWaiter? GetOrCreateWinWaiter()
    {
        WinHighResWaiter? existing = Volatile.Read(ref _winWaiter);
        if (existing is not null)
        {
            return existing;
        }

        WinHighResWaiter? created = WinHighResWaiter.TryCreate();
        if (created is null)
        {
            Volatile.Write(ref _winWaiterInitFailed, 1);
            return null;
        }

        if (Interlocked.CompareExchange(ref _winWaiter, created, null) is { } won)
        {
            created.Dispose();
            return won;
        }

        if (Volatile.Read(ref _disposed) != 0)
        {
            Interlocked.Exchange(ref _winWaiter, null)?.Dispose();
            return null;
        }

        return created;
    }

    private static bool WaitInfinite(ManualResetEventSlim ev)
    {
        ev.Wait();
        return true;
    }

    public void Dispose()
    {
        if (Interlocked.Exchange(ref _disposed, 1) != 0)
        {
            return;
        }

        ManualResetEventSlim? ev = Interlocked.Exchange(ref _event, null);
        if (ev is not null)
        {
            try { ev.Set(); } catch (ObjectDisposedException) { }
            ev.Dispose();
        }

        Interlocked.Exchange(ref _winWaiter, null)?.Dispose();
    }

    /// <summary>
    /// NativeAOT-safe Win32 manual-reset event + high-resolution waitable timer (<c>CREATE_WAITABLE_TIMER_HIGH_RESOLUTION</c>)
    /// with lock-free ref-counted handle lifetime so cross-thread <see cref="Set"/> can never touch a closed handle.
    /// </summary>
    private sealed unsafe partial class WinHighResWaiter : IDisposable
    {
        private const uint CreateWaitableTimerManualReset = 0x00000001;
        private const uint CreateWaitableTimerHighResolution = 0x00000002;
        private const uint TimerAllAccess = 0x001F0003;
        private const uint WaitObject0 = 0;
        private const int DisposedBit = 1 << 30;

        private readonly nint _event;
        private readonly nint _timer;
        private int _users;

        private WinHighResWaiter(nint ev, nint timer)
        {
            _event = ev;
            _timer = timer;
        }

        public static WinHighResWaiter? TryCreate()
        {
            nint ev = CreateEventW(0, manualReset: true, initialState: false, 0);
            if (ev == 0)
            {
                return null;
            }

            nint timer = CreateWaitableTimerExW(
                0,
                0,
                CreateWaitableTimerManualReset | CreateWaitableTimerHighResolution,
                TimerAllAccess);
            if (timer == 0)
            {
                CloseHandle(ev);
                return null;
            }

            return new WinHighResWaiter(ev, timer);
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public void Set()
        {
            if (!TryAcquire())
            {
                return;
            }

            try
            {
                SetEvent(_event);
            }
            finally
            {
                Release();
            }
        }

        public void Reset()
        {
            if (!TryAcquire())
            {
                return;
            }

            try
            {
                ResetEvent(_event);
            }
            finally
            {
                Release();
            }
        }

        public bool Wait(long durationMicros)
        {
            if (!TryAcquire())
            {
                return false;
            }

            try
            {
                long dueTime100Ns = -(durationMicros * 10L);
                if (!SetWaitableTimerEx(_timer, in dueTime100Ns, 0, 0, 0, 0, 0))
                {
                    return false;
                }

                nint* handles = stackalloc nint[2];
                handles[0] = _event;
                handles[1] = _timer;
                uint fallbackMs = (uint)Math.Clamp((durationMicros / 1000) + 50, 50, 60_000);
                uint result = WaitForMultipleObjects(2, handles, waitAll: false, timeoutMs: fallbackMs);
                return result == WaitObject0;
            }
            finally
            {
                Release();
            }
        }

        public void Dispose()
        {
            int state = Interlocked.Or(ref _users, DisposedBit);
            if ((state & DisposedBit) != 0)
            {
                return;
            }

            // Wake any active waiter immediately before waiting for refcount drain.
            if ((state & ~DisposedBit) > 0)
            {
                SetEvent(_event);
            }
            else
            {
                CloseHandle(_timer);
                CloseHandle(_event);
            }
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private bool TryAcquire()
        {
            while (true)
            {
                int current = Volatile.Read(ref _users);
                if ((current & DisposedBit) != 0)
                {
                    return false;
                }

                if (Interlocked.CompareExchange(ref _users, current + 1, current) == current)
                {
                    return true;
                }
            }
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private void Release()
        {
            if (Interlocked.Decrement(ref _users) == DisposedBit)
            {
                CloseHandle(_timer);
                CloseHandle(_event);
            }
        }

        [LibraryImport("kernel32.dll", SetLastError = true)]
        private static partial nint CreateEventW(nint lpEventAttributes, [MarshalAs(UnmanagedType.Bool)] bool manualReset, [MarshalAs(UnmanagedType.Bool)] bool initialState, nint lpName);

        [LibraryImport("kernel32.dll", SetLastError = true)]
        private static partial nint CreateWaitableTimerExW(nint lpTimerAttributes, nint lpTimerName, uint dwFlags, uint dwDesiredAccess);

        [LibraryImport("kernel32.dll", SetLastError = true)]
        [return: MarshalAs(UnmanagedType.Bool)]
        private static partial bool SetWaitableTimerEx(nint hTimer, in long lpDueTime, int lPeriod, nint pfnCompletionRoutine, nint lpArgToCompletionRoutine, nint wakeContext, uint tolerableDelay);

        [LibraryImport("kernel32.dll", SetLastError = true)]
        [return: MarshalAs(UnmanagedType.Bool)]
        private static partial bool SetEvent(nint hEvent);

        [LibraryImport("kernel32.dll", SetLastError = true)]
        [return: MarshalAs(UnmanagedType.Bool)]
        private static partial bool ResetEvent(nint hEvent);

        [LibraryImport("kernel32.dll", SetLastError = true)]
        private static partial uint WaitForMultipleObjects(uint nCount, nint* lpHandles, [MarshalAs(UnmanagedType.Bool)] bool waitAll, uint timeoutMs);

        [LibraryImport("kernel32.dll", SetLastError = true)]
        [return: MarshalAs(UnmanagedType.Bool)]
        private static partial bool CloseHandle(nint hObject);
    }
}
