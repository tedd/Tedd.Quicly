using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;

namespace Tedd.Quicly.Server;

/// <summary>
/// Cache-line-isolated, zero-allocation adaptive wakeup primitive for dedicated shard worker threads.
/// </summary>
/// <remarks>
/// Fast-path signaling executes a single volatile read when the worker is already awake or signaled (zero atomic RMW).
/// Waiting uses an adaptive bounded <see cref="Thread.SpinWait"/> phase that yields sub-microsecond wakeups under burst
/// traffic and decays to 0 spins during quiet intervals so idle CPU drops to near zero before parking on
/// <see cref="ManualResetEventSlim"/> with a Dekker fence preventing missed wakeups.
/// </remarks>
[StructLayout(LayoutKind.Explicit)]
internal sealed class HybridShardSignal : IDisposable
{
    private const int StateIdle = 0;
    private const int StateSignaled = 1;
    private const int StateSleeping = 2;

    [FieldOffset(64)]
    private int _state;

    [FieldOffset(128)]
    private ManualResetEventSlim? _event;

    [FieldOffset(136)]
    private int _spinBudget;

    [FieldOffset(140)]
    private int _disposed;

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
    }
}
