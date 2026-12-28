using Tedd.Quicly.Core.Session;
using Tedd.Quicly.Core.Time;

namespace Tedd.Quicly.Core.Tests.Time;

public class CoarseAndCachedClockTests
{
    [Fact]
    public void CoarseMonotonicClock_Is_Non_Decreasing_And_Never_Exceeds_MonotonicClock()
    {
        IClock coarse = CoarseMonotonicClock.Instance;
        Assert.Same(CoarseMonotonicClock.Instance, coarse);

        long previous = coarse.NowMicros;
        Assert.True(previous >= 0);
        for (int i = 0; i < 100_000; i++)
        {
            long now = coarse.NowMicros;
            long exact = MonotonicClock.Instance.NowMicros;
            Assert.True(now >= previous, $"Coarse clock moved backwards: {now} < {previous}");
            Assert.True(now <= exact, $"Coarse clock exceeded exact clock: {now} > {exact}");
            previous = now;
        }

        long start = coarse.NowMicros;
        Thread.Sleep(40);
        long after = coarse.NowMicros;
        Assert.True(after > start, $"Coarse clock did not advance after 40 ms sleep: {start} -> {after}");
        Assert.True(after <= MonotonicClock.Instance.NowMicros);
    }

    [Fact]
    public void CoarseMonotonicClock_Refresh_Advances_And_Stays_Bounded_By_Exact()
    {
        long before = CoarseMonotonicClock.Instance.NowMicros;
        Thread.Sleep(5);
        long refreshed = CoarseMonotonicClock.Refresh();
        long exact = MonotonicClock.Instance.NowMicros;
        Assert.True(refreshed >= before);
        Assert.True(refreshed <= exact);
        Assert.True(CoarseMonotonicClock.Instance.NowMicros >= refreshed);
    }

    [Fact]
    public void CoarseMonotonicClock_Does_Not_Allocate()
    {
        IClock coarse = CoarseMonotonicClock.Instance;
        long sink = 0;
        for (int i = 0; i < 1_000; i++)
        {
            sink += coarse.NowMicros;
        }

        WindowedAllocation.AssertNone(() =>
        {
            for (int i = 0; i < 50_000; i++)
            {
                sink += coarse.NowMicros;
            }
        });

        Assert.True(sink >= 0);
    }

    [Fact]
    public void CoarseMonotonicClock_MultiThreaded_Reads_Are_Strictly_Monotonic()
    {
        const int threadCount = 6;
        using var start = new ManualResetEventSlim(false);
        Exception? failure = null;
        var threads = new Thread[threadCount];

        for (int t = 0; t < threadCount; t++)
        {
            bool doRefresh = t == 0;
            threads[t] = new Thread(() =>
            {
                try
                {
                    start.Wait();
                    long prev = CoarseMonotonicClock.Instance.NowMicros;
                    for (int i = 0; i < 50_000; i++)
                    {
                        long now = (doRefresh && (i & 1023) == 0)
                            ? CoarseMonotonicClock.Refresh()
                            : CoarseMonotonicClock.Instance.NowMicros;
                        if (now < prev)
                        {
                            throw new InvalidOperationException($"Monotonicity violation: {now} < {prev}");
                        }

                        prev = now;
                    }
                }
                catch (Exception ex)
                {
                    Interlocked.CompareExchange(ref failure, ex, null);
                }
            })
            { IsBackground = true };
            threads[t].Start();
        }

        start.Set();
        foreach (Thread th in threads)
        {
            Assert.True(th.Join(10_000));
        }

        Assert.Null(failure);
    }

    [Fact]
    public void CachedClock_Reads_Cached_Value_And_Advances_Monotonically()
    {
        var source = new VirtualClock(1_000);
        var cached = new CachedClock(source);
        Assert.Same(source, cached.Source);
        Assert.Equal(1_000, cached.NowMicros);

        // Source advancing does not change cached value until Refresh().
        source.AdvanceMicros(500);
        Assert.Equal(1_000, cached.NowMicros);
        Assert.Equal(1_500, cached.Refresh());
        Assert.Equal(1_500, cached.NowMicros);

        // AdvanceTo moves forward and ignores stale/backwards values.
        Assert.Equal(2_500, cached.AdvanceTo(2_500));
        Assert.Equal(2_500, cached.NowMicros);
        Assert.Equal(2_500, cached.AdvanceTo(2_000));
        Assert.Equal(2_500, cached.NowMicros);

        // Default source is MonotonicClock.Instance.
        var defaultCached = new CachedClock();
        Assert.Same(MonotonicClock.Instance, defaultCached.Source);
        long now = defaultCached.NowMicros;
        Assert.True(now >= 0);
        Assert.True(defaultCached.Refresh() >= now);
    }

    [Fact]
    public void CachedClock_Does_Not_Allocate()
    {
        var cached = new CachedClock();
        long sink = 0;
        for (int i = 0; i < 1_000; i++)
        {
            sink += cached.NowMicros;
        }

        WindowedAllocation.AssertNone(() =>
        {
            for (int i = 0; i < 50_000; i++)
            {
                sink += cached.NowMicros;
            }
        });

        Assert.True(sink >= 0);
    }

    [Fact]
    public void PeerOptions_ExactReceiveTimestamps_Defaults_False_And_Clones()
    {
        var options = new PeerOptions();
        Assert.False(options.ExactReceiveTimestamps);

        options.ExactReceiveTimestamps = true;
        PeerOptions clone = options.Clone();
        Assert.True(clone.ExactReceiveTimestamps);
    }
}
