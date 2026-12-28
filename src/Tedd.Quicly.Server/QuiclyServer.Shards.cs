// Purpose: enable lock-free multi-threaded sharded peer polling and flushing in QuiclyServer.
// Responsibilities: isolate per-shard work bitsets onto separate cache lines, route admitted peers to dedicated shard threads, and hand closed peers back to Coordinator Shard 0 for finalization.
// Design intent: each QuiclyPeer is owned exclusively by one shard thread after admission so PollShard/FlushShard scale linearly across cores inside an L3 cache domain with zero false sharing.
using System.Numerics;
using System.Runtime.CompilerServices;
using Tedd.Quicly.Core.Control;
using Tedd.Quicly.Core.Session;

namespace Tedd.Quicly.Server;

public sealed partial class QuiclyServer
{
    private readonly int[] _peerShard;
    private readonly long[] _pendingFinalizeBits;
    private int _pendingFinalizeCount;
    private int _shardCount = 1;
    private int _autoShardCursor;
    private ShardLane[]? _shards;
    private Action<int>? _onShardWork;

    /// <summary>Number of configured polling/flushing shards (1 = single-threaded default).</summary>
    public int ShardCount => _shardCount;

    /// <summary>
    /// Enables multi-threaded sharded execution across <paramref name="shardCount"/> shards.
    /// Must be called before <see cref="StartAsync"/>. Shard 0 remains the coordinator (driven by <see cref="PollAll"/>);
    /// shards <c>1..shardCount-1</c> are driven concurrently by dedicated worker threads via <see cref="PollShard"/> and
    /// <see cref="FlushShard"/>.
    /// </summary>
    /// <param name="shardCount">Number of shards (1..64).</param>
    /// <param name="onShardWork">Optional non-blocking callback invoked when a shard receives transport or session work.</param>
    public void ConfigureShards(int shardCount, Action<int>? onShardWork = null)
    {
        ThrowIfDisposed();
        ArgumentOutOfRangeException.ThrowIfLessThan(shardCount, 1);
        ArgumentOutOfRangeException.ThrowIfGreaterThan(shardCount, 64);
        if (Volatile.Read(ref _state) != StateCreated)
        {
            throw new InvalidOperationException("Shards must be configured before StartAsync.");
        }

        if (_adaptive is not null)
        {
            throw new InvalidOperationException("Cannot call ConfigureShards when ServerOptions.Sharding.Mode is enabled.");
        }

        ConfigureShardsCore(shardCount, onShardWork);
    }

    private void ConfigureShardsCore(int shardCount, Action<int>? onShardWork)
    {
        _shardCount = shardCount;
        _onShardWork = onShardWork;
        if (shardCount > 1)
        {
            int words = (_slots.Length + 63) >> 6;
            _shards = new ShardLane[shardCount];
            for (int i = 0; i < shardCount; i++)
            {
                _shards[i] = new ShardLane(words);
            }
        }
        else
        {
            _shards = null;
        }
    }

    internal uint CurrentHostTick => Volatile.Read(ref _hostTick);

    internal long GetShardNextDeadlineMicros(int shardIndex)
    {
        if (_shards is null || (uint)shardIndex >= (uint)_shards.Length)
        {
            return long.MaxValue;
        }

        ShardLane lane = _shards[shardIndex];
        return Math.Min(Volatile.Read(ref lane.EarliestDeadline), Volatile.Read(ref lane.EarliestFlushDeadline));
    }

    internal long TotalPeersPolled()
    {
        long total = _peersPolled;
        ShardLane[]? shards = _shards;
        if (shards is not null)
        {
            for (int i = 1; i < shards.Length; i++)
            {
                total += Volatile.Read(ref shards[i].PeersPolled);
            }
        }

        return total;
    }

    internal long TotalPeersFlushed()
    {
        long total = _peersFlushed;
        ShardLane[]? shards = _shards;
        if (shards is not null)
        {
            for (int i = 1; i < shards.Length; i++)
            {
                total += Volatile.Read(ref shards[i].PeersFlushed);
            }
        }

        return total;
    }

    internal long TotalPeersDrained()
    {
        long total = _peersDrained;
        ShardLane[]? shards = _shards;
        if (shards is not null)
        {
            for (int i = 1; i < shards.Length; i++)
            {
                total += Volatile.Read(ref shards[i].PeersDrained);
            }
        }

        return total;
    }

    internal int PollShardRangeInline(int startShard, int endShard, long now)
    {
        int dispatched = 0;
        int budget = int.MaxValue;
        for (int s = startShard; s < endShard; s++)
        {
            if (s == 0)
            {
                dispatched += PollShardZeroCore(now, ref budget);
            }
            else
            {
                dispatched += PollNonZeroShardAt(s, now, ref budget, checkAutoFlush: false);
            }
        }

        return dispatched;
    }

    internal int PollShardRangeWorker(int startShard, int endShard, long now)
    {
        int dispatched = 0;
        int budget = int.MaxValue;
        for (int s = startShard; s < endShard; s++)
        {
            dispatched += PollNonZeroShardAt(s, now, ref budget, checkAutoFlush: false);
        }

        return dispatched;
    }

    internal int EstimateActivePollPeers(long now)
    {
        ShardLane[]? shards = _shards;
        if (shards is null)
        {
            return _admittedSet.Count;
        }

        int words = (Volatile.Read(ref _highWater) + 63) >> 6;
        if (words == 0)
        {
            return 0;
        }

        int active = 0;
        for (int s = 0; s < shards.Length; s++)
        {
            ShardLane lane = shards[s];
            long[] wb = lane.WorkBits;
            for (int w = 0; w < words; w++)
            {
                long bits = Volatile.Read(ref wb[w]);
                if (bits != 0)
                {
                    active += BitOperations.PopCount((ulong)bits);
                }
            }

            if (now >= Volatile.Read(ref lane.EarliestDeadline) || now >= Volatile.Read(ref lane.EarliestFlushDeadline))
            {
                active += 4;
            }
        }

        return active;
    }

    internal void FlushShardRangeInline(int startShard, int endShard, long now, uint tick)
    {
        if (startShard == 0 && endShard >= _shardCount)
        {
            FlushAllInlineRange(0, _shardCount, now, tick);
            return;
        }

        FlushAllInlineRange(startShard, endShard, now, tick);
    }

    internal void FlushShardRangeWorker(int startShard, int endShard, long now, uint tick)
    {
        if (endShard == startShard + 1)
        {
            FlushNonZeroShardAt(startShard, now, tick);
            return;
        }

        FlushNonZeroShardRangeAt(startShard, endShard, now, tick);
    }

    private void FlushAllInlineRange(int startShard, int endShard, long now, uint tick)
    {
        if (startShard == 0)
        {
            FlushShardZeroCore(now, tick);
            startShard = 1;
        }

        if (startShard < endShard)
        {
            FlushNonZeroShardRangeAt(startShard, endShard, now, tick);
        }
    }

    private void FlushNonZeroShardRangeAt(int startShard, int endShard, long now, uint tick)
    {
        ShardLane[] shards = _shards!;
        int[] peerShard = _peerShard;
        PeerSlot[] slots = _slots;
        int count = Volatile.Read(ref _highWater);
        int thread = Environment.CurrentManagedThreadId;
        int sinceClock = 0;
        bool stale = false;

        Span<long> earliest = stackalloc long[endShard - startShard];
        Span<long> previous = stackalloc long[endShard - startShard];
        for (int s = startShard; s < endShard; s++)
        {
            ShardLane lane = shards[s];
            int idx = s - startShard;
            earliest[idx] = long.MaxValue;
            previous[idx] = lane.EarliestFlushDeadline;
            lane.EarliestFlushDeadline = long.MaxValue;
        }

        bool scanned = false;
        try
        {
            for (int slot = 0; slot < count; slot++)
            {
                int shardIndex = Volatile.Read(ref peerShard[slot]);
                if (shardIndex < startShard || shardIndex >= endShard)
                {
                    continue;
                }

                QuiclyPeer? peer = slots[slot].Peer;
                if (peer is null || peer.IsDisposed)
                {
                    continue;
                }

                ShardLane lane = shards[shardIndex];
                FlushGateDecision decision = peer.CanSkipFlush(now, thread);
                if (decision != FlushGateDecision.Flush && stale)
                {
                    now = _clock.NowMicros;
                    stale = false;
                    sinceClock = 0;
                    decision = peer.CanSkipFlush(now, thread);
                }

                if (decision == FlushGateDecision.Drain)
                {
                    lane.PeersDrained++;
                    peer.DrainForFlushGate(tick, now);
                    if (!ReferenceEquals(slots[slot].Peer, peer) || peer.IsDisposed)
                    {
                        continue;
                    }

                    decision = peer.CanSkipFlush(now, thread) == FlushGateDecision.Skip ? FlushGateDecision.Skip : FlushGateDecision.Flush;
                }

                if (decision == FlushGateDecision.Skip)
                {
                    peer.SkipFlush(tick, now);
                    stale = ++sinceClock == 64;
                }
                else
                {
                    lane.PeersFlushed++;
                    peer.FlushAt(now, tick);
                    stale = true;
                    if (!ReferenceEquals(slots[slot].Peer, peer))
                    {
                        continue;
                    }
                }

                UpdateShardDeadlines(lane, slot, peer);
                long flush = peer.NextFlushDeadlineMicros;
                int idx = shardIndex - startShard;
                if (flush < earliest[idx])
                {
                    earliest[idx] = flush;
                }
            }

            scanned = true;
        }
        finally
        {
            for (int s = startShard; s < endShard; s++)
            {
                ShardLane lane = shards[s];
                int idx = s - startShard;
                lane.EarliestFlushDeadline = Math.Min(lane.EarliestFlushDeadline, scanned ? earliest[idx] : previous[idx]);
            }
        }
    }

    /// <summary>
    /// Reverts sharded ownership back to Coordinator Shard 0 prior to <see cref="StopAsync"/>.
    /// Call only after all non-zero shard threads have stopped calling <see cref="PollShard"/> and <see cref="FlushShard"/>.
    /// </summary>
    public void StopSharding()
    {
        if (_shardCount <= 1)
        {
            return;
        }

        int count = _highWater;
        for (int slot = 0; slot < count; slot++)
        {
            Volatile.Write(ref _peerShard[slot], 0);
            if (_slots[slot].Peer is not null)
            {
                Interlocked.Or(ref _workBits[slot >> 6], 1L << (slot & 63));
            }
        }

        Volatile.Write(ref _shardCount, 1);
    }

    /// <summary>
    /// Assigns an admitted <paramref name="peer"/> to <paramref name="shardIndex"/> (called on Coordinator Shard 0
    /// inside <see cref="PeerAdmitted"/> before any shard thread touches the peer).
    /// </summary>
    public void AssignPeerShard(QuiclyPeer peer, int shardIndex)
    {
        ArgumentNullException.ThrowIfNull(peer);
        if ((uint)shardIndex >= (uint)_shardCount)
        {
            throw new ArgumentOutOfRangeException(nameof(shardIndex));
        }

        int slot = peer.Index;
        if ((uint)slot >= (uint)_slots.Length || !ReferenceEquals(_slots[slot].Peer, peer))
        {
            return;
        }

        Volatile.Write(ref _peerShard[slot], shardIndex);
        if (_shardCount > 1 && shardIndex != 0)
        {
            // Seed the target shard's earliest deadlines and transfer any pending work bit to it.
            ShardLane lane = _shards![shardIndex];
            long d = _deadlines[slot];
            if (d < Volatile.Read(ref lane.EarliestDeadline))
            {
                Volatile.Write(ref lane.EarliestDeadline, d);
            }

            long f = _flushDeadlines[slot];
            if (f < Volatile.Read(ref lane.EarliestFlushDeadline))
            {
                Volatile.Write(ref lane.EarliestFlushDeadline, f);
            }

            MarkWorkOnShard(shardIndex, slot);
        }
    }

    /// <summary>
    /// Polls every peer assigned to <paramref name="shardIndex"/> that has pending work or a due poll deadline.
    /// For <paramref name="shardIndex"/> == 0, delegates to <see cref="PollAll"/>.
    /// </summary>
    public int PollShard(int shardIndex, int maxItems = int.MaxValue)
    {
        ThrowIfDisposed();
        ArgumentOutOfRangeException.ThrowIfNegative(maxItems);
        if (shardIndex == 0 || _shardCount <= 1)
        {
            return PollAll(maxItems);
        }

        if ((uint)shardIndex >= (uint)_shardCount)
        {
            throw new ArgumentOutOfRangeException(nameof(shardIndex));
        }

        long now = _clock.NowMicros;
        int budget = maxItems;
        return PollNonZeroShardAt(shardIndex, now, ref budget, checkAutoFlush: true);
    }

    private int PollNonZeroShardAt(int shardIndex, long now, ref int budget, bool checkAutoFlush)
    {
        int dispatched = PollShardMarked(shardIndex, now, ref budget);

        ShardLane lane = _shards![shardIndex];
        if (now >= lane.EarliestDeadline)
        {
            dispatched += PollShardDue(shardIndex, lane, now, ref budget);
        }

        if (checkAutoFlush && _autoFlushMicros > 0 && now >= lane.NextAutoFlush)
        {
            lane.NextAutoFlush = now + _autoFlushMicros;
            FlushNonZeroShardAt(shardIndex, now, Volatile.Read(ref _hostTick));
        }
        else if (now >= lane.EarliestFlushDeadline)
        {
            FlushShardDue(shardIndex, lane, now);
        }

        return dispatched;
    }

    /// <summary>
    /// Flushes every active, non-skippable peer assigned to <paramref name="shardIndex"/>.
    /// For <paramref name="shardIndex"/> == 0, delegates to <see cref="FlushAll"/>.
    /// </summary>
    public void FlushShard(int shardIndex, uint tick = 0)
    {
        ThrowIfDisposed();
        if (shardIndex == 0 || _shardCount <= 1)
        {
            FlushAll(tick);
            return;
        }

        if ((uint)shardIndex >= (uint)_shardCount)
        {
            throw new ArgumentOutOfRangeException(nameof(shardIndex));
        }

        FlushNonZeroShardAt(shardIndex, _clock.NowMicros, tick);
    }

    private void FlushNonZeroShardAt(int shardIndex, long now, uint tick)
    {
        ShardLane lane = _shards![shardIndex];
        int count = Volatile.Read(ref _highWater);
        long earliestFlush = long.MaxValue;
        long previous = lane.EarliestFlushDeadline;
        lane.EarliestFlushDeadline = long.MaxValue;
        bool scanned = false;
        int thread = Environment.CurrentManagedThreadId;
        int sinceClock = 0;
        bool stale = false;
        try
        {
            for (int slot = 0; slot < count; slot++)
            {
                if (Volatile.Read(ref _peerShard[slot]) != shardIndex)
                {
                    continue;
                }

                QuiclyPeer? peer = _slots[slot].Peer;
                if (peer is null || peer.IsDisposed)
                {
                    continue;
                }

                FlushGateDecision decision = peer.CanSkipFlush(now, thread);
                if (decision != FlushGateDecision.Flush && stale)
                {
                    now = _clock.NowMicros;
                    stale = false;
                    sinceClock = 0;
                    decision = peer.CanSkipFlush(now, thread);
                }

                if (decision == FlushGateDecision.Drain)
                {
                    lane.PeersDrained++;
                    peer.DrainForFlushGate(tick, now);
                    if (!ReferenceEquals(_slots[slot].Peer, peer) || peer.IsDisposed)
                    {
                        continue;
                    }

                    decision = peer.CanSkipFlush(now, thread) == FlushGateDecision.Skip ? FlushGateDecision.Skip : FlushGateDecision.Flush;
                }

                if (decision == FlushGateDecision.Skip)
                {
                    peer.SkipFlush(tick, now);
                    stale = ++sinceClock == 64;
                }
                else
                {
                    lane.PeersFlushed++;
                    peer.FlushAt(now, tick);
                    stale = true;
                    if (!ReferenceEquals(_slots[slot].Peer, peer))
                    {
                        continue;
                    }
                }

                UpdateShardDeadlines(lane, slot, peer);
                long flush = peer.NextFlushDeadlineMicros;
                if (flush < earliestFlush)
                {
                    earliestFlush = flush;
                }
            }

            scanned = true;
        }
        finally
        {
            lane.EarliestFlushDeadline = Math.Min(lane.EarliestFlushDeadline, scanned ? earliestFlush : previous);
        }
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    internal void WakeShardForSlot(int slot)
    {
        // Why: [PAR-01][PAR-04] Wake the exact owning shard directly on incoming transport callbacks when a host
        // registered onShardWork, preventing RTT wakeup stalls if Flush() drained CompletionRing without clearing
        // QuiclyPeer._workSignalled while never waking Coordinator Shard 0 for non-zero shards' traffic.
        if (_onShardWork is null)
        {
            return;
        }

        MarkWork(slot, notify: true);
    }

    private void MarkWorkSharded(int slot, bool notify = true)
    {
        int shard = Volatile.Read(ref _peerShard[slot]);
        if ((uint)shard >= (uint)_shardCount)
        {
            shard = 0;
        }

        MarkWorkOnShard(shard, slot, notify);
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private void MarkWorkOnShard(int shard, int slot, bool notify = true)
    {
        long[] words = _shards![shard].WorkBits;
        ref long word = ref words[slot >> 6];
        long bit = 1L << (slot & 63);
        Interlocked.MemoryBarrier();
        if ((Volatile.Read(ref word) & bit) == 0)
        {
            Interlocked.Or(ref word, bit);
        }

        if (notify)
        {
            _onShardWork?.Invoke(shard);
        }
    }

    private int PollShardMarked(int shardIndex, long now, ref int budget)
    {
        ShardLane lane = _shards![shardIndex];
        long[] words = lane.WorkBits;
        int highWater = Volatile.Read(ref _highWater);
        int count = (highWater + 63) >> 6;
        if (count == 0)
        {
            return 0;
        }

        int cursor = lane.PollCursor < highWater ? lane.PollCursor : 0;
        int start = cursor >> 6;
        long below = (1L << (cursor & 63)) - 1;
        int dispatched = 0;
        for (int i = 0; i < count; i++)
        {
            int w = start + i < count ? start + i : start + i - count;
            if (Volatile.Read(ref words[w]) == 0)
            {
                continue;
            }

            long pending = i == 0 && below != 0 ? Interlocked.And(ref words[w], below) & ~below : Interlocked.Exchange(ref words[w], 0);
            dispatched += PollShardWord(shardIndex, lane, w, pending, now, ref budget);
        }

        if (below != 0 && (Volatile.Read(ref words[start]) & below) != 0)
        {
            dispatched += PollShardWord(shardIndex, lane, start, Interlocked.And(ref words[start], ~below) & below, now, ref budget);
        }

        return dispatched;
    }

    private int PollShardWord(int shardIndex, ShardLane lane, int w, long pending, long now, ref int budget)
    {
        int dispatched = 0;
        try
        {
            while (pending != 0)
            {
                int slot = (w << 6) + BitOperations.TrailingZeroCount(pending);
                dispatched += shardIndex == 0
                    ? PollSlot(slot, now, ref budget)
                    : PollNonZeroShardSlot(shardIndex, lane, slot, now, ref budget);
                pending &= pending - 1;
            }
        }
        finally
        {
            if (pending != 0)
            {
                Interlocked.Or(ref lane.WorkBits[w], pending);
            }
        }

        return dispatched;
    }

    private int PollNonZeroShardSlot(int shardIndex, ShardLane lane, int slot, long now, ref int budget)
    {
        if (Volatile.Read(ref _peerShard[slot]) != shardIndex)
        {
            return 0;
        }

        QuiclyPeer? peer = _slots[slot].Peer;
        if (peer is null)
        {
            return 0;
        }

        if (peer.IsDisposed || peer.State == PeerState.Closed)
        {
            RequestCoordinatorFinalize(slot);
            return 0;
        }

        SlotInfo? info = _info[slot];
        if (info?.Sink is { } sink && sink.TakeLimitClose() && peer.State is not (PeerState.Closing or PeerState.Closed))
        {
            peer.Close(new CloseReason(QuiclyErrorCode.LimitExceeded, "too many connections from this address"));
        }

        if (peer.State == PeerState.Closed)
        {
            RequestCoordinatorFinalize(slot);
            return 0;
        }

        if (PollOverride is null && !peer.HasPendingWorkAt(now))
        {
            UpdateShardDeadlines(lane, slot, peer);
            return 0;
        }

        lane.PeersPolled++;
        int given = budget;
        int dispatched = PollOverride is { } poll ? poll(peer, given) : peer.PollAt(now, given);
        if (given != int.MaxValue)
        {
            budget = Math.Max(0, given - dispatched);
            if (dispatched >= given)
            {
                MarkWorkOnShard(shardIndex, slot);
                if (given > 0)
                {
                    lane.PollCursor = slot + 1;
                }
            }
        }

        if (!ReferenceEquals(_slots[slot].Peer, peer))
        {
            return dispatched;
        }

        if (peer.IsDisposed || peer.State == PeerState.Closed)
        {
            RequestCoordinatorFinalize(slot);
            return dispatched;
        }

        UpdateShardDeadlines(lane, slot, peer);
        if (peer.HasPendingPollWorkAt(now) && peer.NextPollDeadlineMicros > now)
        {
            MarkWorkOnShard(shardIndex, slot);
        }

        return dispatched;
    }

    private int PollShardDue(int shardIndex, ShardLane lane, long now, ref int budget)
    {
        int dispatched = 0;
        long earliest = long.MaxValue;
        long[] deadlines = _deadlines;
        int count = Volatile.Read(ref _highWater);
        long previous = lane.EarliestDeadline;
        lane.EarliestDeadline = long.MaxValue;
        bool scanned = false;
        try
        {
            for (int slot = 0; slot < count; slot++)
            {
                if (Volatile.Read(ref _peerShard[slot]) != shardIndex)
                {
                    continue;
                }

                if (deadlines[slot] <= now)
                {
                    dispatched += PollNonZeroShardSlot(shardIndex, lane, slot, now, ref budget);
                }

                long d = deadlines[slot];
                if (d < earliest)
                {
                    earliest = d;
                }
            }

            scanned = true;
        }
        finally
        {
            lane.EarliestDeadline = Math.Min(lane.EarliestDeadline, scanned ? earliest : previous);
        }

        return dispatched;
    }

    private void FlushShardDue(int shardIndex, ShardLane lane, long now)
    {
        long earliest = long.MaxValue;
        long[] deadlines = _flushDeadlines;
        int count = Volatile.Read(ref _highWater);
        long previous = lane.EarliestFlushDeadline;
        lane.EarliestFlushDeadline = long.MaxValue;
        bool scanned = false;
        try
        {
            for (int slot = 0; slot < count; slot++)
            {
                if (Volatile.Read(ref _peerShard[slot]) != shardIndex)
                {
                    continue;
                }

                if (deadlines[slot] <= now)
                {
                    QuiclyPeer? peer = _slots[slot].Peer;
                    if (peer is not null && !peer.IsDisposed)
                    {
                        peer.Flush(_hostTick);
                        if (ReferenceEquals(_slots[slot].Peer, peer))
                        {
                            UpdateShardDeadlines(lane, slot, peer);
                        }
                    }
                    else
                    {
                        deadlines[slot] = long.MaxValue;
                    }
                }

                long d = deadlines[slot];
                if (d < earliest)
                {
                    earliest = d;
                }
            }

            scanned = true;
        }
        finally
        {
            lane.EarliestFlushDeadline = Math.Min(lane.EarliestFlushDeadline, scanned ? earliest : previous);
        }
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private void UpdateShardDeadlines(ShardLane lane, int slot, QuiclyPeer peer)
    {
        long deadline = peer.NextPollDeadlineMicros;
        _deadlines[slot] = deadline;
        if (deadline < lane.EarliestDeadline)
        {
            lane.EarliestDeadline = deadline;
        }

        long flush = peer.NextFlushDeadlineMicros;
        _flushDeadlines[slot] = flush;
        if (flush < lane.EarliestFlushDeadline)
        {
            lane.EarliestFlushDeadline = flush;
        }
    }

    /// <summary>Hands a closed peer on a non-zero shard back to Coordinator Shard 0 for FinalizeSlot.</summary>
    private void RequestCoordinatorFinalize(int slot)
    {
        // Clear shard ownership first so this shard will never touch the peer again, then notify Shard 0.
        Volatile.Write(ref _peerShard[slot], 0);
        int w = slot >> 6;
        long bit = 1L << (slot & 63);
        if ((Interlocked.Or(ref _pendingFinalizeBits[w], bit) & bit) == 0)
        {
            Interlocked.Increment(ref _pendingFinalizeCount);
            _onShardWork?.Invoke(0);
        }
    }

    private void DrainPendingFinalizations()
    {
        int words = (_highWater + 63) >> 6;
        for (int w = 0; w < words; w++)
        {
            if (Volatile.Read(ref _pendingFinalizeBits[w]) == 0)
            {
                continue;
            }

            long pending = Interlocked.Exchange(ref _pendingFinalizeBits[w], 0);
            while (pending != 0)
            {
                int slot = (w << 6) + BitOperations.TrailingZeroCount(pending);
                pending &= pending - 1;
                Interlocked.Decrement(ref _pendingFinalizeCount);
                QuiclyPeer? peer = _slots[slot].Peer;
                if (peer is not null && (peer.IsDisposed || peer.State == PeerState.Closed))
                {
                    FinalizeSlot(slot, peer);
                }
            }
        }
    }

    /// <summary>
    /// Cache-line-isolated state for one server shard. Explicit field layout separates the hot <see cref="WorkBits"/>
    /// reference from mutable shard cursors by 128 bytes so adjacent lanes and MsQuic callbacks never false-share.
    /// </summary>
    [System.Runtime.InteropServices.StructLayout(System.Runtime.InteropServices.LayoutKind.Explicit)]
    private sealed class ShardLane
    {
        [System.Runtime.InteropServices.FieldOffset(64)]
        public readonly long[] WorkBits;

        [System.Runtime.InteropServices.FieldOffset(192)]
        public int PollCursor;

        [System.Runtime.InteropServices.FieldOffset(200)]
        public long EarliestDeadline = long.MaxValue;

        [System.Runtime.InteropServices.FieldOffset(208)]
        public long EarliestFlushDeadline = long.MaxValue;

        [System.Runtime.InteropServices.FieldOffset(216)]
        public long NextAutoFlush;

        [System.Runtime.InteropServices.FieldOffset(224)]
        public long PeersPolled;

        [System.Runtime.InteropServices.FieldOffset(232)]
        public long PeersFlushed;

        [System.Runtime.InteropServices.FieldOffset(240)]
        public long PeersDrained;

        public ShardLane(int words)
        {
            // Allocate with 16-element padding so small WorkBits arrays (1..2 words) sit on distinct 128-byte lines.
            WorkBits = new long[Math.Max(words, 16)];
        }
    }
}
