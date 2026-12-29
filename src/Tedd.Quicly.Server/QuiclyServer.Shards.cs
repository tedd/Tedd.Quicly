// Purpose: enable lock-free multi-threaded sharded peer polling and flushing in QuiclyServer with dense per-shard SoA storage and SIMD deadline scans.
// Responsibilities: isolate per-shard work bitsets and dense slot/peer/deadline arrays onto separate cache lines, route admitted peers to dedicated shard threads, and hand closed peers back to Coordinator Shard 0 for finalization.
// Design intent: each QuiclyPeer is owned exclusively by one shard thread after admission so PollShard, FlushShard, PollDue, FlushDue, and SendShared run in O(N_shard) over private cache-resident arrays with zero false sharing.
using System.Numerics;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using System.Runtime.Intrinsics;
using Tedd.Quicly.Core.Control;
using Tedd.Quicly.Core.Session;

namespace Tedd.Quicly.Server;

public sealed partial class QuiclyServer
{
    private readonly int[] _peerShard;
    private readonly long[] _pendingFinalizeBits;
    private int[]? _slotDenseIdx;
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

            _slotDenseIdx = new int[_slots.Length];
            Array.Fill(_slotDenseIdx, -1);
        }
        else
        {
            _shards = null;
            _slotDenseIdx = null;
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
        if (Volatile.Read(ref lane.Work.HasPendingAdds) != 0)
        {
            return 0;
        }

        return Math.Min(Volatile.Read(ref lane.Owner.EarliestDeadline), Volatile.Read(ref lane.Owner.EarliestFlushDeadline));
    }

    internal long TotalPeersPolled()
    {
        long total = _peersPolled;
        ShardLane[]? shards = _shards;
        if (shards is not null)
        {
            for (int i = 1; i < shards.Length; i++)
            {
                total += Volatile.Read(ref shards[i].Owner.PeersPolled);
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
                total += Volatile.Read(ref shards[i].Owner.PeersFlushed);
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
                total += Volatile.Read(ref shards[i].Owner.PeersDrained);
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

        int active = 0;
        for (int s = 0; s < shards.Length; s++)
        {
            ShardLane lane = shards[s];
            if (Volatile.Read(ref lane.Work.HasPendingAdds) != 0)
            {
                active += 4;
            }

            ulong mask = (ulong)Volatile.Read(ref lane.Work.NonZeroWordMask);
            if (mask != 0)
            {
                long[] wb = lane.WorkBits;
                while (mask != 0)
                {
                    int w = BitOperations.TrailingZeroCount(mask);
                    mask &= mask - 1;
                    long bits = Volatile.Read(ref wb[w]);
                    if (bits != 0)
                    {
                        active += BitOperations.PopCount((ulong)bits);
                    }
                }
            }

            if (Volatile.Read(ref lane.Work.HasHighWorkWords) != 0)
            {
                active += 8;
            }

            long ed = s == 0 ? _earliestDeadline : Volatile.Read(ref lane.Owner.EarliestDeadline);
            long efd = s == 0 ? _earliestFlushDeadline : Volatile.Read(ref lane.Owner.EarliestFlushDeadline);
            if (now >= ed || now >= efd)
            {
                active += 4;
            }
        }

        return active;
    }

    internal void FlushShardRangeInline(int startShard, int endShard, long now, uint tick)
    {
        ShardLane[] shards = _shards!;
        if (startShard == 0)
        {
            FlushDenseShard(0, shards[0], now, tick, isShardZero: true);
            startShard = 1;
        }

        for (int s = startShard; s < endShard; s++)
        {
            FlushDenseShard(s, shards[s], now, tick, isShardZero: false);
        }
    }

    internal void FlushShardRangeWorker(int startShard, int endShard, long now, uint tick)
    {
        ShardLane[] shards = _shards!;
        for (int s = startShard; s < endShard; s++)
        {
            FlushDenseShard(s, shards[s], now, tick, isShardZero: false);
        }
    }

    private void AddDenseSlot(ShardLane lane, int slot, QuiclyPeer peer, long deadline, long flushDeadline)
    {
        int[] map = _slotDenseIdx!;
        int existing = map[slot];
        int count = lane.Owner.DenseCount;
        if ((uint)existing < (uint)count && lane.DenseSlots[existing] == slot)
        {
            lane.DensePeers[existing] = peer;
            lane.DenseDeadlines[existing] = deadline;
            lane.DenseFlushDeadlines[existing] = flushDeadline;
            return;
        }

        if (count == lane.DenseSlots.Length)
        {
            lane.GrowDense();
        }

        lane.DenseSlots[count] = slot;
        lane.DensePeers[count] = peer;
        lane.DenseDeadlines[count] = deadline;
        lane.DenseFlushDeadlines[count] = flushDeadline;
        lane.Owner.DenseCount = count + 1;
        map[slot] = count;
    }

    private void RemoveDenseSlot(ShardLane lane, int slot)
    {
        int[]? map = _slotDenseIdx;
        if (map is null)
        {
            return;
        }

        int idx = map[slot];
        if ((uint)idx < (uint)lane.Owner.DenseCount && lane.DenseSlots[idx] == slot)
        {
            RemoveDenseAt(lane, idx);
        }
    }

    private void RemoveDenseAt(ShardLane lane, int idx)
    {
        int[] slots = lane.DenseSlots;
        QuiclyPeer[] peers = lane.DensePeers;
        long[] deadlines = lane.DenseDeadlines;
        long[] flushDeadlines = lane.DenseFlushDeadlines;
        int removedSlot = slots[idx];
        int last = --lane.Owner.DenseCount;
        if (idx != last)
        {
            int movedSlot = slots[last];
            slots[idx] = movedSlot;
            peers[idx] = peers[last];
            deadlines[idx] = deadlines[last];
            flushDeadlines[idx] = flushDeadlines[last];
            _slotDenseIdx![movedSlot] = idx;
        }

        peers[last] = null!;
        deadlines[last] = long.MaxValue;
        flushDeadlines[last] = long.MaxValue;
        _slotDenseIdx![removedSlot] = -1;
    }

    private void DrainShardPendingAdds(int shardIndex, ShardLane lane)
    {
        List<PendingShardAdd>? batch;
        lock (lane.PendingLock)
        {
            batch = lane.PendingAdds;
            if (batch is null || batch.Count == 0)
            {
                Volatile.Write(ref lane.Work.HasPendingAdds, 0);
                return;
            }

            lane.PendingAdds = lane.PendingAddsSpare;
            lane.PendingAddsSpare = batch;
            Volatile.Write(ref lane.Work.HasPendingAdds, 0);
        }

        try
        {
            int n = batch.Count;
            for (int i = 0; i < n; i++)
            {
                PendingShardAdd add = batch[i];
                if (Volatile.Read(ref _peerShard[add.Slot]) != shardIndex || !ReferenceEquals(_slots[add.Slot].Peer, add.Peer))
                {
                    continue;
                }

                if (add.Peer.IsDisposed || add.Peer.State == PeerState.Closed)
                {
                    RequestCoordinatorFinalize(lane, add.Slot);
                    continue;
                }

                AddDenseSlot(lane, add.Slot, add.Peer, add.Deadline, add.FlushDeadline);
                if (add.Deadline < lane.Owner.EarliestDeadline)
                {
                    lane.Owner.EarliestDeadline = add.Deadline;
                }

                if (add.FlushDeadline < lane.Owner.EarliestFlushDeadline)
                {
                    lane.Owner.EarliestFlushDeadline = add.FlushDeadline;
                }
            }
        }
        finally
        {
            batch.Clear();
        }
    }

    private void FlushDenseShard(int shardIndex, ShardLane lane, long now, uint tick, bool isShardZero, bool respectHoldWindows = false)
    {
        if (!isShardZero && Volatile.Read(ref lane.Work.HasPendingAdds) != 0)
        {
            DrainShardPendingAdds(shardIndex, lane);
        }

        int count = lane.Owner.DenseCount;
        if (count == 0)
        {
            return;
        }

        long earliestPoll = long.MaxValue;
        long earliestFlush = long.MaxValue;
        long previousFlush = isShardZero ? _earliestFlushDeadline : lane.Owner.EarliestFlushDeadline;
        if (isShardZero)
        {
            _earliestFlushDeadline = long.MaxValue;
        }

        lane.Owner.EarliestFlushDeadline = long.MaxValue;

        QuiclyPeer[] densePeers = lane.DensePeers;
        long[] denseDeadlines = lane.DenseDeadlines;
        long[] denseFlushDeadlines = lane.DenseFlushDeadlines;
        int thread = Environment.CurrentManagedThreadId;
        int sinceClock = 0;
        bool stale = false;
        bool scanned = false;
        try
        {
            for (int i = 0; i < count; i++)
            {
                QuiclyPeer peer = densePeers[i];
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
                    if (isShardZero)
                    {
                        _peersDrained++;
                    }
                    else
                    {
                        lane.Owner.PeersDrained++;
                    }

                    peer.DrainForFlushGate(tick, now);
                    if (lane.Owner.DenseCount != count || !ReferenceEquals(lane.DensePeers[i], peer))
                    {
                        count = lane.Owner.DenseCount;
                        densePeers = lane.DensePeers;
                        denseDeadlines = lane.DenseDeadlines;
                        denseFlushDeadlines = lane.DenseFlushDeadlines;
                        if (i < count)
                        {
                            i--;
                        }

                        continue;
                    }

                    if (peer.IsDisposed)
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
                    if (isShardZero)
                    {
                        _peersFlushed++;
                    }
                    else
                    {
                        lane.Owner.PeersFlushed++;
                    }

                    if (respectHoldWindows)
                    {
                        peer.FlushDueAt(now, tick);
                    }
                    else
                    {
                        peer.FlushAt(now, tick);
                    }
                    stale = true;
                    if (lane.Owner.DenseCount != count || !ReferenceEquals(lane.DensePeers[i], peer))
                    {
                        count = lane.Owner.DenseCount;
                        densePeers = lane.DensePeers;
                        denseDeadlines = lane.DenseDeadlines;
                        denseFlushDeadlines = lane.DenseFlushDeadlines;
                        if (i < count)
                        {
                            i--;
                        }

                        continue;
                    }
                }

                long d = peer.NextPollDeadlineMicros;
                denseDeadlines[i] = d;
                if (d < earliestPoll)
                {
                    earliestPoll = d;
                }

                long f = peer.NextFlushDeadlineMicros;
                denseFlushDeadlines[i] = f;
                if (f < earliestFlush)
                {
                    earliestFlush = f;
                }
            }

            scanned = true;
        }
        finally
        {
            long mergedFlush = Math.Min(lane.Owner.EarliestFlushDeadline, scanned ? earliestFlush : previousFlush);
            lane.Owner.EarliestFlushDeadline = mergedFlush;
            if (earliestPoll < lane.Owner.EarliestDeadline)
            {
                lane.Owner.EarliestDeadline = earliestPoll;
            }

            if (isShardZero)
            {
                _earliestFlushDeadline = Math.Min(_earliestFlushDeadline, mergedFlush);
                if (earliestPoll < _earliestDeadline)
                {
                    _earliestDeadline = earliestPoll;
                }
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

        ShardLane[]? shards = _shards;
        if (shards is not null)
        {
            for (int s = 1; s < shards.Length; s++)
            {
                if (Volatile.Read(ref shards[s].Work.HasPendingAdds) != 0)
                {
                    DrainShardPendingAdds(s, shards[s]);
                }
            }

            long earliestPoll = long.MaxValue;
            long earliestFlush = long.MaxValue;
            for (int s = 0; s < shards.Length; s++)
            {
                ShardLane lane = shards[s];
                int n = lane.Owner.DenseCount;
                for (int i = 0; i < n; i++)
                {
                    int slot = lane.DenseSlots[i];
                    long d = lane.DenseDeadlines[i];
                    long f = lane.DenseFlushDeadlines[i];
                    _deadlines[slot] = d;
                    _flushDeadlines[slot] = f;
                    if (d < earliestPoll)
                    {
                        earliestPoll = d;
                    }

                    if (f < earliestFlush)
                    {
                        earliestFlush = f;
                    }
                }
            }

            _earliestDeadline = Math.Min(_earliestDeadline, earliestPoll);
            _earliestFlushDeadline = Math.Min(_earliestFlushDeadline, earliestFlush);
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

        _shards = null;
        _slotDenseIdx = null;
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

        int currentShard = Volatile.Read(ref _peerShard[slot]);
        if (currentShard == shardIndex)
        {
            return;
        }

        ShardLane[]? shards = _shards;
        if (shards is null)
        {
            Volatile.Write(ref _peerShard[slot], shardIndex);
            return;
        }

        long d = peer.NextPollDeadlineMicros;
        long f = peer.NextFlushDeadlineMicros;
        if (currentShard == 0)
        {
            ShardLane lane0 = shards[0];
            int idx = _slotDenseIdx![slot];
            if ((uint)idx < (uint)lane0.Owner.DenseCount && lane0.DenseSlots[idx] == slot)
            {
                d = lane0.DenseDeadlines[idx];
                f = lane0.DenseFlushDeadlines[idx];
                RemoveDenseAt(lane0, idx);
            }
        }

        if (shardIndex == 0)
        {
            Volatile.Write(ref _peerShard[slot], 0);
            AddDenseSlot(shards[0], slot, peer, d, f);
            if (d < _earliestDeadline)
            {
                _earliestDeadline = d;
                shards[0].Owner.EarliestDeadline = d;
            }

            if (f < _earliestFlushDeadline)
            {
                _earliestFlushDeadline = f;
                shards[0].Owner.EarliestFlushDeadline = f;
            }

            MarkWorkOnShard(0, slot);
            return;
        }

        ShardLane target = shards[shardIndex];
        lock (target.PendingLock)
        {
            (target.PendingAdds ??= new List<PendingShardAdd>(8)).Add(new PendingShardAdd(slot, peer, d, f));
            Volatile.Write(ref target.Work.HasPendingAdds, 1);
        }

        // Release-publish ownership after queuing PendingAdd so the owning shard thread always sees HasPendingAdds == 1.
        Volatile.Write(ref _peerShard[slot], shardIndex);
        MarkWorkOnShard(shardIndex, slot);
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
        ShardLane lane = _shards![shardIndex];
        if (Volatile.Read(ref lane.Work.HasPendingAdds) != 0)
        {
            DrainShardPendingAdds(shardIndex, lane);
        }

        int dispatched = PollShardMarked(shardIndex, now, ref budget);

        if (now >= lane.Owner.EarliestDeadline)
        {
            dispatched += PollDenseShardDue(shardIndex, lane, now, ref budget, isShardZero: false);
        }

        if (checkAutoFlush && _autoFlushMicros > 0 && now >= lane.Owner.NextAutoFlush)
        {
            lane.Owner.NextAutoFlush = now + _autoFlushMicros;
            FlushDenseShard(shardIndex, lane, now, Volatile.Read(ref _hostTick), isShardZero: false);
        }
        else if (now >= lane.Owner.EarliestFlushDeadline)
        {
            FlushDenseShardDue(lane, now, isShardZero: false);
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

        FlushDenseShard(shardIndex, _shards![shardIndex], _clock.NowMicros, tick, isShardZero: false);
    }

    internal void FlushShardDue(int shardIndex, uint tick = 0)
    {
        FlushDenseShard(shardIndex, _shards![shardIndex], _clock.NowMicros, tick, isShardZero: false, respectHoldWindows: true);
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
        ShardLane lane = _shards![shard];
        int w = slot >> 6;
        ref long word = ref lane.WorkBits[w];
        long bit = 1L << (slot & 63);
        Interlocked.MemoryBarrier();
        if ((Volatile.Read(ref word) & bit) == 0)
        {
            long prev = Interlocked.Or(ref word, bit);
            if (prev == 0)
            {
                if ((uint)w < 64)
                {
                    Interlocked.Or(ref lane.Work.NonZeroWordMask, 1L << w);
                }
                else
                {
                    Volatile.Write(ref lane.Work.HasHighWorkWords, 1);
                }
            }
        }

        if (notify)
        {
            _onShardWork?.Invoke(shard);
        }
    }

    private int PollShardMarked(int shardIndex, long now, ref int budget)
    {
        ShardLane lane = _shards![shardIndex];
        ulong summary = (ulong)Volatile.Read(ref lane.Work.NonZeroWordMask);
        int hasHigh = Volatile.Read(ref lane.Work.HasHighWorkWords);
        if (summary == 0 && hasHigh == 0)
        {
            return 0;
        }

        long[] words = lane.WorkBits;
        if (budget == int.MaxValue && hasHigh == 0)
        {
            ulong mask = (ulong)Interlocked.Exchange(ref lane.Work.NonZeroWordMask, 0);
            int dispatchedFast = 0;
            try
            {
                while (mask != 0)
                {
                    int w = BitOperations.TrailingZeroCount(mask);
                    mask &= mask - 1;
                    long pending = Interlocked.Exchange(ref words[w], 0);
                    if (pending != 0)
                    {
                        dispatchedFast += PollShardWord(shardIndex, lane, w, pending, now, ref budget);
                    }
                }
            }
            finally
            {
                if (mask != 0)
                {
                    Interlocked.Or(ref lane.Work.NonZeroWordMask, (long)mask);
                }
            }

            return dispatchedFast;
        }

        int highWater = Volatile.Read(ref _highWater);
        int count = (highWater + 63) >> 6;
        if (count == 0)
        {
            return 0;
        }

        int cursor = lane.Owner.PollCursor < highWater ? lane.Owner.PollCursor : 0;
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

            if (!(i == 0 && below != 0) && (uint)w < 64)
            {
                Interlocked.And(ref lane.Work.NonZeroWordMask, ~(1L << w));
            }

            long pending = i == 0 && below != 0 ? Interlocked.And(ref words[w], below) & ~below : Interlocked.Exchange(ref words[w], 0);
            dispatched += PollShardWord(shardIndex, lane, w, pending, now, ref budget);
        }

        if (below != 0 && (Volatile.Read(ref words[start]) & below) != 0)
        {
            if ((uint)start < 64)
            {
                Interlocked.And(ref lane.Work.NonZeroWordMask, ~(1L << start));
            }

            dispatched += PollShardWord(shardIndex, lane, start, Interlocked.And(ref words[start], ~below) & below, now, ref budget);
        }

        if (hasHigh != 0 && budget > 0)
        {
            bool anyHigh = false;
            for (int w = 64; w < count; w++)
            {
                if (Volatile.Read(ref words[w]) != 0)
                {
                    anyHigh = true;
                    break;
                }
            }

            if (!anyHigh)
            {
                Volatile.Write(ref lane.Work.HasHighWorkWords, 0);
            }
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
                if ((uint)w < 64)
                {
                    Interlocked.Or(ref lane.Work.NonZeroWordMask, 1L << w);
                }
                else
                {
                    Volatile.Write(ref lane.Work.HasHighWorkWords, 1);
                }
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

        if (_slotDenseIdx![slot] < 0 && Volatile.Read(ref lane.Work.HasPendingAdds) != 0)
        {
            DrainShardPendingAdds(shardIndex, lane);
        }

        QuiclyPeer? peer = _slots[slot].Peer;
        if (peer is null)
        {
            RemoveDenseSlot(lane, slot);
            return 0;
        }

        if (peer.IsDisposed || peer.State == PeerState.Closed)
        {
            RequestCoordinatorFinalize(lane, slot);
            return 0;
        }

        SlotInfo? info = _info[slot];
        if (info?.Sink is { } sink && sink.TakeLimitClose() && peer.State is not (PeerState.Closing or PeerState.Closed))
        {
            peer.Close(new CloseReason(QuiclyErrorCode.LimitExceeded, "too many connections from this address"));
        }

        if (peer.State == PeerState.Closed)
        {
            RequestCoordinatorFinalize(lane, slot);
            return 0;
        }

        if (PollOverride is null && !peer.HasPendingWorkAt(now))
        {
            UpdateShardDeadlines(lane, slot, peer);
            return 0;
        }

        lane.Owner.PeersPolled++;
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
                    lane.Owner.PollCursor = slot + 1;
                }
            }
        }

        if (!ReferenceEquals(_slots[slot].Peer, peer))
        {
            RemoveDenseSlot(lane, slot);
            return dispatched;
        }

        if (peer.IsDisposed || peer.State == PeerState.Closed)
        {
            RequestCoordinatorFinalize(lane, slot);
            return dispatched;
        }

        UpdateShardDeadlines(lane, slot, peer);
        if (peer.HasPendingPollWorkAt(now) && peer.NextPollDeadlineMicros > now)
        {
            MarkWorkOnShard(shardIndex, slot);
        }

        return dispatched;
    }

    private int PollDenseShardDue(int shardIndex, ShardLane lane, long now, ref int budget, bool isShardZero)
    {
        int dispatched = 0;
        long earliest = long.MaxValue;
        long previous = isShardZero ? _earliestDeadline : lane.Owner.EarliestDeadline;
        if (isShardZero)
        {
            _earliestDeadline = long.MaxValue;
        }

        lane.Owner.EarliestDeadline = long.MaxValue;
        bool scanned = false;
        try
        {
            int count = lane.Owner.DenseCount;
            int[] denseSlots = lane.DenseSlots;
            long[] deadlines = lane.DenseDeadlines;
            int i = 0;

            if (Vector256.IsHardwareAccelerated && count >= Vector256<long>.Count)
            {
                Vector256<long> nowVec = Vector256.Create(now);
                Vector256<long> minVec = Vector256.Create(long.MaxValue);
                for (; i + Vector256<long>.Count <= count; i += Vector256<long>.Count)
                {
                    Vector256<long> block = Vector256.LoadUnsafe(ref MemoryMarshal.GetArrayDataReference(deadlines), (nuint)i);
                    uint notDue = Vector256.GreaterThan(block, nowVec).ExtractMostSignificantBits();
                    if (notDue != 0xFu)
                    {
                        int blockEnd = i + Vector256<long>.Count;
                        for (int k = i; k < blockEnd && k < count; k++)
                        {
                            while (k < count && deadlines[k] <= now)
                            {
                                int slot = denseSlots[k];
                                dispatched += isShardZero
                                    ? PollSlot(slot, now, ref budget)
                                    : PollNonZeroShardSlot(shardIndex, lane, slot, now, ref budget);
                                count = lane.Owner.DenseCount;
                                denseSlots = lane.DenseSlots;
                                deadlines = lane.DenseDeadlines;
                                if (k >= count || denseSlots[k] == slot)
                                {
                                    break;
                                }
                            }
                        }

                        if (i + Vector256<long>.Count > count)
                        {
                            for (int k = i; k < count; k++)
                            {
                                long d = deadlines[k];
                                if (d < earliest)
                                {
                                    earliest = d;
                                }
                            }

                            i = count;
                            break;
                        }

                        block = Vector256.LoadUnsafe(ref MemoryMarshal.GetArrayDataReference(deadlines), (nuint)i);
                    }

                    minVec = Vector256.Min(minVec, block);
                }

                Vector128<long> min128 = Vector128.Min(minVec.GetLower(), minVec.GetUpper());
                earliest = Math.Min(min128.GetElement(0), min128.GetElement(1));
            }

            for (; i < count; i++)
            {
                while (i < count && deadlines[i] <= now)
                {
                    int slot = denseSlots[i];
                    dispatched += isShardZero
                        ? PollSlot(slot, now, ref budget)
                        : PollNonZeroShardSlot(shardIndex, lane, slot, now, ref budget);
                    count = lane.Owner.DenseCount;
                    denseSlots = lane.DenseSlots;
                    deadlines = lane.DenseDeadlines;
                    if (i >= count || denseSlots[i] == slot)
                    {
                        break;
                    }
                }

                if (i < count)
                {
                    long d = deadlines[i];
                    if (d < earliest)
                    {
                        earliest = d;
                    }
                }
            }

            scanned = true;
        }
        finally
        {
            long merged = Math.Min(lane.Owner.EarliestDeadline, scanned ? earliest : previous);
            lane.Owner.EarliestDeadline = merged;
            if (isShardZero)
            {
                _earliestDeadline = Math.Min(_earliestDeadline, merged);
            }
        }

        return dispatched;
    }

    private void FlushDenseShardDue(ShardLane lane, long now, bool isShardZero)
    {
        long earliest = long.MaxValue;
        long previous = isShardZero ? _earliestFlushDeadline : lane.Owner.EarliestFlushDeadline;
        if (isShardZero)
        {
            _earliestFlushDeadline = long.MaxValue;
        }

        lane.Owner.EarliestFlushDeadline = long.MaxValue;
        bool scanned = false;
        try
        {
            int count = lane.Owner.DenseCount;
            int[] denseSlots = lane.DenseSlots;
            QuiclyPeer[] densePeers = lane.DensePeers;
            long[] deadlines = lane.DenseFlushDeadlines;
            int i = 0;

            if (Vector256.IsHardwareAccelerated && count >= Vector256<long>.Count)
            {
                Vector256<long> nowVec = Vector256.Create(now);
                Vector256<long> minVec = Vector256.Create(long.MaxValue);
                for (; i + Vector256<long>.Count <= count; i += Vector256<long>.Count)
                {
                    Vector256<long> block = Vector256.LoadUnsafe(ref MemoryMarshal.GetArrayDataReference(deadlines), (nuint)i);
                    uint notDue = Vector256.GreaterThan(block, nowVec).ExtractMostSignificantBits();
                    if (notDue != 0xFu)
                    {
                        int blockEnd = i + Vector256<long>.Count;
                        for (int k = i; k < blockEnd && k < count; k++)
                        {
                            while (k < count && deadlines[k] <= now)
                            {
                                int slot = denseSlots[k];
                                FlushDenseIndex(lane, k, densePeers[k], now, isShardZero);
                                count = lane.Owner.DenseCount;
                                denseSlots = lane.DenseSlots;
                                densePeers = lane.DensePeers;
                                deadlines = lane.DenseFlushDeadlines;
                                if (k >= count || denseSlots[k] == slot)
                                {
                                    break;
                                }
                            }
                        }

                        if (i + Vector256<long>.Count > count)
                        {
                            for (int k = i; k < count; k++)
                            {
                                long d = deadlines[k];
                                if (d < earliest)
                                {
                                    earliest = d;
                                }
                            }

                            i = count;
                            break;
                        }

                        block = Vector256.LoadUnsafe(ref MemoryMarshal.GetArrayDataReference(deadlines), (nuint)i);
                    }

                    minVec = Vector256.Min(minVec, block);
                }

                Vector128<long> min128 = Vector128.Min(minVec.GetLower(), minVec.GetUpper());
                earliest = Math.Min(min128.GetElement(0), min128.GetElement(1));
            }

            for (; i < count; i++)
            {
                while (i < count && deadlines[i] <= now)
                {
                    int slot = denseSlots[i];
                    FlushDenseIndex(lane, i, densePeers[i], now, isShardZero);
                    count = lane.Owner.DenseCount;
                    denseSlots = lane.DenseSlots;
                    densePeers = lane.DensePeers;
                    deadlines = lane.DenseFlushDeadlines;
                    if (i >= count || denseSlots[i] == slot)
                    {
                        break;
                    }
                }

                if (i < count)
                {
                    long d = deadlines[i];
                    if (d < earliest)
                    {
                        earliest = d;
                    }
                }
            }

            scanned = true;
        }
        finally
        {
            long merged = Math.Min(lane.Owner.EarliestFlushDeadline, scanned ? earliest : previous);
            lane.Owner.EarliestFlushDeadline = merged;
            if (isShardZero)
            {
                _earliestFlushDeadline = Math.Min(_earliestFlushDeadline, merged);
            }
        }
    }

    private void FlushDenseIndex(ShardLane lane, int idx, QuiclyPeer? peer, long now, bool isShardZero)
    {
        if (peer is null || peer.IsDisposed)
        {
            lane.DenseFlushDeadlines[idx] = long.MaxValue;
            return;
        }

        if (isShardZero)
        {
            _peersFlushed++;
        }
        else
        {
            lane.Owner.PeersFlushed++;
        }

        peer.FlushDueAt(now, _hostTick);
        if (idx < lane.Owner.DenseCount && ReferenceEquals(lane.DensePeers[idx], peer))
        {
            long d = peer.NextPollDeadlineMicros;
            lane.DenseDeadlines[idx] = d;
            if (d < lane.Owner.EarliestDeadline)
            {
                lane.Owner.EarliestDeadline = d;
                if (isShardZero && d < _earliestDeadline)
                {
                    _earliestDeadline = d;
                }
            }

            long f = peer.NextFlushDeadlineMicros;
            lane.DenseFlushDeadlines[idx] = f;
            if (f < lane.Owner.EarliestFlushDeadline)
            {
                lane.Owner.EarliestFlushDeadline = f;
                if (isShardZero && f < _earliestFlushDeadline)
                {
                    _earliestFlushDeadline = f;
                }
            }
        }
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private void UpdateShardDeadlines(ShardLane lane, int slot, QuiclyPeer peer)
    {
        long deadline = peer.NextPollDeadlineMicros;
        long flush = peer.NextFlushDeadlineMicros;
        int idx = _slotDenseIdx![slot];
        if ((uint)idx < (uint)lane.Owner.DenseCount && lane.DenseSlots[idx] == slot)
        {
            lane.DenseDeadlines[idx] = deadline;
            lane.DenseFlushDeadlines[idx] = flush;
        }

        if (deadline < lane.Owner.EarliestDeadline)
        {
            lane.Owner.EarliestDeadline = deadline;
        }

        if (flush < lane.Owner.EarliestFlushDeadline)
        {
            lane.Owner.EarliestFlushDeadline = flush;
        }
    }

    /// <summary>Hands a closed peer on a non-zero shard back to Coordinator Shard 0 for FinalizeSlot.</summary>
    private void RequestCoordinatorFinalize(ShardLane lane, int slot)
    {
        // Remove from this shard's dense SoA arrays while still owning the slot, then clear ownership and notify Shard 0.
        RemoveDenseSlot(lane, slot);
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

    private readonly record struct PendingShardAdd(int Slot, QuiclyPeer Peer, long Deadline, long FlushDeadline);

    /// <summary>
    /// Cache-line-isolated cross-thread work summary flags (written by transport threads and Coordinator).
    /// Explicit 192-byte struct layout guarantees >= 64 bytes of padding on both sides.
    /// </summary>
    [StructLayout(LayoutKind.Explicit, Size = 192)]
    private struct ShardWorkHeader
    {
        [FieldOffset(64)]
        public long NonZeroWordMask;

        [FieldOffset(72)]
        public int HasHighWorkWords;

        [FieldOffset(76)]
        public int HasPendingAdds;
    }

    /// <summary>
    /// Cache-line-isolated shard-owner-exclusive cursors and statistics (never written by other threads).
    /// </summary>
    [StructLayout(LayoutKind.Explicit, Size = 192)]
    private struct ShardOwnerState
    {
        [FieldOffset(64)]
        public int DenseCount;

        [FieldOffset(68)]
        public int PollCursor;

        [FieldOffset(72)]
        public long EarliestDeadline;

        [FieldOffset(80)]
        public long EarliestFlushDeadline;

        [FieldOffset(88)]
        public long NextAutoFlush;

        [FieldOffset(96)]
        public long PeersPolled;

        [FieldOffset(104)]
        public long PeersFlushed;

        [FieldOffset(112)]
        public long PeersDrained;
    }

    /// <summary>
    /// Cache-line-isolated state for one server shard, combining lock-free incoming work bitsets with private dense
    /// Structure-of-Arrays (SoA) peer/slot/deadline tables so each shard scans only its own peers with zero false sharing.
    /// </summary>
    private sealed class ShardLane
    {
        private const int InitialDenseCapacity = 16;

        public readonly long[] WorkBits;
        public readonly Lock PendingLock = new();
        public List<PendingShardAdd>? PendingAdds;
        public List<PendingShardAdd>? PendingAddsSpare;

        public int[] DenseSlots;
        public QuiclyPeer[] DensePeers;
        public long[] DenseDeadlines;
        public long[] DenseFlushDeadlines;

        public ShardWorkHeader Work;
        public ShardOwnerState Owner;

        public ShardLane(int words)
        {
            // Allocate with >= 16-element padding so small WorkBits arrays sit on distinct 128-byte lines.
            WorkBits = new long[Math.Max(words, 16)];
            DenseSlots = new int[InitialDenseCapacity];
            DensePeers = new QuiclyPeer[InitialDenseCapacity];
            DenseDeadlines = new long[InitialDenseCapacity];
            Array.Fill(DenseDeadlines, long.MaxValue);
            DenseFlushDeadlines = new long[InitialDenseCapacity];
            Array.Fill(DenseFlushDeadlines, long.MaxValue);
            Owner.EarliestDeadline = long.MaxValue;
            Owner.EarliestFlushDeadline = long.MaxValue;
        }

        [MethodImpl(MethodImplOptions.NoInlining)]
        public void GrowDense()
        {
            int oldCap = DenseSlots.Length;
            int newCap = oldCap * 2;
            Array.Resize(ref DenseSlots, newCap);
            Array.Resize(ref DensePeers, newCap);
            Array.Resize(ref DenseDeadlines, newCap);
            Array.Fill(DenseDeadlines, long.MaxValue, oldCap, newCap - oldCap);
            Array.Resize(ref DenseFlushDeadlines, newCap);
            Array.Fill(DenseFlushDeadlines, long.MaxValue, oldCap, newCap - oldCap);
        }
    }
}
