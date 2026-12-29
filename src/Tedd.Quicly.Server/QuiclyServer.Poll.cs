using System.Numerics;
using System.Runtime.InteropServices;
using System.Runtime.Intrinsics;
using Tedd.Quicly.Core.Control;
using Tedd.Quicly.Core.Session;

namespace Tedd.Quicly.Server;

// Game thread: PollAll (work bits, split poll/flush deadlines, session expiry, queued events, auto flush) and FlushAll.
public sealed partial class QuiclyServer
{
    private readonly List<SessionEndInfo> _endedSessions = [];
    private int _endedHead;
    private bool _inPollAll;
    private int _pollCursor;
    private long _nextAutoFlush;
    private long _pollAllCalls;
    private long _peersPolled;
    private long _peersFlushed;
    private long _peersDrained;
    private long _prevTotalPeersFlushed;
    private int _lastPollActivePeers;
    private int _lastSendSharedAdmitted;
    private bool _hasFlushedOnce;
    private long _earliestFlushDeadline = long.MaxValue;

    /// <summary>The tick the host last passed to <see cref="FlushAll"/>, which <see cref="FlushDue"/> passes on.</summary>
    private uint _hostTick;

    /// <summary>
    /// Test seam: replaces the peers' <see cref="QuiclyPeer.Poll"/> inside PollAll, and with it the
    /// <see cref="QuiclyPeer.HasPendingWork"/> probe that decides whether a marked peer is polled at all (the override
    /// decides what a poll finds, so the peer's own level says nothing about it).
    /// </summary>
    internal Func<QuiclyPeer, int, int>? PollOverride { get; set; }

    /// <summary>Peers <see cref="FlushAll"/> really flushed (the others its gate proved idle); for tests and measurements.</summary>
    internal long PeersFlushed => TotalPeersFlushed();

    /// <summary>Peers whose completions <see cref="FlushAll"/> drained without a Flush first; for tests and measurements.</summary>
    internal long PeersDrained => TotalPeersDrained();

    /// <summary>
    /// Clock micros (<see cref="PeerOptions.Clock"/>) of the earliest deadline <see cref="PollAll"/> has to serve: the
    /// peers' own timers (ping, heartbeat, admission timeout, close linger, stream idle sweep) and the sessions waiting for
    /// a resume. <see cref="long.MaxValue"/> when nothing is scheduled. A host that sleeps between passes sleeps its polling
    /// loop until this time (and wakes early on <see cref="PeerOptions.WorkSignal"/>, which the server turns into a marked
    /// slot); <see cref="QuiclyPeer.NextFlushDeadlineMicros"/> work is <em>not</em> in here, because Poll cannot serve it.
    /// </summary>
    public long NextPollDeadlineMicros => Math.Min(_earliestDeadline, _sessions.EarliestExpiry);

    /// <summary>
    /// Clock micros of the earliest deadline only a flush can serve: the peers' engine work (retries, expiry, a send cap's
    /// refill time, the acks a ReliableLatest value is owed, Bulk control; <see cref="QuiclyPeer.NextFlushDeadlineMicros"/>)
    /// and the <see cref="PeerOptions.AutoFlushInterval"/> schedule, or <see cref="long.MaxValue"/>. <see cref="PollAll"/>
    /// serves it itself — it flushes the peers whose deadline is due, not every peer — so a host that calls PollAll often
    /// enough needs it for nothing; a host that sleeps between passes wakes for it.
    /// </summary>
    public long NextFlushDeadlineMicros =>
        _autoFlushMicros > 0 ? Math.Min(_earliestFlushDeadline, _nextAutoFlush) : _earliestFlushDeadline;

    /// <summary>
    /// Runs the game-thread side of every peer that has something to do (game thread): activates newly accepted connections,
    /// applies admission decisions, then polls each peer whose <see cref="PeerOptions.WorkSignal"/> reported work (and whose
    /// <see cref="QuiclyPeer.HasPendingWork"/> confirms it) or whose next poll deadline (ping, timeout, linger) is due.
    /// Raises <see cref="PeerAdmitted"/>, <see cref="PeerClosed"/>, <see cref="SessionEnded"/> and the events other threads
    /// queued (<see cref="AdmissionFailed"/>, <see cref="CertificateConsumerFailed"/>), releases closed peers, flushes every
    /// peer when the <see cref="PeerOptions.AutoFlushInterval"/> is due and otherwise the peers whose engine deadline
    /// (<see cref="QuiclyPeer.NextFlushDeadlineMicros"/>) is due. Idle peers are skipped; allocation-free in steady state.
    /// Exceptions from <see cref="PeerClosed"/> and <see cref="SessionEnded"/> handlers propagate (the remaining peers keep
    /// their work, and the remaining <see cref="SessionEnded"/> events stay queued, for the next call); a
    /// <see cref="PeerAdmitted"/> handler runs inside its peer's state change, so its exception is recorded as that peer's
    /// callback fault instead. A call from inside one of its own events returns 0.
    /// </summary>
    /// <remarks>
    /// With a <paramref name="maxItems"/> budget the peers with work are served round-robin: a call that runs out of budget
    /// makes the next one start after the peer that used the budget up, so a busy peer in a low slot cannot starve the others.
    /// </remarks>
    /// <param name="maxItems">Most messages to dispatch to handlers in this call, across all peers.</param>
    /// <returns>Messages dispatched to handlers.</returns>
    /// <exception cref="ObjectDisposedException">The server is disposed.</exception>
    public int PollAll(int maxItems = int.MaxValue)
    {
        ThrowIfDisposed();
        ArgumentOutOfRangeException.ThrowIfNegative(maxItems);
        if (_inPollAll)
        {
            return 0;
        }

        _inPollAll = true;
        try
        {
            _pollAllCalls++;
            if (Volatile.Read(ref _activationCount) != 0)
            {
                ActivatePending();
            }

            if (Volatile.Read(ref _decisionCount) != 0)
            {
                ApplyDecisions();
            }

            if (_shardCount > 1 && Volatile.Read(ref _pendingFinalizeCount) != 0)
            {
                DrainPendingFinalizations();
            }

            long now = _cachedClock is not null ? _cachedClock.Refresh() : _clock.NowMicros;
            int budget = maxItems;
            int dispatched;
            if (_adaptive is { Mode: ShardExecutionMode.AdaptiveTickDriven } tickExec && _shardCount > 1)
            {
                if (budget == int.MaxValue)
                {
                    int activeEstimate = EstimateActivePollPeers(now);
                    _lastPollActivePeers = activeEstimate;
                    dispatched = tickExec.RunPollWave(now, activeEstimate);
                }
                else
                {
                    dispatched = PollShardZeroCore(now, ref budget);
                    for (int s = 1; s < _shardCount && budget > 0; s++)
                    {
                        dispatched += PollNonZeroShardAt(s, now, ref budget, checkAutoFlush: false);
                    }
                }

                if (Volatile.Read(ref _pendingFinalizeCount) != 0)
                {
                    DrainPendingFinalizations();
                }
            }
            else
            {
                dispatched = PollShardZeroCore(now, ref budget);
            }

            if (now >= _sessions.EarliestExpiry)
            {
                SweepSessions(now);
            }

            if (_endedHead < _endedSessions.Count)
            {
                RaiseEndedSessions();
            }

            if (_sharedTrackedCount != 0)
            {
                PruneShared();
            }

            // Poll never runs a scheduler pass, so engine work waits for a flush: the auto-flush schedule flushes every peer, and
            // otherwise the peers whose engine deadline is due are flushed, not all of them (docs/design/session-layer.md §4.7).
            if (_autoFlushMicros > 0 && now >= _nextAutoFlush)
            {
                _nextAutoFlush = now + _autoFlushMicros;
                FlushAll();
            }
            else if (now >= _earliestFlushDeadline)
            {
                FlushDue(now);
            }

            RaiseQueuedEvents();
            return dispatched;
        }
        finally
        {
            _inPollAll = false;
        }
    }

    /// <summary>
    /// Flushes every peer (game thread): transmits what was sent since the last flush and runs each peer's time-driven work
    /// (<see cref="QuiclyPeer.Flush"/>). Call it once per tick after the game logic sent its updates; <see cref="PollAll"/>
    /// also calls it on the <see cref="PeerOptions.AutoFlushInterval"/> schedule (a peer's own engine deadline makes PollAll
    /// flush that peer alone, with the tick last passed here). Peers the application
    /// disposed itself are skipped, and so are peers for which a Flush would do nothing: nothing sent since their last flush
    /// (from any thread), nothing left queued, no completion, waiter or poll to follow up, no deadline due. A send made
    /// before the call is transmitted by it; a send from another thread that races the call is transmitted by this call or
    /// the next one, exactly as with an unconditional Flush.
    /// </summary>
    /// <param name="tick">The simulation tick carried in packed containers; 0 = none.</param>
    /// <exception cref="ObjectDisposedException">The server is disposed.</exception>
    public void FlushAll(uint tick = 0)
    {
        ThrowIfDisposed();
        if (!_inPollAll)
        {
            _hostTick = tick;
        }

        if (Volatile.Read(ref _activationCount) != 0)
        {
            ActivatePending();
        }

        long now = _cachedClock is not null ? _cachedClock.Refresh() : _clock.NowMicros;
        if (_adaptive is { Mode: ShardExecutionMode.AdaptiveTickDriven } tickExec && _shardCount > 1)
        {
            int admitted = _admittedSet.Count;
            long flushedBefore = TotalPeersFlushed();
            int recentFlushed = _hasFlushedOnce
                ? (int)Math.Clamp(flushedBefore - _prevTotalPeersFlushed, 0, admitted)
                : admitted;
            int activeHint = Math.Max(recentFlushed, Math.Max(_lastPollActivePeers, _lastSendSharedAdmitted));
            if (activeHint > admitted)
            {
                activeHint = admitted;
            }

            _lastSendSharedAdmitted = 0;
            int idlePeers = admitted - activeHint;
            // Idle quiescent peers hit the ~15ns CanSkipFlush->SkipFlush path (~32x cheaper than an active FlushAt).
            int effectiveFlushWork = activeHint + (idlePeers >> 5);
            tickExec.RunFlushWave(now, tick, effectiveFlushWork);
            _prevTotalPeersFlushed = flushedBefore;
            _hasFlushedOnce = true;
            return;
        }

        FlushShardZeroCore(now, tick, respectHoldWindows: false);
    }

    internal void FlushShardZeroAutonomous()
    {
        long now = _cachedClock is not null ? _cachedClock.Refresh() : _clock.NowMicros;
        FlushShardZeroCore(now, Volatile.Read(ref _hostTick), respectHoldWindows: true);
    }

    internal long GetCoordinatorNextDeadlineMicros()
    {
        if (Volatile.Read(ref _activationCount) != 0
            || Volatile.Read(ref _decisionCount) != 0
            || Volatile.Read(ref _pendingFinalizeCount) != 0)
        {
            return 0;
        }

        return Math.Min(NextPollDeadlineMicros, NextFlushDeadlineMicros);
    }

    private int PollShardZeroCore(long now, ref int budget)
    {
        int dispatched = _shardCount > 1 ? PollShardMarked(0, now, ref budget) : PollMarked(now, ref budget);
        if (now >= _earliestDeadline)
        {
            dispatched += PollDue(now, ref budget);
        }

        return dispatched;
    }

    private void FlushShardZeroCore(long now, uint tick, bool respectHoldWindows = false)
    {
        if (_shards is { } shards)
        {
            FlushDenseShard(0, shards[0], now, tick, isShardZero: true, respectHoldWindows: respectHoldWindows);
            return;
        }

        int count = _highWater;
        long earliestFlush = long.MaxValue;
        long previous = _earliestFlushDeadline;
        _earliestFlushDeadline = long.MaxValue;
        bool scanned = false;
        int thread = Environment.CurrentManagedThreadId;

        // One clock read serves the skip decisions of many peers (a Flush reads its own): it is read again before the first
        // skip after a real flush and after every 64 skips, so no skipped peer is judged by a clock older than that.
        int sinceClock = 0;
        bool stale = false;
        try
        {
            for (int slot = 0; slot < count; slot++)
            {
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
                    _peersDrained++;
                    // Only transport completions wait: route them as the Flush would first. The peer's own control traffic
                    // (pings) touches no engine and leaves the peer skippable; anything else asks for the rest of the Flush.
                    peer.DrainForFlushGate(tick, now);
                    if (!ReferenceEquals(_slots[slot].Peer, peer) || peer.IsDisposed)
                    {
                        continue; // released or disposed by a completion continuation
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
                    _peersFlushed++;
                    if (respectHoldWindows)
                    {
                        peer.FlushDueAt(now, tick);
                    }
                    else
                    {
                        peer.FlushAt(now, tick);
                    }

                    stale = true;
                    if (!ReferenceEquals(_slots[slot].Peer, peer))
                    {
                        continue; // released by a completion continuation
                    }
                }

                UpdateDeadlines(slot, peer);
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
            // A peer activated (or flushed) while the scan ran lowered the field again; keep the lower of the two.
            _earliestFlushDeadline = Math.Min(_earliestFlushDeadline, scanned ? earliestFlush : previous);
        }
    }

    /// <summary>
    /// Flushes the peers whose engine deadline (<see cref="QuiclyPeer.NextFlushDeadlineMicros"/>) is due (game thread,
    /// <see cref="PollAll"/>): work only a scheduler pass serves — a retry, expiry, a send cap's refill, the acks a
    /// ReliableLatest value is owed, Bulk control — reaches the wire without a flush of every other peer. The scan reads the
    /// dense array of flush deadlines only; each flushed peer runs with the tick the host last passed to <see cref="FlushAll"/>.
    /// </summary>
    private void FlushDue(long now)
    {
        if (_shards is { } shards)
        {
            FlushDenseShardDue(shards[0], now, isShardZero: true);
            return;
        }

        long earliest = long.MaxValue;
        long[] deadlines = _flushDeadlines;
        int count = _highWater;
        int slot = 0;

        // As in PollDue: deadlines set while the scan runs lower _earliestFlushDeadline again, and the scan's own minimum is
        // merged in at the end; a continuation that throws leaves it no later than before.
        long previous = _earliestFlushDeadline;
        _earliestFlushDeadline = long.MaxValue;
        bool scanned = false;
        try
        {
            if (Vector256.IsHardwareAccelerated && count >= Vector256<long>.Count)
            {
                ref long d0 = ref MemoryMarshal.GetArrayDataReference(deadlines);
                Vector256<long> nowVector = Vector256.Create(now);
                Vector256<long> minimum = Vector256.Create(long.MaxValue);
                int last = count - Vector256<long>.Count;
                for (; slot <= last; slot += Vector256<long>.Count)
                {
                    Vector256<long> block = Vector256.LoadUnsafe(ref d0, (nuint)slot);
                    uint notDue = Vector256.GreaterThan(block, nowVector).ExtractMostSignificantBits();
                    if (notDue != 0xFu)
                    {
                        uint due = (~notDue) & 0xFu;
                        while (due != 0)
                        {
                            int laneBit = BitOperations.TrailingZeroCount(due);
                            due &= due - 1;
                            FlushSlot(slot + laneBit, now);
                        }

                        block = Vector256.LoadUnsafe(ref d0, (nuint)slot);
                    }

                    minimum = Vector256.Min(minimum, block);
                }

                Vector128<long> min128 = Vector128.Min(minimum.GetLower(), minimum.GetUpper());
                earliest = Math.Min(min128.GetElement(0), min128.GetElement(1));
            }
            else if (Vector.IsHardwareAccelerated && count >= Vector<long>.Count)
            {
                Vector<long> nowVector = new(now);
                Vector<long> minimum = new(long.MaxValue);
                int last = count - Vector<long>.Count;
                for (; slot <= last; slot += Vector<long>.Count)
                {
                    Vector<long> block = new(deadlines, slot);
                    if (Vector.LessThanOrEqualAny(block, nowVector))
                    {
                        for (int k = slot; k < slot + Vector<long>.Count; k++)
                        {
                            if (deadlines[k] <= now)
                            {
                                FlushSlot(k, now);
                            }
                        }

                        block = new Vector<long>(deadlines, slot);
                    }

                    minimum = Vector.Min(minimum, block);
                }

                for (int k = 0; k < Vector<long>.Count; k++)
                {
                    earliest = Math.Min(earliest, minimum[k]);
                }
            }

            for (; slot < count; slot++)
            {
                if (deadlines[slot] <= now)
                {
                    FlushSlot(slot, now);
                }

                earliest = Math.Min(earliest, deadlines[slot]);
            }

            scanned = true;
        }
        finally
        {
            _earliestFlushDeadline = Math.Min(_earliestFlushDeadline, scanned ? earliest : previous);
        }
    }

    /// <summary>Flushes one peer for <see cref="FlushDue"/> (respecting <see cref="Core.Channels.ChannelOptions.HoldUntilFlushWindow"/>) and records its new deadlines.</summary>
    private void FlushSlot(int slot, long now)
    {
        if (_shardCount > 1 && Volatile.Read(ref _peerShard[slot]) != 0)
        {
            return;
        }

        QuiclyPeer? peer = _slots[slot].Peer;
        if (peer is null || peer.IsDisposed)
        {
            _flushDeadlines[slot] = long.MaxValue; // nothing to flush; PollAll releases the slot
            return;
        }

        _peersFlushed++;
        peer.FlushDueAt(now, _hostTick);
        if (ReferenceEquals(_slots[slot].Peer, peer))
        {
            UpdateDeadlines(slot, peer); // not when a completion continuation released the slot
        }
    }

    /// <summary>
    /// Polls every live peer regardless of work, for the measurement that compares the naive loop with <see cref="PollAll"/>.
    /// Not a substitute for it: no events, no slot release (a peer that closes here is marked for the next PollAll).
    /// </summary>
    internal int PollEveryPeer()
    {
        int dispatched = 0;
        for (int slot = 0; slot < _highWater; slot++)
        {
            if (_slots[slot].Peer is not { } peer || peer.IsDisposed)
            {
                continue;
            }

            dispatched += peer.Poll();
            if (peer.State == PeerState.Closed)
            {
                MarkWork(slot);
            }
        }

        return dispatched;
    }

    /// <summary>
    /// Polls the peers whose work bit is set, round-robin from <see cref="_pollCursor"/>: the bits of the cursor's word from the
    /// cursor up, the words after it, the words before it, and last the bits of the cursor's word below the cursor.
    /// </summary>
    private int PollMarked(long now, ref int budget)
    {
        long[] words = _workBits;
        int count = (_highWater + 63) >> 6;
        if (count == 0)
        {
            return 0;
        }

        int cursor = _pollCursor < _highWater ? _pollCursor : 0;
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

            // In the cursor's word only the bits from the cursor up are taken now; the ones below stay set for the end.
            long pending = i == 0 && below != 0 ? Interlocked.And(ref words[w], below) & ~below : Interlocked.Exchange(ref words[w], 0);
            dispatched += PollWord(w, pending, now, ref budget);
        }

        if (below != 0 && (Volatile.Read(ref words[start]) & below) != 0)
        {
            dispatched += PollWord(start, Interlocked.And(ref words[start], ~below) & below, now, ref budget);
        }

        return dispatched;
    }

    /// <summary>Polls the slots whose bits are in <paramref name="pending"/> (taken from word <paramref name="w"/>).</summary>
    private int PollWord(int w, long pending, long now, ref int budget)
    {
        int dispatched = 0;
        try
        {
            while (pending != 0)
            {
                int slot = (w << 6) + BitOperations.TrailingZeroCount(pending);
                dispatched += PollSlot(slot, now, ref budget);
                pending &= pending - 1;
            }
        }
        finally
        {
            if (pending != 0)
            {
                Interlocked.Or(ref _workBits[w], pending); // a handler threw: keep the rest (and the thrower) for the next call
            }
        }

        return dispatched;
    }

    private int PollDue(long now, ref int budget)
    {
        if (_shards is { } shards)
        {
            return PollDenseShardDue(0, shards[0], now, ref budget, isShardZero: true);
        }

        int dispatched = 0;
        long earliest = long.MaxValue;
        long[] deadlines = _deadlines;
        int count = _highWater;
        int slot = 0;

        // Deadlines set while the scan runs (the polled peers' next ones, peers a handler activated through FlushAll) lower
        // _earliestDeadline again, and the scan's own minimum is merged in at the end. A handler that throws leaves it no
        // later than before, so the next call scans again.
        long previous = _earliestDeadline;
        _earliestDeadline = long.MaxValue;
        bool scanned = false;
        try
        {
            if (Vector256.IsHardwareAccelerated && count >= Vector256<long>.Count)
            {
                ref long d0 = ref MemoryMarshal.GetArrayDataReference(deadlines);
                Vector256<long> nowVector = Vector256.Create(now);
                Vector256<long> minimum = Vector256.Create(long.MaxValue);
                int last = count - Vector256<long>.Count;
                for (; slot <= last; slot += Vector256<long>.Count)
                {
                    Vector256<long> block = Vector256.LoadUnsafe(ref d0, (nuint)slot);
                    uint notDue = Vector256.GreaterThan(block, nowVector).ExtractMostSignificantBits();
                    if (notDue != 0xFu)
                    {
                        uint due = (~notDue) & 0xFu;
                        while (due != 0)
                        {
                            int laneBit = BitOperations.TrailingZeroCount(due);
                            due &= due - 1;
                            dispatched += PollSlot(slot + laneBit, now, ref budget);
                        }

                        block = Vector256.LoadUnsafe(ref d0, (nuint)slot);
                    }

                    minimum = Vector256.Min(minimum, block);
                }

                Vector128<long> min128 = Vector128.Min(minimum.GetLower(), minimum.GetUpper());
                earliest = Math.Min(min128.GetElement(0), min128.GetElement(1));
            }
            else if (Vector.IsHardwareAccelerated && count >= Vector<long>.Count)
            {
                Vector<long> nowVector = new(now);
                Vector<long> minimum = new(long.MaxValue);
                int last = count - Vector<long>.Count;
                for (; slot <= last; slot += Vector<long>.Count)
                {
                    Vector<long> block = new(deadlines, slot);
                    if (Vector.LessThanOrEqualAny(block, nowVector))
                    {
                        for (int k = slot; k < slot + Vector<long>.Count; k++)
                        {
                            if (deadlines[k] <= now)
                            {
                                dispatched += PollSlot(k, now, ref budget);
                            }
                        }

                        block = new Vector<long>(deadlines, slot);
                    }

                    minimum = Vector.Min(minimum, block);
                }

                for (int k = 0; k < Vector<long>.Count; k++)
                {
                    earliest = Math.Min(earliest, minimum[k]);
                }
            }

            for (; slot < count; slot++)
            {
                if (deadlines[slot] <= now)
                {
                    dispatched += PollSlot(slot, now, ref budget);
                }

                earliest = Math.Min(earliest, deadlines[slot]);
            }

            scanned = true;
        }
        finally
        {
            _earliestDeadline = Math.Min(_earliestDeadline, scanned ? earliest : previous);
        }

        return dispatched;
    }

    /// <summary>
    /// Runs one peer's game-thread work: a pending limit close, its <see cref="QuiclyPeer.Poll"/> when
    /// <see cref="QuiclyPeer.HasPendingWork"/> says there is something to do, and the slot's bookkeeping afterwards
    /// (deadlines, release of a closed peer).
    /// </summary>
    private int PollSlot(int slot, long now, ref int budget)
    {
        if (_shardCount > 1 && Volatile.Read(ref _peerShard[slot]) != 0)
        {
            return 0;
        }

        QuiclyPeer? peer = _slots[slot].Peer;
        if (peer is null)
        {
            return 0;
        }

        if (peer.IsDisposed)
        {
            // The application disposed the peer (from a handler, say): there is nothing left to poll, and its slot goes back.
            FinalizeSlot(slot, peer);
            return 0;
        }

        SlotInfo info = _info[slot]!;
        if (info.Sink!.TakeLimitClose() && peer.State is not (PeerState.Closing or PeerState.Closed))
        {
            peer.Close(new CloseReason(QuiclyErrorCode.LimitExceeded, "too many connections from this address"));
        }

        if (peer.State == PeerState.Closed)
        {
            FinalizeSlot(slot, peer);
            return 0;
        }

        if (PollOverride is null && !peer.HasPendingWorkAt(now))
        {
            // Nothing is waiting. The probe that answers false re-arms the peer's work signal itself (HasPendingWork), so
            // no publication can be missed; the slot keeps its bit all the same, as it did when only a Poll re-armed
            // the edge: the next PollAll probes again.
            MarkWork(slot, notify: false);
            UpdateDeadlines(slot, peer);
            return 0;
        }

        _peersPolled++;
        int given = budget;
        int dispatched = PollOverride is { } poll ? poll(peer, given) : peer.PollAt(now, given);
        if (given != int.MaxValue)
        {
            budget = Math.Max(0, given - dispatched);
            if (dispatched >= given)
            {
                MarkWork(slot); // the budget ran out: the peer may hold more messages
                if (given > 0)
                {
                    _pollCursor = slot + 1; // the next budget-limited call starts after the peer that used it up
                }
            }
        }

        if (!ReferenceEquals(_slots[slot].Peer, peer))
        {
            return dispatched; // released by a handler (a shutdown from inside an event)
        }

        if (_shardCount > 1 && Volatile.Read(ref _peerShard[slot]) != 0)
        {
            return dispatched; // PeerAdmitted already reassigned this peer to a non-zero shard
        }

        if (peer.State == PeerState.Closed)
        {
            FinalizeSlot(slot, peer);
            return dispatched;
        }

        UpdateDeadlines(slot, peer);
        if (peer.HasPendingPollWorkAt(now) && peer.NextPollDeadlineMicros > now)
        {
            // Work this Poll did not consume (a message of a channel without a handler, a stream held back): the peer raises
            // no second signal for it, so the level is what keeps the slot marked. Engine work only a Flush consumes (the
            // ReliableLatest acks the peer owes, Bulk control) is left out: polling again cannot serve it, the Poll brought the
            // peer's flush deadline forward to it (UpdateDeadlines above, then this PollAll's or the next one's FlushAll), and
            // the Poll re-armed the peer's edge for anything published after it.
            MarkWork(slot, notify: false);
        }

        if (info.PendingAutoShard)
        {
            info.PendingAutoShard = false;
            if (_shardCount > 1 && Volatile.Read(ref _peerShard[slot]) == 0)
            {
                int autoShard = (int)((uint)Interlocked.Increment(ref _autoShardCursor) % (uint)_shardCount);
                if (autoShard != 0)
                {
                    AssignPeerShard(peer, autoShard);
                }
            }
        }

        return dispatched;
    }

    /// <summary>Records <paramref name="peer"/>'s poll and flush deadlines for the scans and merges them into the earliest ones (game thread).</summary>
    private void UpdateDeadlines(int slot, QuiclyPeer peer)
    {
        long deadline = peer.NextPollDeadlineMicros;
        long flush = peer.NextFlushDeadlineMicros;

        if (_shards is { } shards)
        {
            if (Volatile.Read(ref _peerShard[slot]) != 0)
            {
                return;
            }

            ShardLane lane0 = shards[0];
            int idx = _slotDenseIdx![slot];
            if ((uint)idx < (uint)lane0.Owner.DenseCount && lane0.DenseSlots[idx] == slot)
            {
                lane0.DenseDeadlines[idx] = deadline;
                lane0.DenseFlushDeadlines[idx] = flush;
            }

            if (deadline < _earliestDeadline)
            {
                _earliestDeadline = deadline;
                lane0.Owner.EarliestDeadline = deadline;
            }

            if (flush < _earliestFlushDeadline)
            {
                _earliestFlushDeadline = flush;
                lane0.Owner.EarliestFlushDeadline = flush;
            }

            return;
        }

        _deadlines[slot] = deadline;
        if (deadline < _earliestDeadline)
        {
            _earliestDeadline = deadline;
        }

        _flushDeadlines[slot] = flush;
        if (flush < _earliestFlushDeadline)
        {
            _earliestFlushDeadline = flush;
        }
    }

    private void SweepSessions(long now)
    {
        int before = _endedSessions.Count;
        _sessions.Sweep(now, _endedSessions);
        _sessionsExpired += _endedSessions.Count - before;
    }

    /// <summary>
    /// Raises <see cref="SessionEnded"/> for the queued ends, oldest first. A handler that throws leaves the rest queued for the
    /// next call.
    /// </summary>
    private void RaiseEndedSessions()
    {
        while (_endedHead < _endedSessions.Count)
        {
            SessionEndInfo ended = _endedSessions[_endedHead++];
            if (_endedHead == _endedSessions.Count)
            {
                _endedSessions.Clear();
                _endedHead = 0;
            }

            SessionEnded?.Invoke(ended);
        }
    }

    /// <summary>Raises every queued <see cref="SessionEnded"/> (the shutdown): all handlers run, and the first exception is returned.</summary>
    private Exception? RaiseAllEndedSessions()
    {
        Exception? first = null;
        while (_endedHead < _endedSessions.Count)
        {
            try
            {
                RaiseEndedSessions();
            }
            catch (Exception exception)
            {
                first ??= exception;
            }
        }

        return first;
    }
}
