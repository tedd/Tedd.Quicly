using System.Diagnostics;
using System.Runtime.CompilerServices;
using System.Runtime.ExceptionServices;
using System.Runtime.InteropServices;
using Tedd.Quicly.Core.Memory;
using Tedd.Quicly.Core.Session;
using Tedd.Quicly.Core.Time;

namespace Tedd.Quicly.Server;

/// <summary>
/// Hardware- and load-adaptive multi-threaded shard executor for <see cref="QuiclyServer"/>.
/// </summary>
/// <remarks>
/// <para>Supports both <see cref="ShardExecutionMode.AdaptiveTickDriven"/> (ultra-low-latency cache-line-padded wave
/// fan-out across persistent L3-confined worker threads with low-load inline fast path) and
/// <see cref="ShardExecutionMode.AdaptiveAutonomous"/> (dedicated per-shard event-driven workers woken by
/// <see cref="HybridShardSignal"/>).</para>
/// <para>Never mutates shared <see cref="ThreadPool"/> worker affinity; only dedicated threads owned by this executor
/// have <see cref="CpuTopology.TrySetCurrentThreadAffinity"/> applied.</para>
/// </remarks>
internal sealed class AdaptiveShardExecutor : IDisposable
{
    private const int WaveNone = 0;
    private const int WavePoll = 1;
    private const int WaveFlush = 2;
    private const int WaveSendShared = 3;

    // External L3 contention thresholds: relax affinity after consecutive severe wakeup-skew waves and probe back later.
    private const int ContentionTriggerWaves = 8;
    private const int ContentionCooldownWaves = 256;

    private readonly QuiclyServer _server;
    private readonly ServerShardOptions _options;
    private readonly CpuTopology _topology;
    private readonly int _logicalShards;
    private readonly int _minWorkers;
    private readonly int _maxWorkers;
    private readonly WorkerState[] _workers; // _workers[i] is logical worker (i + 1); Coordinator is logical worker 0.
    private readonly int _wordCount;

    // Shared wave descriptor written by Coordinator before publishing _waveGen.
    private long _waveGen;
    private int _waveKind;
    private long _waveNow;
    private uint _waveTick;
    private int _waveActiveWorkerCount; // number of background workers participating (0.._workers.Length)
    private bool _waveMeasureTiming;
    private PeerSet? _waveSendSet;
    private bool _waveSendUseDense;
    private SendHeader _waveSendHeader;
    private SharedLease _waveSendLease;
    private int _waveSendLength;
    private SendOptions _waveSendOptions;

    // Dynamic load & affinity controller state (Coordinator thread only).
    private int _activeWorkers = 1;
    private int _spawnedWorkers;
    private int _lowLoadStreak;
    private int _contentionStreak;
    private int _contentionCooldown;
    private bool _contentionRelaxed;
    private ShardPlacement _currentPlacement;
    private long _affinityUpdates;
    private long _parallelWaves;
    private long _inlineWaves;
    private long _lastWaveMicros;
    private volatile bool _stop;
    private int _disposed;

    // Autonomous mode signals (index 0 used when AutonomousCoordinator is enabled; 1.._logicalShards-1 for shard workers).
    private readonly HybridShardSignal[]? _autonomousSignals;
    private readonly WorkerState? _coordinatorWorker;
    private readonly bool _useHighResClockWait;

    public AdaptiveShardExecutor(QuiclyServer server, ServerShardOptions options, int slotCapacity)
    {
        _server = server;
        _options = options;
        _topology = options.Topology ?? CpuTopology.Current;

        int hwLogical = Math.Max(1, _topology.LogicalProcessorCount);
        int requestedMax = options.MaxShards > 0 ? options.MaxShards : Math.Clamp(hwLogical, 1, 64);
        int maxWorkers = Math.Clamp(requestedMax, options.MinShards, 64);
        if (!options.AllowCrossL3Spillover && options.ConfineToLastL3 && !_topology.IsFallback && _topology.L3Domains.Count > 0)
        {
            L3Domain primary = _topology.L3Domains[^1];
            if (primary.LogicalThreadCount > 0)
            {
                maxWorkers = Math.Min(maxWorkers, Math.Max(options.MinShards, primary.LogicalThreadCount));
            }
        }

        _minWorkers = Math.Clamp(options.MinShards, 1, maxWorkers);
        _maxWorkers = maxWorkers;
        _logicalShards = maxWorkers;
        _wordCount = (slotCapacity + 63) >> 6;

        int bgCount = Math.Max(0, _maxWorkers - 1);
        _workers = new WorkerState[bgCount];
        for (int i = 0; i < bgCount; i++)
        {
            _workers[i] = new WorkerState(i, _wordCount);
        }

        IClock clock = server.Clock;
        _useHighResClockWait = ReferenceEquals(clock, MonotonicClock.Instance)
            || ReferenceEquals(clock, CoarseMonotonicClock.Instance)
            || clock is CachedClock;

        if (options.Mode == ShardExecutionMode.AdaptiveAutonomous && (bgCount > 0 || options.AutonomousCoordinator))
        {
            _autonomousSignals = new HybridShardSignal[_logicalShards];
            if (options.AutonomousCoordinator)
            {
                _autonomousSignals[0] = new HybridShardSignal(initialSpinBudget: 64);
                _coordinatorWorker = new WorkerState(-1, _wordCount);
            }

            for (int s = 1; s < _logicalShards; s++)
            {
                _autonomousSignals[s] = new HybridShardSignal(initialSpinBudget: 64);
            }
        }

        _currentPlacement = _topology.SelectShardPlacement(
            Math.Max(1, _minWorkers),
            options.ConfineToLastL3,
            options.PreferPhysicalCoresInL3,
            options.AllowCrossL3Spillover,
            options.PreferLargeCacheL3);
    }

    public ShardExecutionMode Mode => _options.Mode;

    public int LogicalShards => _logicalShards;

    public CpuTopology Topology => _topology;

    public ServerShardTelemetry GetTelemetry() => new(
        Mode: _options.Mode,
        LogicalShards: _logicalShards,
        ActiveWorkers: Volatile.Read(ref _activeWorkers),
        SpawnedWorkerThreads: Volatile.Read(ref _spawnedWorkers),
        ConfinedToSingleL3: !_contentionRelaxed && _currentPlacement.ConfinedToSingleL3,
        PrimaryL3Index: _currentPlacement.PrimaryL3Index,
        SpilledAcrossL3: _currentPlacement.SpilledAcrossL3,
        UsingPhysicalCoresOnly: !_contentionRelaxed && _currentPlacement.UsingPhysicalCoresOnly,
        ContentionRelaxed: _contentionRelaxed,
        AffinityUpdates: Interlocked.Read(ref _affinityUpdates),
        ParallelWaves: Volatile.Read(ref _parallelWaves),
        InlineWaves: Volatile.Read(ref _inlineWaves),
        LastWaveMicros: Volatile.Read(ref _lastWaveMicros));

    /// <summary>Starts dedicated shard workers when operating in <see cref="ShardExecutionMode.AdaptiveAutonomous"/>.</summary>
    public void StartIfAutonomous()
    {
        if (_options.Mode != ShardExecutionMode.AdaptiveAutonomous || (_workers.Length == 0 && _coordinatorWorker is null) || _stop)
        {
            return;
        }

        _activeWorkers = _logicalShards;
        _currentPlacement = _topology.SelectShardPlacement(
            _logicalShards,
            _options.ConfineToLastL3,
            _options.PreferPhysicalCoresInL3,
            _options.AllowCrossL3Spillover,
            _options.PreferLargeCacheL3);

        int spawned = 0;
        if (_coordinatorWorker is { } coord)
        {
            ProcessorMask mask = _currentPlacement.ShardMasks.Length > 0
                ? _currentPlacement.ShardMasks[0]
                : ProcessorMask.None;
            coord.DesiredGroup = mask.Group;
            coord.DesiredMask = mask.Mask;
            coord.StartShard = 0;
            coord.EndShard = 1;
            Thread coordThread = new(AutonomousCoordinatorLoop)
            {
                IsBackground = true,
                Name = "quicly-shard-0",
            };
            coord.Thread = coordThread;
            coordThread.Start(coord);
            spawned++;
        }

        for (int i = 0; i < _workers.Length; i++)
        {
            int shardIndex = i + 1;
            WorkerState w = _workers[i];
            ProcessorMask mask = shardIndex < _currentPlacement.ShardMasks.Length
                ? _currentPlacement.ShardMasks[shardIndex]
                : ProcessorMask.None;
            w.DesiredGroup = mask.Group;
            w.DesiredMask = mask.Mask;
            w.StartShard = shardIndex;
            w.EndShard = shardIndex + 1;
            Thread thread = new(AutonomousWorkerLoop)
            {
                IsBackground = true,
                Name = $"quicly-shard-{shardIndex}",
            };
            w.Thread = thread;
            thread.Start(w);
            spawned++;
        }

        Volatile.Write(ref _spawnedWorkers, spawned);
    }

    /// <summary>Signals an autonomous worker thread for <paramref name="shardIndex"/> (no-op in tick-driven mode).</summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public void SignalAutonomousShard(int shardIndex)
    {
        HybridShardSignal[]? signals = _autonomousSignals;
        if (signals is not null && (uint)shardIndex < (uint)signals.Length)
        {
            signals[shardIndex]?.Signal();
        }
    }

    /// <summary>Executes one adaptive <see cref="QuiclyServer.PollAll"/> wave across all shards.</summary>
    public int RunPollWave(long now, int admittedCount)
    {
        int targetWorkers = SelectWaveWorkers(admittedCount);
        if (targetWorkers <= 1)
        {
            _inlineWaves++;
            return _server.PollShardRangeInline(0, _logicalShards, now);
        }

        _waveKind = WavePoll;
        _waveNow = now;
        ExecuteParallelWave(targetWorkers, out int totalDispatched, out _, out _);
        return totalDispatched;
    }

    /// <summary>Executes one adaptive <see cref="QuiclyServer.FlushAll"/> wave across all shards.</summary>
    public void RunFlushWave(long now, uint tick, int admittedCount)
    {
        int targetWorkers = SelectWaveWorkers(admittedCount);
        if (targetWorkers <= 1)
        {
            _inlineWaves++;
            _server.FlushShardRangeInline(0, _logicalShards, now, tick);
            return;
        }

        _waveKind = WaveFlush;
        _waveNow = now;
        _waveTick = tick;
        ExecuteParallelWave(targetWorkers, out _, out _, out _);
    }

    /// <summary>Executes one adaptive <see cref="QuiclyServer.SendShared"/> wave across all shards.</summary>
    public void RunSendSharedWave(
        PeerSet set,
        bool useDense,
        in SendHeader header,
        in SharedLease lease,
        int length,
        in SendOptions options,
        PeerSet sharedAdmitted,
        PeerSet sharedRejected,
        out int admitted,
        out int rejected)
    {
        int targetWorkers = SelectWaveWorkers(set.Count);
        if (targetWorkers <= 1)
        {
            _inlineWaves++;
            _server.SendSharedShardRangeInline(0, _logicalShards, set, useDense, in header, in lease, length, in options, sharedAdmitted, sharedRejected, out admitted, out rejected);
            return;
        }

        _waveKind = WaveSendShared;
        _waveSendSet = set;
        _waveSendUseDense = useDense;
        _waveSendHeader = header;
        _waveSendLease = lease;
        _waveSendLength = length;
        _waveSendOptions = options;
        try
        {
            ExecuteParallelWave(targetWorkers, out _, out admitted, out rejected, sharedAdmitted, sharedRejected);
        }
        finally
        {
            _waveSendSet = null;
        }
    }

    private int SelectWaveWorkers(int activePeerEstimate)
    {
        if (_workers.Length == 0 || _stop || activePeerEstimate < _options.ParallelPeerThreshold)
        {
            if (_activeWorkers > 1)
            {
                if (++_lowLoadStreak >= _options.ScaleDownHysteresisTicks)
                {
                    _lowLoadStreak = 0;
                    SetActiveWorkers(1);
                }
            }

            return activePeerEstimate < _options.ParallelPeerThreshold ? 1 : _activeWorkers;
        }

        int desired = Math.Clamp(
            (activePeerEstimate + _options.MinPeersPerShard - 1) / _options.MinPeersPerShard,
            _minWorkers,
            _maxWorkers);

        if (desired > _activeWorkers)
        {
            // Fast scale-up on burst load.
            _lowLoadStreak = 0;
            SetActiveWorkers(desired);
        }
        else if (desired < _activeWorkers)
        {
            // Smooth hysteresis scale-down on placement/affinity so threads do not thrash,
            // while waking only `desired` workers (all starting on the last L3 domain) for this smaller wave.
            if (++_lowLoadStreak >= _options.ScaleDownHysteresisTicks)
            {
                _lowLoadStreak = 0;
                int stepped = Math.Max(desired, (_activeWorkers + desired) >> 1);
                SetActiveWorkers(stepped);
            }

            return desired;
        }
        else
        {
            _lowLoadStreak = 0;
        }

        return _activeWorkers;
    }

    private void SetActiveWorkers(int newCount)
    {
        int clamped = Math.Clamp(newCount, 1, _maxWorkers);
        if (clamped == _activeWorkers)
        {
            return;
        }

        _activeWorkers = clamped;
        RefreshPlacement(clamped);
        EnsureTickWorkersSpawned(clamped - 1);
    }

    private void RefreshPlacement(int workerCount)
    {
        if (workerCount <= 1)
        {
            return;
        }

        _currentPlacement = _topology.SelectShardPlacement(
            workerCount,
            _options.ConfineToLastL3,
            _options.PreferPhysicalCoresInL3,
            _options.AllowCrossL3Spillover,
            _options.PreferLargeCacheL3);

        ProcessorMask relaxed = _contentionRelaxed ? _topology.GetRelaxedMaskAvoidingCore0() : ProcessorMask.None;
        int bgCount = workerCount - 1;
        for (int i = 0; i < bgCount; i++)
        {
            ProcessorMask target = _contentionRelaxed
                ? relaxed
                : (i + 1 < _currentPlacement.ShardMasks.Length ? _currentPlacement.ShardMasks[i + 1] : ProcessorMask.None);
            _workers[i].DesiredGroup = target.Group;
            _workers[i].DesiredMask = target.Mask;
        }
    }

    private void EnsureTickWorkersSpawned(int neededBackgroundWorkers)
    {
        int current = _spawnedWorkers;
        if (neededBackgroundWorkers <= current)
        {
            return;
        }

        long currentGen = Volatile.Read(ref _waveGen);
        for (int i = current; i < neededBackgroundWorkers; i++)
        {
            WorkerState w = _workers[i];
            if (w.Thread is not null)
            {
                continue;
            }

            Volatile.Write(ref w.InitialSeenGen, currentGen);
            Thread thread = new(TickWorkerLoop)
            {
                IsBackground = true,
                Name = $"quicly-worker-{i + 1}",
            };
            w.Thread = thread;
            thread.Start(w);
        }

        Volatile.Write(ref _spawnedWorkers, neededBackgroundWorkers);
    }

    private void ExecuteParallelWave(
        int workerCount,
        out int totalDispatched,
        out int totalAdmitted,
        out int totalRejected,
        PeerSet? sharedAdmitted = null,
        PeerSet? sharedRejected = null)
    {
        EnsureTickWorkersSpawned(workerCount - 1);
        long gen = _waveGen + 1;
        bool adaptContention = _options.AdaptAffinityToContention && _options.ConfineToLastL3 && !_topology.IsFallback;
        bool measureTiming = adaptContention && _currentPlacement.ConfinedToSingleL3 && !_contentionRelaxed
            && (_contentionStreak > 0 || (gen & 3) == 0);
        long waveStart = measureTiming ? Stopwatch.GetTimestamp() : 0;

        // Partition logical shards contiguously across workerCount workers (worker 0 = Coordinator thread).
        int totalShards = _logicalShards;
        int baseSpan = totalShards / workerCount;
        int extra = totalShards % workerCount;
        int coordEnd = baseSpan + (extra > 0 ? 1 : 0);
        int cursor = coordEnd;
        int bgWorkers = workerCount - 1;

        for (int i = 0; i < bgWorkers; i++)
        {
            int span = baseSpan + ((i + 1) < extra ? 1 : 0);
            WorkerState w = _workers[i];
            w.StartShard = cursor;
            cursor += span;
            w.EndShard = cursor;
            w.Fault = null;
        }

        _waveActiveWorkerCount = bgWorkers;
        _waveMeasureTiming = measureTiming;
        Volatile.Write(ref _waveGen, gen);

        // Dekker fence: matches each sleeping worker's store(Sleeping=1) + MemoryBarrier + load(_waveGen).
        Interlocked.MemoryBarrier();
        for (int i = 0; i < bgWorkers; i++)
        {
            WorkerState w = _workers[i];
            if (Volatile.Read(ref w.Sleeping) != 0)
            {
                w.Signal.Signal();
            }
        }

        // Coordinator executes Shard 0..coordEnd-1 concurrently with background workers.
        Exception? fault = null;
        int localDispatched = 0;
        int localAdmitted = 0;
        int localRejected = 0;
        long maxWorkerTicks = 0;
        long minWorkerTicks = long.MaxValue;
        long coordWorkStart = measureTiming ? Stopwatch.GetTimestamp() : 0;
        try
        {
            switch (_waveKind)
            {
                case WavePoll:
                    localDispatched = _server.PollShardRangeInline(0, coordEnd, _waveNow);
                    break;
                case WaveFlush:
                    _server.FlushShardRangeInline(0, coordEnd, _waveNow, _waveTick);
                    break;
                case WaveSendShared:
                    _server.SendSharedShardRangeInline(
                        0,
                        coordEnd,
                        _waveSendSet!,
                        _waveSendUseDense,
                        in _waveSendHeader,
                        in _waveSendLease,
                        _waveSendLength,
                        in _waveSendOptions,
                        sharedAdmitted!,
                        sharedRejected!,
                        out localAdmitted,
                        out localRejected);
                    break;
            }
        }
        catch (Exception ex)
        {
            fault = ex;
        }

        if (measureTiming)
        {
            long coordTicks = Stopwatch.GetTimestamp() - coordWorkStart;
            if (coordTicks > maxWorkerTicks)
            {
                maxWorkerTicks = coordTicks;
            }
            if (coordTicks < minWorkerTicks)
            {
                minWorkerTicks = coordTicks;
            }
        }

        // Join all background workers on their isolated DoneGen lines (zero atomic RMW contention).
        for (int i = 0; i < bgWorkers; i++)
        {
            WorkerState w = _workers[i];
            int spin = 0;
            while (Volatile.Read(ref w.DoneGen) != gen)
            {
                if (spin < 64)
                {
                    Thread.SpinWait(8);
                    spin++;
                }
                else
                {
                    Thread.Yield();
                }
            }

            if (w.Fault is not null && fault is null)
            {
                fault = w.Fault;
            }

            if (measureTiming)
            {
                long wt = w.LastWorkTicks;
                if (wt > maxWorkerTicks)
                {
                    maxWorkerTicks = wt;
                }
                if (wt < minWorkerTicks)
                {
                    minWorkerTicks = wt;
                }
            }

            if (_waveKind == WavePoll)
            {
                localDispatched += w.Dispatched;
            }
            else if (_waveKind == WaveSendShared)
            {
                localAdmitted += w.SharedAdmitted;
                localRejected += w.SharedRejected;
                if (w.SharedAdmitted != 0)
                {
                    sharedAdmitted!.OrWordsCore(w.LocalAdmittedBits, w.SharedAdmitted);
                }

                if (w.SharedRejected != 0)
                {
                    sharedRejected!.OrWordsCore(w.LocalRejectedBits, w.SharedRejected);
                }
            }
        }

        _parallelWaves++;

        if (measureTiming)
        {
            long waveTicks = Stopwatch.GetTimestamp() - waveStart;
            long waveMicros = (waveTicks * 1_000_000L) / Stopwatch.Frequency;
            _lastWaveMicros = waveMicros;
            UpdateContentionAdaptation(waveTicks, minWorkerTicks, maxWorkerTicks, waveMicros, workerCount);
        }
        else if (adaptContention && _contentionRelaxed)
        {
            UpdateContentionAdaptation(0, 0, 0, 0, workerCount);
        }

        totalDispatched = localDispatched;
        totalAdmitted = localAdmitted;
        totalRejected = localRejected;

        if (fault is not null)
        {
            ExceptionDispatchInfo.Throw(fault);
        }
    }

    private void UpdateContentionAdaptation(long waveTicks, long minWorkerTicks, long maxWorkerTicks, long waveMicros, int workerCount)
    {
        if (_contentionRelaxed)
        {
            if (--_contentionCooldown <= 0)
            {
                // Probe back to last-L3 confinement after cooldown.
                _contentionRelaxed = false;
                _contentionStreak = 0;
                RefreshPlacement(workerCount);
            }

            return;
        }

        if (!_currentPlacement.ConfinedToSingleL3)
        {
            return;
        }

        // Detect external co-tenant preemption/starvation on the confined L3 domain:
        // either wakeup skew (wall-clock wave far exceeds slowest worker work) or mid-wave OS preemption
        // straggler skew (slowest confined worker takes >= 3x longer than fastest worker).
        bool skewed = waveMicros >= 200
            && maxWorkerTicks > 0
            && (waveTicks > maxWorkerTicks * 2 || (minWorkerTicks > 0 && maxWorkerTicks > minWorkerTicks * 3));
        if (skewed)
        {
            if (++_contentionStreak >= ContentionTriggerWaves)
            {
                _contentionRelaxed = true;
                _contentionCooldown = ContentionCooldownWaves;
                _contentionStreak = 0;
                RefreshPlacement(workerCount);
            }
        }
        else if (_contentionStreak > 0)
        {
            _contentionStreak--;
        }
    }

    private void TickWorkerLoop(object? state)
    {
        WorkerState w = (WorkerState)state!;
        long seenGen = Volatile.Read(ref w.InitialSeenGen);
        int spinBudget = 128;

        while (!_stop)
        {
            long currentGen = Volatile.Read(ref _waveGen);
            if (currentGen == seenGen)
            {
                // Phase 1: adaptive PAUSE spin for sub-microsecond wave pickup during active ticks.
                bool woken = false;
                for (int s = 0; s < spinBudget; s++)
                {
                    Thread.SpinWait(16);
                    currentGen = Volatile.Read(ref _waveGen);
                    if (currentGen != seenGen || _stop)
                    {
                        woken = true;
                        break;
                    }
                }

                if (_stop)
                {
                    break;
                }

                if (woken)
                {
                    spinBudget = Math.Min(256, spinBudget + 16);
                }
                else
                {
                    // Phase 2: Dekker handshake before parking on HybridShardSignal (0% idle CPU).
                    Volatile.Write(ref w.Sleeping, 1);
                    Interlocked.MemoryBarrier();
                    currentGen = Volatile.Read(ref _waveGen);
                    if (currentGen == seenGen && !_stop)
                    {
                        spinBudget >>= 1;
                        w.Signal.Wait(timeoutMilliseconds: -1, maxSpinIterations: 0);
                        Volatile.Write(ref w.Sleeping, 0);
                        currentGen = Volatile.Read(ref _waveGen);
                        if (_stop)
                        {
                            break;
                        }

                        if (currentGen == seenGen)
                        {
                            continue;
                        }
                    }
                    else
                    {
                        Volatile.Write(ref w.Sleeping, 0);
                        if (_stop)
                        {
                            break;
                        }
                    }
                }
            }

            seenGen = currentGen;
            if (w.WorkerIndex >= Volatile.Read(ref _waveActiveWorkerCount))
            {
                // Worker not participating in this smaller wave; stay parked without touching DoneGen.
                continue;
            }

            ApplyAffinityIfChanged(w);

            bool measure = _waveMeasureTiming;
            long workStart = measure ? Stopwatch.GetTimestamp() : 0;
            try
            {
                int start = w.StartShard;
                int end = w.EndShard;
                switch (_waveKind)
                {
                    case WavePoll:
                        w.Dispatched = _server.PollShardRangeWorker(start, end, _waveNow);
                        break;
                    case WaveFlush:
                        _server.FlushShardRangeWorker(start, end, _waveNow, _waveTick);
                        break;
                    case WaveSendShared:
                        _server.SendSharedShardRangeWorker(
                            start,
                            end,
                            _waveSendSet!,
                            _waveSendUseDense,
                            in _waveSendHeader,
                            in _waveSendLease,
                            _waveSendLength,
                            in _waveSendOptions,
                            w.LocalAdmittedBits,
                            w.LocalRejectedBits,
                            out w.SharedAdmitted,
                            out w.SharedRejected);
                        break;
                }
            }
            catch (Exception ex)
            {
                w.Fault = ex;
            }

            if (measure)
            {
                w.LastWorkTicks = Stopwatch.GetTimestamp() - workStart;
            }
            Volatile.Write(ref w.DoneGen, currentGen);
        }
    }

    private void AutonomousCoordinatorLoop(object? state)
    {
        WorkerState w = (WorkerState)state!;
        HybridShardSignal signal = _autonomousSignals![0];
        ApplyAffinityIfChanged(w);

        while (!_stop)
        {
            ApplyAffinityIfChanged(w);
            int dispatched = _server.PollAll();
            _server.FlushShardZeroAutonomous();

            if (_stop)
            {
                break;
            }

            if (dispatched > 0)
            {
                continue;
            }

            WaitForAutonomousDeadline(signal, _server.GetCoordinatorNextDeadlineMicros());
        }
    }

    private void AutonomousWorkerLoop(object? state)
    {
        WorkerState w = (WorkerState)state!;
        int shard = w.StartShard;
        HybridShardSignal signal = _autonomousSignals![shard];
        ApplyAffinityIfChanged(w);

        while (!_stop)
        {
            ApplyAffinityIfChanged(w);
            int dispatched = _server.PollShard(shard);
            _server.FlushShardDue(shard, _server.CurrentHostTick);

            if (_stop)
            {
                break;
            }

            if (dispatched > 0)
            {
                continue;
            }

            WaitForAutonomousDeadline(signal, _server.GetShardNextDeadlineMicros(shard));
        }
    }

    private void WaitForAutonomousDeadline(HybridShardSignal signal, long nextDeadline)
    {
        if (nextDeadline == long.MaxValue)
        {
            signal.Wait(timeoutMilliseconds: 10, maxSpinIterations: 64);
            return;
        }

        IClock clock = _server.Clock;
        long remainingMicros = nextDeadline - clock.NowMicros;
        if (remainingMicros <= 0)
        {
            return;
        }

        if (_useHighResClockWait)
        {
            signal.WaitUntilMicros(nextDeadline, clock, maxSpinIterations: 64);
            return;
        }

        int waitMs = (int)Math.Clamp((remainingMicros + 999) / 1000, 1, 25);
        signal.Wait(waitMs, maxSpinIterations: 64);
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private void ApplyAffinityIfChanged(WorkerState w)
    {
        ulong desiredMask = Volatile.Read(ref w.DesiredMask);
        ushort desiredGroup = Volatile.Read(ref w.DesiredGroup);
        if (w.HasAppliedAffinity && w.AppliedMask == desiredMask && w.AppliedGroup == desiredGroup)
        {
            return;
        }

        ApplyAffinitySlow(w, desiredGroup, desiredMask);
    }

    [MethodImpl(MethodImplOptions.NoInlining)]
    private void ApplyAffinitySlow(WorkerState w, ushort group, ulong mask)
    {
        w.AppliedGroup = group;
        w.AppliedMask = mask;
        w.HasAppliedAffinity = true;
        if (_topology.TrySetCurrentThreadAffinity(new ProcessorMask(group, mask)))
        {
            Interlocked.Increment(ref _affinityUpdates);
        }
    }

    public void Stop()
    {
        if (_stop)
        {
            return;
        }

        _stop = true;
        Interlocked.MemoryBarrier();
        for (int i = 0; i < _workers.Length; i++)
        {
            _workers[i].Signal.Signal();
        }

        if (_autonomousSignals is not null)
        {
            for (int s = 0; s < _autonomousSignals.Length; s++)
            {
                _autonomousSignals[s]?.Signal();
            }
        }

        if (_coordinatorWorker is { Thread: { } coordThread } coord && coordThread != Thread.CurrentThread)
        {
            coordThread.Join(2000);
            coord.Thread = null;
        }

        for (int i = 0; i < _workers.Length; i++)
        {
            Thread? thread = _workers[i].Thread;
            if (thread is not null && thread != Thread.CurrentThread)
            {
                thread.Join(2000);
                _workers[i].Thread = null;
            }
        }

        Volatile.Write(ref _spawnedWorkers, 0);
        Volatile.Write(ref _activeWorkers, 1);
    }

    public void Dispose()
    {
        if (Interlocked.Exchange(ref _disposed, 1) != 0)
        {
            return;
        }

        Stop();
        _coordinatorWorker?.Signal.Dispose();
        for (int i = 0; i < _workers.Length; i++)
        {
            _workers[i].Signal.Dispose();
        }

        if (_autonomousSignals is not null)
        {
            for (int s = 0; s < _autonomousSignals.Length; s++)
            {
                _autonomousSignals[s]?.Dispose();
            }
        }
    }

    /// <summary>Cache-line-isolated per-worker state so coordinator writes and worker completions never false-share.</summary>
    [StructLayout(LayoutKind.Explicit)]
    private sealed class WorkerState
    {
        // Cold references (lines 0)
        [FieldOffset(0)] public readonly HybridShardSignal Signal;
        [FieldOffset(8)] public Thread? Thread;
        [FieldOffset(16)] public Exception? Fault;
        [FieldOffset(24)] public readonly ulong[] LocalAdmittedBits;
        [FieldOffset(32)] public readonly ulong[] LocalRejectedBits;
        [FieldOffset(40)] public readonly int WorkerIndex;

        // Worker-written hot completion line (offset 64)
        [FieldOffset(64)] public long DoneGen;
        [FieldOffset(72)] public int Dispatched;
        [FieldOffset(76)] public int SharedAdmitted;
        [FieldOffset(80)] public int SharedRejected;
        [FieldOffset(88)] public long LastWorkTicks;
        [FieldOffset(96)] public int Sleeping;

        // Coordinator-written dispatch + affinity line (offset 128)
        [FieldOffset(128)] public int StartShard;
        [FieldOffset(132)] public int EndShard;
        [FieldOffset(136)] public ulong DesiredMask;
        [FieldOffset(144)] public ushort DesiredGroup;
        [FieldOffset(152)] public long InitialSeenGen;

        // Worker-local applied affinity cache (offset 192)
        [FieldOffset(192)] public ulong AppliedMask;
        [FieldOffset(200)] public ushort AppliedGroup;
        [FieldOffset(202)] public bool HasAppliedAffinity;

        public WorkerState(int workerIndex, int wordCount)
        {
            WorkerIndex = workerIndex;
            Signal = new HybridShardSignal(initialSpinBudget: 64);
            LocalAdmittedBits = new ulong[Math.Max(1, wordCount)];
            LocalRejectedBits = new ulong[Math.Max(1, wordCount)];
        }
    }
}
