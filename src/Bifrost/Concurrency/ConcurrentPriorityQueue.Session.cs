// =============================================================================
// <copyright file="ConcurrentPriorityQueue.Session.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Diagnostics.CodeAnalysis;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;

namespace Bifrost.Concurrency;

/// <content>
/// Zero-TLS caller-owned worker session for dedicated producer/consumer threads and async worker loops.
/// </content>
public sealed partial class ConcurrentPriorityQueue<TElement, TPriority>
{
    /// <summary>
    /// Creates an unshared caller-owned <see cref="WorkerSession"/> seeded for low-overhead operations
    /// that bypass <c>[ThreadStatic]</c> thread-handle lookups.
    /// </summary>
    /// <returns>A new <see cref="WorkerSession"/> bound to this queue.</returns>
    public WorkerSession CreateSession() => new(this);

    /// <summary>
    /// A non-thread-safe, zero-allocation session token carrying inline PRNG, stickiness, and CPU-locality
    /// state for a single logical worker operating on a <see cref="ConcurrentPriorityQueue{TElement, TPriority}"/>.
    /// </summary>
    [SuppressMessage("Performance", "CA1815:Override equals and operator equals on value types", Justification = "Mutable session state of one worker; instances are never compared.")]
    public struct WorkerSession
    {
        private readonly ConcurrentPriorityQueue<TElement, TPriority> _queue;
        private ulong _seed;
        private int _cpuId;
        private int _clusterIndex;
        private int _ops;
        private int _windowOps;
        private int _stuckEnqIndex;
        private int _stuckEnqMask;
        private int _stuckEnqRemaining;
        private int _stuckDeqI;
        private int _stuckDeqJ;
        private int _stuckDeqMask;
        private int _stuckDeqRemaining;
        private int _hotClusterBase;
        private int _stealBudget;
        private ThreadHandle.AdaptiveStickinessState _adaptive;

        internal WorkerSession(ConcurrentPriorityQueue<TElement, TPriority> queue)
        {
            _queue = queue;
            _seed = unchecked((ulong)Random.Shared.NextInt64()) | 1UL;
            int cpu = Thread.GetCurrentProcessorId();
            _cpuId = ThreadHandle.MapProcessorToTopologicalRank(cpu);
            _clusterIndex = ThreadHandle.MapProcessorToClusterIndex(cpu);
            _hotClusterBase = -1;
        }

        internal readonly int CurrentAdaptiveEnqueueStickinessForTest => 1 << _adaptive.EnqShift;

        internal readonly int CurrentAdaptiveDequeueStickinessForTest => 1 << _adaptive.DeqShift;

        /// <summary>Adds an element with the specified priority using this session's inline sampling state.</summary>
        public void Enqueue(TElement element, TPriority priority)
        {
            if (!TryEnqueue(element, priority))
            {
                throw new InvalidOperationException("The queue is full and cannot accept additional elements.");
            }
        }

        /// <summary>Attempts to add an element with the specified priority using this session's inline sampling state.</summary>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public bool TryEnqueue(TElement element, TPriority priority)
        {
            ConcurrentPriorityQueue<TElement, TPriority> q = _queue ?? ThrowUninitialized();
            if (q.IsAutoLocalityEnabled)
            {
                int op = _windowOps++;
                if ((op & 63) == 0)
                {
                    RefreshProcessorId();
                }

                q.ObserveProducerCluster(_clusterIndex, op);
                if (q._isElastic && (op & LocalityWindowMask) == 0)
                {
                    q.OnElasticWindowTick();
                }
            }
            else if (q._isElastic && (_windowOps++ & LocalityWindowMask) == 0)
            {
                q.OnElasticWindowTick();
            }

            bool useLocality = q.IsLocalityActiveFast;
            if (q._boundedCapacity <= 0
                && !q._isLazy
                && q._stickiness == 1
                && (!q._adaptiveStickiness || (_adaptive.EnqShift | _adaptive.EnqStreak) == 0))
            {
                int mask = q.ReadEnqueueStripeMask();
                int idx = useLocality
                    ? NextLocalityEnqueueIndex(mask, q.ReadLocalityConfig())
                    : (int)(ThreadHandle.AdvanceSeed(ref _seed) & (ulong)mask);
                if (q.TryPushEagerStripe(idx, element, priority))
                {
                    return true;
                }

                return TryEnqueueSessionAfterFastMiss(q, mask, element, priority, useLocality);
            }

            return TryEnqueueSessionSlow(q, element, priority, useLocality, initialAttemptMissed: false);
        }

        /// <summary>Attempts to remove one of the smallest-priority elements using this session's inline sampling state.</summary>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public bool TryDequeue([MaybeNullWhen(false)] out TElement element, [MaybeNullWhen(false)] out TPriority priority)
        {
            ConcurrentPriorityQueue<TElement, TPriority> q = _queue ?? ThrowUninitialized();
            if (q.IsLocalityActiveFast)
            {
                return TryDequeueSessionLocality(q, out element, out priority);
            }

            int mask = q.ReadDequeueStripeMask();
            int stickiness = q._stickiness;
            bool adaptive = q._adaptiveStickiness;
            ulong[]? arena = q._topArena;

            if (TopSlot<TPriority>.UsesInline && arena is not null)
            {
                return TryDequeueSessionArena(q, arena, mask, stickiness, adaptive, out element, out priority);
            }

            return TryDequeueSessionNonArena(q, useLocality: false, localityConfig: 0, out element, out priority);
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private bool TryDequeueSessionArena(
            ConcurrentPriorityQueue<TElement, TPriority> q,
            ulong[] arena,
            int mask,
            int stickiness,
            bool adaptive,
            [MaybeNullWhen(false)] out TElement element,
            [MaybeNullWhen(false)] out TPriority priority)
        {
            ref ulong arenaBase = ref Unsafe.Add(ref MemoryMarshal.GetArrayDataReference(arena), q._topArenaBase);
            int i = 0;
            for (int round = 0; round < SampleRounds; round++)
            {
                SampleNonLocalityDequeuePair(mask, stickiness, adaptive, round, out i, out int j);
                int chosenIndex = q.SelectArenaChoice(ref arenaBase, i, j);
                if (TryHandleSessionArenaChoice(q, ref arenaBase, chosenIndex, round, i, j, ref mask, adaptive, out element, out priority, out bool retryRound))
                {
                    return true;
                }

                if (retryRound)
                {
                    continue;
                }

                if (adaptive || stickiness > 1)
                {
                    _stuckDeqRemaining = 0;
                }
            }

            return q.TryDequeueSlow(i, out element, out priority);
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private void SampleNonLocalityDequeuePair(int mask, int stickiness, bool adaptive, int round, out int i, out int j)
        {
            if (mask == 0)
            {
                i = 0;
                j = 0;
                return;
            }

            if (adaptive)
            {
                if (round == 0 && (_adaptive.DeqShift | _adaptive.DeqStreak) != 0)
                {
                    ThreadHandle.NextAdaptiveDequeuePair(
                        ref _seed,
                        opCounter: 0,
                        mask,
                        localBase: 0,
                        localMask: 0,
                        useLocality: false,
                        ref _hotClusterBase,
                        ref _stealBudget,
                        ref _stuckDeqI,
                        ref _stuckDeqJ,
                        ref _stuckDeqMask,
                        ref _stuckDeqRemaining,
                        ref _adaptive,
                        out i,
                        out j,
                        out _);
                    return;
                }

                NextTwoDistinct(mask, out i, out j);
                return;
            }

            if (stickiness == 1)
            {
                NextTwoDistinct(mask, out i, out j);
                return;
            }

            NextStickyPair(mask, stickiness, out i, out j);
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private bool TryHandleSessionArenaChoice(
            ConcurrentPriorityQueue<TElement, TPriority> q,
            ref ulong arenaBase,
            int chosenIndex,
            int round,
            int i,
            int j,
            ref int mask,
            bool adaptive,
            [MaybeNullWhen(false)] out TElement element,
            [MaybeNullWhen(false)] out TPriority priority,
            out bool retryRound)
        {
            retryRound = false;
            if (chosenIndex < 0)
            {
                element = default;
                priority = default;
                return false;
            }

            SubQueuePopStatus popStatus = q.TryPopStripeAt(chosenIndex, out element, out priority);
            if (popStatus == SubQueuePopStatus.Success)
            {
                NotifySessionAdaptiveDequeueHit(round, i, j, mask, adaptive);
                return true;
            }

            if (popStatus != SubQueuePopStatus.Contended)
            {
                return false;
            }

            if (TryRecoverContendedSessionArena(q, ref arenaBase, round, i, j, chosenIndex, mask, out element, out priority))
            {
                return true;
            }

            if (q._isElastic)
            {
                mask = Volatile.Read(ref q._dequeueStripeMask);
            }

            retryRound = true;
            return false;
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private void NotifySessionAdaptiveDequeueHit(int round, int i, int j, int mask, bool adaptive)
        {
            if (!adaptive || (_adaptive.DeqShift | _adaptive.DeqStreak) == 0)
            {
                return;
            }

            if (round == 0)
            {
                ThreadHandle.RecordAdaptiveDequeueFirstTrySuccess(ref _adaptive);
                return;
            }

            ThreadHandle.ArmAdaptiveDequeueAfterRetry(
                i,
                j,
                mask,
                ref _stuckDeqI,
                ref _stuckDeqJ,
                ref _stuckDeqMask,
                ref _stuckDeqRemaining,
                in _adaptive);
        }

        [MethodImpl(MethodImplOptions.NoInlining)]
        private bool TryRecoverContendedSessionArena(
            ConcurrentPriorityQueue<TElement, TPriority> q,
            ref ulong arenaBase,
            int round,
            int i,
            int j,
            int chosenIndex,
            int mask,
            [MaybeNullWhen(false)] out TElement element,
            [MaybeNullWhen(false)] out TPriority priority)
        {
            bool adaptive = q._adaptiveStickiness;
            if (round == 0 && q.TryPopStripePoliteRetryAt(chosenIndex, out element, out priority) == SubQueuePopStatus.Success)
            {
                if (adaptive && (_adaptive.DeqShift | _adaptive.DeqStreak) != 0)
                {
                    ThreadHandle.RecordAdaptiveDequeueFirstTrySuccess(ref _adaptive);
                }

                return true;
            }

            if (adaptive)
            {
                ThreadHandle.RecordAdaptiveDequeueContention(q.IsAtStripeCeiling(mask), ref _stuckDeqRemaining, ref _adaptive);
            }
            else if (q._stickiness > 1)
            {
                _stuckDeqRemaining = 0;
            }

            if (q._isElastic)
            {
                q.RecordElasticContention();
                mask = Volatile.Read(ref q._dequeueStripeMask);
            }

            if (round == 0 && TryRecoverSessionArenaRunnerUp(q, ref arenaBase, i, j, chosenIndex, mask, adaptive, out element, out priority))
            {
                return true;
            }

            element = default;
            priority = default;
            return false;
        }

        private bool TryRecoverSessionArenaRunnerUp(
            ConcurrentPriorityQueue<TElement, TPriority> q,
            ref ulong arenaBase,
            int i,
            int j,
            int chosenIndex,
            int mask,
            bool adaptive,
            [MaybeNullWhen(false)] out TElement element,
            [MaybeNullWhen(false)] out TPriority priority)
        {
            int runnerUp = i ^ j ^ chosenIndex;
            if (runnerUp == chosenIndex)
            {
                element = default;
                priority = default;
                return false;
            }

            if (mask >= 3 && runnerUp <= mask && chosenIndex <= mask)
            {
                int k = ThreadHandle.NextThirdDistinct(ref _seed, mask, chosenIndex, runnerUp);
                int nextChoice = q.SelectArenaChoice(ref arenaBase, runnerUp, k);
                if (nextChoice >= 0 && q.TryPopStripeAt(nextChoice, out element, out priority) == SubQueuePopStatus.Success)
                {
                    NotifySessionAdaptiveDequeueHit(round: 1, runnerUp, k, mask, adaptive);
                    return true;
                }

                element = default;
                priority = default;
                return false;
            }

            if ((Volatile.Read(ref Unsafe.Add(ref arenaBase, runnerUp << TopSlotArena.StrideShift)) & TopSlotArena.TopStatusMask) == 0UL
                && q.TryPopStripeAt(runnerUp, out element, out priority) == SubQueuePopStatus.Success)
            {
                return true;
            }

            element = default;
            priority = default;
            return false;
        }

        [MethodImpl(MethodImplOptions.NoInlining)]
        private bool TryEnqueueSessionAfterFastMiss(
            ConcurrentPriorityQueue<TElement, TPriority> q,
            int mask,
            TElement element,
            TPriority priority,
            bool useLocality)
        {
            if (q._isElastic)
            {
                q.RecordElasticContention();
            }

            if (q._adaptiveStickiness)
            {
                ThreadHandle.RecordAdaptiveEnqueueContention(q.IsAtStripeCeiling(mask), ref _stuckEnqRemaining, ref _adaptive);
            }

            return TryEnqueueSessionSlow(q, element, priority, useLocality, initialAttemptMissed: true);
        }

        [MethodImpl(MethodImplOptions.NoInlining)]
        private bool TryDequeueSessionLocality(
            ConcurrentPriorityQueue<TElement, TPriority> q,
            [MaybeNullWhen(false)] out TElement element,
            [MaybeNullWhen(false)] out TPriority priority)
        {
            int mask = q.ReadDequeueStripeMask();
            int stickiness = q._stickiness;
            bool adaptive = q._adaptiveStickiness;
            ulong[]? arena = q._topArena;
            int localityConfig = q.ReadLocalityConfig();
            if (!TopSlot<TPriority>.UsesInline || arena is null)
            {
                return TryDequeueSessionNonArena(q, useLocality: true, localityConfig, out element, out priority);
            }

            int i = 0;
            ref ulong arenaBase = ref Unsafe.Add(ref MemoryMarshal.GetArrayDataReference(arena), q._topArenaBase);
            for (int round = 0; round < SampleRounds; round++)
            {
                SampleDequeuePair(
                    mask,
                    localityConfig,
                    stickiness,
                    adaptive,
                    useLocality: true,
                    round,
                    out i,
                    out int j,
                    out int localBase,
                    out int localMask,
                    out bool probedRemote);

                int chosenIndex = q.SelectArenaChoice(ref arenaBase, i, j);
                if (round == 0 && mask > 0)
                {
                    ThreadHandle.ObserveTargetedLocalityOutcome(
                        chosenIndex,
                        j,
                        localBase,
                        mask,
                        localMask,
                        probedRemote,
                        ref _hotClusterBase,
                        ref _stealBudget);
                }

                if (TryHandleSessionLocalityArenaChoice(q, ref arenaBase, chosenIndex, round, i, j, ref mask, ref localityConfig, adaptive, out element, out priority, out bool retryRound))
                {
                    return true;
                }

                if (retryRound)
                {
                    continue;
                }

                if (adaptive || stickiness > 1)
                {
                    _stuckDeqRemaining = 0;
                }
            }

            return q.TryDequeueSlow(i, out element, out priority);
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private bool TryHandleSessionLocalityArenaChoice(
            ConcurrentPriorityQueue<TElement, TPriority> q,
            ref ulong arenaBase,
            int chosenIndex,
            int round,
            int i,
            int j,
            ref int mask,
            ref int localityConfig,
            bool adaptive,
            [MaybeNullWhen(false)] out TElement element,
            [MaybeNullWhen(false)] out TPriority priority,
            out bool retryRound)
        {
            if (TryHandleSessionArenaChoice(q, ref arenaBase, chosenIndex, round, i, j, ref mask, adaptive, out element, out priority, out retryRound))
            {
                return true;
            }

            if (retryRound && q._isElastic)
            {
                localityConfig = Volatile.Read(ref q._localityConfig);
            }

            return false;
        }

        /// <summary>Enqueues a batch of entries using lock-amortized stripe insertion and this session's inline state.</summary>
        public void EnqueueRange(ReadOnlySpan<(TElement Element, TPriority Priority)> items)
        {
            ConcurrentPriorityQueue<TElement, TPriority> q = _queue ?? ThrowUninitialized();
            if (items.IsEmpty)
            {
                return;
            }

            int topoRank = RefreshIfNeededForBatch(q, observeProducer: true, out int clusterIndex, out _);
            q.EnqueueRangeWithSeed(ref _seed, topoRank, clusterIndex, items, q.IsLocalityActiveFast);
        }

        /// <summary>Attempts to enqueue as many prefix entries from <paramref name="items"/> as capacity allows.</summary>
        public int TryEnqueueRange(ReadOnlySpan<(TElement Element, TPriority Priority)> items)
        {
            ConcurrentPriorityQueue<TElement, TPriority> q = _queue ?? ThrowUninitialized();
            if (items.IsEmpty)
            {
                return 0;
            }

            int topoRank = RefreshIfNeededForBatch(q, observeProducer: true, out int clusterIndex, out _);
            return q.TryEnqueueRangeWithSeed(ref _seed, topoRank, clusterIndex, items, q.IsLocalityActiveFast);
        }

        /// <summary>Attempts to dequeue up to <c>destination.Length</c> entries into <paramref name="destination"/>.</summary>
        public int TryDequeueRange(Span<(TElement Element, TPriority Priority)> destination)
        {
            ConcurrentPriorityQueue<TElement, TPriority> q = _queue ?? ThrowUninitialized();
            if (destination.IsEmpty)
            {
                return 0;
            }

            int topoRank = RefreshIfNeededForBatch(q, observeProducer: false, out int clusterIndex, out int opCounter);
            return q.TryDequeueRangeWithSeed(
                ref _seed,
                topoRank,
                clusterIndex,
                opCounter,
                ref _hotClusterBase,
                ref _stealBudget,
                destination,
                q.IsLocalityActiveFast);
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private int RefreshIfNeededForBatch(
            ConcurrentPriorityQueue<TElement, TPriority> q,
            bool observeProducer,
            out int clusterIndex,
            out int opCounter)
        {
            int op;
            if (observeProducer)
            {
                op = _windowOps++;
                if ((op & 63) == 0)
                {
                    RefreshProcessorId();
                }

                if (q.IsAutoLocalityEnabled)
                {
                    q.ObserveProducerCluster(_clusterIndex, op);
                }

                if (q._isElastic && (op & LocalityWindowMask) == 0)
                {
                    q.OnElasticWindowTick();
                }
            }
            else
            {
                op = _ops++;
                if ((op & 63) == 0)
                {
                    RefreshProcessorId();
                }
            }

            clusterIndex = _clusterIndex;
            opCounter = op;
            return _cpuId;
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private void SampleDequeuePair(
            int mask,
            int localityConfig,
            int stickiness,
            bool adaptive,
            bool useLocality,
            int round,
            out int i,
            out int j,
            out int localBase,
            out int localMask,
            out bool probedRemote)
        {
            localBase = 0;
            localMask = 0;
            probedRemote = false;

            if (mask == 0)
            {
                i = 0;
                j = 0;
                return;
            }

            if (adaptive)
            {
                if (round == 0 && (_adaptive.DeqShift | _adaptive.DeqStreak) != 0)
                {
                    SampleAdaptiveSessionDequeueRound0(mask, localityConfig, useLocality, out i, out j, out localBase, out localMask, out probedRemote);
                    return;
                }

                SampleUnstuckSessionDequeuePair(mask, localityConfig, useLocality, round, out i, out j, out localBase, out localMask, out probedRemote);
                return;
            }

            if (stickiness == 1)
            {
                SampleUnstuckSessionDequeuePair(mask, localityConfig, useLocality, round, out i, out j, out localBase, out localMask, out probedRemote);
                return;
            }

            if (useLocality && round == 0)
            {
                NextStickyLocalityPair(mask, localityConfig, stickiness, out i, out j, out localBase, out localMask, out probedRemote);
            }
            else
            {
                NextStickyPair(mask, stickiness, out i, out j);
            }
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private void SampleAdaptiveSessionDequeueRound0(
            int mask,
            int localityConfig,
            bool useLocality,
            out int i,
            out int j,
            out int localBase,
            out int localMask,
            out bool probedRemote)
        {
            localBase = 0;
            localMask = 0;
            int opCounter = 0;
            if (useLocality)
            {
                int topoRank = GetProcessorHints(out int clusterIndex, out opCounter);
                localBase = ThreadHandle.ResolveLocalBase(topoRank, clusterIndex, mask, localityConfig, out localMask);
            }

            ThreadHandle.NextAdaptiveDequeuePair(
                ref _seed,
                opCounter,
                mask,
                localBase,
                localMask,
                useLocality,
                ref _hotClusterBase,
                ref _stealBudget,
                ref _stuckDeqI,
                ref _stuckDeqJ,
                ref _stuckDeqMask,
                ref _stuckDeqRemaining,
                ref _adaptive,
                out i,
                out j,
                out probedRemote);
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private void SampleUnstuckSessionDequeuePair(
            int mask,
            int localityConfig,
            bool useLocality,
            int round,
            out int i,
            out int j,
            out int localBase,
            out int localMask,
            out bool probedRemote)
        {
            localBase = 0;
            localMask = 0;
            probedRemote = false;
            if (useLocality && round == 0)
            {
                SampleSessionLocalityPair(mask, localityConfig, out i, out j, out localBase, out localMask, out probedRemote);
                return;
            }

            NextTwoDistinct(mask, out i, out j);
        }

        [MethodImpl(MethodImplOptions.NoInlining)]
        private bool TryDequeueSessionNonArena(
            ConcurrentPriorityQueue<TElement, TPriority> q,
            bool useLocality,
            int localityConfig,
            [MaybeNullWhen(false)] out TElement element,
            [MaybeNullWhen(false)] out TPriority priority)
        {
            int mask = q.ReadDequeueStripeMask();
            int stickiness = q._stickiness;
            bool adaptive = q._adaptiveStickiness;
            int i = 0;

            for (int round = 0; round < SampleRounds; round++)
            {
                SampleDequeuePair(
                    mask,
                    localityConfig,
                    stickiness,
                    adaptive,
                    useLocality,
                    round,
                    out i,
                    out int j,
                    out int localBase,
                    out int localMask,
                    out bool probedRemote);

                int chosenIndex = q.SelectStripeChoice(i, j);
                if (useLocality && round == 0 && mask > 0)
                {
                    ThreadHandle.ObserveTargetedLocalityOutcome(
                        chosenIndex,
                        j,
                        localBase,
                        mask,
                        localMask,
                        probedRemote,
                        ref _hotClusterBase,
                        ref _stealBudget);
                }

                if (TryHandleSessionNonArenaChoice(q, chosenIndex, round, i, j, ref mask, ref localityConfig, useLocality, adaptive, out element, out priority, out bool retryRound))
                {
                    return true;
                }

                if (retryRound)
                {
                    continue;
                }

                if (adaptive || stickiness > 1)
                {
                    _stuckDeqRemaining = 0;
                }
            }

            return q.TryDequeueSlow(i, out element, out priority);
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private bool TryHandleSessionNonArenaChoice(
            ConcurrentPriorityQueue<TElement, TPriority> q,
            int chosenIndex,
            int round,
            int i,
            int j,
            ref int mask,
            ref int localityConfig,
            bool useLocality,
            bool adaptive,
            [MaybeNullWhen(false)] out TElement element,
            [MaybeNullWhen(false)] out TPriority priority,
            out bool retryRound)
        {
            retryRound = false;
            if (chosenIndex < 0)
            {
                element = default;
                priority = default;
                return false;
            }

            SubQueuePopStatus popStatus = q.TryPopStripeAt(chosenIndex, out element, out priority);
            if (popStatus == SubQueuePopStatus.Success)
            {
                NotifySessionAdaptiveDequeueHit(round, i, j, mask, adaptive);
                return true;
            }

            if (popStatus != SubQueuePopStatus.Contended)
            {
                return false;
            }

            if (TryRecoverContendedSessionNonArena(q, round, i, j, chosenIndex, mask, out element, out priority))
            {
                return true;
            }

            if (q._isElastic)
            {
                mask = Volatile.Read(ref q._dequeueStripeMask);
                if (useLocality)
                {
                    localityConfig = Volatile.Read(ref q._localityConfig);
                }
            }

            retryRound = true;
            return false;
        }

        [MethodImpl(MethodImplOptions.NoInlining)]
        private bool TryRecoverContendedSessionNonArena(
            ConcurrentPriorityQueue<TElement, TPriority> q,
            int round,
            int i,
            int j,
            int chosenIndex,
            int mask,
            [MaybeNullWhen(false)] out TElement element,
            [MaybeNullWhen(false)] out TPriority priority)
        {
            bool adaptive = q._adaptiveStickiness;
            if (round == 0 && q.TryPopStripePoliteRetryAt(chosenIndex, out element, out priority) == SubQueuePopStatus.Success)
            {
                if (adaptive && (_adaptive.DeqShift | _adaptive.DeqStreak) != 0)
                {
                    ThreadHandle.RecordAdaptiveDequeueFirstTrySuccess(ref _adaptive);
                }

                return true;
            }

            if (adaptive)
            {
                ThreadHandle.RecordAdaptiveDequeueContention(q.IsAtStripeCeiling(mask), ref _stuckDeqRemaining, ref _adaptive);
            }
            else if (q._stickiness > 1)
            {
                _stuckDeqRemaining = 0;
            }

            if (q._isElastic)
            {
                q.RecordElasticContention();
                mask = Volatile.Read(ref q._dequeueStripeMask);
            }

            if (round == 0 && TryRecoverSessionNonArenaRunnerUp(q, i, j, chosenIndex, mask, adaptive, out element, out priority))
            {
                return true;
            }

            element = default;
            priority = default;
            return false;
        }

        private bool TryRecoverSessionNonArenaRunnerUp(
            ConcurrentPriorityQueue<TElement, TPriority> q,
            int i,
            int j,
            int chosenIndex,
            int mask,
            bool adaptive,
            [MaybeNullWhen(false)] out TElement element,
            [MaybeNullWhen(false)] out TPriority priority)
        {
            int runnerUp = i ^ j ^ chosenIndex;
            if (runnerUp == chosenIndex)
            {
                element = default;
                priority = default;
                return false;
            }

            if (mask >= 3 && runnerUp <= mask && chosenIndex <= mask)
            {
                int k = ThreadHandle.NextThirdDistinct(ref _seed, mask, chosenIndex, runnerUp);
                int nextChoice = q.SelectStripeChoice(runnerUp, k);
                if (nextChoice >= 0 && q.TryPopStripeAt(nextChoice, out element, out priority) == SubQueuePopStatus.Success)
                {
                    NotifySessionAdaptiveDequeueHit(round: 1, runnerUp, k, mask, adaptive);
                    return true;
                }

                element = default;
                priority = default;
                return false;
            }

            if (q.IsStripeSettledNonEmptyAt(runnerUp)
                && q.TryPopStripeAt(runnerUp, out element, out priority) == SubQueuePopStatus.Success)
            {
                return true;
            }

            element = default;
            priority = default;
            return false;
        }

        [MethodImpl(MethodImplOptions.NoInlining)]
        private bool TryEnqueueSessionSlow(
            ConcurrentPriorityQueue<TElement, TPriority> q,
            TElement element,
            TPriority priority,
            bool useLocality,
            bool initialAttemptMissed)
        {
            int mask = q.ReadEnqueueStripeMask();
            if (q._boundedCapacity > 0)
            {
                return TryEnqueueBoundedSession(q, mask, element, priority, useLocality);
            }

            return PushSessionWithResample(q, mask, element, priority, useLocality, initialAttemptMissed);
        }

        private bool TryEnqueueBoundedSession(
            ConcurrentPriorityQueue<TElement, TPriority> q,
            int mask,
            TElement element,
            TPriority priority,
            bool useLocality)
        {
            if ((q._returns is null || !q._returns.TryTake(1)) && q.ReserveBulkBoundedSlots(1, requireAll: true) == 0)
            {
                return false;
            }

            try
            {
                return PushSessionWithResample(q, mask, element, priority, useLocality, initialAttemptMissed: false);
            }
            catch
            {
                Interlocked.Decrement(ref q._boundedCounter![SubQueue<TElement, TPriority>.BoundedCounterSlot]);
                throw;
            }
        }

        private bool PushSessionWithResample(
            ConcurrentPriorityQueue<TElement, TPriority> q,
            int mask,
            TElement element,
            TPriority priority,
            bool useLocality,
            bool initialAttemptMissed)
        {
            bool lazy = q._isLazy;
            bool adaptive = q._adaptiveStickiness;
            int stickiness = q._stickiness;

            if (!initialAttemptMissed && TryInitialSessionPushAttempt(q, ref mask, element, priority, lazy, adaptive, stickiness, useLocality))
            {
                return true;
            }

            int misses = 1;
            while (true)
            {
                int idx = adaptive || stickiness == 1
                    ? (int)(ThreadHandle.AdvanceSeed(ref _seed) & (ulong)mask)
                    : NextStickyIndex(mask, stickiness);
                if (lazy ? q.TryPushStripe(idx, element, priority) : q.TryPushEagerStripe(idx, element, priority))
                {
                    return CompleteRetrySessionPushAttempt(idx, mask, adaptive);
                }

                RecordSessionEnqueueAttemptMiss(q, ref mask, adaptive, stickiness);
                if ((++misses & 3) == 0)
                {
                    Thread.SpinWait(1);
                }
            }
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private bool TryInitialSessionPushAttempt(
            ConcurrentPriorityQueue<TElement, TPriority> q,
            ref int mask,
            TElement element,
            TPriority priority,
            bool lazy,
            bool adaptive,
            int stickiness,
            bool useLocality)
        {
            int firstIdx = SelectInitialSessionEnqueueIndex(q, mask, stickiness, adaptive, useLocality);
            if (lazy ? q.TryPushStripe(firstIdx, element, priority) : q.TryPushEagerStripe(firstIdx, element, priority))
            {
                if (adaptive)
                {
                    ThreadHandle.RecordAdaptiveEnqueueFirstTrySuccess(ref _adaptive);
                }

                return true;
            }

            RecordSessionEnqueueAttemptMiss(q, ref mask, adaptive, stickiness);
            return false;
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private bool CompleteRetrySessionPushAttempt(int idx, int mask, bool adaptive)
        {
            if (adaptive && (_adaptive.EnqShift | _adaptive.EnqStreak) != 0)
            {
                ThreadHandle.ArmAdaptiveEnqueueAfterRetry(
                    idx,
                    mask,
                    ref _stuckEnqIndex,
                    ref _stuckEnqMask,
                    ref _stuckEnqRemaining,
                    in _adaptive);
            }

            return true;
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private void RecordSessionEnqueueAttemptMiss(
            ConcurrentPriorityQueue<TElement, TPriority> q,
            ref int mask,
            bool adaptive,
            int stickiness)
        {
            if (adaptive)
            {
                ThreadHandle.RecordAdaptiveEnqueueContention(q.IsAtStripeCeiling(mask), ref _stuckEnqRemaining, ref _adaptive);
            }
            else if (stickiness > 1)
            {
                _stuckEnqRemaining = 0;
            }

            if (!q._isElastic)
            {
                return;
            }

            q.RecordElasticContention();
            mask = Volatile.Read(ref q._enqueueStripeMask);
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private int SelectInitialSessionEnqueueIndex(
            ConcurrentPriorityQueue<TElement, TPriority> q,
            int mask,
            int stickiness,
            bool adaptive,
            bool useLocality)
        {
            if (adaptive)
            {
                int localBase = 0;
                int localMask = 0;
                if (useLocality)
                {
                    int topoRank = GetProcessorHints(out int clusterIndex, out _);
                    localBase = ThreadHandle.ResolveLocalBase(topoRank, clusterIndex, mask, q.ReadLocalityConfig(), out localMask);
                }

                return ThreadHandle.NextAdaptiveEnqueueIndex(
                    ref _seed,
                    mask,
                    localBase,
                    localMask,
                    useLocality,
                    ref _stuckEnqIndex,
                    ref _stuckEnqMask,
                    ref _stuckEnqRemaining,
                    ref _adaptive);
            }

            if (stickiness == 1)
            {
                return useLocality
                    ? NextLocalityEnqueueIndex(mask, q.ReadLocalityConfig())
                    : (int)(ThreadHandle.AdvanceSeed(ref _seed) & (ulong)mask);
            }

            return useLocality
                ? NextStickyLocalityIndex(mask, q.ReadLocalityConfig(), stickiness)
                : NextStickyIndex(mask, stickiness);
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private int GetProcessorHints(out int clusterIndex, out int opCounter)
        {
            int op = _ops++;
            if ((op & 63) == 0)
            {
                RefreshProcessorId();
            }

            clusterIndex = _clusterIndex;
            opCounter = op;
            return _cpuId;
        }

        [MethodImpl(MethodImplOptions.NoInlining)]
        private void RefreshProcessorId()
        {
            int cpu = Thread.GetCurrentProcessorId();
            _cpuId = ThreadHandle.MapProcessorToTopologicalRank(cpu);
            _clusterIndex = ThreadHandle.MapProcessorToClusterIndex(cpu);
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private int NextLocalityEnqueueIndex(int mask, int localityConfig)
        {
            int topoRank = GetProcessorHints(out int clusterIndex, out _);
            return ThreadHandle.NextLocalityEnqueueIndex(ref _seed, topoRank, clusterIndex, mask, localityConfig);
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private void NextTwoDistinct(int mask, out int i, out int j)
            => ThreadHandle.NextTwoDistinct(ref _seed, mask, out i, out j);

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private void SampleSessionLocalityPair(
            int mask,
            int localityConfig,
            out int i,
            out int j,
            out int localBase,
            out int localMask,
            out bool probedRemote)
        {
            int topoRank = GetProcessorHints(out int clusterIndex, out int opCounter);
            localBase = ThreadHandle.ResolveLocalBase(topoRank, clusterIndex, mask, localityConfig, out localMask);
            ThreadHandle.SampleTargetedLocalityPair(
                ref _seed,
                opCounter,
                localBase,
                mask,
                localMask,
                ref _hotClusterBase,
                ref _stealBudget,
                out i,
                out j,
                out probedRemote);
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private int NextStickyIndex(int mask, int stickiness)
        {
            if (_stuckEnqRemaining > 0 && _stuckEnqMask == mask)
            {
                _stuckEnqRemaining--;
                return _stuckEnqIndex;
            }

            _stuckEnqIndex = (int)(ThreadHandle.AdvanceSeed(ref _seed) & (ulong)mask);
            _stuckEnqMask = mask;
            _stuckEnqRemaining = stickiness - 1;
            return _stuckEnqIndex;
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private int NextStickyLocalityIndex(int mask, int localityConfig, int stickiness)
        {
            if (_stuckEnqRemaining > 0 && _stuckEnqMask == mask)
            {
                _stuckEnqRemaining--;
                return _stuckEnqIndex;
            }

            _stuckEnqIndex = NextLocalityEnqueueIndex(mask, localityConfig);
            _stuckEnqMask = mask;
            _stuckEnqRemaining = stickiness - 1;
            return _stuckEnqIndex;
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private void NextStickyPair(int mask, int stickiness, out int i, out int j)
        {
            if (_stuckDeqRemaining > 0 && _stuckDeqMask == mask)
            {
                _stuckDeqRemaining--;
                i = _stuckDeqI;
                j = _stuckDeqJ;
                return;
            }

            NextTwoDistinct(mask, out i, out j);
            _stuckDeqI = i;
            _stuckDeqJ = j;
            _stuckDeqMask = mask;
            _stuckDeqRemaining = stickiness - 1;
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private void NextStickyLocalityPair(
            int mask,
            int localityConfig,
            int stickiness,
            out int i,
            out int j,
            out int localBase,
            out int localMask,
            out bool probedRemote)
        {
            if (_stuckDeqRemaining > 0 && _stuckDeqMask == mask)
            {
                _stuckDeqRemaining--;
                i = _stuckDeqI;
                j = _stuckDeqJ;
                localBase = 0;
                localMask = 0;
                probedRemote = false;
                return;
            }

            SampleSessionLocalityPair(mask, localityConfig, out i, out j, out localBase, out localMask, out probedRemote);
            _stuckDeqI = i;
            _stuckDeqJ = j;
            _stuckDeqMask = mask;
            _stuckDeqRemaining = stickiness - 1;
        }

        [DoesNotReturn]
        private static ConcurrentPriorityQueue<TElement, TPriority> ThrowUninitialized()
            => throw new InvalidOperationException("The WorkerSession was not initialized via CreateSession().");
    }
}
