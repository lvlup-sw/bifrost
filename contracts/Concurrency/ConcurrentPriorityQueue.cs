// =============================================================================
// <copyright file="ConcurrentPriorityQueue.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Diagnostics;
using System.Numerics;
using System.Runtime.CompilerServices;

namespace Bifrost.Concurrency;

/// <summary>A thread-safe MultiQueue with lock-striped heaps and relaxed two-choice removal.</summary>
/// <typeparam name="TElement">The element type.</typeparam>
/// <typeparam name="TPriority">The priority type.</typeparam>
/// <remarks>
/// <para>Default sizing uses an elastic active-stripe horizon that starts at up to 16 active stripes
/// and expands on lock contention up to <c>RoundUpToPowerOf2(4 × Environment.ProcessorCount)</c>
/// (capped at 1024), contracting back when contention subsides. Default tuning uses stickiness 1,
/// per-stripe buffer capacity 8 (0 for single-stripe queues), eager stripe allocation with a
/// cache-line-aligned top-priority arena, and <see cref="PriorityQueueLocalityMode.Auto"/> locality
/// routing.</para>
/// <para>Operations use stripe locks and retries; the queue is neither lock-free nor wait-free.
/// A stalled lock holder can delay an operation indefinitely.</para>
/// <para>TryDequeue is relaxed. No deterministic rank-error or wall-clock waiting bound is promised.
/// Equal priorities are not FIFO-stable. Use <see cref="Create"/> with explicit options for bounded
/// capacity and workload-specific tuning.</para>
/// <para>A comparer failure leaves the failing entry's contents and reservation unchanged.
/// A range operation keeps its completed prefix. Comparers must define a consistent ordering,
/// be safe for concurrent calls, and must not reenter or mutate this queue.</para>
/// <para>Count, IsEmpty, inspection and enumeration are observations, not synchronization protocols.
/// Collection copies visit one stripe at a time and are not point-in-time snapshots.</para>
/// </remarks>
[DebuggerDisplay("Count = {Count}")]
[DebuggerTypeProxy(typeof(ConcurrentPriorityQueueDebugView<,>))]
public sealed partial class ConcurrentPriorityQueue<TElement, TPriority>
{
    /// <summary>The maximum supported stickiness factor.</summary>
    internal const int MaxStickiness = 8;

    /// <summary>The default per-stripe buffer capacity on multi-stripe queues.</summary>
    internal const int DefaultBufferCapacity = 8;

    internal const int OccupancyStrideShift = 4;
    internal const int OccupancyStrideWords = 1 << OccupancyStrideShift;

    private const int DefaultInitialElasticStripes = 16;
    private const int ElasticMinMaxStripes = 4;
    private const int ElasticMaxStripesCap = 1024;
    private const int ElasticExpansionCollisionMask = 31;
    private const int ElasticCalmWindowsToContract = 4;
    private const int LocalityWindowMask = 4095;

    private static readonly int s_defaultMaxStripeCount = Math.Clamp(
        (int)BitOperations.RoundUpToPowerOf2((uint)(4 * Math.Max(1, Environment.ProcessorCount))),
        ElasticMinMaxStripes,
        ElasticMaxStripesCap);

    private readonly SubQueue<TElement, TPriority>[] _queues;
    private readonly SubQueue<TElement, TPriority>? _emptyStripe;
    private readonly bool _isElastic;
    private readonly int _initialStripeMask;
    private readonly int _maxStripeMask;
    private readonly Lock? _expandLock;
    private readonly ulong[] _occupancy;
    private readonly int _occupancyWords;
    private readonly IComparer<TPriority>? _comparer;
    private readonly int _boundedCapacity;
    private readonly int _stickiness;
    private readonly int _bufferCapacity;
    private readonly int[]? _boundedCounter;
    private readonly BoundedSlotCache? _returns;
    private readonly ulong[]? _topArena;
    private readonly int _topArenaBase;
    private readonly PriorityQueueLocalityMode _localityMode;
    private readonly bool _localityCapable;
    private readonly int _localityMask;
    private int _enqueueStripeMask;
    private int _dequeueStripeMask;
    private int _materializedStripeCount;
    private int _elasticCollisions;
    private int _elasticCalmWindows;
    private int _localityCpuShift;
    private ulong _currentProducerClusters;
    private ulong _previousProducerClusters;
    private int _localityActive;

    /// <summary>
    /// Initializes a new instance of the <see cref="ConcurrentPriorityQueue{TElement, TPriority}"/>
    /// class that is unbounded and orders priorities with <see cref="Comparer{T}.Default"/>.
    /// </summary>
    public ConcurrentPriorityQueue()
        : this(new ConcurrentPriorityQueueOptions<TPriority>())
    {
    }

    /// <summary>
    /// Initializes a new instance of the <see cref="ConcurrentPriorityQueue{TElement, TPriority}"/>
    /// class that is unbounded and orders priorities with the specified comparer.
    /// </summary>
    /// <param name="comparer">
    /// The priority comparer, or <see langword="null"/> to use <see cref="Comparer{T}.Default"/>.
    /// </param>
    public ConcurrentPriorityQueue(IComparer<TPriority>? comparer)
        : this(new ConcurrentPriorityQueueOptions<TPriority> { Comparer = comparer })
    {
    }

    private ConcurrentPriorityQueue(
        ConcurrentPriorityQueueOptions<TPriority> options,
        int? elasticInitialOverride = null,
        int? elasticMaxOverride = null)
    {
        ArgumentNullException.ThrowIfNull(options);
        if (options.Capacity is <= 0)
        {
            throw new ArgumentOutOfRangeException(nameof(options), "Capacity must be positive when specified.");
        }

        if (options.ConcurrencyLevel.HasValue && options.StripeCount.HasValue)
        {
            throw new ArgumentException("Specify either ConcurrencyLevel or StripeCount, not both.", nameof(options));
        }

        if (options.ConcurrencyLevel is <= 0)
        {
            throw new ArgumentOutOfRangeException(nameof(options), "ConcurrencyLevel must be positive when specified.");
        }

        if (options.StripeCount is <= 0)
        {
            throw new ArgumentOutOfRangeException(nameof(options), "StripeCount must be positive when specified.");
        }

        if (!Enum.IsDefined(options.LocalityMode))
        {
            throw new ArgumentOutOfRangeException(nameof(options), "LocalityMode is not a valid enum value.");
        }

        if (!Enum.IsDefined(options.StripeAllocation))
        {
            throw new ArgumentOutOfRangeException(nameof(options), "StripeAllocation is not a valid enum value.");
        }

        int maxCount;
        int initialCount;
        if (elasticInitialOverride.HasValue && elasticMaxOverride.HasValue)
        {
            maxCount = (int)BitOperations.RoundUpToPowerOf2((uint)elasticMaxOverride.Value);
            initialCount = Math.Min((int)BitOperations.RoundUpToPowerOf2((uint)elasticInitialOverride.Value), maxCount);
        }
        else if (options.StripeCount.HasValue || options.ConcurrencyLevel.HasValue)
        {
            int requestedStripes = options.StripeCount
                ?? (int)BitOperations.RoundUpToPowerOf2((uint)(4 * Math.Clamp(options.ConcurrencyLevel!.Value, 1, 256)));
            maxCount = (int)BitOperations.RoundUpToPowerOf2((uint)requestedStripes);
            initialCount = maxCount;
        }
        else
        {
            maxCount = s_defaultMaxStripeCount;
            initialCount = Math.Min(DefaultInitialElasticStripes, maxCount);
        }

        _isElastic = maxCount > initialCount;
        _initialStripeMask = initialCount - 1;
        _maxStripeMask = maxCount - 1;
        _enqueueStripeMask = initialCount - 1;
        _dequeueStripeMask = initialCount - 1;
        _materializedStripeCount = initialCount;
        _expandLock = _isElastic ? new Lock() : null;

        _stickiness = ValidateStickiness(options.Stickiness);
        _bufferCapacity = options.BufferCapacity is int explicitBuffer
            ? ValidateBufferCapacity(explicitBuffer)
            : (maxCount > 1 ? DefaultBufferCapacity : 0);

        int boundedCapacity = options.Capacity ?? -1;
        _comparer = PriorityComparerHelpers.InitializeComparer(options.Comparer);
        _boundedCapacity = boundedCapacity;
        _boundedCounter = boundedCapacity > 0 ? new int[65] : null;

        bool deferStripes = options.StripeAllocation == PriorityQueueStripeAllocation.Lazy;
        if (!deferStripes && boundedCapacity / BoundedSlotCache.MinCapacityPerBucket >= maxCount)
        {
            _returns = new BoundedSlotCache(maxCount);
        }

        _localityMode = options.LocalityMode;
        if (maxCount >= 16 && initialCount >= 4 && _localityMode != PriorityQueueLocalityMode.Disabled)
        {
            const int span = 4;
            _localityMask = span - 1;
            _localityCpuShift = ComputeLocalityCpuShift(initialCount);
            _localityCapable = _localityMode == PriorityQueueLocalityMode.Enabled || ThreadHandle.TopologicalClusterCount >= 2;
            _localityActive = _localityMode == PriorityQueueLocalityMode.Enabled ? 1 : 0;
        }

        _occupancyWords = (maxCount + 63) >> 6;
        _occupancy = new ulong[_occupancyWords << OccupancyStrideShift];

        _queues = new SubQueue<TElement, TPriority>[maxCount];
        if (deferStripes)
        {
            _emptyStripe = new(options.Comparer, 0, _occupancy, _bufferCapacity, _boundedCounter, occupancyStrideShift: OccupancyStrideShift);
            Array.Fill(_queues, _emptyStripe);
        }
        else
        {
            ulong[] arena = TopSlotArena.Allocate(maxCount, out int arenaBase);
            _topArena = arena;
            _topArenaBase = arenaBase;
            for (int i = 0; i < initialCount; i++)
            {
                _queues[i] = new(
                    options.Comparer,
                    i,
                    _occupancy,
                    _bufferCapacity,
                    _boundedCounter,
                    arena,
                    arenaBase + (i << TopSlotArena.StrideShift),
                    OccupancyStrideShift,
                    _returns);
            }
        }
    }

    /// <summary>Creates a queue with explicit capacity and algorithm tuning.</summary>
    /// <param name="options">Settings copied at construction.</param>
    /// <returns>A new queue.</returns>
    public static ConcurrentPriorityQueue<TElement, TPriority> Create(ConcurrentPriorityQueueOptions<TPriority> options)
        => new(options);

    internal static ConcurrentPriorityQueue<TElement, TPriority> CreateElasticForTest(
        int initialActiveStripes,
        int maxStripes,
        ConcurrentPriorityQueueOptions<TPriority>? options = null)
    {
        ArgumentOutOfRangeException.ThrowIfLessThan(initialActiveStripes, ElasticMinMaxStripes);
        ArgumentOutOfRangeException.ThrowIfLessThan(maxStripes, initialActiveStripes);
        ArgumentOutOfRangeException.ThrowIfGreaterThan(maxStripes, ElasticMaxStripesCap);
        return new(options ?? new ConcurrentPriorityQueueOptions<TPriority>(), initialActiveStripes, maxStripes);
    }

    /// <summary>Gets the maximum item count, or <see langword="null"/> for an unbounded queue.</summary>
    public int? Capacity => _boundedCapacity > 0 ? _boundedCapacity : null;

    /// <summary>Gets the current active power-of-two stripe count.</summary>
    public int StripeCount => Volatile.Read(ref _enqueueStripeMask) + 1;

    /// <summary>Gets the maximum power-of-two stripe capacity.</summary>
    public int MaxStripeCount => _queues.Length;

    /// <summary>Gets the configured sampling stickiness.</summary>
    public int Stickiness => _stickiness;

    /// <summary>Gets the configured per-stripe buffer capacity.</summary>
    public int BufferCapacity => _bufferCapacity;

    /// <summary>Gets the configured processor-neighborhood locality routing mode.</summary>
    public PriorityQueueLocalityMode LocalityMode => _localityMode;

    /// <summary>Gets the configured stripe allocation strategy.</summary>
    public PriorityQueueStripeAllocation StripeAllocation => _emptyStripe is null
        ? PriorityQueueStripeAllocation.Eager
        : PriorityQueueStripeAllocation.Lazy;

    /// <summary>Gets a value indicating whether processor-neighborhood locality routing is currently active.</summary>
    public bool IsLocalityActive => Volatile.Read(ref _localityActive) != 0;

    /// <summary>
    /// Gets the comparer used to order priorities. Never <see langword="null"/>: a stored null
    /// (the devirtualized default-comparer path) is projected back to <see cref="Comparer{T}.Default"/>.
    /// </summary>
    public IComparer<TPriority> Comparer => _comparer ?? Comparer<TPriority>.Default;

    /// <summary>Gets a value indicating whether the contiguous cache-line-aligned top-priority arena is active.</summary>
    internal bool HasTopArena => _topArena is not null;

    /// <summary>Gets a value indicating whether payloads are stored out-of-line in per-stripe slabs.</summary>
    internal bool UsesIndirectPayload => SubQueue<TElement, TPriority>.UseIndirectPayload;

    /// <summary>Gets the bounded capacity of the queue, or <c>-1</c> when the queue is unbounded.</summary>
    internal int BoundedCapacity => _boundedCapacity;

    /// <summary>Gets the number of sub-queues. Exposed for tests; equals <c>_queues.Length</c>.</summary>
    internal int SubQueueCountForTest => _queues.Length;

    /// <summary>Gets the current dequeue horizon stripe count. Exposed for tests.</summary>
    internal int DequeueStripeCountForTest => Volatile.Read(ref _dequeueStripeMask) + 1;

    /// <summary>Gets the number of materialized stripes. Exposed for tests.</summary>
    internal int MaterializedStripeCountForTest => Volatile.Read(ref _materializedStripeCount);

    /// <summary>Gets a value indicating whether this instance uses elastic stripe sizing.</summary>
    internal bool IsElasticForTest => _isElastic;

    /// <summary>Gets the resolved stickiness factor <c>s</c>. Exposed for tests.</summary>
    internal int StickinessForTest => _stickiness;

    /// <summary>Gets the resolved buffer capacity <c>C</c> (<c>0</c> when buffering is off). Exposed for tests.</summary>
    internal int BufferCapacityForTest => _bufferCapacity;

    /// <summary>Gets the backing sub-queue array. Exposed for internal tests.</summary>
    internal SubQueue<TElement, TPriority>[] SubQueuesForTest => _queues;

    /// <summary>TEST-ONLY: a volatile snapshot of net live bounded-capacity reservations.</summary>
    internal int DebugBoundedCountForTest
    {
        get
        {
            if (_boundedCounter is null)
            {
                return 0;
            }

            return Volatile.Read(ref _boundedCounter[SubQueue<TElement, TPriority>.BoundedCounterSlot]) - (_returns?.Count ?? 0);
        }
    }

    /// <summary>TEST-ONLY: a defensive copy of the occupancy bitmask words.</summary>
    internal ulong[] DebugOccupancyForTest
    {
        get
        {
            var snapshot = new ulong[_occupancyWords];
            for (int i = 0; i < snapshot.Length; i++)
            {
                snapshot[i] = Volatile.Read(ref _occupancy[i << OccupancyStrideShift]);
            }

            return snapshot;
        }
    }

    internal bool IsAutoLocalityEnabled
    {
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        get => _localityCapable && _localityMode == PriorityQueueLocalityMode.Auto;
    }

    internal bool IsLocalityActiveFast
    {
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        get => _localityCapable && Volatile.Read(ref _localityActive) != 0;
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    internal int ReadEnqueueStripeMask()
        => _isElastic ? Volatile.Read(ref _enqueueStripeMask) : _enqueueStripeMask;

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    internal int ReadDequeueStripeMask()
        => _isElastic ? Volatile.Read(ref _dequeueStripeMask) : _dequeueStripeMask;

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    internal int ReadLocalityCpuShift()
        => _isElastic ? Volatile.Read(ref _localityCpuShift) : _localityCpuShift;

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    internal int ReadMaterializedOccupancyWords()
        => _isElastic ? ((Volatile.Read(ref _materializedStripeCount) + 63) >> 6) : _occupancyWords;

    [MethodImpl(MethodImplOptions.NoInlining)]
    internal void RecordElasticContention()
    {
        int collisions = Interlocked.Increment(ref _elasticCollisions);
        if ((collisions & ElasticExpansionCollisionMask) == 0
            && Volatile.Read(ref _enqueueStripeMask) < _maxStripeMask)
        {
            TryExpandElasticHorizon();
        }
    }

    internal void RecordElasticContentionForTest(int collisions)
    {
        if (!_isElastic)
        {
            return;
        }

        for (int i = 0; i < collisions; i++)
        {
            RecordElasticContention();
        }
    }

    internal void TickElasticWindowForTest()
    {
        if (_isElastic)
        {
            OnElasticWindowTick();
        }
    }

    [MethodImpl(MethodImplOptions.NoInlining)]
    internal void OnElasticWindowTick()
    {
        int collisions = Interlocked.Exchange(ref _elasticCollisions, 0);
        if (collisions > 0)
        {
            Volatile.Write(ref _elasticCalmWindows, 0);
            return;
        }

        if (Volatile.Read(ref _enqueueStripeMask) > _initialStripeMask
            && Interlocked.Increment(ref _elasticCalmWindows) >= ElasticCalmWindowsToContract)
        {
            lock (_expandLock!)
            {
                if (Volatile.Read(ref _elasticCollisions) == 0 && _enqueueStripeMask > _initialStripeMask)
                {
                    int target = (_enqueueStripeMask + 1) >> 1;
                    Volatile.Write(ref _enqueueStripeMask, target - 1);
                    if (_localityCapable)
                    {
                        Volatile.Write(ref _localityCpuShift, ComputeLocalityCpuShift(target));
                    }

                    Volatile.Write(ref _elasticCalmWindows, 0);
                }
            }
        }

        if (Volatile.Read(ref _dequeueStripeMask) > Volatile.Read(ref _enqueueStripeMask))
        {
            TryTightenDequeueHorizon();
        }
    }

    [MethodImpl(MethodImplOptions.NoInlining)]
    internal void TryTightenDequeueHorizon()
    {
        lock (_expandLock!)
        {
            int enqueueCount = _enqueueStripeMask + 1;
            int dequeueCount = _dequeueStripeMask + 1;
            if (dequeueCount > enqueueCount && !HasOccupiedStripeAbove(enqueueCount))
            {
                Volatile.Write(ref _dequeueStripeMask, enqueueCount - 1);
            }
        }
    }

    internal void ResetElasticHorizon()
    {
        if (!_isElastic)
        {
            return;
        }

        lock (_expandLock!)
        {
            Volatile.Write(ref _elasticCollisions, 0);
            Volatile.Write(ref _elasticCalmWindows, 0);
            Volatile.Write(ref _enqueueStripeMask, _initialStripeMask);
            if (_localityCapable)
            {
                Volatile.Write(ref _localityCpuShift, ComputeLocalityCpuShift(_initialStripeMask + 1));
            }

            if (!HasOccupiedStripeAbove(_initialStripeMask + 1))
            {
                Volatile.Write(ref _dequeueStripeMask, _initialStripeMask);
            }
        }
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    internal void ObserveProducerCluster(int clusterIndex, int opCounter)
    {
        ulong bit = 1UL << (clusterIndex & 63);
        if ((opCounter & LocalityWindowMask) == 0)
        {
            RollProducerClusterWindow(bit);
            return;
        }

        if ((Volatile.Read(ref _currentProducerClusters) & bit) == 0UL)
        {
            RecordNewProducerCluster(bit);
        }
    }

    internal void ObserveProducerClusterForTest(int clusterIndex, int opCounter)
    {
        ulong bit = 1UL << (clusterIndex & 63);
        if ((opCounter & LocalityWindowMask) == 0)
        {
            RollProducerClusterWindow(bit);
            return;
        }

        if ((Volatile.Read(ref _currentProducerClusters) & bit) == 0UL)
        {
            RecordNewProducerCluster(bit);
        }
    }

    internal void ResetLocalityWindow()
    {
        if (_localityMode == PriorityQueueLocalityMode.Auto)
        {
            Volatile.Write(ref _currentProducerClusters, 0UL);
            Volatile.Write(ref _previousProducerClusters, 0UL);
            Volatile.Write(ref _localityActive, 0);
        }
    }

    [MethodImpl(MethodImplOptions.NoInlining)]
    private void TryExpandElasticHorizon()
    {
        lock (_expandLock!)
        {
            int current = _enqueueStripeMask + 1;
            if (current >= _queues.Length)
            {
                return;
            }

            int target = Math.Min(_queues.Length, current << 1);
            if (_emptyStripe is null)
            {
                int materialized = _materializedStripeCount;
                if (materialized < target)
                {
                    ulong[] arena = _topArena!;
                    int arenaBase = _topArenaBase;
                    for (int i = materialized; i < target; i++)
                    {
                        var stripe = new SubQueue<TElement, TPriority>(
                            _comparer,
                            i,
                            _occupancy,
                            _bufferCapacity,
                            _boundedCounter,
                            arena,
                            arenaBase + (i << TopSlotArena.StrideShift),
                            OccupancyStrideShift,
                            _returns);
                        Volatile.Write(ref _queues[i], stripe);
                    }

                    Volatile.Write(ref _materializedStripeCount, target);
                }
            }
            else if (_materializedStripeCount < target)
            {
                Volatile.Write(ref _materializedStripeCount, target);
            }

            if (_localityCapable)
            {
                Volatile.Write(ref _localityCpuShift, ComputeLocalityCpuShift(target));
            }

            int newMask = target - 1;
            if (newMask > _dequeueStripeMask)
            {
                Volatile.Write(ref _dequeueStripeMask, newMask);
            }

            Volatile.Write(ref _enqueueStripeMask, newMask);
            Volatile.Write(ref _elasticCollisions, 0);
            Volatile.Write(ref _elasticCalmWindows, 0);
        }
    }

    private bool HasOccupiedStripeAbove(int startStripe)
    {
        int limit = _materializedStripeCount;
        if (startStripe >= limit)
        {
            return false;
        }

        ulong[] occupancy = _occupancy;
        int firstWord = startStripe >> 6;
        int lastWord = (limit - 1) >> 6;
        for (int w = firstWord; w <= lastWord; w++)
        {
            ulong bits = Volatile.Read(ref occupancy[w << OccupancyStrideShift]);
            if (w == firstWord)
            {
                bits &= ulong.MaxValue << (startStripe & 63);
            }

            if (bits != 0UL)
            {
                return true;
            }
        }

        return false;
    }

    private static int ComputeLocalityCpuShift(int stripeCount)
    {
        int logicalPow2 = (int)BitOperations.RoundUpToPowerOf2((uint)Math.Max(1, ThreadHandle.TopologicalLogicalCpuCount));
        int deltaLog2 = BitOperations.Log2((uint)stripeCount) - BitOperations.Log2((uint)logicalPow2);
        return Math.Clamp(4 - Math.Min(deltaLog2, 2), 2, 15);
    }

    [MethodImpl(MethodImplOptions.NoInlining)]
    private void RecordNewProducerCluster(ulong bit)
    {
        ulong updated = Interlocked.Or(ref _currentProducerClusters, bit) | bit;
        ulong combined = updated | Volatile.Read(ref _previousProducerClusters);
        int active = BitOperations.PopCount(combined) >= 2 ? 1 : 0;
        if (Volatile.Read(ref _localityActive) != active)
        {
            Volatile.Write(ref _localityActive, active);
        }
    }

    [MethodImpl(MethodImplOptions.NoInlining)]
    private void RollProducerClusterWindow(ulong bit)
    {
        ulong previous = Interlocked.Exchange(ref _currentProducerClusters, bit);
        Volatile.Write(ref _previousProducerClusters, previous);
        int active = BitOperations.PopCount(previous | bit) >= 2 ? 1 : 0;
        if (Volatile.Read(ref _localityActive) != active)
        {
            Volatile.Write(ref _localityActive, active);
        }
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static int OccupancyWord(int index) => index >> 6;

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static ulong OccupancyBit(int index) => 1UL << (index & 63);

    internal static int OccupancyWordForTest(int index) => OccupancyWord(index);

    internal static ulong OccupancyBitForTest(int index) => OccupancyBit(index);

    internal void DebugForceSetOccupancyBitForTest(int index)
        => Interlocked.Or(ref _occupancy[OccupancyWord(index) << OccupancyStrideShift], OccupancyBit(index));

    private static int ValidateBufferCapacity(int bufferCapacity)
    {
        ArgumentOutOfRangeException.ThrowIfNegative(bufferCapacity);
        ArgumentOutOfRangeException.ThrowIfGreaterThan(bufferCapacity, SubQueue<TElement, TPriority>.BufferCapacityMax);
        return bufferCapacity;
    }

    private static int ValidateStickiness(int stickiness)
    {
        ArgumentOutOfRangeException.ThrowIfLessThan(stickiness, 1);
        ArgumentOutOfRangeException.ThrowIfGreaterThan(stickiness, MaxStickiness);
        return stickiness;
    }
}
