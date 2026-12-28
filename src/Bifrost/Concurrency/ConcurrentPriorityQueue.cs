// =============================================================================
// <copyright file="ConcurrentPriorityQueue.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Diagnostics;
using System.Diagnostics.CodeAnalysis;
using System.Numerics;
using System.Runtime.CompilerServices;

namespace Bifrost.Concurrency;

/// <summary>
/// Represents a thread-safe, relaxed priority queue ordered by a priority key (minimum priority
/// dequeued first), implemented as a MultiQueue with lock-striped arity-4 heaps, optional per-stripe
/// <c>I</c>/<c>D</c> buffering, an elastic active-stripe horizon, a contiguous 64-byte
/// cache-line-aligned top-priority arena, contention-adaptive stickiness, zero-GC split indirect
/// payload slabs, and <see cref="PriorityQueueLocalityMode.Auto"/> LLC/NUMA locality routing.
/// </summary>
/// <typeparam name="TElement">The type of elements stored in the queue.</typeparam>
/// <typeparam name="TPriority">The type of priority keys used to order elements.</typeparam>
[DebuggerDisplay("Count = {Count}")]
[DebuggerTypeProxy(typeof(ConcurrentPriorityQueueDebugView<,>))]
[SuppressMessage("Naming", "CA1711", Justification = "The type is a queue, like PriorityQueue; it enqueues and dequeues elements.")]
public sealed partial class ConcurrentPriorityQueue<TElement, TPriority>
{
    internal const int MaxStickiness = 8;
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

    private readonly StripeStorage<TElement, TPriority>[]? _directQueues;
    private readonly StripeStorage<TElement, TPriority>? _emptyDirectStripe;
    private readonly StripeStorage<int, TPriority>[]? _indirectQueues;
    private readonly StripeStorage<int, TPriority>? _emptyIndirectStripe;
    private readonly StripePayloadSlab<TElement>[]? _payloadSlabs;
    private readonly bool _isLazy;
    private readonly bool _isElastic;
    private readonly bool _adaptiveStickiness;
    private readonly int _maxStripeCount;
    private readonly int _initialStripeMask;
    private readonly int _maxStripeMask;
    private readonly Lock? _expandLock;
    private readonly ulong[] _occupancy;
    private readonly int _occupancyWords;
    private readonly IComparer<TPriority>? _comparer;
    private readonly int _boundedCapacity;
    private readonly int _stickiness;
    private readonly int _bufferCapacity;
    private readonly bool _adaptiveBufferCapacity;
    private readonly int[]? _boundedCounter;
    private readonly BoundedSlotCache? _returns;
    private readonly ulong[]? _topArena;
    private readonly int _topArenaBase;
    private readonly PriorityQueueLocalityMode _localityMode;
    private readonly bool _localityCapable;
    private int _enqueueStripeMask;
    private int _dequeueStripeMask;
    private int _materializedStripeCount;
    private int _elasticCollisions;
    private int _elasticCalmWindows;
    private int _localityConfig;
    private ulong _currentProducerClusters;
    private ulong _previousProducerClusters;
    private int _localityActive;
    private SubQueue<TElement, TPriority>[]? _debugSubQueuesCache;
    private object?[]? _debugUnderlyingCache;
    private SubQueue<TElement, TPriority>? _debugEmptySubQueue;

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

        _maxStripeCount = maxCount;
        _isElastic = maxCount > initialCount;
        _initialStripeMask = initialCount - 1;
        _maxStripeMask = maxCount - 1;
        _enqueueStripeMask = initialCount - 1;
        _dequeueStripeMask = initialCount - 1;
        _materializedStripeCount = initialCount;
        _expandLock = _isElastic ? new Lock() : null;

        if (options.Stickiness is int explicitStickiness)
        {
            _stickiness = ValidateStickiness(explicitStickiness);
            _adaptiveStickiness = false;
        }
        else
        {
            _stickiness = 1;
            _adaptiveStickiness = maxCount > 1;
        }

        _bufferCapacity = ResolveBufferCapacity(options.BufferCapacity, maxCount);
        _adaptiveBufferCapacity = !options.BufferCapacity.HasValue && maxCount > 1;

        int boundedCapacity = options.Capacity ?? -1;
        _comparer = PriorityComparerHelpers.InitializeComparer(options.Comparer);
        _boundedCapacity = boundedCapacity;
        _boundedCounter = boundedCapacity > 0 ? new int[65] : null;

        bool deferStripes = options.StripeAllocation == PriorityQueueStripeAllocation.Lazy;
        _isLazy = deferStripes;
        if (!deferStripes && boundedCapacity / BoundedSlotCache.MinCapacityPerBucket >= maxCount)
        {
            _returns = new BoundedSlotCache(maxCount);
        }

        _localityMode = options.LocalityMode;
        if (maxCount >= 4 && initialCount >= 4 && _localityMode != PriorityQueueLocalityMode.Disabled)
        {
            _localityConfig = ThreadHandle.PackLocalityConfig(initialCount);
            _localityCapable = _localityMode == PriorityQueueLocalityMode.Enabled || ThreadHandle.TopologicalClusterCount >= 2;
            _localityActive = _localityMode == PriorityQueueLocalityMode.Enabled ? 1 : 0;
        }

        _occupancyWords = (maxCount + 63) >> 6;
        _occupancy = new ulong[_occupancyWords << OccupancyStrideShift];

        if (UsesIndirectStorage)
        {
            (_indirectQueues, _payloadSlabs, _emptyIndirectStripe, _topArena, _topArenaBase) = CreateIndirectStripes(
                options.Comparer,
                initialCount,
                maxCount,
                deferStripes,
                _occupancy,
                _bufferCapacity,
                _boundedCounter,
                _returns,
                _adaptiveBufferCapacity);
        }
        else
        {
            (_directQueues, _emptyDirectStripe, _topArena, _topArenaBase) = CreateDirectStripes(
                options.Comparer,
                initialCount,
                maxCount,
                deferStripes,
                _occupancy,
                _bufferCapacity,
                _boundedCounter,
                _returns,
                _adaptiveBufferCapacity);
        }
    }

    private static int ResolveBufferCapacity(int? explicitBuffer, int maxCount)
    {
        if (explicitBuffer is int configured)
        {
            return ValidateBufferCapacity(configured);
        }

        return maxCount > 1 ? DefaultBufferCapacity : 0;
    }

    private static (
        StripeStorage<int, TPriority>[] Queues,
        StripePayloadSlab<TElement>[] Slabs,
        StripeStorage<int, TPriority>? EmptyStripe,
        ulong[]? Arena,
        int ArenaBase) CreateIndirectStripes(
            IComparer<TPriority>? comparer,
            int initialCount,
            int maxCount,
            bool deferStripes,
            ulong[] occupancy,
            int bufferCapacity,
            int[]? boundedCounter,
            BoundedSlotCache? returns,
            bool adaptiveBufferCapacity)
    {
        StripeStorage<int, TPriority>[] indirectQueues = new StripeStorage<int, TPriority>[maxCount];
        StripePayloadSlab<TElement>[] slabs = new StripePayloadSlab<TElement>[maxCount];
        if (deferStripes)
        {
            StripeStorage<int, TPriority> emptyStripe = new(
                comparer,
                0,
                occupancy,
                bufferCapacity,
                boundedCounter,
                occupancyStrideShift: OccupancyStrideShift,
                adaptiveBufferCapacity: adaptiveBufferCapacity,
                enableJointRefill: true);
            Array.Fill(indirectQueues, emptyStripe);
            return (indirectQueues, slabs, emptyStripe, null, 0);
        }

        ulong[] arena = TopSlotArena.Allocate(maxCount, out int arenaBase);
        for (int i = 0; i < initialCount; i++)
        {
            indirectQueues[i] = new(
                comparer,
                i,
                occupancy,
                bufferCapacity,
                boundedCounter,
                arena,
                arenaBase + (i << TopSlotArena.StrideShift),
                OccupancyStrideShift,
                returns,
                adaptiveBufferCapacity,
                enableJointRefill: true);
        }

        return (indirectQueues, slabs, null, arena, arenaBase);
    }

    private static (
        StripeStorage<TElement, TPriority>[] Queues,
        StripeStorage<TElement, TPriority>? EmptyStripe,
        ulong[]? Arena,
        int ArenaBase) CreateDirectStripes(
            IComparer<TPriority>? comparer,
            int initialCount,
            int maxCount,
            bool deferStripes,
            ulong[] occupancy,
            int bufferCapacity,
            int[]? boundedCounter,
            BoundedSlotCache? returns,
            bool adaptiveBufferCapacity)
    {
        StripeStorage<TElement, TPriority>[] directQueues = new StripeStorage<TElement, TPriority>[maxCount];
        if (deferStripes)
        {
            StripeStorage<TElement, TPriority> emptyStripe = new(
                comparer,
                0,
                occupancy,
                bufferCapacity,
                boundedCounter,
                occupancyStrideShift: OccupancyStrideShift,
                adaptiveBufferCapacity: adaptiveBufferCapacity,
                enableJointRefill: true);
            Array.Fill(directQueues, emptyStripe);
            return (directQueues, emptyStripe, null, 0);
        }

        ulong[] arena = TopSlotArena.Allocate(maxCount, out int arenaBase);
        for (int i = 0; i < initialCount; i++)
        {
            directQueues[i] = new(
                comparer,
                i,
                occupancy,
                bufferCapacity,
                boundedCounter,
                arena,
                arenaBase + (i << TopSlotArena.StrideShift),
                OccupancyStrideShift,
                returns,
                adaptiveBufferCapacity,
                enableJointRefill: true);
        }

        return (directQueues, null, arena, arenaBase);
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

    internal static bool UsesIndirectStorage
    {
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        get => SubQueue<TElement, TPriority>.UseIndirectPayload;
    }

    /// <summary>Gets the maximum item count, or <see langword="null"/> for an unbounded queue.</summary>
    public int? Capacity => _boundedCapacity > 0 ? _boundedCapacity : null;

    /// <summary>Gets the current active power-of-two stripe count.</summary>
    public int StripeCount => Volatile.Read(ref _enqueueStripeMask) + 1;

    /// <summary>Gets the maximum power-of-two stripe capacity.</summary>
    public int MaxStripeCount => _maxStripeCount;

    /// <summary>Gets the baseline sampling stickiness (<c>1</c> when adaptive stickiness is enabled).</summary>
    public int Stickiness => _stickiness;

    /// <summary>Gets a value indicating whether contention-adaptive stickiness (<c>1 → 2 → 4</c>) is enabled.</summary>
    public bool IsStickinessAdaptive => _adaptiveStickiness;

    /// <summary>Gets the configured per-stripe buffer capacity.</summary>
    public int BufferCapacity => _bufferCapacity;

    /// <summary>Gets the configured processor-neighborhood locality routing mode.</summary>
    public PriorityQueueLocalityMode LocalityMode => _localityMode;

    /// <summary>Gets the configured stripe allocation strategy.</summary>
    public PriorityQueueStripeAllocation StripeAllocation => _isLazy
        ? PriorityQueueStripeAllocation.Lazy
        : PriorityQueueStripeAllocation.Eager;

    /// <summary>Gets a value indicating whether processor-neighborhood locality routing is currently active.</summary>
    public bool IsLocalityActive => Volatile.Read(ref _localityActive) != 0;

    /// <summary>
    /// Gets the comparer used to order priorities. Never <see langword="null"/>: a stored null
    /// (the devirtualized default-comparer path) is projected back to <see cref="Comparer{T}.Default"/>.
    /// </summary>
    public IComparer<TPriority> Comparer => _comparer ?? Comparer<TPriority>.Default;

    /// <summary>Gets a value indicating whether the contiguous cache-line-aligned top-priority arena is active.</summary>
    internal bool HasTopArena => _topArena is not null;

    /// <summary>Gets a value indicating whether payloads are stored out-of-line in per-stripe chunked slabs.</summary>
    internal bool UsesIndirectPayload => UsesIndirectStorage;

    /// <summary>Gets the bounded capacity of the queue, or <c>-1</c> when the queue is unbounded.</summary>
    internal int BoundedCapacity => _boundedCapacity;

    /// <summary>Gets the maximum number of sub-queues. Exposed for tests.</summary>
    internal int SubQueueCountForTest => _maxStripeCount;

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

    /// <summary>Gets the backing sub-queue facade array. Exposed for internal tests.</summary>
    internal SubQueue<TElement, TPriority>[] SubQueuesForTest
    {
        get
        {
            SubQueue<TElement, TPriority>[] wrappers = _debugSubQueuesCache ??= new SubQueue<TElement, TPriority>[_maxStripeCount];
            object?[] underlying = _debugUnderlyingCache ??= new object?[_maxStripeCount];
            if (UsesIndirectStorage)
            {
                RefreshIndirectSubQueuesForTest(wrappers, underlying);
            }
            else
            {
                RefreshDirectSubQueuesForTest(wrappers, underlying);
            }

            return wrappers;
        }
    }

    private void RefreshIndirectSubQueuesForTest(SubQueue<TElement, TPriority>[] wrappers, object?[] underlying)
    {
        StripeStorage<int, TPriority>[] indirect = _indirectQueues!;
        StripeStorage<int, TPriority>? empty = _emptyIndirectStripe;
        StripePayloadSlab<TElement>[] slabs = _payloadSlabs!;
        for (int i = 0; i < indirect.Length; i++)
        {
            StripeStorage<int, TPriority>? cur = Volatile.Read(ref indirect[i]);
            if (ReferenceEquals(cur, underlying[i]))
            {
                continue;
            }

            underlying[i] = cur;
            wrappers[i] = CreateIndirectSubQueueForTest(cur, empty, slabs, i);
        }
    }

    private SubQueue<TElement, TPriority> CreateIndirectSubQueueForTest(
        StripeStorage<int, TPriority>? cur,
        StripeStorage<int, TPriority>? empty,
        StripePayloadSlab<TElement>[] slabs,
        int index)
    {
        if (cur is null)
        {
            return null!;
        }

        return ReferenceEquals(cur, empty)
            ? (_debugEmptySubQueue ??= new SubQueue<TElement, TPriority>(cur, new StripePayloadSlab<TElement>[1], 0))
            : new SubQueue<TElement, TPriority>(cur, slabs, index);
    }

    private void RefreshDirectSubQueuesForTest(SubQueue<TElement, TPriority>[] wrappers, object?[] underlying)
    {
        StripeStorage<TElement, TPriority>[] direct = _directQueues!;
        StripeStorage<TElement, TPriority>? empty = _emptyDirectStripe;
        for (int i = 0; i < direct.Length; i++)
        {
            StripeStorage<TElement, TPriority>? cur = Volatile.Read(ref direct[i]);
            if (ReferenceEquals(cur, underlying[i]))
            {
                continue;
            }

            underlying[i] = cur;
            wrappers[i] = CreateDirectSubQueueForTest(cur, empty);
        }
    }

    private SubQueue<TElement, TPriority> CreateDirectSubQueueForTest(
        StripeStorage<TElement, TPriority>? cur,
        StripeStorage<TElement, TPriority>? empty)
    {
        if (cur is null)
        {
            return null!;
        }

        return ReferenceEquals(cur, empty)
            ? (_debugEmptySubQueue ??= new SubQueue<TElement, TPriority>(cur))
            : new SubQueue<TElement, TPriority>(cur);
    }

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
    internal int ReadLocalityConfig()
        => _isElastic ? Volatile.Read(ref _localityConfig) : _localityConfig;

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    internal bool IsAtStripeCeiling(int mask) => mask >= _maxStripeMask;

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    internal int ReadMaterializedOccupancyWords()
        => _isElastic ? ((Volatile.Read(ref _materializedStripeCount) + 63) >> 6) : _occupancyWords;

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    internal bool TryPushEagerStripe(int index, TElement element, TPriority priority)
    {
        if (!UsesIndirectStorage)
        {
            return _directQueues![index].TryLockedPush(element, priority);
        }

        return TryPushIndirectCore(_indirectQueues![index], ref _payloadSlabs![index], element, priority);
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    internal bool TryPushStripe(int index, TElement element, TPriority priority)
    {
        if (!UsesIndirectStorage)
        {
            StripeStorage<TElement, TPriority>[] direct = _directQueues!;
            StripeStorage<TElement, TPriority>? empty = _emptyDirectStripe;
            StripeStorage<TElement, TPriority> stripe = empty is null ? direct[index] : Volatile.Read(ref direct[index]);
            if (stripe == empty)
            {
                stripe = MaterializeDeferredDirectStripe(direct, index, empty!);
            }

            return stripe.TryLockedPush(element, priority);
        }

        StripeStorage<int, TPriority>[] indirect = _indirectQueues!;
        StripeStorage<int, TPriority>? emptyInd = _emptyIndirectStripe;
        StripeStorage<int, TPriority> indStripe = emptyInd is null ? indirect[index] : Volatile.Read(ref indirect[index]);
        if (indStripe == emptyInd)
        {
            indStripe = MaterializeDeferredIndirectStripe(indirect, index, emptyInd!);
        }

        return TryPushIndirectCore(indStripe, ref _payloadSlabs![index], element, priority);
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    internal SubQueuePopStatus TryPopStripeAt(int index, out TElement element, out TPriority priority)
    {
        bool directRead = !_isLazy && !_isElastic;
        if (!UsesIndirectStorage)
        {
            StripeStorage<TElement, TPriority>[] direct = _directQueues!;
            StripeStorage<TElement, TPriority> stripe = directRead ? direct[index] : Volatile.Read(ref direct[index]);
            return stripe.TryLockedPop(out element, out priority);
        }

        StripeStorage<int, TPriority>[] indirect = _indirectQueues!;
        StripeStorage<int, TPriority> indStripe = directRead ? indirect[index] : Volatile.Read(ref indirect[index]);
        return TryPopIndirectCore(indStripe, ref _payloadSlabs![index], out element, out priority);
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    internal SubQueuePopStatus TryPopStripePoliteRetryAt(int index, out TElement element, out TPriority priority)
    {
        bool directRead = !_isLazy && !_isElastic;
        if (!UsesIndirectStorage)
        {
            StripeStorage<TElement, TPriority>[] direct = _directQueues!;
            StripeStorage<TElement, TPriority> stripe = directRead ? direct[index] : Volatile.Read(ref direct[index]);
            return stripe.TryLockedPopPoliteRetry(out element, out priority);
        }

        StripeStorage<int, TPriority>[] indirect = _indirectQueues!;
        StripeStorage<int, TPriority> indStripe = directRead ? indirect[index] : Volatile.Read(ref indirect[index]);
        return TryPopIndirectPoliteRetryCore(indStripe, ref _payloadSlabs![index], out element, out priority);
    }

    [MethodImpl(MethodImplOptions.NoInlining)]
    internal bool TryRecoverContendedArena(
        ThreadHandle handle,
        ref ulong arenaBase,
        int round,
        int i,
        int j,
        int chosenIndex,
        int mask,
        [MaybeNullWhen(false)] out TElement element,
        [MaybeNullWhen(false)] out TPriority priority)
    {
        bool adaptive = _adaptiveStickiness;
        if (round == 0 && TryPopStripePoliteRetryAt(chosenIndex, out element, out priority) == SubQueuePopStatus.Success)
        {
            if (adaptive && handle.HasActiveAdaptiveDequeue)
            {
                handle.OnAdaptiveDequeueFirstTrySucceeded();
            }

            return true;
        }

        if (adaptive)
        {
            handle.OnAdaptiveDequeueContended(IsAtStripeCeiling(mask));
        }
        else if (_stickiness > 1)
        {
            handle.ResetStickyDequeue();
        }

        if (_isElastic)
        {
            RecordElasticContention();
            mask = Volatile.Read(ref _dequeueStripeMask);
        }

        if (round == 0 && TryRecoverArenaRunnerUp(handle, ref arenaBase, i, j, chosenIndex, mask, adaptive, out element, out priority))
        {
            return true;
        }

        element = default;
        priority = default;
        return false;
    }

    private bool TryRecoverArenaRunnerUp(
        ThreadHandle handle,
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
            int k = ThreadHandle.NextThirdDistinct(ref handle.SeedRef, mask, chosenIndex, runnerUp);
            int nextChoice = SelectArenaChoice(ref arenaBase, runnerUp, k);
            if (nextChoice >= 0 && TryPopStripeAt(nextChoice, out element, out priority) == SubQueuePopStatus.Success)
            {
                NotifyAdaptiveDequeueRetryHit(handle, runnerUp, k, mask, adaptive);
                return true;
            }

            element = default;
            priority = default;
            return false;
        }

        if ((Volatile.Read(ref Unsafe.Add(ref arenaBase, runnerUp << TopSlotArena.StrideShift)) & TopSlotArena.TopStatusMask) == 0UL
            && TryPopStripeAt(runnerUp, out element, out priority) == SubQueuePopStatus.Success)
        {
            return true;
        }

        element = default;
        priority = default;
        return false;
    }

    [MethodImpl(MethodImplOptions.NoInlining)]
    internal bool TryRecoverContendedNonArena(
        ThreadHandle handle,
        int round,
        int i,
        int j,
        int chosenIndex,
        int mask,
        [MaybeNullWhen(false)] out TElement element,
        [MaybeNullWhen(false)] out TPriority priority)
    {
        bool adaptive = _adaptiveStickiness;
        if (round == 0 && TryPopStripePoliteRetryAt(chosenIndex, out element, out priority) == SubQueuePopStatus.Success)
        {
            if (adaptive && handle.HasActiveAdaptiveDequeue)
            {
                handle.OnAdaptiveDequeueFirstTrySucceeded();
            }

            return true;
        }

        if (adaptive)
        {
            handle.OnAdaptiveDequeueContended(IsAtStripeCeiling(mask));
        }
        else if (_stickiness > 1)
        {
            handle.ResetStickyDequeue();
        }

        if (_isElastic)
        {
            RecordElasticContention();
            mask = Volatile.Read(ref _dequeueStripeMask);
        }

        if (round == 0 && TryRecoverNonArenaRunnerUp(handle, i, j, chosenIndex, mask, adaptive, out element, out priority))
        {
            return true;
        }

        element = default;
        priority = default;
        return false;
    }

    private bool TryRecoverNonArenaRunnerUp(
        ThreadHandle handle,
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
            int k = ThreadHandle.NextThirdDistinct(ref handle.SeedRef, mask, chosenIndex, runnerUp);
            int nextChoice = SelectStripeChoice(runnerUp, k);
            if (nextChoice >= 0 && TryPopStripeAt(nextChoice, out element, out priority) == SubQueuePopStatus.Success)
            {
                NotifyAdaptiveDequeueRetryHit(handle, runnerUp, k, mask, adaptive);
                return true;
            }

            element = default;
            priority = default;
            return false;
        }

        if (IsStripeSettledNonEmptyAt(runnerUp)
            && TryPopStripeAt(runnerUp, out element, out priority) == SubQueuePopStatus.Success)
        {
            return true;
        }

        element = default;
        priority = default;
        return false;
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static void NotifyAdaptiveDequeueRetryHit(ThreadHandle handle, int runnerUp, int k, int mask, bool adaptive)
    {
        if (adaptive && handle.HasActiveAdaptiveDequeue)
        {
            handle.OnAdaptiveDequeueRetrySucceeded(runnerUp, k, mask);
        }
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    internal SubQueuePopStatus TryPopStripeAtForVerification(int index, out TElement element, out TPriority priority, out ulong emptyVersion)
    {
        bool directRead = !_isLazy && !_isElastic;
        if (!UsesIndirectStorage)
        {
            StripeStorage<TElement, TPriority>[] direct = _directQueues!;
            StripeStorage<TElement, TPriority> stripe = directRead ? direct[index] : Volatile.Read(ref direct[index]);
            return stripe.TryLockedPop(out element, out priority, out emptyVersion);
        }

        StripeStorage<int, TPriority>[] indirect = _indirectQueues!;
        StripeStorage<int, TPriority> indStripe = directRead ? indirect[index] : Volatile.Read(ref indirect[index]);
        return TryPopIndirectCoreForVerification(indStripe, ref _payloadSlabs![index], out element, out priority, out emptyVersion);
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    internal bool TryReadStripeTopAt(int index, out TPriority top, out bool empty)
    {
        bool directRead = !_isLazy && !_isElastic;
        if (!UsesIndirectStorage)
        {
            StripeStorage<TElement, TPriority>[] direct = _directQueues!;
            return (directRead ? direct[index] : Volatile.Read(ref direct[index])).TryReadTop(out top, out empty);
        }

        StripeStorage<int, TPriority>[] indirect = _indirectQueues!;
        return (directRead ? indirect[index] : Volatile.Read(ref indirect[index])).TryReadTop(out top, out empty);
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    internal bool IsStripeSettledNonEmptyAt(int index)
    {
        bool directRead = !_isLazy && !_isElastic;
        if (!UsesIndirectStorage)
        {
            StripeStorage<TElement, TPriority>[] direct = _directQueues!;
            return (directRead ? direct[index] : Volatile.Read(ref direct[index])).IsSettledNonEmptyTop();
        }

        StripeStorage<int, TPriority>[] indirect = _indirectQueues!;
        return (directRead ? indirect[index] : Volatile.Read(ref indirect[index])).IsSettledNonEmptyTop();
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    internal bool TryReadStripeStableObservationAt(int index, out ulong version, out bool empty)
    {
        if (!UsesIndirectStorage)
        {
            return Volatile.Read(ref _directQueues![index]).TryReadStableObservation(out version, out empty);
        }

        return Volatile.Read(ref _indirectQueues![index]).TryReadStableObservation(out version, out empty);
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    internal int ReadStripeVolatileCountAt(int index)
    {
        bool readVolatile = _isLazy || _isElastic;
        if (!UsesIndirectStorage)
        {
            StripeStorage<TElement, TPriority>[] direct = _directQueues!;
            return (readVolatile ? Volatile.Read(ref direct[index]) : direct[index]).VolatileCount;
        }

        StripeStorage<int, TPriority>[] indirect = _indirectQueues!;
        return (readVolatile ? Volatile.Read(ref indirect[index]) : indirect[index]).VolatileCount;
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static bool TryPushIndirectCore(
        StripeStorage<int, TPriority> stripe,
        ref StripePayloadSlab<TElement> slab,
        TElement element,
        TPriority priority)
    {
        if (!stripe.TryEnterLock())
        {
            return false;
        }

        using var lockScope = new StripeStorage<int, TPriority>.LockScope(stripe);
        if (StripeStorage<int, TPriority>.IsTrustedNonThrowingPriority && stripe.UsesDefaultComparerPath)
        {
            stripe.EnsurePushCapacityHeld(1);
            int handle = slab.Allocate(in element);
            stripe.PushHeldTrusted(handle, priority);
        }
        else
        {
            PushIndirectUntrustedHeld(stripe, ref slab, in element, priority);
        }

        return true;
    }

    [MethodImpl(MethodImplOptions.NoInlining)]
    private static void PushIndirectUntrustedHeld(
        StripeStorage<int, TPriority> stripe,
        ref StripePayloadSlab<TElement> slab,
        in TElement element,
        TPriority priority)
    {
        int handle = slab.Allocate(in element);
        try
        {
            stripe.PushHeld(handle, priority);
        }
        catch
        {
            slab.Rollback(handle);
            throw;
        }
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static SubQueuePopStatus TryPopIndirectCore(
        StripeStorage<int, TPriority> stripe,
        ref StripePayloadSlab<TElement> slab,
        out TElement element,
        out TPriority priority)
    {
        if (!stripe.TryEnterLock())
        {
            element = default!;
            priority = default!;
            return SubQueuePopStatus.Contended;
        }

        using var lockScope = new StripeStorage<int, TPriority>.LockScope(stripe);
        SubQueuePopStatus status = stripe.PopHeldRoot(out int handle, out priority);
        if (status == SubQueuePopStatus.Success)
        {
            element = slab.Consume(handle);
            return SubQueuePopStatus.Success;
        }

        element = default!;
        return status;
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static SubQueuePopStatus TryPopIndirectPoliteRetryCore(
        StripeStorage<int, TPriority> stripe,
        ref StripePayloadSlab<TElement> slab,
        out TElement element,
        out TPriority priority)
    {
        if (!stripe.TryEnterLockPoliteRetry())
        {
            element = default!;
            priority = default!;
            return SubQueuePopStatus.Contended;
        }

        using var lockScope = new StripeStorage<int, TPriority>.LockScope(stripe);
        SubQueuePopStatus status = stripe.PopHeldRoot(out int handle, out priority);
        if (status == SubQueuePopStatus.Success)
        {
            element = slab.Consume(handle);
            return SubQueuePopStatus.Success;
        }

        element = default!;
        return status;
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static SubQueuePopStatus TryPopIndirectCoreForVerification(
        StripeStorage<int, TPriority> stripe,
        ref StripePayloadSlab<TElement> slab,
        out TElement element,
        out TPriority priority,
        out ulong emptyVersion)
    {
        if (!stripe.TryEnterLock())
        {
            element = default!;
            priority = default!;
            emptyVersion = 0;
            return SubQueuePopStatus.Contended;
        }

        using var lockScope = new StripeStorage<int, TPriority>.LockScope(stripe);
        SubQueuePopStatus status = stripe.PopHeldRoot(out int handle, out priority);
        if (status == SubQueuePopStatus.Success)
        {
            element = slab.Consume(handle);
            emptyVersion = 0;
            return SubQueuePopStatus.Success;
        }

        element = default!;
        emptyVersion = stripe.ReadRawTopSlotWordHeld();
        return SubQueuePopStatus.Empty;
    }

    [MethodImpl(MethodImplOptions.NoInlining)]
    private StripeStorage<TElement, TPriority> MaterializeDeferredDirectStripe(
        StripeStorage<TElement, TPriority>[] queues,
        int index,
        StripeStorage<TElement, TPriority> emptyStripe)
    {
        var candidate = new StripeStorage<TElement, TPriority>(
            _comparer,
            index,
            _occupancy,
            _bufferCapacity,
            _boundedCounter,
            occupancyStrideShift: OccupancyStrideShift,
            adaptiveBufferCapacity: _adaptiveBufferCapacity,
            enableJointRefill: true);
        var previous = Interlocked.CompareExchange(ref queues[index], candidate, emptyStripe);
        return previous == emptyStripe ? candidate : previous;
    }

    [MethodImpl(MethodImplOptions.NoInlining)]
    private StripeStorage<int, TPriority> MaterializeDeferredIndirectStripe(
        StripeStorage<int, TPriority>[] queues,
        int index,
        StripeStorage<int, TPriority> emptyStripe)
    {
        var candidate = new StripeStorage<int, TPriority>(
            _comparer,
            index,
            _occupancy,
            _bufferCapacity,
            _boundedCounter,
            occupancyStrideShift: OccupancyStrideShift,
            adaptiveBufferCapacity: _adaptiveBufferCapacity,
            enableJointRefill: true);
        var previous = Interlocked.CompareExchange(ref queues[index], candidate, emptyStripe);
        return previous == emptyStripe ? candidate : previous;
    }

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
            ContractElasticEnqueueHorizon();
        }

        if (Volatile.Read(ref _dequeueStripeMask) > Volatile.Read(ref _enqueueStripeMask))
        {
            TryTightenDequeueHorizon();
        }
    }

    private void ContractElasticEnqueueHorizon()
    {
        lock (_expandLock!)
        {
            if (Volatile.Read(ref _elasticCollisions) != 0 || _enqueueStripeMask <= _initialStripeMask)
            {
                return;
            }

            int target = (_enqueueStripeMask + 1) >> 1;
            Volatile.Write(ref _enqueueStripeMask, target - 1);
            if (_localityCapable)
            {
                Volatile.Write(ref _localityConfig, ThreadHandle.PackLocalityConfig(target));
            }

            Volatile.Write(ref _elasticCalmWindows, 0);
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
                Volatile.Write(ref _localityConfig, ThreadHandle.PackLocalityConfig(_initialStripeMask + 1));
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
        if (_localityMode != PriorityQueueLocalityMode.Auto)
        {
            return;
        }

        Volatile.Write(ref _currentProducerClusters, 0UL);
        Volatile.Write(ref _previousProducerClusters, 0UL);
        Volatile.Write(ref _localityActive, 0);
    }

    [MethodImpl(MethodImplOptions.NoInlining)]
    private void TryExpandElasticHorizon()
    {
        lock (_expandLock!)
        {
            int current = _enqueueStripeMask + 1;
            if (current >= _maxStripeCount)
            {
                return;
            }

            int target = Math.Min(_maxStripeCount, current << 1);
            EnsureElasticMaterializedHorizon(target);

            if (_localityCapable)
            {
                Volatile.Write(ref _localityConfig, ThreadHandle.PackLocalityConfig(target));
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

    private void EnsureElasticMaterializedHorizon(int target)
    {
        int materialized = _materializedStripeCount;
        if (materialized >= target)
        {
            return;
        }

        if (!_isLazy)
        {
            if (UsesIndirectStorage)
            {
                MaterializeEagerIndirectRange(materialized, target);
            }
            else
            {
                MaterializeEagerDirectRange(materialized, target);
            }
        }

        Volatile.Write(ref _materializedStripeCount, target);
    }

    private void MaterializeEagerIndirectRange(int materialized, int target)
    {
        ulong[] arena = _topArena!;
        int arenaBase = _topArenaBase;
        StripeStorage<int, TPriority>[] indirect = _indirectQueues!;
        for (int i = materialized; i < target; i++)
        {
            var stripe = new StripeStorage<int, TPriority>(
                _comparer,
                i,
                _occupancy,
                _bufferCapacity,
                _boundedCounter,
                arena,
                arenaBase + (i << TopSlotArena.StrideShift),
                OccupancyStrideShift,
                _returns,
                _adaptiveBufferCapacity,
                enableJointRefill: true);
            Volatile.Write(ref indirect[i], stripe);
        }
    }

    private void MaterializeEagerDirectRange(int materialized, int target)
    {
        ulong[] arena = _topArena!;
        int arenaBase = _topArenaBase;
        StripeStorage<TElement, TPriority>[] direct = _directQueues!;
        for (int i = materialized; i < target; i++)
        {
            var stripe = new StripeStorage<TElement, TPriority>(
                _comparer,
                i,
                _occupancy,
                _bufferCapacity,
                _boundedCounter,
                arena,
                arenaBase + (i << TopSlotArena.StrideShift),
                OccupancyStrideShift,
                _returns,
                _adaptiveBufferCapacity,
                enableJointRefill: true);
            Volatile.Write(ref direct[i], stripe);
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
