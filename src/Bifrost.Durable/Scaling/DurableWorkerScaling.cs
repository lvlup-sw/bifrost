// =============================================================================
// <copyright file="DurableWorkerScaling.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Diagnostics.Metrics;
using Bifrost.Concurrency;

namespace Bifrost.Durable;

/// <summary>Scales a worker pool in steps as durable runnable demand changes.</summary>
public sealed class DurableWorkerScaling : IWorkerTarget
{
    private static readonly Meter Meter = ProcessLifetime.Own(new Meter("Bifrost.Durable")).Value;
    private static readonly Gauge<long> ActiveClaims = Meter.CreateGauge<long>("bifrost.durable.claims.active");
    private static readonly Gauge<long> RunnableWork = Meter.CreateGauge<long>("bifrost.durable.work.runnable");
    private static readonly Gauge<long> BlockedWork = Meter.CreateGauge<long>("bifrost.durable.work.blocked");
    private static readonly Gauge<int> WorkerTarget = Meter.CreateGauge<int>("bifrost.durable.workers.target");

    private readonly Lock _gate = new();
    private readonly string _pool;
    private readonly IWorkerDemandSource _source;
    private readonly int _tenantConcurrency;
    private readonly WorkerScalingPolicy _options;
    private readonly TimeProvider _timeProvider;
    private readonly KeyValuePair<string, object?> _poolTag;
    private int _target;
    private int _direction;
    private long _directionSince;
    private long? _lastScale;

    /// <summary>Initializes a scaling controller for one configured pool.</summary>
    /// <param name="pool">The configured pool name.</param>
    /// <param name="source">The durable demand source.</param>
    /// <param name="tenantConcurrency">Maximum live claims per tenant.</param>
    /// <param name="policy">The scaling policy and resource bounds.</param>
    /// <param name="timeProvider">The monotonic time provider used for scaling intervals.</param>
    public DurableWorkerScaling(
        string pool,
        IWorkerDemandSource source,
        int tenantConcurrency,
        WorkerScalingPolicy policy,
        TimeProvider? timeProvider = null)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(pool);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(tenantConcurrency);
        _source = source ?? throw new ArgumentNullException(nameof(source));
        _options = (policy ?? throw new ArgumentNullException(nameof(policy))).Validated();
        _pool = pool;
        _tenantConcurrency = tenantConcurrency;
        _timeProvider = timeProvider ?? TimeProvider.System;
        _target = Math.Min(policy.MinWorkers, policy.EffectiveMaxWorkers);
        _poolTag = new KeyValuePair<string, object?>("pool", pool);
    }

    /// <inheritdoc />
    public async Task<int> GetTargetAsync(string pool, CancellationToken cancellationToken)
    {
        if (!string.Equals(pool, _pool, StringComparison.Ordinal))
        {
            throw new ArgumentException("The pool does not match the configured scaling controller.", nameof(pool));
        }

        var demand = await _source.GetDemandAsync(pool, _tenantConcurrency, cancellationToken);
        var target = UpdateTarget(demand);
        ActiveClaims.Record(demand.Active, _poolTag);
        RunnableWork.Record(demand.Runnable, _poolTag);
        BlockedWork.Record(demand.Blocked, _poolTag);
        WorkerTarget.Record(target, _poolTag);
        return target;
    }

    private int UpdateTarget(WorkerDemand demand)
    {
        var cap = _options.EffectiveMaxWorkers;
        var minimum = Math.Min(_options.MinWorkers, cap);
        var active = Math.Clamp(demand.Active, 0L, cap);
        var runnable = Math.Clamp(demand.Runnable, 0L, cap);
        var desired = (int)Math.Clamp(active + runnable, minimum, cap);

        lock (_gate)
        {
            var now = _timeProvider.GetTimestamp();
            var direction = desired.CompareTo(_target);
            if (direction != _direction)
            {
                _direction = direction;
                _directionSince = now;
            }

            if (direction == 0)
            {
                return _target;
            }

            var hold = direction > 0 ? _options.ScaleUpAfter : _options.IdleAfter;
            if (_timeProvider.GetElapsedTime(_directionSince, now) < hold
                || (_lastScale.HasValue && _timeProvider.GetElapsedTime(_lastScale.Value, now) < _options.Cooldown))
            {
                return _target;
            }

            _target += Math.Clamp(desired - _target, -_options.Step, _options.Step);
            _lastScale = now;
            if (_target == desired)
            {
                _direction = 0;
            }

            return _target;
        }
    }
}
