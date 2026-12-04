// =============================================================================
// <copyright file="WorkerScalingOptions.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

namespace Bifrost.Durable;

/// <summary>Defines the worker target limits and timing for one pool.</summary>
public sealed record WorkerScalingOptions
{
    /// <summary>Initializes scaling settings for one pool.</summary>
    /// <param name="minWorkers">The minimum desired worker target, subject to downstream capacity.</param>
    /// <param name="maxWorkers">The configured worker cap.</param>
    /// <param name="resourceCapacity">The number of work items the downstream resource can handle at once.</param>
    /// <param name="step">The maximum change to the target at one time.</param>
    /// <param name="scaleUpAfter">How long higher demand should persist before growing. Defaults to two seconds.</param>
    /// <param name="idleAfter">How long lower demand should persist before shrinking. Defaults to ten seconds.</param>
    /// <param name="cooldown">Minimum time between target changes. Defaults to one second.</param>
    public WorkerScalingOptions(
        int minWorkers,
        int maxWorkers,
        int resourceCapacity,
        int step = 1,
        TimeSpan? scaleUpAfter = null,
        TimeSpan? idleAfter = null,
        TimeSpan? cooldown = null)
    {
        ArgumentOutOfRangeException.ThrowIfNegative(minWorkers);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(maxWorkers);
        ArgumentOutOfRangeException.ThrowIfGreaterThan(minWorkers, maxWorkers);
        ArgumentOutOfRangeException.ThrowIfNegative(resourceCapacity);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(step);

        MinWorkers = minWorkers;
        MaxWorkers = maxWorkers;
        ResourceCapacity = resourceCapacity;
        Step = step;
        ScaleUpAfter = scaleUpAfter ?? TimeSpan.FromSeconds(2);
        IdleAfter = idleAfter ?? TimeSpan.FromSeconds(10);
        Cooldown = cooldown ?? TimeSpan.FromSeconds(1);

        ArgumentOutOfRangeException.ThrowIfLessThan(ScaleUpAfter, TimeSpan.Zero, nameof(scaleUpAfter));
        ArgumentOutOfRangeException.ThrowIfLessThan(IdleAfter, TimeSpan.Zero, nameof(idleAfter));
        ArgumentOutOfRangeException.ThrowIfLessThan(Cooldown, TimeSpan.Zero, nameof(cooldown));
    }

    /// <summary>Gets the minimum desired worker target before applying the resource cap.</summary>
    public int MinWorkers { get; }

    /// <summary>Gets the configured worker cap.</summary>
    public int MaxWorkers { get; }

    /// <summary>Gets the downstream concurrency budget.</summary>
    public int ResourceCapacity { get; }

    /// <summary>Gets the maximum number of workers to add or retire at one step.</summary>
    public int Step { get; }

    /// <summary>Gets the sustained higher demand interval.</summary>
    public TimeSpan ScaleUpAfter { get; }

    /// <summary>Gets the sustained lower demand interval.</summary>
    public TimeSpan IdleAfter { get; }

    /// <summary>Gets the minimum time between target changes.</summary>
    public TimeSpan Cooldown { get; }

    /// <summary>Gets the worker cap after enforcing downstream capacity.</summary>
    public int EffectiveMaxWorkers => Math.Min(MaxWorkers, ResourceCapacity);
}
