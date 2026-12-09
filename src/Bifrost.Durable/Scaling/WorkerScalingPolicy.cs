// =============================================================================
// <copyright file="WorkerScalingPolicy.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

namespace Bifrost.Durable;

/// <summary>Defines the worker target limits and timing for one pool.</summary>
public sealed record WorkerScalingPolicy
{
    /// <summary>Gets the minimum desired worker target before applying the resource cap.</summary>
    public required int MinWorkers { get; init => field = NotNegative(value); }

    /// <summary>Gets the configured worker cap.</summary>
    public required int MaxWorkers { get; init => field = Positive(value); }

    /// <summary>Gets the number of work items the downstream resource can handle at once.</summary>
    public required int ResourceCapacity { get; init => field = NotNegative(value); }

    /// <summary>Gets the maximum number of workers to add or retire at one step. Defaults to one.</summary>
    public int Step { get; init => field = Positive(value); } = 1;

    /// <summary>Gets how long higher demand persists before growing. Defaults to two seconds.</summary>
    public TimeSpan ScaleUpAfter { get; init => field = NotNegative(value); } = TimeSpan.FromSeconds(2);

    /// <summary>Gets how long lower demand persists before shrinking. Defaults to ten seconds.</summary>
    public TimeSpan IdleAfter { get; init => field = NotNegative(value); } = TimeSpan.FromSeconds(10);

    /// <summary>Gets the minimum time between target changes. Defaults to one second.</summary>
    public TimeSpan Cooldown { get; init => field = NotNegative(value); } = TimeSpan.FromSeconds(1);

    /// <summary>Gets the worker cap after enforcing downstream capacity.</summary>
    public int EffectiveMaxWorkers => Math.Min(MaxWorkers, ResourceCapacity);

    internal WorkerScalingPolicy Validated()
    {
        if (MinWorkers > MaxWorkers)
        {
            throw new ArgumentOutOfRangeException(nameof(MinWorkers), MinWorkers, "MinWorkers cannot exceed MaxWorkers.");
        }

        return this;
    }

    private static int NotNegative(int value, [System.Runtime.CompilerServices.CallerMemberName] string name = "")
    {
        ArgumentOutOfRangeException.ThrowIfNegative(value, name);
        return value;
    }

    private static int Positive(int value, [System.Runtime.CompilerServices.CallerMemberName] string name = "")
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(value, name);
        return value;
    }

    private static TimeSpan NotNegative(TimeSpan value, [System.Runtime.CompilerServices.CallerMemberName] string name = "")
    {
        ArgumentOutOfRangeException.ThrowIfLessThan(value, TimeSpan.Zero, name);
        return value;
    }
}
