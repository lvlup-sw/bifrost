using Bifrost.Services;

namespace Bifrost.Durable.Workflow.Effects;

/// <summary>Immutable retry settings for one deployment. Resolve task overrides before submitting a command.</summary>
public sealed record DeploymentAttemptPolicy(long Revision, RetryPolicy Defaults, TimeSpan MaximumBackoff)
{
    /// <summary>Resolves a task override within host limits. The command's attempt limit is the host ceiling.</summary>
    public SharedCommand Resolve(SharedCommand command, RetryPolicy? task = null, DateTimeOffset? eligibleAt = null,
        DateTimeOffset? latestStart = null, DateTimeOffset? executionCutoff = null)
    {
        ArgumentNullException.ThrowIfNull(command);
        ArgumentNullException.ThrowIfNull(this.Defaults);
        var resolved = task ?? this.Defaults;
        var timing = new CommandTiming(this.Revision, resolved.Delay, this.MaximumBackoff,
            eligibleAt?.AddTicks((10 - (eligibleAt.Value.Ticks % 10)) % 10),
            latestStart?.AddTicks(-(latestStart.Value.Ticks % 10)),
            executionCutoff?.AddTicks(-(executionCutoff.Value.Ticks % 10)));
        timing.Validate();
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(resolved.MaxAttempts);
        ArgumentOutOfRangeException.ThrowIfGreaterThan(resolved.MaxAttempts, command.AttemptLimit);
        return command with { AttemptLimit = resolved.MaxAttempts, Timing = timing };
    }
}

/// <summary>Admission and retry bounds, pinned to the winning submission. All hard cutoffs are exclusive.</summary>
public sealed record CommandTiming(long Revision, TimeSpan InitialBackoff, TimeSpan MaximumBackoff,
    DateTimeOffset? EligibleAt, DateTimeOffset? LatestStart, DateTimeOffset? ExecutionCutoff)
{
    internal void Validate()
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(this.Revision);
        ArgumentOutOfRangeException.ThrowIfLessThan(this.InitialBackoff, TimeSpan.FromMicroseconds(1));
        ArgumentOutOfRangeException.ThrowIfLessThan(this.MaximumBackoff, this.InitialBackoff);
        ArgumentOutOfRangeException.ThrowIfGreaterThan(this.MaximumBackoff, TimeSpan.FromDays(30));
        if (this.EligibleAt >= this.LatestStart || this.EligibleAt >= this.ExecutionCutoff)
            throw new ArgumentException("No eligible instant precedes both cutoffs.");
        foreach (var date in new[] { this.EligibleAt, this.LatestStart, this.ExecutionCutoff })
        {
            if (date == DateTimeOffset.MaxValue || date == DateTimeOffset.MinValue || date?.Ticks % 10 > 0)
                throw new ArgumentException("Use finite instants at PostgreSQL microsecond precision.");
        }
    }
}
