namespace Bifrost.Execution;

/// <summary>A handler or middleware invocation in the scope of one local attempt.</summary>
public delegate ValueTask<TResult> LocalJobHandler<TRequest, TResult>(IServiceProvider scope, TRequest request,
    JobAttemptContext attempt, CancellationToken cancellationToken);

/// <summary>Wraps the next handler. The first registered decorator runs outermost on every attempt.</summary>
public delegate LocalJobHandler<TRequest, TResult> LocalJobDecorator<TRequest, TResult>(LocalJobHandler<TRequest, TResult> next);

/// <summary>One retry owner for an idempotent local binding. All attempts and delays share the total budget.</summary>
public sealed record LocalHandlerRetry
{
    /// <summary>Gets the maximum number of attempts, including the first.</summary>
    public required int MaximumAttempts { get; init; }

    /// <summary>Gets the total time that all attempts and delays share.</summary>
    public required TimeSpan Budget { get; init; }

    /// <summary>Gets the delay before the second attempt.</summary>
    public required TimeSpan Delay { get; init; }

    /// <summary>Gets the predicate that selects the exceptions to retry.</summary>
    public required Func<Exception, bool> ShouldRetry { get; init; }

    /// <summary>An optional cooperative timeout inside the total budget, starting anew for each attempt.</summary>
    public TimeSpan? PerAttemptTimeout { get; init; }

    /// <summary>Doubles the delay after each failed attempt up to the total budget.</summary>
    public bool ExponentialBackoff { get; init; }

    internal void Validate()
    {
        var maximum = TimeSpan.FromMilliseconds(uint.MaxValue - 1);
        if (MaximumAttempts < 1 || Budget <= TimeSpan.Zero || Budget > maximum || Delay < TimeSpan.Zero || Delay > Budget ||
            PerAttemptTimeout is { } attempt && (attempt <= TimeSpan.Zero || attempt > Budget))
        {
            throw new ArgumentOutOfRangeException(nameof(LocalHandlerRetry), "Use positive attempt and budget limits and bounded delays.");
        }

        ArgumentNullException.ThrowIfNull(ShouldRetry);
    }
}
