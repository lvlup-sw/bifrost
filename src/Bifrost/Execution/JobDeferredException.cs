namespace Bifrost.Execution;

/// <summary>Thrown by a job handler to give its attempt back and run the step again at <see cref="RetryAt"/>.</summary>
/// <remarks>
/// <para>
/// Throw it when the handler cannot do its work now, for example because a provider is rate limiting, and it has made no
/// external change that must be kept. Sub-steps recorded with <see cref="JobAttemptContext.RunAsync{T}"/> stay with the effect
/// identity, so the next run replays them.
/// </para>
/// <para>
/// A deferral does not count as an attempt. The in-process durable worker releases the step's CPU slot, provider permit,
/// spend and dependency token, and releases the claim until <see cref="RetryAt"/>. The local workflow runner releases the
/// pool place and dispatches the step again at <see cref="RetryAt"/>. A retry at or past the step's deadline fails the step
/// with reason <c>DeferredPastDeadline</c>. In an out-of-process isolated worker, the provider's backend reports the deferral
/// from its lookup, and the supervisor treats it as for the in-process worker.
/// </para>
/// </remarks>
public sealed class JobDeferredException : Exception
{
    /// <summary>The longest <see cref="Reason"/>, in characters.</summary>
    public const int MaxReasonLength = 256;

    /// <summary>Defers the step to <paramref name="retryAt"/> for the stated <paramref name="reason"/>.</summary>
    /// <param name="retryAt">When the step can start again. A time in the past starts it again at the next opportunity.</param>
    /// <param name="reason">An operator-readable reason, from 1 to <see cref="MaxReasonLength"/> characters.</param>
    public JobDeferredException(DateTimeOffset retryAt, string reason)
        : base(Validate(reason))
    {
        this.RetryAt = retryAt;
        this.Reason = reason;
    }

    /// <summary>When the step can start again.</summary>
    public DateTimeOffset RetryAt { get; }

    /// <summary>The operator-readable reason for the deferral.</summary>
    public string Reason { get; }

    private static string Validate(string reason)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(reason);
        ArgumentOutOfRangeException.ThrowIfGreaterThan(reason.Length, MaxReasonLength, nameof(reason));
        return $"The job deferred its attempt: {reason}";
    }
}
