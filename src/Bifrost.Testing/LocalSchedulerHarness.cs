using Microsoft.Extensions.Time.Testing;

using Bifrost.Concurrency;
using Bifrost.Execution.Scheduling;

namespace Bifrost.Testing;

/// <summary>Advances and settles a real local scheduler driven by a fake clock.</summary>
public sealed class LocalSchedulerHarness
{
    private readonly FakeTimeProvider clock;
    private readonly LocalScheduleDelivery delivery;

    /// <summary>Uses the delivery service and its clock from the local execution host.</summary>
    public LocalSchedulerHarness(LocalScheduleDelivery delivery)
    {
        ArgumentNullException.ThrowIfNull(delivery);
        this.clock = delivery.Clock as FakeTimeProvider ??
            throw new ArgumentException("Register a FakeTimeProvider as the local host clock.", nameof(delivery));
        this.delivery = delivery;
    }

    /// <summary>Advances host time, fires the resulting due work and waits for local handlers to settle.</summary>
    public Task AdvanceAsync(TimeSpan duration, CancellationToken cancellationToken = default)
    {
        cancellationToken.ThrowIfCancellationRequested();
        this.clock.Advance(duration);
        return this.FireDueJobsAsync(cancellationToken);
    }

    /// <summary>Offers all currently due work without advancing the clock and waits for handler completion.</summary>
    public Task FireDueJobsAsync(CancellationToken cancellationToken = default) =>
        this.delivery.DrainDueAsync(cancellationToken);

    /// <summary>Waits for due work and handlers with a real-time timeout independent of the fake clock.</summary>
    public async Task WaitForIdleAsync(TimeSpan timeout, CancellationToken cancellationToken = default)
    {
        using var deadline = DeadlineScope.Start(cancellationToken, timeout);
        try
        {
            await this.FireDueJobsAsync(deadline.Token);
        }
        catch (OperationCanceledException ex) when (deadline.IsTimeout(ex))
        {
            throw deadline.Translate(ex, "Local scheduled work did not become idle within the timeout.");
        }
    }
}
