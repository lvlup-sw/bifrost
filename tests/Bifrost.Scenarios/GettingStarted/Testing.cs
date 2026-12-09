// The getting-started scenario for LevelUp.Bifrost.Testing: drive a compiled local schedule with a fake clock.
// src/Bifrost.Testing/README.md quotes the snippet below.
using Bifrost.Execution.Scheduling;
using Bifrost.Testing;
using Microsoft.Extensions.DependencyInjection;

namespace Bifrost.Scenarios.GettingStarted;

internal static class Testing
{
    internal static async Task AdvanceAsync(IServiceProvider services, CancellationToken cancellationToken)
    {
        // begin-snippet: scheduler-harness
        var scheduler = new LocalSchedulerHarness(services.GetRequiredService<LocalScheduleDelivery>());
        await scheduler.AdvanceAsync(TimeSpan.FromHours(1), cancellationToken);
        await scheduler.WaitForIdleAsync(TimeSpan.FromSeconds(10), cancellationToken);
        // end-snippet
    }
}
