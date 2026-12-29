using Bifrost.Postgres;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;

namespace Bifrost.Durable.Workflow;

internal sealed partial class DurableBatchDispatcher(IServiceScopeFactory scopes, DurableDispatchRoutes routes,
    ILogger<DurableBatchDispatcher>? logger = null, Hosting.DurableWorkerDrain? drain = null) : BackgroundService
{
    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        if (!routes.HasBatches) return;
        using var timer = new PeriodicTimer(TimeSpan.FromMilliseconds(100));
        while (await timer.WaitForNextTickAsync(stoppingToken))
        {
            await this.FlushDueGroupsAsync(stoppingToken);
        }
    }

    private async Task FlushDueGroupsAsync(CancellationToken stoppingToken)
    {
        using var maintenance = drain?.TryBeginMaintenance();
        if (drain is not null && (maintenance is null || !drain.IsAccepting)) return;
        try
        {
            await using var scope = scopes.CreateAsyncScope();
            var store = scope.ServiceProvider.GetRequiredService<DurableStandaloneJobStore>();
            await store.FlushBatchesAsync(32, stoppingToken);
        }
        catch (Exception error) when (!stoppingToken.IsCancellationRequested &&
            (PostgresTransientRetry.IsTransientFault(error) || error is WorkflowCommitUncertainException))
        {
            Retry(logger ?? Microsoft.Extensions.Logging.Abstractions.NullLogger<DurableBatchDispatcher>.Instance, error);
        }
    }

    [LoggerMessage(Level = LogLevel.Warning, Message = "The batch dispatcher lost its database connection. Retrying due groups.")]
    private static partial void Retry(ILogger logger, Exception error);
}
