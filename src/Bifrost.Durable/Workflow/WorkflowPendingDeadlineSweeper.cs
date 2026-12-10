// =============================================================================
// <copyright file="WorkflowPendingDeadlineSweeper.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using Bifrost.Execution.Continuation;
using Bifrost.Services;
using Bifrost.Services.Compilation;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Npgsql;

namespace Bifrost.Durable.Workflow;

/// <summary>
/// Sweeps overdue <c>bifrost_allocation.workflow_pending</c> rows via <c>workflow_pending_deadline</c> into
/// <see cref="DurableDispatcher.AdmitAsync"/> so batch pools require no per-visit scheduled admission outbox messages.
/// </summary>
internal sealed partial class WorkflowPendingDeadlineSweeper(
    IServiceProvider rootServices,
    IServiceScopeFactory scopes,
    IEnumerable<HostActivationCheck> registrations,
    TimeProvider clock,
    ILogger<WorkflowPendingDeadlineSweeper> logger) : BackgroundService
{
    private const string SelectOverduePendingSql = """
        SELECT p.position, p.tenant, p.dispatch_scope, p.dispatch_generation, p.invocation_id
        FROM bifrost_allocation.workflow_pending AS p
        WHERE p.dispatch_deadline <= clock_timestamp()
          AND p.position > $1
        ORDER BY p.position
        LIMIT 64
        """;

    private readonly bool hasDispatcherRole = registrations.Any(role => role.Role == ServiceRole.Dispatcher);

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        if (!this.hasDispatcherRole)
        {
            return;
        }

        var dataSource = DurableWorkflowRegistration.DataSource(rootServices);
        var documents = rootServices.GetService<Marten.IDocumentStore>();
        if (documents is null)
        {
            return;
        }

        using var timer = new PeriodicTimer(TimeSpan.FromSeconds(1), clock);
        try
        {
            while (await timer.WaitForNextTickAsync(stoppingToken))
            {
                try
                {
                    await this.SweepOverdueAsync(dataSource, documents, stoppingToken);
                }
                catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
                {
                    return;
                }
                catch (Exception error)
                {
                    LogSweepFailure(logger, error);
                }
            }
        }
        catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
        {
        }
    }

    internal async Task<int> SweepOverdueAsync(
        NpgsqlDataSource dataSource,
        Marten.IDocumentStore documents,
        CancellationToken cancellationToken)
    {
        await using var scope = scopes.CreateAsyncScope();
        var dispatcher = scope.ServiceProvider.GetService<DurableDispatcher>();
        if (dispatcher is null)
        {
            return 0;
        }

        int settled = 0;
        long cursor = 0;
        var overdue = new List<DispatchAddress>(64);
        while (true)
        {
            overdue.Clear();
            await using (var cmd = dataSource.CreateCommand(SelectOverduePendingSql))
            {
                cmd.Parameters.AddWithValue(cursor);
                await using var reader = await cmd.ExecuteReaderAsync(cancellationToken);
                while (await reader.ReadAsync(cancellationToken))
                {
                    cursor = reader.GetInt64(0);
                    overdue.Add(new DispatchAddress(
                        reader.GetString(1),
                        reader.GetString(2),
                        reader.GetInt64(3),
                        reader.GetGuid(4)));
                }
            }

            if (overdue.Count == 0)
            {
                break;
            }

            await using var query = documents.QuerySession();
            var visits = await query.LoadManyAsync<WorkflowVisitDocument>(cancellationToken, overdue.Select(a => a.InvocationId));
            var byId = new Dictionary<Guid, WorkflowVisitDocument>(visits.Count);
            foreach (var visit in visits)
            {
                byId[visit.Id] = visit;
            }

            foreach (var address in overdue)
            {
                if (!byId.TryGetValue(address.InvocationId, out var visit))
                {
                    continue;
                }

                await dispatcher.AdmitAsync(new DurableAdmissionMessage(address, visit.WakeAt, visit.WakeToken), incoming: null, cancellationToken);
                settled++;
            }

            if (overdue.Count < 64)
            {
                break;
            }
        }

        return settled;
    }

    [LoggerMessage(EventId = 1215, Level = LogLevel.Warning, Message = "Workflow pending deadline sweep failed.")]
    private static partial void LogSweepFailure(ILogger logger, Exception error);
}
