using System.Text.Json;
using Microsoft.Extensions.DependencyInjection;
using Npgsql;

using Bifrost.Durable.Allocation;
using Bifrost.Durable.Workflow.Recovery;
using Bifrost.Execution.Scheduling;
using Bifrost.Postgres;
using Bifrost.Services;
using Bifrost.Services.Scheduling;

namespace Bifrost.Durable.Workflow.Scheduling;

public sealed partial class PostgresWorkflowScheduleJournal
{
    // The service capacity lock and calendar row lock serialize every transfer. Never take
    // the delivery row lock before observing the allocator (admission takes them in that order).
    private async Task<(bool Busy, bool Waiting)> RefreshOwnerAsync(NpgsqlTransaction tx,
        WorkflowScheduleState state, DateTimeOffset now, CancellationToken token)
    {
        var scope = state.Schedule.Scope;
        await using var read = new NpgsqlCommand("""
            SELECT id, body, disposition, workflow_owner FROM bifrost_schedule.occurrence
            WHERE service=$1 AND tenant=$2 AND schedule_key=$3 AND
                (workflow_owner IS NOT NULL OR (disposition=0 AND reason='OverlapPending'))
            """, tx.Connection, tx);
        BindScope(read, scope);
        var (owner, successor, workflow, status) = await ReadOverlapOccurrencesAsync(read, token);

        if (owner is not null)
        {
            if (status is WorkflowOccurrenceStatus.Pending or WorkflowOccurrenceStatus.NeedsReview ||
                (status == WorkflowOccurrenceStatus.Delivered && !await this.IsTerminalAsync(tx, owner, workflow, token)))
            {
                return (true, successor is not null);
            }

            await using var release = new NpgsqlCommand(
                "UPDATE bifrost_schedule.occurrence SET workflow_owner=NULL WHERE id=$1", tx.Connection, tx);
            PgParamBuilder.For(release.Parameters).Text(owner.Id);
            await release.ExecuteNonQueryAsync(token);
            if (!workflow && status == WorkflowOccurrenceStatus.Delivered && owner.Generation < state.Schedule.Definition.Generation)
            {
                await this.AdvanceCalendarAsync(tx, scope, state.Schedule.Definition.Generation, token);
            }
        }

        if (successor is null)
        {
            return (false, false);
        }

        if (state.Lifecycle != ScheduleLifecycle.Active)
        {
            return (true, true);
        }

        var promoted = successor with { AdmissionDeadline = ScheduleDeliveryRules.ExpireAt(now, state.Schedule.AdmissionWindow) };
        await using var promote = new NpgsqlCommand("""
            UPDATE bifrost_schedule.occurrence SET workflow_owner=$2, available_at=$3, deadline=$4, body=$5, reason=NULL
            WHERE id=$1 AND disposition=0 AND reason='OverlapPending'
            """, tx.Connection, tx);
        PgParamBuilder.For(promote.Parameters)
            .Text(promoted.Id)
            .Bool(state.Schedule.Definition.Target == ScheduleTargetKind.Workflow);
        Timestamp(promote, now);
        Timestamp(promote, promoted.AdmissionDeadline);
        Json(promote, JsonSerializer.Serialize(promoted, ScheduleJsonContext.Default.WorkflowOccurrence));
        await promote.ExecuteNonQueryAsync(token);
        return (true, false);
    }

    private static async Task<(WorkflowOccurrence? Owner, WorkflowOccurrence? Successor, bool Workflow, WorkflowOccurrenceStatus Status)>
        ReadOverlapOccurrencesAsync(NpgsqlCommand read, CancellationToken token)
    {
        WorkflowOccurrence? owner = null;
        WorkflowOccurrence? successor = null;
        bool workflow = false;
        var status = WorkflowOccurrenceStatus.Pending;
        await using var reader = await read.ExecuteReaderAsync(token);
        while (await reader.ReadAsync(token))
        {
            var pg = PgRowReader.Over(reader);
            var occurrence = JsonSerializer.Deserialize(pg.String(1), ScheduleJsonContext.Default.WorkflowOccurrence)
                ?? throw new InvalidOperationException("Corrupt scheduled occurrence payload.");
            if (pg.IsNull(3))
            {
                successor = occurrence;
            }
            else
            {
                owner = occurrence;
                workflow = pg.Boolean(3);
                status = (WorkflowOccurrenceStatus)pg.Int16(2);
            }
        }

        return (owner, successor, workflow, status);
    }

    // A scheduled start that the PostgreSQL kernel admitted has no coordinator record, so the kernel run is read next.
    private async Task<bool> IsTerminalAsync(NpgsqlTransaction tx, WorkflowOccurrence owner, bool workflow, CancellationToken token)
    {
        if (!workflow)
        {
            var scope = GetRecoveryScope(owner.Scope);
            var visit = await this.allocator.ObserveVisitAsync(tx, scope.Tenant, scope.Scope, OperationId(owner.Id), token);
            return visit?.CurrentOutcome?.Outcome.Kind is AllocationOutcomeKind.Succeeded or AllocationOutcomeKind.Failed
                or AllocationOutcomeKind.Cancelled or AllocationOutcomeKind.Superseded;
        }

        if (this.Scopes is null)
        {
            return false;
        }

        await using var services = this.Scopes.CreateAsyncScope();
        var documents = services.ServiceProvider.GetRequiredService<VisitAndResultStore>();
        var identity = new Bifrost.Execution.Continuation.WorkflowRunIdentity(
            owner.Scope.Tenant, $"schedule-{owner.Scope.Key}-{owner.Id}", 1, owner.Job, owner.GraphDigest);
        var kernel = await EmbeddedWorkflowKernelStore.TryReadKernelRunAsync(
            this.dataSource, tx.Connection!, tx, identity.Tenant, identity.Workflow.Name, identity.Workflow.Version, identity.Scope, token);
        return kernel is not null &&
            string.Equals(kernel.ServiceSchema, documents.Options.DatabaseSchemaName, StringComparison.Ordinal) &&
            EmbeddedWorkflowKernelStore.ToRunDocumentSnapshot(kernel).TerminalOutcome is not null;
    }

    // Poll between ticks too. An interval may be hours longer than the run. Rotate the
    // discovery cursor so a parked calendar cannot starve ready calendars on later pages.
    private readonly System.Collections.Concurrent.ConcurrentDictionary<string, string> ownerCursors = new(StringComparer.Ordinal);

    private async Task RefreshOwnersAsync(string service, DateTimeOffset now, int limit, CancellationToken token)
    {
        var after = this.ownerCursors.GetValueOrDefault(service, string.Empty);
        await using var select = this.dataSource.CreateCommand("""
            SELECT tenant, schedule_key, id FROM bifrost_schedule.occurrence
            WHERE service=$1 AND id>$2 AND (workflow_owner IS NOT NULL OR (disposition=0 AND reason='OverlapPending'))
            ORDER BY id LIMIT $3
            """);
        PgParamBuilder.For(select.Parameters)
            .Text(service)
            .Text(after)
            .Int(limit);
        var rows = new List<(ScheduleScope Scope, string Id)>();
        await using (var reader = await select.ExecuteReaderAsync(token))
        {
            while (await reader.ReadAsync(token))
            {
                rows.Add((new(service, reader.GetString(0), reader.GetString(1)), reader.GetString(2)));
            }
        }

        this.ownerCursors[service] = rows.Count < limit ? string.Empty : rows[^1].Id;
        foreach (var (scope, id) in rows.DistinctBy(row => row.Scope))
        {
            await this.RefreshSingleOwnerScopeAsync(service, scope, id, now, token);
        }
    }

    private async Task RefreshSingleOwnerScopeAsync(string service, ScheduleScope scope, string id, DateTimeOffset now, CancellationToken token)
    {
        try
        {
            await using var permit = await this.EnterRecoveryAsync(GetRecoveryScope(scope), RecoveryMutation.WorkflowWrite, OperationId(id), token);
            await using var connectionScope = await WorkflowConnectionScope.OpenAsync(this.dataSource, token);
            var connection = connectionScope.Connection;
            await using var tx = await connection.BeginTransactionAsync(token);
            await this.LockScheduleCapacityAsync(connection, tx, service, permit, token);
            if (await ReadScheduleAsync(connection, tx, scope, token) is { } state)
            {
                await this.RefreshOwnerAsync(tx, state, now, token);
            }

            await CommitProtectedAsync(tx, permit, token);
        }
        catch (RecoveryGateException error) when (error.ScopeQuarantined)
        {
        }
    }
}
