using System.Text.Json;

using Npgsql;

using Bifrost.Durable.Allocation;
using Bifrost.Durable.Workflow.Recovery;
using Bifrost.Postgres;

namespace Bifrost.Durable.Workflow.Supervisor.Runner;

internal sealed class WorkerRunnerAuthority(NpgsqlDataSource workload, VisitAndResultStore documents, PostgresAllocator allocator)
{
    internal async ValueTask<WorkflowSupervisorLaunch?> ReadAsync(Guid launchId, CancellationToken cancellationToken) =>
        await SqlSupervisorAndBatchStore.LoadLaunchAsync(workload, documents.Options.DatabaseSchemaName, launchId, cancellationToken);

    internal async ValueTask<bool> ValidateAsync(WorkflowSupervisorLaunch expected, SupervisedClaim? claim,
        bool start, RecoveryScope? retirementScope, CancellationToken cancellationToken)
    {
        var address = expected.Request.Address;
        if (claim is not null && (claim.Address != address || claim.WorkId != expected.WorkId || claim.LeaseId == Guid.Empty))
        {
            return false;
        }

        if (retirementScope is not null && (retirementScope.Tenant != address.Tenant || retirementScope.Scope != address.Scope))
        {
            return false;
        }

        await using var connectionScope = await WorkflowConnectionScope.OpenAsync(workload, cancellationToken);
        var connection = connectionScope.Connection;
        await using var transaction = await connection.BeginTransactionAsync(cancellationToken);
        var visit = await allocator.ObserveVisitAsync(transaction, address.Tenant, address.Scope, address.InvocationId, cancellationToken);
        if (visit?.WorkId != expected.WorkId || visit.VisitGeneration != address.Generation)
        {
            return false;
        }

        if (claim is null)
        {
            return visit.ActiveGeneration > address.Generation || visit.CurrentOutcome is not null;
        }

        if (visit.ActiveGeneration != address.Generation || visit.CurrentOutcome is not null)
        {
            return false;
        }

        var active = await SqlSupervisorAndBatchStore.LoadLaunchAsync(
            connection, transaction, documents.Options.DatabaseSchemaName, expected.Id, forUpdate: false, cancellationToken);
        if (active is null || active.WorkId != expected.WorkId || !EqualRequests(active.Request, expected.Request) ||
            active.Phase == SupervisorLaunchPhase.Closed || (start && active.Phase != SupervisorLaunchPhase.Reserved))
        {
            return false;
        }

        await using var verify = new NpgsqlCommand("""
            SELECT 1 FROM bifrost_allocation.intent
            WHERE tenant = $1 AND scope = $2 AND invocation_id = $3 AND generation = $4
                AND work_id = $5 AND lease_id = $6 AND lease_expires_at > clock_timestamp()
                AND outcome_kind IS NULL AND (NOT $7 OR clock_timestamp() < $8)
            """, connection, transaction);
        var p = PgParamBuilder.For(verify.Parameters);
        p.Text(address.Tenant);
        p.Text(address.Scope);
        p.Uuid(address.InvocationId);
        p.BigInt(address.Generation);
        p.Uuid(expected.WorkId);
        p.Uuid(claim.LeaseId);
        p.Bool(start);
        p.TimestampTz(expected.Request.ExecutionDeadline.ToUniversalTime());
        return await verify.ExecuteScalarAsync(cancellationToken) is int;
    }

    internal static bool EqualRequests(IsolatedWorkerRequest expected, IsolatedWorkerRequest requested) =>
        expected with { Input = requested.Input } == requested &&
        expected.Input.ValueKind != JsonValueKind.Undefined && requested.Input.ValueKind != JsonValueKind.Undefined &&
        JsonElement.DeepEquals(expected.Input, requested.Input);
}
