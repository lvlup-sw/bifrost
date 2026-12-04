using System.Text.Json;

using Marten;
using Marten.Services;

using Npgsql;

using Strategos.Durable.Allocation;
using Strategos.Durable.Workflow.Recovery;

namespace Strategos.Durable.Workflow.Supervisor.Runner;

internal sealed class WorkerRunnerAuthority(NpgsqlDataSource workload, IDocumentStore documents, PostgresAllocator allocator)
{
    internal async ValueTask<WorkflowSupervisorLaunch?> ReadAsync(Guid launchId, CancellationToken cancellationToken)
    {
        await using var session = documents.QuerySession();
        return await session.LoadAsync<WorkflowSupervisorLaunch>(launchId, cancellationToken).ConfigureAwait(false);
    }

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

        await using var connection = await workload.OpenConnectionAsync(cancellationToken).ConfigureAwait(false);
        await using var transaction = await connection.BeginTransactionAsync(cancellationToken).ConfigureAwait(false);
        var visit = await allocator.ObserveVisitAsync(transaction, address.Tenant, address.Scope, address.InvocationId, cancellationToken)
            .ConfigureAwait(false);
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

        await using var session = documents.LightweightSession(SessionOptions.ForTransaction(transaction, shouldAutoCommit: false));
        var active = await session.LoadAsync<WorkflowSupervisorLaunch>(expected.Id, cancellationToken).ConfigureAwait(false);
        if (active is null || active.WorkId != expected.WorkId || !EqualRequests(active.Request, expected.Request) ||
            active.Phase == SupervisorLaunchPhase.Closed || (start && active.Phase != SupervisorLaunchPhase.Reserved))
        {
            return false;
        }

        await using var verify = new NpgsqlCommand("""
            SELECT 1 FROM strategos_allocation.intent
            WHERE tenant = $1 AND scope = $2 AND invocation_id = $3 AND generation = $4
                AND work_id = $5 AND lease_id = $6 AND lease_expires_at > clock_timestamp()
                AND outcome_kind IS NULL AND (NOT $7 OR clock_timestamp() < $8)
            """, connection, transaction);
        verify.Parameters.AddWithValue(address.Tenant);
        verify.Parameters.AddWithValue(address.Scope);
        verify.Parameters.AddWithValue(address.InvocationId);
        verify.Parameters.AddWithValue(address.Generation);
        verify.Parameters.AddWithValue(expected.WorkId);
        verify.Parameters.AddWithValue(claim.LeaseId);
        verify.Parameters.AddWithValue(start);
        verify.Parameters.AddWithValue(expected.Request.ExecutionDeadline.ToUniversalTime());
        return await verify.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false) is int;
    }

    internal static bool EqualRequests(IsolatedWorkerRequest expected, IsolatedWorkerRequest requested) =>
        expected with { Input = requested.Input } == requested &&
        expected.Input.ValueKind != JsonValueKind.Undefined && requested.Input.ValueKind != JsonValueKind.Undefined &&
        JsonElement.DeepEquals(expected.Input, requested.Input);
}
