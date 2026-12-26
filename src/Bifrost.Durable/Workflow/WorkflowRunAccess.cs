using System.Data;
using System.Text.Json;

using Bifrost.Contracts;
using Bifrost.Execution;
using Bifrost.Execution.Continuation;
using Bifrost.Services;

using Npgsql;

namespace Bifrost.Durable.Workflow;

internal enum RunOperation
{
    Connect,
    Read,
    Observe,
    Signal,
    Cancel,
    Compensate,
}

internal delegate ValueTask<bool> AuthorizeRun(RemoteJobPrincipal principal, WorkflowRunIdentity run,
    RunOperation operation, CancellationToken cancellationToken);

internal sealed record RunPosition(WorkflowRunDocument Document, WorkflowRunStatus Status)
{
    internal RunPosition(WorkflowRunDocument document, bool superseded)
        : this(document, Classify(document, superseded ? checked(document.Run.Generation + 1) : document.Run.Generation, false))
    {
    }

    internal static WorkflowRunStatus Classify(WorkflowRunDocument document, long? active, bool reviewing) =>
        WorkflowRunStatus.Classify(document.Run.Generation, active, document.NextNode, document.CurrentInvocation,
            document.TerminalOutcome, document.Rollback, reviewing);

    internal WorkflowSnapshot<TState> Snapshot<TState>(JsonSerializerOptions serializers)
    {
        var state = Document.State.Deserialize<TState>(serializers)!;
        WorkflowCompletion<TState>? completion = Status is WorkflowRunStatus.Terminal terminal
            ? terminal.Outcome switch
            {
                EdgeKind.Superseded => new WorkflowCompletion<TState>.Superseded(state),
                EdgeKind.Cancelled => new WorkflowCompletion<TState>.Cancelled(state),
                EdgeKind.Success => new WorkflowCompletion<TState>.Succeeded(state),
                var reason => new WorkflowCompletion<TState>.Failed(state, reason.ToString()),
            }
            : null;
        return new(state, completion);
    }
}

internal sealed class WorkflowRunAccess(DurableRecordStore documents, WorkflowTransactions transactions,
    WorkflowActivationCatalog catalog, RemoteJobPrincipal principal, AuthorizeRun authorize)
{
    internal RemoteJobPrincipal Principal => principal;

    internal ValueTask<bool> AllowsAsync(WorkflowRunIdentity run, RunOperation operation, CancellationToken cancellationToken) =>
        run.Tenant == principal.TenantId && !string.IsNullOrWhiteSpace(principal.ActorId) && !string.IsNullOrWhiteSpace(principal.TenantId)
            ? authorize(principal, run, operation, cancellationToken)
            : ValueTask.FromResult(false);

    internal async ValueTask DemandAsync(WorkflowRunIdentity run, RunOperation operation, CancellationToken cancellationToken)
    {
        if (!await this.AllowsAsync(run, operation, cancellationToken))
        {
            throw new UnauthorizedAccessException("Workflow unavailable.");
        }
    }

    internal ValueTask<bool> CanConnectAsync(WorkflowRunIdentity run, string service, string schema, CancellationToken cancellationToken)
    {
        if (catalog.FindPinned(run.ActivationId, run.GraphDigest) is not { } activation || activation.Manifest.Service != service ||
            !activation.Coordinator.Workflows.Any(w => w.Key == run.Workflow && w.StateSchema == schema))
        {
            return ValueTask.FromResult(false);
        }

        return this.AllowsAsync(run, RunOperation.Connect, cancellationToken);
    }

    internal async ValueTask<WorkflowRunIdentity?> ResolveAsync<TState>(WorkflowHandle<TState> handle, WorkflowRunId id,
        CancellationToken cancellationToken)
    {
        if (id.Value is not { Length: 96 } || !Guid.TryParseExact(id.Value.AsSpan(0, 32), "N", out var key) ||
            string.IsNullOrWhiteSpace(principal.TenantId) || string.IsNullOrWhiteSpace(principal.ActorId))
        {
            return null;
        }

        var delivery = await SqlDeliveryAndEmissionStore.LoadDeliveryAsync(
            transactions.DataSource, documents.Options.DatabaseSchemaName, key, cancellationToken);
        if (delivery is null)
        {
            var kernelRow = await EmbeddedWorkflowKernelStore.TryReadKernelRunByDeliveryIdAsync(
                transactions.DataSource,
                documents.Options.DatabaseSchemaName,
                principal.TenantId,
                handle.Workflow,
                handle.Version,
                key,
                cancellationToken);
            if (kernelRow is null ||
                kernelRow.Origin?.Service != handle.Service ||
                kernelRow.Origin?.StateSchema != handle.StateSchema)
            {
                return null;
            }

            var kernelRun = EmbeddedWorkflowKernelStore.ToRunDocumentSnapshot(kernelRow).Run;
            if (!await this.CanConnectAsync(kernelRun, handle.Service, handle.StateSchema, cancellationToken))
            {
                return null;
            }

            return DurableWorkflowRuns.IdentifierForDelivery(kernelRun, handle, key) == id ? kernelRun : null;
        }

        if (delivery.Service != handle.Service || delivery.StateSchema != handle.StateSchema ||
            delivery.Run.Workflow != new VersionedKey(handle.Workflow, handle.Version) ||
            !await this.CanConnectAsync(delivery.Run, handle.Service, handle.StateSchema, cancellationToken))
        {
            return null;
        }

        var run = delivery.Run;
        var document = await transactions.ReadDocumentAsync<WorkflowRunDocument>(WorkflowRunDocument.Key(run), cancellationToken);
        if (document is null)
        {
            var kernelRow = await EmbeddedWorkflowKernelStore.TryReadKernelRunAsync(
                transactions.DataSource, run.Tenant, run.Workflow.Name, run.Workflow.Version, run.Scope, cancellationToken);
            if (kernelRow is not null &&
                kernelRow.Generation == run.Generation &&
                string.Equals(kernelRow.ServiceSchema, documents.Options.DatabaseSchemaName, StringComparison.Ordinal))
            {
                document = EmbeddedWorkflowKernelStore.ToRunDocumentSnapshot(kernelRow) with
                {
                    ProducerOrigin = new WorkflowProducerOrigin(delivery.DeliveryKey, handle.StateSchema),
                };
            }
            else if (kernelRow is null ||
                (kernelRow.Generation > run.Generation && string.Equals(kernelRow.ServiceSchema, documents.Options.DatabaseSchemaName, StringComparison.Ordinal)))
            {
                await using var conn = await transactions.DataSource.OpenConnectionAsync(cancellationToken);
                await using var tx = await conn.BeginTransactionAsync(IsolationLevel.ReadCommitted, cancellationToken);
                if (await EmbeddedWorkflowKernelStore.TryReadSupersededKernelRunAsync(conn, tx, run, cancellationToken) is { } superseded)
                {
                    document = superseded with
                    {
                        ProducerOrigin = new WorkflowProducerOrigin(delivery.DeliveryKey, handle.StateSchema),
                    };
                }
            }
        }

        return document?.Run == run && document.ProducerOrigin == new WorkflowProducerOrigin(delivery.DeliveryKey, handle.StateSchema) &&
            DurableWorkflowRuns.Identifier(run, handle, delivery.DeliveryKey) == id ? run : null;
    }

    internal async ValueTask<RunPosition> ReadAsync(WorkflowRunIdentity run, CancellationToken cancellationToken)
    {
        await this.DemandAsync(run, RunOperation.Read, cancellationToken);
        await using var connection = await transactions.DataSource.OpenConnectionAsync(cancellationToken);
        await using var transaction = await connection.BeginTransactionAsync(IsolationLevel.RepeatableRead, cancellationToken);
        await using var session = documents.LightweightSession(transaction);
        await using var generation = new NpgsqlCommand(
            "SELECT generation FROM bifrost_allocation.generation WHERE tenant = $1 AND scope = $2", connection, transaction);
        generation.Parameters.AddWithValue(run.Tenant);
        generation.Parameters.AddWithValue(run.Scope);
        if (await generation.ExecuteScalarAsync(cancellationToken) is not long active || active < run.Generation)
        {
            throw new UnauthorizedAccessException("Workflow unavailable.");
        }

        if (await session.LoadAsync<WorkflowRunDocument>(WorkflowRunDocument.Key(run), cancellationToken) is { } document)
        {
            if (document.Run != run)
            {
                throw new UnauthorizedAccessException("Workflow unavailable.");
            }

            var reviewing = await WorkflowRunStatus.AwaitingReviewAsync(session, document.CurrentInvocation, cancellationToken);
            return new(document, RunPosition.Classify(document, active, reviewing));
        }

        var kernelRow = await EmbeddedWorkflowKernelStore.TryReadKernelRunAsync(
            transactions.DataSource,
            connection,
            transaction,
            run.Tenant,
            run.Workflow.Name,
            run.Workflow.Version,
            run.Scope,
            cancellationToken);
        if (kernelRow is not null &&
            string.Equals(kernelRow.ServiceSchema, documents.Options.DatabaseSchemaName, StringComparison.Ordinal) &&
            kernelRow.Generation == run.Generation)
        {
            var kernelDoc = EmbeddedWorkflowKernelStore.ToRunDocumentSnapshot(kernelRow);
            if (kernelDoc.Run != run)
            {
                throw new UnauthorizedAccessException("Workflow unavailable.");
            }

            return new(kernelDoc, RunPosition.Classify(kernelDoc, active, false));
        }

        if (run.Generation < active &&
            await EmbeddedWorkflowKernelStore.TryReadSupersededKernelRunAsync(connection, transaction, run, cancellationToken) is { } superseded)
        {
            return new(superseded, RunPosition.Classify(superseded, active, false));
        }

        throw new UnauthorizedAccessException("Workflow unavailable.");
    }
}
