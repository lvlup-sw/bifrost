using System.Data;
using System.Text.Json;

using Bifrost.Contracts;
using Bifrost.Execution;
using Bifrost.Execution.Continuation;
using Bifrost.Services;

using Marten;
using Marten.Services;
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

internal sealed class WorkflowRunAccess(IDocumentStore documents, WorkflowTransactions transactions,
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
        if (run.ActivationId is null || catalog.Find(run.ActivationId) is not { } activation ||
            activation.Manifest.GraphDigest != run.GraphDigest || activation.Manifest.Service != service ||
            !activation.Coordinator.Workflows.Any(w => w.Key == run.Workflow && w.StateSchema == schema))
        {
            return ValueTask.FromResult(false);
        }

        return this.AllowsAsync(run, RunOperation.Connect, cancellationToken);
    }

    internal async ValueTask<WorkflowRunIdentity?> ResolveAsync<TState>(WorkflowHandle<TState> handle, WorkflowRunId id,
        CancellationToken cancellationToken)
    {
        if (id.Value is { Length: 129 } value && value[0] == 'k' &&
            Guid.TryParseExact(value.AsSpan(1, 32), "N", out var runKey) &&
            !string.IsNullOrWhiteSpace(principal.TenantId) && !string.IsNullOrWhiteSpace(principal.ActorId))
        {
            await using var connection = await transactions.DataSource.OpenConnectionAsync(cancellationToken);
            var row = await EmbeddedWorkflowKernelStore.TryReadKernelRunByRunIdAsync(
                connection, null, documents.Options.DatabaseSchemaName, principal.TenantId, null, runKey, cancellationToken);
            if (row?.Origin is not { } origin || origin.Service != handle.Service || origin.StateSchema != handle.StateSchema ||
                row.OperationKey is not { } deliveryKey || row.WorkflowName != handle.Workflow || row.WorkflowVersion != handle.Version)
            {
                return null;
            }

            var identity = EmbeddedWorkflowKernelStore.ToRunDocumentSnapshot(row).Run;
            return DurableWorkflowRuns.KernelIdentifier(identity, handle, deliveryKey) == id &&
                await this.CanConnectAsync(identity, handle.Service, handle.StateSchema, cancellationToken) ? identity : null;
        }

        if (id.Value is not { Length: 96 } || !Guid.TryParseExact(id.Value.AsSpan(0, 32), "N", out var key) ||
            string.IsNullOrWhiteSpace(principal.TenantId) || string.IsNullOrWhiteSpace(principal.ActorId))
        {
            return null;
        }

        var delivery = await transactions.ReadDocumentAsync<WorkflowDeliveryDocument>(key, cancellationToken);
        if (delivery is null || delivery.Service != handle.Service || delivery.StateSchema != handle.StateSchema ||
            delivery.Run.Workflow != new VersionedKey(handle.Workflow, handle.Version) ||
            !await this.CanConnectAsync(delivery.Run, handle.Service, handle.StateSchema, cancellationToken))
        {
            return null;
        }

        var run = delivery.Run;
        var document = await transactions.ReadDocumentAsync<WorkflowRunDocument>(WorkflowRunDocument.Key(run), cancellationToken);
        return document?.Run == run && document.ProducerOrigin == new WorkflowProducerOrigin(delivery.DeliveryKey, handle.StateSchema) &&
            DurableWorkflowRuns.Identifier(run, handle, delivery.DeliveryKey) == id ? run : null;
    }

    internal static RunPosition KernelPosition(StoredKernelRunRow? row, WorkflowRunIdentity run, long active)
    {
        if (row is null || EmbeddedWorkflowKernelStore.ToRunDocumentSnapshot(row) is not { } snapshot || snapshot.Run != run)
        {
            throw new UnauthorizedAccessException("Workflow unavailable.");
        }

        // A stopped run can retain the staged dispatch for inspection after its slot is released.
        if (snapshot.TerminalOutcome is not null)
        {
            snapshot = snapshot with { CurrentInvocation = null, NextNode = null };
        }

        return new(snapshot, RunPosition.Classify(snapshot, active, false));
    }

    internal async ValueTask<RunPosition> ReadAsync(WorkflowRunIdentity run, CancellationToken cancellationToken)
    {
        await this.DemandAsync(run, RunOperation.Read, cancellationToken);
        await using var connection = await transactions.DataSource.OpenConnectionAsync(cancellationToken);
        await using var transaction = await connection.BeginTransactionAsync(IsolationLevel.RepeatableRead, cancellationToken);
        await using var session = documents.LightweightSession(SessionOptions.ForTransaction(transaction, shouldAutoCommit: false));
        await using var generation = new NpgsqlCommand(
            "SELECT generation FROM bifrost_allocation.generation WHERE tenant = $1 AND scope = $2", connection, transaction);
        generation.Parameters.AddWithValue(run.Tenant);
        generation.Parameters.AddWithValue(run.Scope);
        if (await generation.ExecuteScalarAsync(cancellationToken) is not long active || active < run.Generation)
        {
            throw new UnauthorizedAccessException("Workflow unavailable.");
        }

        var key = WorkflowRunDocument.Key(run);
        var loaded = await session.LoadAsync<WorkflowRunDocument>(key, cancellationToken);
        if (loaded is null)
        {
            var row = await EmbeddedWorkflowKernelStore.TryReadKernelRunByRunIdAsync(
                connection, transaction, documents.Options.DatabaseSchemaName, run.Tenant, run.Scope, key, cancellationToken);
            return KernelPosition(row, run, active);
        }

        if (loaded.Run != run)
        {
            throw new UnauthorizedAccessException("Workflow unavailable.");
        }

        var document = await WorkflowActivationStore.OverlayRunCursorOnConnectionAsync(
            transactions.DataSource,
            documents,
            connection,
            transaction,
            loaded,
            cancellationToken);
        var reviewing = await WorkflowRunStatus.AwaitingReviewAsync(session, document.CurrentInvocation, cancellationToken);
        return new(document, RunPosition.Classify(document, active, reviewing));
    }
}
