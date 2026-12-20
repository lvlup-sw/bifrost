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

internal sealed record RunPosition(KernelRunSnapshot Document, WorkflowRunStatus Status)
{
    internal RunPosition(KernelRunSnapshot document, bool superseded)
        : this(document, Classify(document, superseded ? checked(document.Run.Generation + 1) : document.Run.Generation, false))
    {
    }

    internal static WorkflowRunStatus Classify(KernelRunSnapshot document, long? active, bool reviewing) =>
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

            var kernelRun = EmbeddedWorkflowKernelStore.ToRunSnapshot(kernelRow).Run;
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
        var saved = await EmbeddedWorkflowKernelStore.TryReadKernelRunAsync(
            transactions.DataSource, run.Tenant, run.Workflow.Name, run.Workflow.Version, run.Scope, cancellationToken, run.Generation);
        if (saved is null || saved.ServiceSchema != documents.Options.DatabaseSchemaName)
        {
            return null;
        }

        return EmbeddedWorkflowKernelStore.ToRunSnapshot(saved).Run == run &&
            DurableWorkflowRuns.Identifier(run, handle, delivery.DeliveryKey) == id ? run : null;
    }

    internal async ValueTask<RunPosition> ReadAsync(WorkflowRunIdentity run, CancellationToken cancellationToken)
    {
        await this.DemandAsync(run, RunOperation.Read, cancellationToken);
        await using var connection = await transactions.DataSource.OpenConnectionAsync(cancellationToken);
        await using var transaction = await connection.BeginTransactionAsync(IsolationLevel.RepeatableRead, cancellationToken);
        long active = await EmbeddedWorkflowKernelStore.ReadActiveGenerationAsync(transaction, run, cancellationToken);

        var kernelRow = await EmbeddedWorkflowKernelStore.TryReadKernelRunAsync(
            transactions.DataSource,
            connection,
            transaction,
            run.Tenant,
            run.Workflow.Name,
            run.Workflow.Version,
            run.Scope,
            cancellationToken, run.Generation);
        if (kernelRow is null || !string.Equals(kernelRow.ServiceSchema, documents.Options.DatabaseSchemaName, StringComparison.Ordinal))
        {
            throw new UnauthorizedAccessException("Workflow unavailable.");
        }

        var kernelDoc = EmbeddedWorkflowKernelStore.ToRunSnapshot(kernelRow);
        if (kernelDoc.Run != run)
        {
            throw new UnauthorizedAccessException("Workflow unavailable.");
        }

        return new(kernelDoc, RunPosition.Classify(kernelDoc, active, false));
    }
}
