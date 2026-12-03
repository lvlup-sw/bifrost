using System.Security.Cryptography;
using System.Text;
using System.Text.Json;

using Strategos.Durable.Allocation;
using Strategos.Durable.Workflow.Effects;
using Strategos.Durable.Workflow.Recovery;
using Strategos.Execution;
using Strategos.Execution.Continuation;

namespace Strategos.Durable.Workflow;

/// <summary>Checks a result with the schema reader pinned by an activation.</summary>
public interface IDurableResultReader
{
    /// <summary>Checks the JSON result against the exact registered schema and reader digest.</summary>
    /// <remarks>This check is deterministic and must not perform external I/O.</remarks>
    bool Accepts(string schema, string readerDigest, JsonElement result);
}

/// <summary>Application data to commit as a successful job result.</summary>
public sealed record DurableTypedResult(string Schema, JsonElement Value);

/// <summary>Commits a lease or operator outcome and its revision notification together.</summary>
public sealed class DurableOutcomeWriter(
    WorkflowTransactions transactions,
    PostgresAllocator allocator,
    IDurableResultReader readers)
{
    /// <summary>Records an outcome from the active worker lease.</summary>
    public Task<OutcomeResult> CompleteAsync(
        DispatchAddress address, Guid workId, Guid leaseId, AllocationOutcome outcome, DurableTypedResult? result = null,
        CancellationToken cancellationToken = default) =>
        this.WriteAsync(address, workId, outcome, result,
            (context, staged, ct) => allocator.CompleteAsync(context.Transaction, address.Tenant, workId, leaseId, staged, ct),
            cancellationToken);

    internal Task<OutcomeResult> CompleteWithEffectAsync(
        DispatchAddress address, Guid workId, Guid leaseId, DurableTypedResult result, WorkflowEffectIntent effect,
        CancellationToken cancellationToken) =>
        this.WriteAsync(address, workId, new AllocationOutcome(AllocationOutcomeKind.Succeeded), result,
            (context, staged, ct) => allocator.CompleteAsync(context.Transaction, address.Tenant, workId, leaseId, staged, ct),
            cancellationToken, effect);

    /// <summary>Records a revision-checked decision from an authorized operator.</summary>
    public Task<OutcomeResult> DecideAsync(
        DispatchAddress address, Guid workId, AllocationDecision decision, DurableTypedResult? result = null,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(decision);
        return this.WriteAsync(address, workId, decision.Outcome, result,
            (context, staged, ct) => allocator.DecideAsync(context.Transaction, address.Tenant, workId, decision with { Outcome = staged }, ct),
            cancellationToken);
    }

    internal Task<OutcomeResult> DecideInTransactionAsync(
        WorkflowTransactionContext context, DispatchAddress address, Guid workId, AllocationDecision decision,
        DurableTypedResult? result, CancellationToken cancellationToken) =>
        this.WriteInTransactionAsync(context, address, workId, decision.Outcome, result,
            (current, staged, ct) => allocator.DecideAsync(
                current.Transaction, address.Tenant, workId, decision with { Outcome = staged }, ct),
            cancellationToken);

    internal static string Digest(string value) => Convert.ToHexStringLower(SHA256.HashData(Encoding.UTF8.GetBytes(value)));

    private Task<OutcomeResult> WriteAsync(
        DispatchAddress address, Guid workId, AllocationOutcome outcome, DurableTypedResult? result,
        Func<WorkflowTransactionContext, AllocationOutcome, CancellationToken, Task<OutcomeResult>> write,
        CancellationToken cancellationToken, WorkflowEffectIntent? effect = null)
    {
        ArgumentNullException.ThrowIfNull(address);
        ArgumentNullException.ThrowIfNull(outcome);
        ArgumentOutOfRangeException.ThrowIfEqual(workId, Guid.Empty);

        return transactions.ExecuteScopedAsync(ExecutionTransaction.Outcome, address.InvocationId, null,
            new RecoveryScope(address.Tenant, address.Scope),
            (context, ct) => this.WriteInTransactionAsync(context, address, workId, outcome, result, write, ct, effect),
            cancellationToken);
    }

    private async Task<OutcomeResult> WriteInTransactionAsync(
        WorkflowTransactionContext context, DispatchAddress address, Guid workId, AllocationOutcome outcome,
        DurableTypedResult? result, Func<WorkflowTransactionContext, AllocationOutcome, CancellationToken, Task<OutcomeResult>> write,
        CancellationToken ct, WorkflowEffectIntent? effect = null)
    {
        var observed = await allocator.ObserveVisitAsync(context.Transaction, address.Tenant, address.Scope, address.InvocationId, ct)
            .ConfigureAwait(false);
        if (observed is null || observed.VisitGeneration != address.Generation || observed.WorkId != workId)
        {
            return new OutcomeResult(OutcomeStatus.UnknownWork);
        }

        var document = await context.Documents.LoadAsync<WorkflowVisitDocument>(address.InvocationId, ct).ConfigureAwait(false);
        if (document?.Visit.Intent.Address != address || document.Visit.WorkId != workId)
        {
            return new OutcomeResult(OutcomeStatus.UnknownWork);
        }

        var intent = document.Visit.Intent;
        string? resultJson = this.ValidateResult(intent, outcome, result);
        var staged = outcome with { ResultReference = resultJson is null ? null : Digest(resultJson) };
        var committed = effect is null
            ? await write(context, staged, ct).ConfigureAwait(false)
            : await CompleteEffectOutcomeAsync(context, address, workId, staged, effect, write, ct).ConfigureAwait(false);
        if (committed.Receipt?.Outcome.Kind != AllocationOutcomeKind.Succeeded)
        {
            resultJson = null;
        }

        if (committed.Receipt is not { } receipt || committed.Status != OutcomeStatus.Applied)
        {
            return committed;
        }

        if (resultJson is not null)
        {
            context.Documents.Insert(new WorkflowResultDocument(
                WorkflowResultDocument.Key(workId, receipt.Revision), address, intent.Run.ActivationId!,
                intent.ResultSchema, receipt.Outcome.ResultReference!, resultJson));
            await context.ObserveWriteAsync("workflow-result", ct).ConfigureAwait(false);
        }

        await context.Outbox.SendAsync(new DurableOutcomeMessage(new(address, workId, receipt.Revision))).ConfigureAwait(false);
        await context.ObserveWriteAsync("outcome-notice", ct).ConfigureAwait(false);
        return committed;
    }

    private static async Task<OutcomeResult> CompleteEffectOutcomeAsync(
        WorkflowTransactionContext context, DispatchAddress address, Guid workId, AllocationOutcome outcome,
        WorkflowEffectIntent effect, Func<WorkflowTransactionContext, AllocationOutcome, CancellationToken, Task<OutcomeResult>> write,
        CancellationToken ct)
    {
        const string savepoint = "outcome_effect_evidence";
        await context.Transaction.SaveAsync(savepoint, ct).ConfigureAwait(false);
        var staged = await write(context, outcome, ct).ConfigureAwait(false);
        if (staged.Receipt is not { } receipt || staged.Status is not (OutcomeStatus.Applied or OutcomeStatus.Duplicate))
        {
            return staged;
        }

        if (await WorkflowEffectJournal.BindSuccessfulOutcomeAsync(
            context, new(address, workId, receipt.Revision), effect, staged.Status, ct).ConfigureAwait(false))
        {
            return staged;
        }

        await context.Transaction.RollbackAsync(savepoint, ct).ConfigureAwait(false);
        return staged.Status == OutcomeStatus.Duplicate
            ? new OutcomeResult(OutcomeStatus.Conflict)
            : await write(context, new(AllocationOutcomeKind.ReviewRequired,
                Reason: "The activation's selected effect does not have an exact applied journal event."), ct).ConfigureAwait(false);
    }

    private string? ValidateResult(DispatchIntent intent, AllocationOutcome outcome, DurableTypedResult? result)
    {
        if (outcome.Kind != AllocationOutcomeKind.Succeeded)
        {
            return result is not null || outcome.ResultReference is not null
                ? throw new ArgumentException("Only success can carry a typed result.", nameof(result))
                : null;
        }

        if (result is null || result.Value.ValueKind == JsonValueKind.Undefined ||
            result.Schema != intent.ResultSchema || intent.Run.ActivationId is null ||
            intent.Executable is not { } executable)
        {
            throw new ArgumentException("Success requires the activation's typed result.", nameof(result));
        }

        string json = result.Value.GetRawText();
        using var checkedJson = JsonDocument.Parse(json, new JsonDocumentOptions { AllowDuplicateProperties = false });
        if (!readers.Accepts(result.Schema, executable.ResultReaderDigest, checkedJson.RootElement) ||
            (outcome.ResultReference is not null && outcome.ResultReference != Digest(json)))
        {
            throw new ArgumentException("The result does not match the activation's pinned result contract.", nameof(result));
        }

        return json;
    }
}
