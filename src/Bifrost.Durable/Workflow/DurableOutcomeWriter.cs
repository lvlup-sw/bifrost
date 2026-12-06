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
    IDurableResultReader readers,
    WorkflowActivationCatalog? activations)
{
    /// <summary>Creates a writer for a host without an activation catalog.</summary>
    public DurableOutcomeWriter(WorkflowTransactions transactions, PostgresAllocator allocator, IDurableResultReader readers)
        : this(transactions, allocator, readers, null)
    {
    }

    /// <summary>Records an outcome from the active worker lease.</summary>
    public Task<OutcomeResult> CompleteAsync(
        DispatchAddress address, Guid workId, Guid leaseId, AllocationOutcome outcome, DurableTypedResult? result = null,
        CancellationToken cancellationToken = default) =>
        this.WriteAsync(address, workId, outcome, result,
            (context, staged, ct) => allocator.CompleteAsync(context.Transaction, address.Tenant, workId, leaseId, staged, ct),
            cancellationToken, batchLeaseCompletion: true);

    internal Task<OutcomeResult> CompleteWithEffectAsync(
        DispatchAddress address, Guid workId, Guid leaseId, DurableTypedResult result, WorkflowEffectIntent effect,
        CancellationToken cancellationToken) =>
        this.WriteAsync(address, workId, new AllocationOutcome(AllocationOutcomeKind.Succeeded), result,
            (context, staged, ct) => allocator.CompleteAsync(context.Transaction, address.Tenant, workId, leaseId, staged, ct),
            cancellationToken, effect);

    internal Task<OutcomeResult> CompleteInferenceAsync(
        InferenceCompletion inference, CancellationToken cancellationToken, WorkflowEffectIntent? effect = null)
    {
        var admission = inference.Admission;
        return this.WriteAsync(admission.Address, admission.WorkId, new(AllocationOutcomeKind.Succeeded),
            new(admission.ResultSchema, inference.Candidate.Output),
            (context, staged, ct) => allocator.CompleteAsync(
                context.Transaction, admission.Address.Tenant, admission.WorkId, admission.LeaseId, staged, ct),
            cancellationToken, effect, inference);
    }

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
        CancellationToken cancellationToken, WorkflowEffectIntent? effect = null, InferenceCompletion? inference = null,
        bool batchLeaseCompletion = false)
    {
        ArgumentNullException.ThrowIfNull(address);
        ArgumentNullException.ThrowIfNull(outcome);
        ArgumentOutOfRangeException.ThrowIfEqual(workId, Guid.Empty);

        Task<OutcomeResult> Stage(WorkflowTransactionContext context, CancellationToken ct) =>
            this.WriteInTransactionAsync(context, address, workId, outcome, result, write, ct, effect, inference);

        if (batchLeaseCompletion && transactions.CompletionBatch is { } batch)
        {
            return DurableExecutionTelemetry.ObserveOutcomeAsync(() => batch.SubmitAsync(transactions, address, Stage, cancellationToken));
        }

        return DurableExecutionTelemetry.ObserveOutcomeAsync(() => transactions.ExecuteScopedAsync(
            ExecutionTransaction.Outcome, address.InvocationId, null, new RecoveryScope(address.Tenant, address.Scope),
            Stage,
            cancellationToken));
    }

    private async Task<OutcomeResult> WriteInTransactionAsync(
        WorkflowTransactionContext context, DispatchAddress address, Guid workId, AllocationOutcome outcome,
        DurableTypedResult? result, Func<WorkflowTransactionContext, AllocationOutcome, CancellationToken, Task<OutcomeResult>> write,
        CancellationToken ct, WorkflowEffectIntent? effect = null, InferenceCompletion? inference = null)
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
        if (outcome.Kind == AllocationOutcomeKind.Succeeded && inference is null &&
            await this.RequiresInferenceAsync(context, document, ct).ConfigureAwait(false))
        {
            return new(OutcomeStatus.Conflict);
        }

        WorkerInferenceProvenance? provenance = null;
        if (inference is not null)
        {
            provenance = await inference.VerifyAsync(context, intent, ct).ConfigureAwait(false);
            if (provenance is null)
            {
                if (inference.Admission.IsolatedLaunchId is null)
                {
                    return new(OutcomeStatus.Conflict);
                }

                outcome = new(AllocationOutcomeKind.ReviewRequired, Reason: "Isolated inference provenance did not match its admission.");
                result = null;
                effect = null;
            }
        }

        string? resultJson = this.ValidateResult(intent, outcome, result);
        var staged = outcome with { ResultReference = resultJson is null ? null : Digest(resultJson) };
        var committed = effect is null
            ? await write(context, staged, ct).ConfigureAwait(false)
            : await CompleteEffectOutcomeAsync(context, address, workId, staged, effect, write, ct).ConfigureAwait(false);
        if (committed.Receipt?.Outcome.Kind != AllocationOutcomeKind.Succeeded)
        {
            resultJson = null;
        }

        if (committed.Receipt is not { } receipt)
        {
            return committed;
        }

        if (provenance is not null && receipt.Outcome.Kind == AllocationOutcomeKind.Succeeded)
        {
            string evidenceId = WorkflowResultDocument.Key(workId, receipt.Revision);
            var artifact = inference?.Artifact;
            var launchId = inference?.Admission.IsolatedLaunchId;
            string proofDigest = Digest(artifact is null ? JsonSerializer.Serialize(provenance) :
                JsonSerializer.Serialize(new { provenance, artifact, launchId }));
            if (committed.Status == OutcomeStatus.Duplicate)
            {
                var existing = await context.Documents.LoadAsync<WorkflowInferenceEvidenceDocument>(evidenceId, ct).ConfigureAwait(false);
                return existing?.Address == address && existing.ActivationId == intent.Run.ActivationId &&
                    existing.Executable == intent.Executable && existing.Digest == proofDigest
                    ? committed
                    : new(OutcomeStatus.Conflict);
            }

            if (committed.Status == OutcomeStatus.Applied)
            {
                context.Documents.Insert(new WorkflowInferenceEvidenceDocument(
                    evidenceId, address, intent.Run.ActivationId!, intent.Executable!, proofDigest, provenance)
                {
                    Artifact = artifact,
                    IsolatedLaunchId = launchId,
                });
                await context.ObserveWriteAsync("workflow-inference-evidence", ct).ConfigureAwait(false);
            }
        }

        if (committed.Status != OutcomeStatus.Applied)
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

        if (committed.Status == OutcomeStatus.Applied && observed.CurrentOutcome is null && observed.ActiveGeneration == address.Generation && transactions.CapacityWakes is { } wakes)
        {
            await wakes.NotifyAsync(context, document, workId, new(transactions, allocator), allocator, transactions.RefillSlot, ct).ConfigureAwait(false);
        }

        if (document.Origin is not null)
        {
            var phase = receipt.Outcome.Kind == AllocationOutcomeKind.ReviewRequired ? DispatchPhase.AwaitingReview : DispatchPhase.Completed;
            context.Documents.Store(document with { Visit = document.Visit with { Phase = phase, LastOutcomeRevision = receipt.Revision } });
            return committed;
        }

        await context.Outbox.SendAsync(new DurableOutcomeMessage(new(address, workId, receipt.Revision))).ConfigureAwait(false);
        await context.ObserveWriteAsync("outcome-notice", ct).ConfigureAwait(false);
        return committed;
    }

    private async ValueTask<bool> RequiresInferenceAsync(
        WorkflowTransactionContext context, WorkflowVisitDocument visit, CancellationToken cancellationToken)
    {
        var intent = visit.Visit.Intent;
        if (visit.Origin is { } origin)
        {
            return InferenceCompletion.RequiresEvidence(origin.ActivationManifest, intent.Job);
        }

        if (intent.Run.ActivationId is not { } activationId)
        {
            return false;
        }

        if (activations?.Find(activationId) is { } active)
        {
            return InferenceCompletion.RequiresEvidence(active.Manifest.EffectiveSettings, intent.Job);
        }

        var saved = await context.Documents.LoadAsync<WorkflowRunDocument>(
            WorkflowRunDocument.Key(intent.Run), cancellationToken).ConfigureAwait(false);
        return saved?.Run != intent.Run || InferenceCompletion.RequiresEvidence(saved, intent.Job);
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
