using System.Collections.Immutable;
using System.Diagnostics.CodeAnalysis;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using System.Text;
using System.Text.Json;
using System.Text.Unicode;

using Bifrost.Buffers;
using Bifrost.Durable.Allocation;
using Bifrost.Durable.Workflow.Effects;
using Bifrost.Durable.Workflow.Kernel;
using Bifrost.Durable.Workflow.Supervisor;
using Bifrost.Durable.Workflow.Recovery;
using Bifrost.Execution;
using Bifrost.Execution.Continuation;

using Npgsql;

namespace Bifrost.Durable.Workflow;

/// <summary>Checks a result with the schema reader pinned by an activation.</summary>
public interface IDurableResultReader
{
    /// <summary>Checks the JSON result against the exact registered schema and reader digest.</summary>
    /// <remarks>This check is deterministic and must not perform external I/O.</remarks>
    bool Accepts(string schema, string readerDigest, JsonElement result);
}

/// <summary>Application data to commit as a successful job result.</summary>
public sealed record DurableTypedResult(string Schema, JsonElement Value);

/// <summary>An outcome staged in a caller-owned PostgreSQL transaction and its post-commit delivery.</summary>
/// <param name="Outcome">How the completion resolved. The receipt becomes durable only when the caller commits.</param>
/// <param name="Commit">Delivery to run after the caller's commit succeeds.</param>
public sealed record PostgresOutcomeCompletion(OutcomeResult Outcome, CallerTransactionCommit Commit)
{
    /// <summary>Gets whether the lease's outcome is staged now or was already recorded with the same facts.</summary>
    /// <remarks>
    /// A host writes its own success record only when this is <see langword="true"/>. It is also <see langword="true"/>
    /// for <see cref="OutcomeStatus.Duplicate"/>, the answer to a retry after an ambiguous commit, so the host's record
    /// must be idempotent.
    /// </remarks>
    public bool IsRecorded => this.Outcome.Status is OutcomeStatus.Applied or OutcomeStatus.Duplicate;
}

/// <summary>Commits a lease or operator outcome and its revision notification together.</summary>
public sealed partial class DurableOutcomeWriter(
    WorkflowTransactions transactions,
    PostgresAllocator allocator,
    IDurableResultReader readers,
    WorkflowActivationCatalog? activations)
{
    private readonly DurableDispatcher dispatcher = new(transactions, allocator);

    /// <summary>Creates a writer for a host without an activation catalog.</summary>
    public DurableOutcomeWriter(WorkflowTransactions transactions, PostgresAllocator allocator, IDurableResultReader readers)
        : this(transactions, allocator, readers, null)
    {
    }

    /// <summary>Records an outcome from the active worker lease.</summary>
    public Task<OutcomeResult> CompleteAsync(
        DispatchAddress address, Guid workId, Guid leaseId, AllocationOutcome outcome, DurableTypedResult? result = null,
        CancellationToken cancellationToken = default)
    {
        ArgumentOutOfRangeException.ThrowIfEqual(leaseId, Guid.Empty);
        return this.CompleteFencedAsync(address, workId, leaseId, outcome, result, null, cancellationToken);
    }

    /// <summary>Records an outcome. A success commits only when the transaction permit holds the fence epoch, else it goes to review.</summary>
    internal Task<OutcomeResult> CompleteFencedAsync(
        DispatchAddress address, Guid workId, Guid leaseId, AllocationOutcome outcome, DurableTypedResult? result,
        RecoveryEpoch? recoveryFence, CancellationToken cancellationToken) =>
        this.WriteAsync(address, workId, outcome, result,
            new OutcomeWrite(leaseId),
            cancellationToken, batchLeaseCompletion: true, recoveryFence: recoveryFence, fastLeaseId: leaseId);

    internal Task<OutcomeResult> CompleteClaimedVisitAsync(
        ClaimedStepVisit claimed, AllocationOutcome outcome, DurableTypedResult? result,
        CancellationToken cancellationToken)
    {
        var claim = claimed.Claim;
        ArgumentOutOfRangeException.ThrowIfEqual(claim.LeaseId, Guid.Empty);
        return this.WriteAsync(claim.Address, claim.WorkId, outcome, result,
            new OutcomeWrite(claim.LeaseId),
            cancellationToken, batchLeaseCompletion: true, fastLeaseId: claim.LeaseId, preloadedVisit: claimed.Document);
    }

    /// <summary>Stages an outcome from the active worker lease in a PostgreSQL transaction that the caller owns.</summary>
    /// <remarks>
    /// <para>
    /// Bifrost uses the caller's connection and transaction for every read and write and never commits, rolls back or
    /// disposes them. The transaction must be read-committed, on the durable store's database, and used by one call at a
    /// time. The role needs the same grants as the durable store role. Hosts protected by an independent recovery
    /// session reject this path, and the completion batch is not used.
    /// </para>
    /// <para>
    /// The lease fence, result validation, result document and outcome notice are the same as for the overload without a
    /// transaction. A stale lease stages nothing: check <see cref="PostgresOutcomeCompletion.IsRecorded"/> before writing
    /// a success record. The completion holds the work row lock until the caller commits or rolls back, so lease
    /// reclaim waits for the caller. A rollback leaves no outcome, and the same lease can complete again while it is
    /// valid. After the commit, call <see cref="CallerTransactionCommit.AfterCommitAsync"/> to deliver the notice
    /// promptly. If the host skips it, outbox recovery delivers the notice.
    /// </para>
    /// <para>
    /// If this method throws, the caller rolls back. Bifrost also tries to undo its staged writes to a savepoint as
    /// defense in depth. Keep the transaction shorter than the lease, for example with
    /// <c>idle_in_transaction_session_timeout</c>. Each call takes one savepoint, so prefer one completion per
    /// transaction.
    /// </para>
    /// </remarks>
    /// <param name="transaction">The caller's open read-committed transaction on the durable database.</param>
    /// <param name="address">The dispatched visit.</param>
    /// <param name="workId">The allocated work.</param>
    /// <param name="leaseId">Fence token of the worker attempt.</param>
    /// <param name="outcome">The worker's disposition.</param>
    /// <param name="result">The typed result, required for success and refused otherwise.</param>
    /// <param name="cancellationToken">Cancels the call. A canceled call stages nothing.</param>
    /// <returns>The staged outcome and its post-commit delivery.</returns>
    public async Task<PostgresOutcomeCompletion> CompleteAsync(
        NpgsqlTransaction transaction, DispatchAddress address, Guid workId, Guid leaseId, AllocationOutcome outcome,
        DurableTypedResult? result = null, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(transaction);
        ArgumentNullException.ThrowIfNull(address);
        ArgumentNullException.ThrowIfNull(outcome);
        ArgumentOutOfRangeException.ThrowIfEqual(workId, Guid.Empty);
        var (completed, commit) = await transactions.ExecuteInCallerTransactionAsync(
            ExecutionTransaction.Outcome, address.InvocationId, transaction,
            (owner: this, address, workId, leaseId, outcome, result),
            static (state, context, token) => state.owner.WriteInTransactionAsync(context, state.address, state.workId, state.outcome, state.result,
                new OutcomeWrite(state.leaseId), token, refill: false),
            cancellationToken);
        return new(completed, commit.Then(completed, DurableExecutionTelemetry.RecordOutcome));
    }

    private readonly record struct OutcomeWrite(Guid LeaseId, AllocationDecision? Decision = null, SupervisedCommit? Supervised = null);

    private Task<OutcomeResult> WriteLockedAsync(
        WorkflowTransactionContext context, DispatchAddress address, Guid workId, OutcomeWrite write,
        long generation, AllocationOutcome staged, CancellationToken cancellationToken)
    {
        if (write.Supervised is { } supervised)
        {
            return supervised.CommitAsync(context, generation, staged, cancellationToken);
        }

        return write.Decision is { } decision
            ? allocator.DecideLockedScopeAsync(context.Transaction, address, generation, workId, decision with { Outcome = staged }, cancellationToken)
            : allocator.CompleteLockedScopeAsync(context.Transaction, address, generation, workId, write.LeaseId, staged, cancellationToken);
    }

    internal Task<OutcomeResult> CompleteWithEffectAsync(
        DispatchAddress address, Guid workId, Guid leaseId, DurableTypedResult result, WorkflowEffectIntent effect,
        CancellationToken cancellationToken, RecoveryEpoch? recoveryFence = null) =>
        this.WriteAsync(address, workId, new AllocationOutcome(AllocationOutcomeKind.Succeeded), result,
            new OutcomeWrite(leaseId),
            cancellationToken, effect, recoveryFence: recoveryFence);

    internal Task<OutcomeResult> CompleteInferenceAsync(
        InferenceCompletion inference, CancellationToken cancellationToken, WorkflowEffectIntent? effect = null,
        RecoveryEpoch? recoveryFence = null)
    {
        var admission = inference.Admission;
        return this.WriteAsync(admission.Address, admission.WorkId, new(AllocationOutcomeKind.Succeeded),
            new(admission.ResultSchema, inference.Candidate.Output),
            new OutcomeWrite(admission.LeaseId),
            cancellationToken, effect, inference, recoveryFence: recoveryFence);
    }

    /// <summary>
    /// Settle a supervised carrier and its evidence in one transaction. Plan the continuation
    /// first. The kernel checks the revision and live lease again when applying that plan.
    /// An unverified result must never advance a workflow or leave a compensation entry.
    /// </summary>
    internal async Task<OutcomeStatus> CompleteSupervisedEvidenceAsync(
        SupervisedClaim claim, DurableTypedResult result, InferenceCompletion? inference,
        WorkflowEffectIntent? effect, RecoveryEpoch? recoveryFence, CancellationToken cancellationToken)
    {
        if (transactions.EmbeddedKernel is not { } kernel || transactions.DispatchRoutes is not { } routes ||
            activations is null || await kernel.ReadSupervisedStepAsync(claim, cancellationToken) is not { } step ||
            !kernel.TryGetPoolKernel(step.View.Route.Pool, out var pool))
        {
            return OutcomeStatus.Stale;
        }

        var payload = step.Payload;
        if ((step.RequiresInferenceEvidence && inference is null) ||
            (inference is not null && (inference.Candidate.Actor != payload.IngressActor ||
                !JsonElement.DeepEquals(inference.Candidate.Output, result.Value))))
        {
            return OutcomeStatus.Conflict;
        }

        var success = new AllocationOutcome(AllocationOutcomeKind.Succeeded);
        _ = this.ValidateAndDigestResult(payload.Intent, success, result, out _);
        var now = kernel.DatabaseNow;
        var (transition, plannedOutcome) = DurableCoordinator.PlanEmbeddedKernelContinuationOrReview(
            activations, routes, payload, claim.WorkId, success, result, now, resultAlreadyCloned: false);
        if (transition is null || plannedOutcome.Kind != AllocationOutcomeKind.Succeeded)
        {
            return OutcomeStatus.Conflict;
        }

        if (effect is not null &&
            activations.Find(payload.RunIdentity.ActivationId!)?.FindWorkflow(payload.RunIdentity.Workflow) is { } workflow &&
            workflow.Nodes.TryGetValue(payload.Intent.Node, out var node) && node.Compensation is not null)
        {
            var id = WorkflowEffectJournal.Identity(claim.Address, effect.Key);
            transition.Carry([EmbeddedWorkflowKernelStore.AppliedLedgerEntry(
                payload.RunIdentity, payload.Intent.Node, claim.Address.InvocationId, claim.WorkId, id.ToString("N"))]);
        }

        string origin = JsonSerializer.Serialize(
            new EmbeddedKernelRunOrigin(payload.Inputs.CapturedAt, payload.Inputs.FactsJson, payload.IngressActor,
                payload.WorkClass is { } workClass ? (int)workClass : null, ExecutionDeadline: payload.Inputs.ExecutionDeadline),
            DurableDefaultJsonContext.Default.EmbeddedKernelRunOrigin);
        var plan = EmbeddedWorkflowKernelStore.PlanContinuation(
            pool.PoolName, step.ExpectedRevision, origin, transition, activations, routes, transactions, now);
        var commit = new SupervisedCommit(allocator, transactions, claim, kernel, step, pool, plan);
        var outcome = await transactions.ExecuteScopedAsync(
            ExecutionTransaction.Outcome, claim.Address.InvocationId, null, new RecoveryScope(claim.Address.Tenant, claim.Address.Scope),
            (owner: this, claim, result, inference, effect, recoveryFence, step, success, commit),
            static (state, context, ct) => state.owner.WriteInTransactionAsync(
                context, state.claim.Address, state.claim.WorkId, state.success, state.result, new OutcomeWrite(default, Supervised: state.commit),
                ct, state.effect, state.inference, state.recoveryFence, refill: false, preloadedVisit: state.step.View),
            cancellationToken);

        if (outcome.Status == OutcomeStatus.Applied && commit.Committed is { Applied: true } committed)
        {
            await EmbeddedWorkflowKernelStore.FlushRelayWakesAsync(plan.Wakes, commit.ReportFailure);
            EmbeddedWorkflowKernelStore.NotifyKernelAfterTransitionCommit(transactions, committed);
        }

        return outcome.Status;
    }

    /// <summary>Tracks the applied kernel transition until the enclosing transaction has committed.</summary>
    private sealed class SupervisedCommit(
        PostgresAllocator allocator,
        WorkflowTransactions transactions,
        SupervisedClaim claim,
        EmbeddedWorkflowKernelService kernel,
        KernelSupervisedStep step,
        EmbeddedWorkflowKernelService.EmbeddedPoolKernel pool,
        EmbeddedWorkflowKernelStore.PlannedContinuation plan)
    {
        internal EmbeddedWorkflowKernelStore.KernelAppliedTransitionOutcome? Committed { get; private set; }

        internal void ReportFailure(Exception error) =>
            transactions.ReportOutboxFlushFailure(ExecutionTransaction.Outcome, claim.Address.InvocationId, error);

        internal async Task<OutcomeResult> CommitAsync(
            WorkflowTransactionContext context, long generation, AllocationOutcome staged, CancellationToken ct)
        {
            if (staged.Kind != AllocationOutcomeKind.Succeeded)
            {
                return new(OutcomeStatus.Conflict);
            }

            if (generation != claim.Address.Generation)
            {
                return new(OutcomeStatus.Stale);
            }

            this.Committed = await EmbeddedWorkflowKernelStore.CommitKernelTransitionAsync(
                pool, pool.PoolName, claim.Address.Tenant, step.Run, step.ExpectedRevision, null,
                plan.Transition, plan.Sides, context.Transaction, ct, plannedComposition: plan.Composition,
                carrierClaim: step.ClaimFor(claim).Claim, carriers: kernel);
            if (!this.Committed.Applied)
            {
                return new(OutcomeStatus.Stale);
            }

            if (staged.ResultReference is { } digest)
            {
                await WorkflowKernel.BindSupervisedResultAsync(context.Transaction, claim.Address.Tenant, claim.WorkId, claim.LeaseId, digest, ct);
            }

            var receipt = await allocator.FindOutcomeAsync(context.Transaction, claim.Address.Tenant, claim.WorkId, 1, ct);
            if (receipt?.Outcome.Kind != AllocationOutcomeKind.Succeeded || receipt.Outcome.ResultReference != staged.ResultReference)
            {
                throw new InvalidOperationException("The carrier transition did not record its release.");
            }

            return new(OutcomeStatus.Applied, receipt);
        }
    }

    /// <summary>Records a revision-checked decision from an authorized operator.</summary>
    public Task<OutcomeResult> DecideAsync(
        DispatchAddress address, Guid workId, AllocationDecision decision, DurableTypedResult? result = null,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(decision);
        return this.WriteAsync(address, workId, decision.Outcome, result,
            new OutcomeWrite(default, decision),
            cancellationToken);
    }

    internal Task<OutcomeResult> DecideInTransactionAsync(
        WorkflowTransactionContext context, DispatchAddress address, Guid workId, AllocationDecision decision,
        DurableTypedResult? result, CancellationToken cancellationToken) =>
        this.WriteInTransactionAsync(context, address, workId, decision.Outcome, result,
            new OutcomeWrite(default, decision),
            cancellationToken);

    internal static string Digest(string value)
    {
        ArgumentNullException.ThrowIfNull(value);
        return Utf8Sha256.HexLower(value);
    }

    internal static void EnsureUniqueJsonProperties(ReadOnlySpan<byte> utf8, ReadOnlyMemory<byte> rentedMemory = default)
    {
        Span<int> scopeStarts = stackalloc int[64];
        Span<(int Offset, int Length)> props = stackalloc (int Offset, int Length)[256];
        int depth = 0;
        int propCount = 0;
        bool anyToken = false;

        var reader = new Utf8JsonReader(
            utf8,
            new JsonReaderOptions
            {
                CommentHandling = JsonCommentHandling.Disallow,
                AllowTrailingCommas = false,
                MaxDepth = 64,
            });

        while (reader.Read())
        {
            if (HandleFallbackParseCheck(utf8, rentedMemory, scopeStarts, props, ref depth, ref propCount, reader, out anyToken))
            {
                return;
            }
        }

        if (!anyToken)
        {
            FallbackParseCheck(utf8, rentedMemory);
        }

        static bool HandleFallbackParseCheck(
            ReadOnlySpan<byte> utf8,
            ReadOnlyMemory<byte> rentedMemory,
            Span<int> scopeStarts,
            Span<(int Offset, int Length)> props,
            ref int depth,
            ref int propCount,
            Utf8JsonReader reader,
            out bool anyToken)
        {
            anyToken = true;
            switch (reader.TokenType)
            {
                case JsonTokenType.StartObject:
                    if (depth >= scopeStarts.Length)
                    {
                        FallbackParseCheck(utf8, rentedMemory);
                        return true;
                    }

                    scopeStarts[depth++] = propCount;
                    break;

                case JsonTokenType.EndObject:
                    propCount = scopeStarts[--depth];
                    break;

                case JsonTokenType.PropertyName:
                    if (reader.ValueIsEscaped || propCount >= props.Length)
                    {
                        FallbackParseCheck(utf8, rentedMemory);
                        return true;
                    }

                    int offset = (int)reader.TokenStartIndex + 1;
                    ReadOnlySpan<byte> current = reader.ValueSpan;
                    int len = current.Length;
                    int scopeStart = scopeStarts[depth - 1];
                    for (int i = scopeStart; i < propCount; i++)
                    {
                        var prev = props[i];
                        if (prev.Length == len && utf8.Slice(prev.Offset, prev.Length).SequenceEqual(current))
                        {
                            ThrowDuplicateJsonProperty();
                        }
                    }

                    props[propCount++] = (offset, len);
                    break;
            }

            return false;
        }
    }

    private static async Task CompleteStandaloneAsync(WorkflowTransactionContext context, WorkflowVisitDocument document,
        AllocationOutcomeReceipt receipt, DurableTypedResult? result, CancellationToken cancellationToken)
    {
        if (document.Visit.Intent.Node == "batch")
            await WorkflowBatchGroup.SettleAsync(context, document, receipt.Outcome.Kind, result?.Value, cancellationToken);
        var phase = receipt.Outcome.Kind == AllocationOutcomeKind.ReviewRequired ? DispatchPhase.AwaitingReview : DispatchPhase.Completed;
        context.Documents.Store(document with { Visit = document.Visit with { Phase = phase, LastOutcomeRevision = receipt.Revision } });
    }

    private readonly record struct PendingOutcome(
        DurableOutcomeWriter Owner,
        DispatchAddress Address,
        Guid WorkId,
        AllocationOutcome Outcome,
        DurableTypedResult? Result,
        OutcomeWrite Write,
        WorkflowEffectIntent? Effect,
        InferenceCompletion? Inference,
        RecoveryEpoch? RecoveryFence,
        WorkflowVisitDocument? Visit)
    {
        internal Task<OutcomeResult> StageAsync(WorkflowTransactionContext context, CancellationToken token) =>
            this.Owner.WriteInTransactionAsync(context, this.Address, this.WorkId, this.Outcome, this.Result, this.Write, token,
                this.Effect, this.Inference, this.RecoveryFence, preloadedVisit: this.Visit);
    }

    private Task<OutcomeResult> WriteAsync(
        DispatchAddress address, Guid workId, AllocationOutcome outcome, DurableTypedResult? result,
        OutcomeWrite write,
        CancellationToken cancellationToken, WorkflowEffectIntent? effect = null, InferenceCompletion? inference = null,
        bool batchLeaseCompletion = false, RecoveryEpoch? recoveryFence = null, Guid? fastLeaseId = null,
        WorkflowVisitDocument? preloadedVisit = null)
    {
        ArgumentNullException.ThrowIfNull(address);
        ArgumentNullException.ThrowIfNull(outcome);
        ArgumentOutOfRangeException.ThrowIfEqual(workId, Guid.Empty);

        var pending = new PendingOutcome(this, address, workId, outcome, result, write, effect, inference, recoveryFence, preloadedVisit);
        if (batchLeaseCompletion && transactions.CompletionBatch is { } batch)
        {
            Func<WorkflowTransactionContext, CancellationToken, Task<OutcomeResult>> stage = pending.StageAsync;
            FastBatchLeaseCompletion? fastCompletion = fastLeaseId is { } validLease && effect is null && inference is null && recoveryFence is null
                ? new FastBatchLeaseCompletion(this, address, workId, validLease, outcome, result, stage, preloadedVisit)
                : null;
            return DurableExecutionTelemetry.ObserveOutcomeAsync(
                batch.SubmitAsync(transactions, address, stage, cancellationToken, fastCompletion));
        }

        return DurableExecutionTelemetry.ObserveOutcomeAsync(transactions.ExecuteScopedAsync(
            ExecutionTransaction.Outcome, address.InvocationId, null, new RecoveryScope(address.Tenant, address.Scope),
            pending, static (state, context, ct) => state.StageAsync(context, ct), cancellationToken));
    }

    private async Task<OutcomeResult> WriteInTransactionAsync(
        WorkflowTransactionContext context, DispatchAddress address, Guid workId, AllocationOutcome outcome,
        DurableTypedResult? result, OutcomeWrite write,
        CancellationToken cancellationToken, WorkflowEffectIntent? effect = null, InferenceCompletion? inference = null,
        RecoveryEpoch? recoveryFence = null, bool refill = true, WorkflowVisitDocument? preloadedVisit = null)
    {
        if (recoveryFence is not null && outcome.Kind == AllocationOutcomeKind.Succeeded && context.PermitEpoch != recoveryFence)
        {
            outcome = new(AllocationOutcomeKind.ReviewRequired, Reason: "The isolated result was accepted under a different recovery epoch.");
            result = null;
            effect = null;
            inference = null;
        }

        var observed = await allocator.ObserveVisitAsync(
            context.Transaction,
            address.Tenant,
            address.Scope,
            address.InvocationId,
            cancellationToken);
        if (observed is null || observed.VisitGeneration != address.Generation || observed.WorkId != workId)
        {
            return new OutcomeResult(OutcomeStatus.UnknownWork);
        }

        var document = await context.Documents.LoadAsync<WorkflowVisitDocument>(address.InvocationId, cancellationToken);
        if (document is null && preloadedVisit?.Id == address.InvocationId)
        {
            document = preloadedVisit;
        }

        if (document?.Visit.Intent.Address != address || document.Visit.WorkId != workId)
        {
            return new OutcomeResult(OutcomeStatus.UnknownWork);
        }

        var intent = document.Visit.Intent;
        if (outcome.Kind == AllocationOutcomeKind.Succeeded && inference is null &&
            this.RequiresInference(document))
        {
            return new(OutcomeStatus.Conflict);
        }

        WorkerInferenceProvenance? provenance = null;
        if (inference is not null)
        {
            provenance = await inference.VerifyAsync(context, intent, cancellationToken);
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

        bool hasResult = this.ValidateAndDigestResult(intent, outcome, result, out string? resultDigest);
        var staged = outcome with { ResultReference = resultDigest };
        long activeGeneration = observed.ActiveGeneration;
        var committed = effect is null
            ? await this.WriteLockedAsync(context, address, workId, write, activeGeneration, staged, cancellationToken)
            : await this.CompleteEffectOutcomeAsync(context, address, activeGeneration, workId, staged, effect, write, cancellationToken);

        if (committed.Receipt?.Outcome.Kind != AllocationOutcomeKind.Succeeded)
        {
            hasResult = false;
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
            string proofDigest = Digest(artifact is null
                ? JsonSerializer.Serialize(provenance, DurableDefaultJsonContext.Default.WorkerInferenceProvenance)
                : JsonSerializer.Serialize(
                    new InferenceProofPayload(provenance, artifact, launchId),
                    DurableDefaultJsonContext.Default.InferenceProofPayload));
            if (committed.Status == OutcomeStatus.Duplicate)
            {
                var existing = await Supervisor.SqlSupervisorAndBatchStore.LoadInferenceEvidenceAsync(context, evidenceId, cancellationToken);
                return existing?.Address == address && existing.ActivationId == intent.Run.ActivationId &&
                    existing.Executable == intent.Executable && existing.Digest == proofDigest
                    ? committed
                    : new(OutcomeStatus.Conflict);
            }

            if (committed.Status == OutcomeStatus.Applied)
            {
                await Supervisor.SqlSupervisorAndBatchStore.InsertInferenceEvidenceAsync(
                    context,
                    new WorkflowInferenceEvidenceDocument(
                        evidenceId, address, intent.Run.ActivationId!, intent.Executable!, proofDigest, provenance)
                    {
                        Artifact = artifact,
                        IsolatedLaunchId = launchId,
                    },
                    cancellationToken);
                await context.ObserveWriteAsync("workflow-inference-evidence", cancellationToken);
            }
        }

        if (committed.Status != OutcomeStatus.Applied)
        {
            return committed;
        }

        if (hasResult && result is not null)
        {
            context.Documents.Insert(WorkflowResultDocument.ForResult(
                WorkflowResultDocument.Key(workId, receipt.Revision), address, intent.Run.ActivationId!,
                intent.ResultSchema, resultDigest!, result.Value));
            await context.ObserveWriteAsync("workflow-result", cancellationToken);
        }

        if (committed.Status == OutcomeStatus.Applied && observed.CurrentOutcome is null && observed.ActiveGeneration == address.Generation && transactions.CapacityWakes is { } wakes)
        {
            await wakes.NotifyAsync(context, document, workId, this.dispatcher, allocator, refill ? transactions.RefillSlot : null, cancellationToken);
        }

        if (document.Origin is not null)
        {
            await CompleteStandaloneAsync(context, document, receipt, result, cancellationToken);
            return committed;
        }

        return committed;
    }

    private bool RequiresInference(WorkflowVisitDocument visit)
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

        return activations?.Find(activationId) is not { } active
            || InferenceCompletion.RequiresEvidence(active.Manifest, intent.Job);
    }

    private async Task<OutcomeResult> CompleteEffectOutcomeAsync(
        WorkflowTransactionContext context, DispatchAddress address, long activeGeneration, Guid workId, AllocationOutcome outcome,
        WorkflowEffectIntent effect, OutcomeWrite write,
        CancellationToken cancellationToken)
    {
        const string savepoint = "outcome_effect_evidence";
        await context.Transaction.SaveAsync(savepoint, cancellationToken);
        var staged = await this.WriteLockedAsync(context, address, workId, write, activeGeneration, outcome, cancellationToken);
        if (staged.Receipt is not { } receipt || staged.Status is not (OutcomeStatus.Applied or OutcomeStatus.Duplicate))
        {
            return staged;
        }

        if (await WorkflowEffectJournal.BindSuccessfulOutcomeAsync(
            context, new(address, workId, receipt.Revision), effect, staged.Status, cancellationToken))
        {
            return staged;
        }

        await context.Transaction.RollbackAsync(savepoint, cancellationToken);
        return staged.Status == OutcomeStatus.Duplicate
            ? new OutcomeResult(OutcomeStatus.Conflict)
            : await this.WriteLockedAsync(context, address, workId, write, activeGeneration, new(AllocationOutcomeKind.ReviewRequired,
                Reason: "The activation's selected effect does not have an exact applied journal event."), cancellationToken);
    }

    private string? ValidateResult(DispatchIntent intent, AllocationOutcome outcome, DurableTypedResult? result) =>
        this.ValidateAndDigestResult(intent, outcome, result, out _) ? result!.Value.GetRawText() : null;

    private bool ValidateAndDigestResult(
        DispatchIntent intent,
        AllocationOutcome outcome,
        DurableTypedResult? result,
        out string? computedDigest)
    {
        computedDigest = null;
        if (outcome.Kind != AllocationOutcomeKind.Succeeded)
        {
            return result is not null || outcome.ResultReference is not null
                ? throw new ArgumentException("Only success can carry a typed result.", nameof(result))
                : false;
        }

        if (result is null || result.Value.ValueKind == JsonValueKind.Undefined ||
            result.Schema != intent.ResultSchema || intent.Run.ActivationId is null ||
            intent.Executable is not { } executable)
        {
            throw new ArgumentException("Success requires the activation's typed result.", nameof(result));
        }

        ReadOnlySpan<byte> rawUtf8 = JsonMarshal.GetRawUtf8Value(result.Value);
        if (!Utf8.IsValid(rawUtf8))
        {
            throw new DecoderFallbackException("Invalid UTF-8 byte sequence in workflow result payload.");
        }

        bool strictlyCanonical = false;
        if (rawUtf8.IndexOf((byte)'/') >= 0)
        {
            EnsureUniqueJsonProperties(rawUtf8, rentedMemory: default);
        }
        else
        {
            strictlyCanonical = true;
            _ = ValidateElementAndCheckCanonical(result.Value, depth: 1, ref strictlyCanonical);
        }

        computedDigest = ResolveResultDigest(rawUtf8, result.Value, outcome.ResultReference, strictlyCanonical);

        var batch = intent.Node == "batch" && transactions.DispatchRoutes?.BatchPolicyFor(intent.Run.GraphDigest, intent.Job) is not null;
        if (!(batch ? WorkflowBatchGroup.Accepts(result.Value, readers, result.Schema, executable.ResultReaderDigest)
            : readers.Accepts(result.Schema, executable.ResultReaderDigest, result.Value)))
        {
            throw new ArgumentException("The result does not match the activation's pinned result contract.", nameof(result));
        }

        return true;
    }

    private static string ResolveResultDigest(
        ReadOnlySpan<byte> rawUtf8,
        JsonElement value,
        string? resultReference,
        bool strictlyCanonical)
    {
        if (resultReference is not null)
        {
            if (!CanonicalJsonDigest.MatchesHex(rawUtf8, value, resultReference))
            {
                throw new ArgumentException("The result does not match the activation's pinned result contract.", nameof(value));
            }

            return resultReference;
        }

        return strictlyCanonical ? Utf8Sha256.HexLower(rawUtf8) : CanonicalJsonDigest.ComputeHex(value);
    }

    internal static void EnsureUniqueElementProperties(JsonElement element, int depth = 1)
    {
        bool ignored = false;
        _ = ValidateElementAndCheckCanonical(element, depth, ref ignored);
    }

    private static int ValidateElementAndCheckCanonical(JsonElement element, int depth, ref bool canonical)
    {
        switch (element.ValueKind)
        {
            case JsonValueKind.Object:
                return ValidateObjectProperties(element, depth, ref canonical);
            case JsonValueKind.Array:
                return ValidateArrayElements(element, depth, ref canonical);
            case JsonValueKind.String:
                ReadOnlySpan<byte> strRaw = JsonMarshal.GetRawUtf8Value(element);
                if (canonical && !IsUnescapedPrintableAsciiString(strRaw))
                {
                    canonical = false;
                }

                return strRaw.Length;
            case JsonValueKind.Number:
                ReadOnlySpan<byte> numRaw = JsonMarshal.GetRawUtf8Value(element);
                if (canonical && !IsStrictCanonicalInteger(numRaw))
                {
                    canonical = false;
                }

                return numRaw.Length;
            default:
                return JsonMarshal.GetRawUtf8Value(element).Length;
        }
    }

    private static int ValidateArrayElements(JsonElement array, int depth, ref bool canonical)
    {
        EnsureContainerDepth(depth);
        ReadOnlySpan<byte> arrayUtf8 = JsonMarshal.GetRawUtf8Value(array);
        EnsureNoTrailingComma(arrayUtf8);
        int expectedLength = 2;
        int count = 0;
        foreach (var item in array.EnumerateArray())
        {
            int itemLen = ValidateElementAndCheckCanonical(item, depth + 1, ref canonical);
            expectedLength += itemLen + (count > 0 ? 1 : 0);
            count++;
        }

        if (canonical && expectedLength != arrayUtf8.Length)
        {
            canonical = false;
        }

        return arrayUtf8.Length;
    }

    private static void EnsureContainerDepth(int depth)
    {
        if (depth > 64)
        {
            ThrowMaxDepthExceeded();
        }
    }

    private static void EnsureNoTrailingComma(ReadOnlySpan<byte> containerUtf8)
    {
        int idx = containerUtf8.Length - 2;
        while (idx >= 0 && containerUtf8[idx] is (byte)' ' or (byte)'\t' or (byte)'\r' or (byte)'\n')
        {
            idx--;
        }

        if (idx >= 0 && containerUtf8[idx] == (byte)',')
        {
            ThrowTrailingComma();
        }
    }

    private static int ValidateObjectProperties(JsonElement obj, int depth, ref bool canonical)
    {
        EnsureContainerDepth(depth);
        ReadOnlySpan<byte> objUtf8 = JsonMarshal.GetRawUtf8Value(obj);
        EnsureNoTrailingComma(objUtf8);
        Span<(int Offset, int Length)> seen = stackalloc (int Offset, int Length)[64];
        int count = 0;
        int expectedLength = 2;
        int prevOffset = 0;
        int prevLength = -1;
        ref byte objBase = ref MemoryMarshal.GetReference(objUtf8);

        foreach (var prop in obj.EnumerateObject())
        {
            ReadOnlySpan<byte> nameUtf8 = JsonMarshal.GetRawUtf8PropertyName(prop);
            int len = nameUtf8.Length;
            if (count >= seen.Length || nameUtf8.IndexOf((byte)'\\') >= 0)
            {
                canonical = false;
                ValidateObjectPropertiesWithSet(obj, depth);
                return objUtf8.Length;
            }

            nint rel = len == 0 ? 0 : Unsafe.ByteOffset(ref objBase, ref MemoryMarshal.GetReference(nameUtf8));
            if (len > 0 && (nuint)rel > (nuint)(objUtf8.Length - len))
            {
                canonical = false;
                ValidateObjectPropertiesWithSet(obj, depth);
                return objUtf8.Length;
            }

            int offset = (int)rel;
            if (ContainsSeenProperty(objUtf8, seen[..count], nameUtf8))
            {
                ThrowDuplicateJsonProperty();
            }

            if (canonical && !IsOrderedCanonicalKey(objUtf8, prevOffset, prevLength, nameUtf8))
            {
                canonical = false;
            }

            seen[count++] = (offset, len);
            prevOffset = offset;
            prevLength = len;

            int valueLen = ValidateElementAndCheckCanonical(prop.Value, depth + 1, ref canonical);
            expectedLength += len + 3 + valueLen + (count > 1 ? 1 : 0);
        }

        if (canonical && expectedLength != objUtf8.Length)
        {
            canonical = false;
        }

        return objUtf8.Length;
    }

    private static bool ContainsSeenProperty(
        ReadOnlySpan<byte> objUtf8,
        ReadOnlySpan<(int Offset, int Length)> seen,
        ReadOnlySpan<byte> nameUtf8)
    {
        int len = nameUtf8.Length;
        for (int i = 0; i < seen.Length; i++)
        {
            var prev = seen[i];
            if (prev.Length == len && (len == 0 || objUtf8.Slice(prev.Offset, len).SequenceEqual(nameUtf8)))
            {
                return true;
            }
        }

        return false;
    }

    private static bool IsOrderedCanonicalKey(
        ReadOnlySpan<byte> objUtf8,
        int prevOffset,
        int prevLength,
        ReadOnlySpan<byte> nameUtf8)
    {
        if (!IsUnescapedPrintableAscii(nameUtf8))
        {
            return false;
        }

        if (prevLength < 0)
        {
            return true;
        }

        ReadOnlySpan<byte> prevName = prevLength == 0 ? [] : objUtf8.Slice(prevOffset, prevLength);
        return prevName.SequenceCompareTo(nameUtf8) < 0;
    }

    private static bool IsUnescapedPrintableAsciiString(ReadOnlySpan<byte> quotedUtf8) =>
        quotedUtf8.Length >= 2
        && quotedUtf8[0] == (byte)'"'
        && quotedUtf8[^1] == (byte)'"'
        && IsUnescapedPrintableAscii(quotedUtf8.Slice(1, quotedUtf8.Length - 2));

    private static bool IsUnescapedPrintableAscii(ReadOnlySpan<byte> utf8)
    {
        for (int i = 0; i < utf8.Length; i++)
        {
            byte b = utf8[i];
            if (b < 0x20 || b > 0x7E || b == (byte)'\\' || b == (byte)'"')
            {
                return false;
            }
        }

        return true;
    }

    private static bool IsStrictCanonicalInteger(ReadOnlySpan<byte> raw)
    {
        if (raw.IsEmpty)
        {
            return false;
        }

        if (raw.Length == 1)
        {
            return raw[0] is >= (byte)'0' and <= (byte)'9';
        }

        int start = raw[0] == (byte)'-' ? 1 : 0;
        if (start >= raw.Length || raw[start] is < (byte)'1' or > (byte)'9')
        {
            return false;
        }

        for (int i = start + 1; i < raw.Length; i++)
        {
            if (raw[i] is < (byte)'0' or > (byte)'9')
            {
                return false;
            }
        }

        return true;
    }

    private static void ValidateObjectPropertiesWithSet(JsonElement obj, int depth)
    {
        var names = new HashSet<byte[]>(ByteArraySequenceComparer.Instance);
        bool ignored = false;
        foreach (var prop in obj.EnumerateObject())
        {
            ReadOnlySpan<byte> rawName = JsonMarshal.GetRawUtf8PropertyName(prop);
            if (rawName.IndexOf((byte)'\\') >= 0)
            {
                FallbackParseCheck(JsonMarshal.GetRawUtf8Value(obj), default);
                return;
            }

            if (!names.Add(rawName.ToArray()))
            {
                ThrowDuplicateJsonProperty();
            }

            var val = prop.Value;
            if (val.ValueKind is JsonValueKind.Object or JsonValueKind.Array)
            {
                _ = ValidateElementAndCheckCanonical(val, depth + 1, ref ignored);
            }
        }
    }

    private sealed class ByteArraySequenceComparer : IEqualityComparer<byte[]>
    {
        internal static readonly ByteArraySequenceComparer Instance = new();

        public bool Equals(byte[]? x, byte[]? y) =>
            ReferenceEquals(x, y) || (x is not null && y is not null && x.AsSpan().SequenceEqual(y));

        public int GetHashCode(byte[] obj)
        {
            var hash = default(HashCode);
            hash.AddBytes(obj);
            return hash.ToHashCode();
        }
    }

    internal static void ValidateNoDuplicateProperties(JsonElement element)
    {
        bool ignored = false;
        _ = ValidateElementAndCheckCanonical(element, depth: 1, ref ignored);
    }

    private static void FallbackParseCheck(ReadOnlySpan<byte> utf8, ReadOnlyMemory<byte> rentedMemory)
    {
        ReadOnlyMemory<byte> mem = rentedMemory.IsEmpty ? utf8.ToArray() : rentedMemory;
        using var checkedJson = JsonDocument.Parse(mem, new JsonDocumentOptions { AllowDuplicateProperties = false });
    }

    [DoesNotReturn]
    private static void ThrowDuplicateJsonProperty() =>
        throw new JsonException("Duplicate JSON object property names are not permitted.");

    [DoesNotReturn]
    private static void ThrowTrailingComma() =>
        throw new JsonException("Trailing commas are not permitted in RFC 8259 JSON.");

    [DoesNotReturn]
    private static void ThrowMaxDepthExceeded() =>
        throw new JsonException("The JSON value exceeds the maximum allowed depth of 64.");
}
