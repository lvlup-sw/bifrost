using System.Buffers;
using System.Collections.Immutable;
using System.Diagnostics.CodeAnalysis;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using System.Security.Cryptography;
using System.Text;
using System.Text.Json;

using Bifrost.Durable.Allocation;
using Bifrost.Durable.Workflow.Effects;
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
    private DurableCoordinator? fusedCoordinator;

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
            this.LeaseWrite(address, workId, leaseId),
            cancellationToken, batchLeaseCompletion: true, recoveryFence: recoveryFence, fastLeaseId: leaseId);

    internal Task<OutcomeResult> CompleteClaimedVisitAsync(
        ClaimedStepVisit claimed, AllocationOutcome outcome, DurableTypedResult? result,
        CancellationToken cancellationToken)
    {
        var claim = claimed.Claim;
        var allocatorClaim = claimed.AllocatorClaim;
        ArgumentOutOfRangeException.ThrowIfEqual(claim.LeaseId, Guid.Empty);
        return this.WriteAsync(claim.Address, claim.WorkId, outcome, result,
            this.LeaseWrite(allocatorClaim.Address, allocatorClaim.WorkId, allocatorClaim.LeaseId),
            cancellationToken, batchLeaseCompletion: true, fastLeaseId: claim.LeaseId, preloadedVisit: claimed.Document,
            carrier: claimed.Carrier);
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
            (context, token) => this.WriteInTransactionAsync(context, address, workId, outcome, result,
                this.LeaseWrite(address, workId, leaseId), token, refill: false),
            cancellationToken);
        return new(completed, commit.Then(() => _ = DurableExecutionTelemetry.ObserveOutcomeAsync(() => Task.FromResult(completed))));
    }

    private Func<WorkflowTransactionContext, long, AllocationOutcome, CancellationToken, Task<OutcomeResult>> LeaseWrite(
        DispatchAddress address, Guid workId, Guid leaseId) =>
        (context, activeGeneration, staged, cancellationToken) => allocator.CompleteLockedScopeAsync(
            context.Transaction, address, activeGeneration, workId, leaseId, staged, cancellationToken);

    internal Task<OutcomeResult> CompleteWithEffectAsync(
        DispatchAddress address, Guid workId, Guid leaseId, DurableTypedResult result, WorkflowEffectIntent effect,
        CancellationToken cancellationToken, RecoveryEpoch? recoveryFence = null) =>
        this.WriteAsync(address, workId, new AllocationOutcome(AllocationOutcomeKind.Succeeded), result,
            this.LeaseWrite(address, workId, leaseId),
            cancellationToken, effect, recoveryFence: recoveryFence);

    internal Task<OutcomeResult> CompleteInferenceAsync(
        InferenceCompletion inference, CancellationToken cancellationToken, WorkflowEffectIntent? effect = null,
        RecoveryEpoch? recoveryFence = null)
    {
        var admission = inference.Admission;
        return this.WriteAsync(admission.Address, admission.WorkId, new(AllocationOutcomeKind.Succeeded),
            new(admission.ResultSchema, inference.Candidate.Output),
            (context, activeGeneration, staged, cancellationToken) => allocator.CompleteLockedScopeAsync(
                context.Transaction, admission.Address, activeGeneration, admission.WorkId, admission.LeaseId, staged, cancellationToken),
            cancellationToken, effect, inference, recoveryFence: recoveryFence);
    }

    /// <summary>Records a revision-checked decision from an authorized operator.</summary>
    public Task<OutcomeResult> DecideAsync(
        DispatchAddress address, Guid workId, AllocationDecision decision, DurableTypedResult? result = null,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(decision);
        return this.WriteAsync(address, workId, decision.Outcome, result,
            (context, activeGeneration, staged, cancellationToken) => allocator.DecideLockedScopeAsync(
                context.Transaction, address, activeGeneration, workId, decision with { Outcome = staged }, cancellationToken),
            cancellationToken);
    }

    internal Task<OutcomeResult> DecideInTransactionAsync(
        WorkflowTransactionContext context, DispatchAddress address, Guid workId, AllocationDecision decision,
        DurableTypedResult? result, CancellationToken cancellationToken) =>
        this.WriteInTransactionAsync(context, address, workId, decision.Outcome, result,
            (current, activeGeneration, staged, cancellationToken) => allocator.DecideLockedScopeAsync(
                current.Transaction, address, activeGeneration, workId, decision with { Outcome = staged }, cancellationToken),
            cancellationToken);

    internal static string Digest(string value)
    {
        ArgumentNullException.ThrowIfNull(value);
        int maxBytes = Encoding.UTF8.GetMaxByteCount(value.Length);
        Span<byte> hash = stackalloc byte[SHA256.HashSizeInBytes];
        if (maxBytes <= 1024)
        {
            Span<byte> utf8 = stackalloc byte[maxBytes];
            int written = Encoding.UTF8.GetBytes(value, utf8);
            SHA256.HashData(utf8[..written], hash);
            return Convert.ToHexStringLower(hash);
        }

        byte[] rented = ArrayPool<byte>.Shared.Rent(maxBytes);
        try
        {
            int written = Encoding.UTF8.GetBytes(value, rented);
            SHA256.HashData(rented.AsSpan(0, written), hash);
            return Convert.ToHexStringLower(hash);
        }
        finally
        {
            ArrayPool<byte>.Shared.Return(rented);
        }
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
            anyToken = true;
            switch (reader.TokenType)
            {
                case JsonTokenType.StartObject:
                    if (depth >= scopeStarts.Length)
                    {
                        FallbackParseCheck(utf8, rentedMemory);
                        return;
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
                        return;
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
        }

        if (!anyToken)
        {
            FallbackParseCheck(utf8, rentedMemory);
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

    /// <remarks>A carried step completes its run's carrier allocator row while recording results and continuations under its own step identity.</remarks>
    private Task<OutcomeResult> WriteAsync(
        DispatchAddress address, Guid workId, AllocationOutcome outcome, DurableTypedResult? result,
        Func<WorkflowTransactionContext, long, AllocationOutcome, CancellationToken, Task<OutcomeResult>> write,
        CancellationToken cancellationToken, WorkflowEffectIntent? effect = null, InferenceCompletion? inference = null,
        bool batchLeaseCompletion = false, RecoveryEpoch? recoveryFence = null, Guid? fastLeaseId = null,
        WorkflowVisitDocument? preloadedVisit = null, AllocatorCarrier? carrier = null)
    {
        ArgumentNullException.ThrowIfNull(address);
        ArgumentNullException.ThrowIfNull(outcome);
        ArgumentOutOfRangeException.ThrowIfEqual(workId, Guid.Empty);

        Task<OutcomeResult> Stage(WorkflowTransactionContext context, CancellationToken cancellationToken) =>
            this.WriteInTransactionAsync(
                context,
                address,
                workId,
                outcome,
                result,
                write,
                cancellationToken,
                effect,
                inference,
                recoveryFence,
                preloadedVisit: preloadedVisit,
                carrier: carrier);

        if (batchLeaseCompletion && transactions.CompletionBatch is { } batch)
        {
            FastBatchLeaseCompletion? fastCompletion = fastLeaseId is { } validLease && effect is null && inference is null && recoveryFence is null
                ? new FastBatchLeaseCompletion(this, address, workId, validLease, outcome, result, Stage, preloadedVisit, carrier)
                : null;
            return DurableExecutionTelemetry.ObserveOutcomeAsync(
                () => batch.SubmitAsync(transactions, address, Stage, cancellationToken, fastCompletion));
        }

        return DurableExecutionTelemetry.ObserveOutcomeAsync(() => transactions.ExecuteScopedAsync(
            ExecutionTransaction.Outcome, address.InvocationId, null, new RecoveryScope(address.Tenant, address.Scope),
            Stage,
            cancellationToken));
    }

    private async Task<OutcomeResult> WriteInTransactionAsync(
        WorkflowTransactionContext context, DispatchAddress address, Guid workId, AllocationOutcome outcome,
        DurableTypedResult? result, Func<WorkflowTransactionContext, long, AllocationOutcome, CancellationToken, Task<OutcomeResult>> write,
        CancellationToken cancellationToken, WorkflowEffectIntent? effect = null, InferenceCompletion? inference = null,
        RecoveryEpoch? recoveryFence = null, bool refill = true, WorkflowVisitDocument? preloadedVisit = null,
        AllocatorCarrier? carrier = null)
    {
        if (recoveryFence is not null && outcome.Kind == AllocationOutcomeKind.Succeeded && context.PermitEpoch != recoveryFence)
        {
            outcome = new(AllocationOutcomeKind.ReviewRequired, Reason: "The isolated result was accepted under a different recovery epoch.");
            result = null;
            effect = null;
            inference = null;
        }

        var allocatorAddress = carrier is { } carrierRow ? address with { InvocationId = carrierRow.InvocationId } : address;
        Guid allocatorWorkId = carrier?.WorkId ?? workId;
        var observed = await allocator.ObserveVisitAsync(
            context.Transaction,
            allocatorAddress.Tenant,
            allocatorAddress.Scope,
            allocatorAddress.InvocationId,
            cancellationToken);
        if (observed is null || observed.VisitGeneration != address.Generation || observed.WorkId != allocatorWorkId)
        {
            return new OutcomeResult(OutcomeStatus.UnknownWork);
        }

        var storedDocument = await context.Documents.LoadAsync<WorkflowVisitDocument>(address.InvocationId, cancellationToken);
        var manual = storedDocument is null && transactions.EmbeddedKernel is { ManualDispatch: true } kernel
            ? await kernel.ReadSupervisedStepAsync(context.Transaction, address, workId, lockRun: true, cancellationToken)
            : null;
        var document = storedDocument ?? manual?.View;
        if (document is not null && carrier is null)
        {
            document = WorkflowActivationStore.ReconcileVisit(document, observed);
        }
        else if (document is null && preloadedVisit?.Id == address.InvocationId)
        {
            document = preloadedVisit;
        }

        if (document?.Visit.Intent.Address != address || document.Visit.WorkId != workId)
        {
            return new OutcomeResult(OutcomeStatus.UnknownWork);
        }

        var intent = document.Visit.Intent;
        if (outcome.Kind == AllocationOutcomeKind.Succeeded && inference is null &&
            await this.RequiresInferenceAsync(context, document, cancellationToken))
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
            ? await write(context, activeGeneration, staged, cancellationToken)
            : await CompleteEffectOutcomeAsync(context, address, activeGeneration, workId, staged, effect, write, cancellationToken);
        if (committed.Status == OutcomeStatus.Conflict && hasResult && outcome.ResultReference is null &&
            LegacyRawDigest(result!, resultDigest!) is { } legacyDigest)
        {
            var legacy = effect is null
                ? await write(context, activeGeneration, staged with { ResultReference = legacyDigest }, cancellationToken)
                : await CompleteEffectOutcomeAsync(context, address, activeGeneration, workId, staged with { ResultReference = legacyDigest }, effect, write, cancellationToken);
            if (legacy.Status == OutcomeStatus.Duplicate)
            {
                committed = legacy;
            }
        }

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
                intent.ResultSchema, receipt.Outcome.ResultReference!, result.Value));
            await context.ObserveWriteAsync("workflow-result", cancellationToken);
        }

        if (manual is not null)
        {
            var manualNotice = new OutcomeNotification(address, workId, receipt.Revision);
            await context.SendTracedAsync(new DurableOutcomeMessage(manualNotice));
            await context.ObserveWriteAsync("outcome-notice", cancellationToken);
            if (transactions.FastPathEnabled && transactions.EagerBridge?.CanEagerResume(intent.Run) == true)
            {
                context.StageEagerOutcomeResume(manualNotice);
            }

            return committed;
        }

        if (committed.Status == OutcomeStatus.Applied && observed.CurrentOutcome is null && observed.ActiveGeneration == address.Generation && transactions.CapacityWakes is { } wakes)
        {
            await wakes.NotifyAsync(context, document, allocatorWorkId, this.dispatcher, allocator, refill ? transactions.RefillSlot : null, cancellationToken);
        }

        if (document.Origin is not null)
        {
            await CompleteStandaloneAsync(context, document, receipt, result, cancellationToken);
            return committed;
        }

        var notice = new OutcomeNotification(address, workId, receipt.Revision);
        if ((carrier is not null ||
             (transactions.CanFuseWithObserver && transactions.EagerBridge?.CanFuseContinuation(intent.Run) == true)) &&
            this.TryGetFusedCoordinator() is { } coordinator)
        {
            ResidentContinuationSnapshot resident = default;
            bool hasResident = WorkflowActivationStore.TryTakeResidentContinuation(
                transactions.DocumentStore,
                address.InvocationId,
                out resident);
            bool reconstructedElided = !hasResident &&
                WorkflowActivationStore.TryConsumeReconstructedElidedVisit(
                    transactions.DocumentStore,
                    address.InvocationId);
            ImmutableArray<WorkflowVisitDocument> carryDeferred = hasResident && !resident.DeferredVisits.IsDefault
                ? resident.DeferredVisits
                : ImmutableArray<WorkflowVisitDocument>.Empty;
            bool currentVisitElided = storedDocument is null ||
                (hasResident && resident.CurrentVisitElided) ||
                reconstructedElided;
            if (currentVisitElided &&
                transactions.FastPathEnabled &&
                receipt.Outcome.Kind != AllocationOutcomeKind.ReviewRequired &&
                document.Origin is null &&
                document.ForkArm is null &&
                document.CompensationOf is null &&
                transactions.DirectStepHub?.IsDirectPool(document.Route.Pool) == true)
            {
                var completedCurrent = document with
                {
                    Visit = document.Visit with
                    {
                        Phase = DispatchPhase.Completed,
                        LastOutcomeRevision = Math.Max(document.Visit.LastOutcomeRevision, receipt.Revision),
                    },
                };
                carryDeferred = carryDeferred.Add(completedCurrent);
            }

            var verifiedOutcome = BuildVerifiedOutcome(notice, receipt, intent.ResultSchema, result);
            List<PendingDirectSuccessor>? singleCollector = transactions.FastPathEnabled && observed.CurrentOutcome is null
                ? []
                : null;
            context.BatchDirectLeaseCollector = singleCollector;
            try
            {
                await coordinator.ResumeInOutcomeTransactionAsync(
                    context,
                    document,
                    activeGeneration,
                    notice,
                    receipt,
                    verifiedOutcome,
                    cancellationToken,
                    priorDeferredVisits: carryDeferred);
            }
            finally
            {
                context.BatchDirectLeaseCollector = null;
            }

            if (singleCollector is { Count: > 0 })
            {
                var freed = new Dictionary<(string Pool, string Tenant), int>
                {
                    [(document.Route.Pool, address.Tenant)] = 1,
                };
                await coordinator.FlushDirectLeaseBatchAsync(context, singleCollector, freed, cancellationToken);
            }

            return committed;
        }

        await context.SendTracedAsync(new DurableOutcomeMessage(notice));
        await context.ObserveWriteAsync("outcome-notice", cancellationToken);
        if (transactions.FastPathEnabled && transactions.EagerBridge?.CanEagerResume(intent.Run) == true)
        {
            context.StageEagerOutcomeResume(notice);
        }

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
            return InferenceCompletion.RequiresEvidence(active.Manifest, intent.Job);
        }

        var saved = await context.Documents.LoadAsync<WorkflowRunDocument>(
            WorkflowRunDocument.Key(intent.Run), cancellationToken);
        if (saved?.Run != intent.Run)
        {
            return true;
        }

        string? manifestJson = await WorkflowActivationStore.ReadManifestJsonAsync(
            context.Documents,
            saved,
            activations,
            cancellationToken);
        return manifestJson is null || InferenceCompletion.RequiresEvidence(manifestJson, intent.Job);
    }

    private static async Task<OutcomeResult> CompleteEffectOutcomeAsync(
        WorkflowTransactionContext context, DispatchAddress address, long activeGeneration, Guid workId, AllocationOutcome outcome,
        WorkflowEffectIntent effect, Func<WorkflowTransactionContext, long, AllocationOutcome, CancellationToken, Task<OutcomeResult>> write,
        CancellationToken cancellationToken)
    {
        const string savepoint = "outcome_effect_evidence";
        await context.Transaction.SaveAsync(savepoint, cancellationToken);
        var staged = await write(context, activeGeneration, outcome, cancellationToken);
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
            : await write(context, activeGeneration, new(AllocationOutcomeKind.ReviewRequired,
                Reason: "The activation's selected effect does not have an exact applied journal event."), cancellationToken);
    }

    /// <summary>
    /// Returns the raw-byte digest of a result when it differs from the canonical digest. A success recorded before the
    /// canonical digest carries the raw digest in its receipt, so an exact retry of that success is matched against it.
    /// </summary>
    private static string? LegacyRawDigest(DurableTypedResult result, string canonicalDigest)
    {
        string raw = CanonicalJsonDigest.ComputeRawUtf8Hex(JsonMarshal.GetRawUtf8Value(result.Value));
        return string.Equals(raw, canonicalDigest, StringComparison.Ordinal) ? null : raw;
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
        if (rawUtf8.IndexOf((byte)'/') >= 0)
        {
            EnsureUniqueJsonProperties(rawUtf8, rentedMemory: default);
        }
        else
        {
            EnsureUniqueElementProperties(result.Value, depth: 1);
        }

        _ = StrictUtf8.GetCharCount(rawUtf8);
        string canonicalDigest = CanonicalJsonDigest.ComputeHex(result.Value);
        if (outcome.ResultReference is not null)
        {
            string rawDigest = CanonicalJsonDigest.ComputeRawUtf8Hex(rawUtf8);
            if (outcome.ResultReference != canonicalDigest && outcome.ResultReference != rawDigest)
            {
                throw new ArgumentException("The result does not match the activation's pinned result contract.", nameof(result));
            }

            computedDigest = outcome.ResultReference;
        }
        else
        {
            computedDigest = canonicalDigest;
        }

        var batch = intent.Node == "batch" && transactions.DispatchRoutes?.BatchPolicyFor(intent.Run.GraphDigest, intent.Job) is not null;
        if (!(batch ? WorkflowBatchGroup.Accepts(result.Value, readers, result.Schema, executable.ResultReaderDigest)
            : readers.Accepts(result.Schema, executable.ResultReaderDigest, result.Value)))
        {
            throw new ArgumentException("The result does not match the activation's pinned result contract.", nameof(result));
        }

        return true;
    }

    private static readonly UTF8Encoding StrictUtf8 = new(encoderShouldEmitUTF8Identifier: false, throwOnInvalidBytes: true);

    internal static void EnsureUniqueElementProperties(JsonElement element, int depth = 1)
    {
        if (depth > 64)
        {
            ThrowMaxDepthExceeded();
        }

        switch (element.ValueKind)
        {
            case JsonValueKind.Object:
                ValidateObjectProperties(element, depth);
                break;
            case JsonValueKind.Array:
                EnsureNoTrailingComma(JsonMarshal.GetRawUtf8Value(element));
                foreach (var item in element.EnumerateArray())
                {
                    if (item.ValueKind is JsonValueKind.Object or JsonValueKind.Array)
                    {
                        EnsureUniqueElementProperties(item, depth + 1);
                    }
                }

                break;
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

    private static void ValidateObjectProperties(JsonElement obj, int depth)
    {
        ReadOnlySpan<byte> objUtf8 = JsonMarshal.GetRawUtf8Value(obj);
        EnsureNoTrailingComma(objUtf8);
        Span<(int Offset, int Length)> seen = stackalloc (int Offset, int Length)[64];
        int count = 0;
        ref byte objBase = ref MemoryMarshal.GetReference(objUtf8);

        foreach (var prop in obj.EnumerateObject())
        {
            ReadOnlySpan<byte> nameUtf8 = JsonMarshal.GetRawUtf8PropertyName(prop);
            int len = nameUtf8.Length;
            if (count >= seen.Length || nameUtf8.IndexOf((byte)'\\') >= 0)
            {
                ValidateObjectPropertiesWithSet(obj, depth);
                return;
            }

            nint rel = len == 0 ? 0 : Unsafe.ByteOffset(ref objBase, ref MemoryMarshal.GetReference(nameUtf8));
            if (len > 0 && (nuint)rel > (nuint)(objUtf8.Length - len))
            {
                ValidateObjectPropertiesWithSet(obj, depth);
                return;
            }

            int offset = (int)rel;
            for (int i = 0; i < count; i++)
            {
                var prev = seen[i];
                if (prev.Length == len && (len == 0 || objUtf8.Slice(prev.Offset, len).SequenceEqual(nameUtf8)))
                {
                    ThrowDuplicateJsonProperty();
                }
            }

            seen[count++] = (offset, len);
        }

        foreach (var prop in obj.EnumerateObject())
        {
            var val = prop.Value;
            if (val.ValueKind is JsonValueKind.Object or JsonValueKind.Array)
            {
                EnsureUniqueElementProperties(val, depth + 1);
            }
        }
    }

    private static void ValidateObjectPropertiesWithSet(JsonElement obj, int depth)
    {
        var names = new HashSet<string>(StringComparer.Ordinal);
        foreach (var prop in obj.EnumerateObject())
        {
            if (!names.Add(prop.Name))
            {
                ThrowDuplicateJsonProperty();
            }

            var val = prop.Value;
            if (val.ValueKind is JsonValueKind.Object or JsonValueKind.Array)
            {
                EnsureUniqueElementProperties(val, depth + 1);
            }
        }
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
