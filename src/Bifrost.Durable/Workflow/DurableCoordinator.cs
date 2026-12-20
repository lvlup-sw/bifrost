using System.Buffers;
using System.Collections.Immutable;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using System.Security.Cryptography;
using System.Text;
using System.Text.Json;

using Bifrost.Contracts;

using Bifrost.Durable.Allocation;
using Bifrost.Durable.Workflow.Recovery;
using Bifrost.Execution;
using Bifrost.Execution.Continuation;
using Bifrost.Services;
using Bifrost.Services.Compilation;

namespace Bifrost.Durable.Workflow;

/// <summary>An existing workflow generation owns a different immutable start request.</summary>
public sealed class WorkflowStartConflictException : InvalidOperationException
{
    internal WorkflowStartConflictException()
        : base("This workflow generation already has different immutable input.")
    {
    }
}

// A typed start whose first visit cannot be admitted is refused rather than born into an overload review case.
internal sealed class WorkflowStartOverloadedException()
    : InvalidOperationException("The workflow's first visit is over its route's pending limit.");

/// <summary>Owns the saved lifecycle of a compiled durable workflow.</summary>
public sealed partial class DurableCoordinator(
    WorkflowTransactions transactions,
    PostgresAllocator allocator,
    WorkflowActivationCatalog activations,
    DurableDispatchRoutes routes,
    IDurableCompensationEvidence? compensationEvidence = null)
{
    private const int MaxVerifiedResultCacheEntries = 256;
    private static readonly JsonDocumentOptions StrictOutcomeJsonOptions = new() { AllowDuplicateProperties = false };
    private static readonly ConditionalWeakTable<WorkflowTransitionTable, string[]> LoopKeysByTable = new();
    private static readonly System.Collections.Concurrent.ConcurrentDictionary<(string Digest, string Json), JsonElement> VerifiedResults = new();

    [ThreadStatic]
    private static (string? Digest, string? Json, JsonElement Element, bool Initialized) mruVerifiedResult;

    internal static void CacheVerifiedResult(string digest, string json, JsonElement value)
    {
        if (json.Length > 16_384)
        {
            return;
        }

        var cloned = value.Clone();
        if (VerifiedResults.Count >= MaxVerifiedResultCacheEntries)
        {
            VerifiedResults.Clear();
        }

        VerifiedResults.TryAdd((digest, json), cloned);
        mruVerifiedResult = (digest, json, cloned, true);
    }

    /// <summary>Persists the first cursor and admission intent for an activated workflow.</summary>
    public Task<DispatchIntent?> StartAsync(
        WorkflowRunIdentity run, JsonElement initialState, WorkflowActivationInputs inputs,
        CancellationToken cancellationToken = default)
        => this.StartAuthorizedAsync(run, initialState, inputs, null, cancellationToken);

    /// <summary>Persists the first cursor of a workflow whose visits all carry the caller's work class.</summary>
    /// <remarks>Within a tenant's turn, interactive runs are granted ahead of batch runs in pools that order by work class.</remarks>
    public Task<DispatchIntent?> StartAsync(
        WorkflowRunIdentity run, JsonElement initialState, WorkflowActivationInputs inputs, WorkflowWorkClass workClass,
        CancellationToken cancellationToken = default)
    {
        if (!Enum.IsDefined(workClass))
        {
            throw new ArgumentOutOfRangeException(nameof(workClass));
        }

        return this.StartAuthorizedAsync(run, initialState, inputs, null, cancellationToken, workClass);
    }

    /// <summary>Starts a workflow under the original principal authenticated by the ingress host.</summary>
    public Task<DispatchIntent?> StartAuthenticatedAsync(
        RemoteJobPrincipal principal, WorkflowRunIdentity run, JsonElement initialState, WorkflowActivationInputs inputs,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(principal);
        ArgumentNullException.ThrowIfNull(run);
        ArgumentException.ThrowIfNullOrWhiteSpace(principal.ActorId);
        if (principal.TenantId != run.Tenant || principal.ActorId.Length > 256)
        {
            throw new UnauthorizedAccessException("The workflow ingress identity is outside the admitted tenant or actor scope.");
        }

        return this.StartAuthorizedAsync(run, initialState, inputs, principal.ActorId, cancellationToken);
    }

    /// <summary>Starts or replays the authenticated workflow and returns its exact first job when issued in that workflow scope.</summary>
    public async Task<JobRequestV1?> IssueWorkflowJobAsync(
        RemoteJobPrincipal principal, WorkflowRunIdentity run, JsonElement initialState, WorkflowActivationInputs inputs,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(principal);
        ArgumentNullException.ThrowIfNull(run);
        ArgumentException.ThrowIfNullOrWhiteSpace(principal.ActorId);
        if (principal.TenantId != run.Tenant || principal.ActorId.Length > 256)
        {
            throw new UnauthorizedAccessException("The workflow ingress identity is outside the admitted tenant or actor scope.");
        }

        var intent = await this.StartAuthorizedAsync(run, initialState, inputs, principal.ActorId, cancellationToken);
        if (intent is null || intent.Run with { ActivationId = run.ActivationId } != run)
        {
            return null;
        }

        var payload = ParseSingleJsonValue(intent.InputBytes.AsSpan());
        return new JobRequestV1(1, new JobKeyV1(activations.Current.Manifest.Service, intent.Job.Name, intent.Job.Version),
            intent.Run.Tenant, intent.InvocationId.ToString("N"), intent.OperationKey, intent.Run.Generation,
            intent.InputSchema, payload, intent.AdmissionDeadline);
    }

    private Task<DispatchIntent?> StartAuthorizedAsync(
        WorkflowRunIdentity run, JsonElement initialState, WorkflowActivationInputs inputs, string? ingressActor,
        CancellationToken cancellationToken, WorkflowWorkClass? workClass = null, string? partition = null)
    {
        ArgumentNullException.ThrowIfNull(run);
        ArgumentNullException.ThrowIfNull(inputs);
        ArgumentException.ThrowIfNullOrWhiteSpace(run.Scope);
        if (run.Scope.StartsWith(ChildScopePrefix, StringComparison.Ordinal) || run.Scope.StartsWith("standalone-", StringComparison.Ordinal))
        {
            throw new ArgumentException("The requested scope is reserved for carrier-issued work.", nameof(run));
        }

        if (initialState.ValueKind == JsonValueKind.Undefined)
        {
            throw new ArgumentException("Supply the initial workflow state.", nameof(initialState));
        }

        var id = WorkflowRunDocument.Key(run);
        if (transactions.EmbeddedKernel is { IsReady: true } kernelService &&
            transactions.KernelPathEnabled)
        {
            return DurableTracing.TraceWorkflowStartAsync(
                run.Workflow.Name,
                run.Workflow.Version,
                run.Generation,
                id,
                async () =>
                {
                    var (handled, firstIntent) = await this.TryStartCoordinatorOnKernelAsync(
                        kernelService,
                        id,
                        run,
                        initialState,
                        inputs,
                        ingressActor,
                        workClass,
                        partition,
                        cancellationToken);
                    if (handled)
                    {
                        return firstIntent;
                    }

                    return await transactions.ExecuteScopedAsync(
                        ExecutionTransaction.Request,
                        id,
                        null,
                        new RecoveryScope(run.Tenant, run.Scope),
                        (context, ct) => this.StartCoreAsync(context, id, run, initialState, inputs, ingressActor, ct, workClass: workClass, partition: partition),
                        cancellationToken);
                });
        }

        return DurableTracing.TraceWorkflowStartAsync(
            run.Workflow.Name,
            run.Workflow.Version,
            run.Generation,
            id,
            () => transactions.ExecuteScopedAsync(
                ExecutionTransaction.Request, id, null, new RecoveryScope(run.Tenant, run.Scope),
                (context, ct) => this.StartCoreAsync(context, id, run, initialState, inputs, ingressActor, ct, workClass: workClass, partition: partition), cancellationToken));
    }

    /// <summary>Advances the currently linked visit from its exact committed outcome.</summary>
    public Task<ContinuationDecision> ResumeAsync(
        OutcomeNotification notice, DurableMessageEnvelope? incoming = null, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(notice);
        if (notice.Address is not { InvocationId: var invocation } || invocation == Guid.Empty ||
            notice.WorkId == Guid.Empty || notice.Revision <= 0)
        {
            return Task.FromResult(new ContinuationDecision(ContinuationDisposition.Reconcile, Reason: "Invalid outcome identity."));
        }

        return DurableTracing.TraceWorkflowResumeAsync(
            notice,
            incoming,
            () => transactions.ExecuteScopedAsync(
                ExecutionTransaction.Resume, invocation, incoming, new RecoveryScope(notice.Address.Tenant, notice.Address.Scope),
                (context, ct) => this.ResumeCoreAsync(context, notice, ct), cancellationToken));
    }

    private string? ServiceOf(WorkflowRunDocument run) =>
        run.Run.ActivationId is { } activationId && activations.Find(activationId) is { } activation
            ? activation.Manifest.Service
            : activations.Current.Manifest.Service;

    // All writers acquire the allocator's generation lock before loading mutable documents.
    // A repeat with the same identity, state and inputs is a duplicate whoever sends it: the first start's actor and
    // work class stay on the run, and a different actor is recorded in the run history.
    private async Task<DispatchIntent?> StartCoreAsync(
        WorkflowTransactionContext context, Guid id, WorkflowRunIdentity requested, JsonElement initialState,
        WorkflowActivationInputs inputs, string? ingressActor, CancellationToken cancellationToken, WorkflowProducerOrigin? origin = null,
        GenerationAdvanceResult? approvedGeneration = null, WorkflowWorkClass? workClass = null, bool skipExistingRunCheck = false, string? partition = null)
    {
        var advance = approvedGeneration ?? await allocator.AdvanceGenerationAsync(context.Transaction, requested.Tenant, requested.Scope, requested.Generation,
            cancellationToken);
        var existing = skipExistingRunCheck ? null : await context.Documents.LoadAsync<WorkflowRunDocument>(id, cancellationToken);
        if (existing is not null)
        {
            if (existing.Partition != partition || existing.Run with { ActivationId = requested.ActivationId } != requested ||
                (requested.ActivationId is not null && existing.Run.ActivationId != requested.ActivationId) ||
                !await WorkflowActivationStore.MatchesInitialStateAsync(
                    context.Documents, existing, initialState, cancellationToken, ServiceOf(existing)) ||
                existing.Inputs != inputs)
            {
                throw new WorkflowStartConflictException();
            }

            if (existing.IngressActor != ingressActor)
            {
                context.Record(existing.Run, "StartRepeated", existing.NextNode ?? string.Empty,
                    await DatabaseNowAsync(context, cancellationToken), id, detail: ingressActor);
            }

            return existing.FirstInvocation is { } first
                ? (await context.Documents.LoadAsync<WorkflowVisitDocument>(first, cancellationToken))?.Visit.Intent
                    ?? throw new InvalidOperationException("The first dispatch of the workflow generation is missing.")
                : null;
        }

        if (!skipExistingRunCheck)
        {
            var (kernelFound, kernelFirstIntent) = await this.TryResolveExistingKernelCoordinatorStartAsync(
                context, requested, initialState, inputs, partition, cancellationToken);
            if (kernelFound)
            {
                return kernelFirstIntent;
            }
        }

        if (!advance.Active)
        {
            return null;
        }

        if (partition is not null)
        {
            await AcquirePartitionAsync(context, requested.Tenant, partition, id, cancellationToken);
        }

        if (requested.Generation > 1)
        {
            await EmbeddedWorkflowKernelStore.SupersedeKernelRunsInScopeAsync(
                transactions.DataSource,
                context.Transaction,
                requested.Tenant,
                requested.Scope,
                requested.Generation,
                transactions.DocumentStore.Options.DatabaseSchemaName,
                cancellationToken);
        }

        if (inputs.ExecutionDeadline is { } cutoff && (cutoff.Offset != TimeSpan.Zero ||
            cutoff <= await DatabaseNowAsync(context, cancellationToken)))
            throw new ArgumentException("The execution cutoff must be a future UTC instant.", nameof(inputs));

        var activation = activations.Current;
        if (activation.Manifest.GraphDigest != requested.GraphDigest ||
            (requested.ActivationId is not null && requested.ActivationId != activation.Manifest.Identity))
        {
            throw new InvalidOperationException("Only the current executable activation can start a workflow generation.");
        }

        var run = requested with { ActivationId = activation.Manifest.Identity };
        await WorkflowActivationStore.EnsureActivationRecordedAsync(
            context,
            transactions.DataSource,
            transactions.DocumentStore,
            activation.Manifest,
            cancellationToken);
        var execution = this.GetExecution(activation, run, inputs, ingressActor: ingressActor, workClass: workClass);
        var cursor = ResolveCursor(execution, execution.Table.Entry, initialState, ImmutableDictionary<string, int>.Empty);
        var entry = await this.EnterCursorAsync(context, execution, run, 1, cursor, null, null, inputs.CapturedAt, cancellationToken);
        var started = new WorkflowRunDocument(id, run, inputs, string.Empty, string.Empty,
            entry.Cursor.State, 1, entry.FirstIntent?.InvocationId, entry.SingleIntent?.InvocationId, entry.Cursor.Node,
            entry.CursorId, entry.Cursor.Iterations)
        {
            IngressActor = ingressActor,
            Partition = partition,
            ProducerOrigin = origin,
            WorkClass = workClass,
            TerminalOutcome = entry.Cursor.Node is null ? EdgeKind.Success : null,
        };
        if (origin is null)
        {
            context.Documents.Insert(new WorkflowRunSeedDocument(id, run, initialState.Clone()));
        }

        context.Documents.Insert(started);
        await context.ObserveWriteAsync("workflow-run", cancellationToken);
        await this.StageTerminalAsync(context, execution, entry, started, cancellationToken);

        foreach (var retired in advance.Superseded)
        {
            var prior = await context.Documents.LoadAsync<WorkflowVisitDocument>(retired.InvocationId, cancellationToken);
            if (prior?.Visit.Intent.Address is not { } address || address.Tenant != run.Tenant || address.Scope != run.Scope ||
                address.Generation >= run.Generation || prior.Visit.WorkId != retired.WorkId)
            {
                throw new InvalidOperationException("The retired allocation does not have its original workflow visit link.");
            }

            context.Documents.Store(prior with
            {
                Visit = prior.Visit with { Phase = DispatchPhase.Superseded, LastOutcomeRevision = retired.Revision },
                WakeAt = null,
            });
            await context.SendTracedAsync(new DurableOutcomeMessage(new(address, retired.WorkId, retired.Revision)));
            await context.ObserveWriteAsync("superseded-notice", cancellationToken);
        }

        return entry.FirstIntent;
    }

    private async Task<ContinuationDecision> ResumeCoreAsync(
        WorkflowTransactionContext context, OutcomeNotification notice, CancellationToken cancellationToken)
    {
        var address = notice.Address;
        var observed = await allocator.ObserveVisitAsync(context.Transaction, address.Tenant, address.Scope, address.InvocationId,
            cancellationToken);
        if (observed is null || observed.VisitGeneration != address.Generation || observed.WorkId != notice.WorkId)
        {
            return Reconcile("The outcome does not identify this workflow visit.");
        }

        if (observed.ActiveGeneration > address.Generation)
        {
            return new(ContinuationDisposition.Superseded);
        }

        if (observed.CurrentOutcome is not { } receipt || receipt.Revision < notice.Revision)
        {
            return Reconcile("No exact committed outcome exists for the visit.");
        }

        if (receipt.Revision > notice.Revision)
        {
            return new(ContinuationDisposition.Ignored);
        }

        if (transactions.EmbeddedKernel is { ManualDispatch: true } kernel &&
            await EmbeddedWorkflowKernelStore.ReadManualIntentAsync(context.Transaction, address, cancellationToken) is { } carrier)
        {
            if (await kernel.ReadSupervisedStepAsync(context.Transaction, address, notice.WorkId, lockRun: true, cancellationToken) is not { } step ||
                !kernel.TryGetPoolKernel(carrier.Pool, out var pool))
            {
                return new(ContinuationDisposition.Ignored);
            }

            var committed = await ReadOutcomeAsync(context, step.Payload.Intent, notice, receipt, cancellationToken);
            if (committed is null)
            {
                return Reconcile("The committed success result could not be verified.");
            }

            var planned = PlanCommittedKernelOutcome(activations, routes, step.Payload, committed, receipt.Outcome, receipt.RecordedAt, out var selected);
            if (planned is null || selected?.Mutation is not { } mutation)
            {
                return selected ?? Reconcile("The current activation could not plan the carrier outcome.");
            }

            var header = await EmbeddedWorkflowKernelStore.TryReadKernelRunAsync(
                transactions.DataSource, context.Transaction.Connection!, context.Transaction, address.Tenant, step.Run.WorkflowName,
                step.Run.WorkflowVersion, address.Scope, cancellationToken);
            var origin = header?.Origin is { } stored
                ? JsonSerializer.Serialize(stored, DurableDefaultJsonContext.Default.EmbeddedKernelRunOrigin)
                : null;
            var applied = await EmbeddedWorkflowKernelStore.CommitManualOutcomeAsync(
                context, transactions, activations, routes, pool, step.Run, step.ExpectedRevision, origin, planned, receipt.RecordedAt, cancellationToken);
            return applied.Applied
                ? selected with { Mutation = mutation with { NextIntent = applied.FirstIntent } }
                : Reconcile("The run changed before the outcome could commit.");
        }

        var document = await context.Documents.LoadAsync<WorkflowVisitDocument>(address.InvocationId, cancellationToken)
            ?? (await WorkflowActivationStore.TryReconstructDirectVisitAsync(
                transactions.DataSource,
                context.Transaction,
                context.Documents,
                transactions.DocumentStore.Options.DatabaseSchemaName,
                address,
                notice.WorkId,
                activations,
                routes,
                cancellationToken)).Visit;
        if (document is not null)
        {
            var preloadedRun = await WorkflowActivationStore.LoadRunWithCursorAsync(
                context,
                transactions.DataSource,
                transactions.DocumentStore,
                WorkflowRunDocument.Key(document.Visit.Intent.Run),
                cancellationToken);
            document = WorkflowActivationStore.ReconcileVisit(document, observed, preloadedRun);
            if (document.Visit.Intent.Address != address || document.Visit.WorkId != notice.WorkId)
            {
                return Reconcile("No matching workflow document is linked to the allocation.");
            }

            var visit = document.Visit;
            var run = preloadedRun;
            if (run is null || run.Run != visit.Intent.Run)
            {
                return Reconcile("The workflow generation is missing or does not match the visit.");
            }

            if (notice.Revision <= visit.LastOutcomeRevision || visit.Phase == DispatchPhase.Completed)
            {
                return new(ContinuationDisposition.Ignored);
            }

            var execution = this.RestoreExecution(run, receipt.RecordedAt);
            var outcome = await ReadOutcomeAsync(context, visit.Intent, notice, receipt, cancellationToken);
            if (outcome is null)
            {
                await DurableWorkflowDocuments.OpenCaseAsync(context, address, notice.Revision, "missing-or-invalid-result",
                    receipt.RecordedAt, cancellationToken);
                return Reconcile("The committed success result could not be verified.");
            }

            if (document.CompensationOf is { } compTarget)
            {
                return await this.ResumeCompensationVisitAsync(
                    context, run, document, execution, compTarget, outcome, receipt, cancellationToken);
            }

            if (document.ForkArm is { } arm)
            {
                return await this.ResumeForkArmAsync(context, run, document, execution, arm, outcome, receipt, cancellationToken);
            }

            if (run.CurrentInvocation != address.InvocationId || run.CursorId != visit.Intent.CursorId || run.NextNode != visit.Intent.Node)
            {
                return Reconcile("The saved cursor is no longer bound to this visit.");
            }

            var decision = execution.Planner.Plan(notice,
                new ContinuationObservation(run.Revision, observed.ActiveGeneration, visit, run.State, receipt.Revision, outcome));
            if (decision.Mutation is not { } mutation)
            {
                return decision;
            }

            var applied = await this.StageContinuationAsync(context, run, document, execution, mutation, outcome, receipt.RecordedAt, cancellationToken);
            return decision with { Mutation = applied };
        }

        return Reconcile("No matching workflow document is linked to the allocation.");
    }

    private static async Task<CommittedDispatchOutcome?> ReadOutcomeAsync(
        WorkflowTransactionContext context, DispatchIntent intent, OutcomeNotification notice,
        AllocationOutcomeReceipt receipt, CancellationToken cancellationToken)
    {
        var outcome = receipt.Outcome;
        if (outcome.Kind == AllocationOutcomeKind.Succeeded)
        {
            var record = await context.Documents.LoadAsync<WorkflowResultDocument>(
                WorkflowResultDocument.Key(notice.WorkId, receipt.Revision), cancellationToken);
            if (record is null || record.Address != notice.Address || record.ActivationId != intent.Run.ActivationId ||
                record.Schema != intent.ResultSchema || record.Digest != outcome.ResultReference)
            {
                return null;
            }

            if (record.Payload is { ValueKind: not JsonValueKind.Undefined } payloadElement && string.IsNullOrEmpty(record.Json))
            {
                return CanonicalJsonDigest.MatchesHex(payloadElement, record.Digest)
                    ? new(notice, EdgeKind.Success, record.Schema, payloadElement.Clone())
                    : null;
            }

            var mru = mruVerifiedResult;
            if (mru.Initialized &&
                string.Equals(mru.Digest, record.Digest, StringComparison.Ordinal) &&
                string.Equals(mru.Json, record.Json, StringComparison.Ordinal))
            {
                return new(notice, EdgeKind.Success, record.Schema, mru.Element);
            }

            if (VerifiedResults.TryGetValue((record.Digest, record.Json), out var cachedPayload))
            {
                mruVerifiedResult = (record.Digest, record.Json, cachedPayload, true);
                return new(notice, EdgeKind.Success, record.Schema, cachedPayload);
            }

            byte[] rented = ArrayPool<byte>.Shared.Rent(Encoding.UTF8.GetMaxByteCount(record.Json.Length));
            try
            {
                int byteCount = Encoding.UTF8.GetBytes(record.Json.AsSpan(), rented);
                Span<byte> digestBytes = stackalloc byte[32];
                SHA256.HashData(rented.AsSpan(0, byteCount), digestBytes);
                if (!MatchesLowercaseHex(digestBytes, record.Digest))
                {
                    return null;
                }

                try
                {
                    using var payload = JsonDocument.Parse(rented.AsMemory(0, byteCount), StrictOutcomeJsonOptions);
                    var cloned = payload.RootElement.Clone();
                    if (record.Json.Length <= 16_384)
                    {
                        if (VerifiedResults.Count >= MaxVerifiedResultCacheEntries)
                        {
                            VerifiedResults.Clear();
                        }

                        VerifiedResults.TryAdd((record.Digest, record.Json), cloned);
                        mruVerifiedResult = (record.Digest, record.Json, cloned, true);
                    }

                    return new(notice, EdgeKind.Success, record.Schema, cloned);
                }
                catch (JsonException)
                {
                    return null;
                }
            }
            finally
            {
                ArrayPool<byte>.Shared.Return(rented);
            }
        }

        var edge = outcome.Kind switch
        {
            AllocationOutcomeKind.Failed => EdgeKind.Failure,
            AllocationOutcomeKind.Cancelled => EdgeKind.Cancelled,
            AllocationOutcomeKind.Superseded => EdgeKind.Superseded,
            AllocationOutcomeKind.ReviewRequired => EdgeKind.ReviewRequired,
            _ => throw new InvalidOperationException("The allocation outcome is unrecognized."),
        };
        return new(notice, edge, Detail: outcome.Reason);
    }

    private async Task<ContinuationMutation> StageContinuationAsync(
        WorkflowTransactionContext context, WorkflowRunDocument run, WorkflowVisitDocument document, CoordinatorExecution execution,
        ContinuationMutation mutation, CommittedDispatchOutcome outcome, DateTimeOffset recordedAt, CancellationToken cancellationToken)
    {
        bool awaitingReview = mutation.After.Phase == DispatchPhase.AwaitingReview;
        if (!awaitingReview)
        {
            run = await this.TryRecordCompletedVisitAsync(
                context, run, document, execution, outcome, outcome.Notification.Revision, cancellationToken);
        }

        if (!awaitingReview && outcome.Kind == EdgeKind.Failure && mutation.NextNode is null && HasPendingCompensations(run))
        {
            context.Documents.Store(document with { Visit = mutation.After });
            var rollback = new WorkflowRollbackState(
                Guid.NewGuid(),
                outcome.Detail ?? outcome.FailureCode ?? "unhandled-dispatch-failure",
                Actor: null,
                FinalOutcome: EdgeKind.Failure);
            var (unwound, compIntent) = await this.AdvanceRollbackAsync(
                context,
                run with
                {
                    State = mutation.State,
                    Revision = checked(run.Revision + 1),
                    Rollback = rollback,
                },
                execution,
                recordedAt,
                cancellationToken,
                lastTerminalInvocation: document.Id);
            return mutation with
            {
                State = unwound.State,
                NextNode = unwound.NextNode,
                NextCursorId = unwound.CursorId,
                NextIntent = compIntent,
            };
        }

        var cursor = awaitingReview
            ? new Cursor(run.NextNode, mutation.State, run.LoopIterations)
            : ResolveCursor(execution, mutation.NextNode, mutation.State, run.LoopIterations, stateAlreadyCloned: true);
        var entry = awaitingReview
            ? new CursorEntry(cursor, run.CursorId)
            : await this.EnterCursorAsync(context, execution, run.Run, checked(run.Revision + 1), cursor, mutation.NextCursorId, mutation.NextIntent,
                recordedAt, cancellationToken);

        bool skipCompletedVisitRewrite = transactions.FastPathEnabled &&
            !awaitingReview &&
            mutation.After.Phase == DispatchPhase.Completed &&
            document.Origin is null &&
            document.ForkArm is null &&
            document.CompensationOf is null &&
            transactions.DirectStepHub?.IsDirectPool(document.Route.Pool) == true;
        if (!skipCompletedVisitRewrite)
        {
            context.Documents.Store(document with { Visit = mutation.After });
        }

        var advanced = run with
        {
            State = entry.Cursor.State,
            Revision = checked(run.Revision + 1),
            CurrentInvocation = awaitingReview ? run.CurrentInvocation : entry.SingleIntent?.InvocationId,
            NextNode = entry.Cursor.Node,
            CursorId = entry.CursorId,
            LoopIterations = entry.Cursor.Iterations,
            TerminalOutcome = !awaitingReview && entry.Cursor.Node is null ? outcome.Kind : null,
            LastTerminalInvocation = !awaitingReview && entry.Cursor.Node is null ? document.Id : null,
        };
        context.Documents.Store(advanced);

        await StoreTerminalChildAsync(context, advanced, recordedAt, cancellationToken);
        await context.ObserveWriteAsync("workflow-continuation", cancellationToken);
        await this.StageTerminalAsync(context, execution, entry, advanced, cancellationToken,
            dispatch: outcome.Notification);

        return mutation with
        {
            State = entry.Cursor.State,
            NextNode = awaitingReview ? null : entry.Cursor.Node,
            NextCursorId = awaitingReview ? null : entry.CursorId,
            NextIntent = entry.SingleIntent,
        };
    }

    private bool ServesBatch(WorkflowTransactionContext context, string pool) =>
        context.BatchDispatch && routes.GetBatchLimits(pool) is not null;

    private async Task StoreIntentAsync(
        WorkflowTransactionContext context, CoordinatorExecution execution, DispatchIntent intent, DateTimeOffset recordedAt,
        CancellationToken cancellationToken, WorkflowForkArmAddress? arm = null, bool continuation = true)
    {
        var visit = routes.CreateVisit(intent, arm, workClass: execution.WorkClass);
        if (continuation && visit.Route.Limits.ContinuationBurst > 0) visit = visit with { IsContinuation = true };
        var route = visit.Route;
        if (context.BatchDirectLeaseCollector is { } collector &&
            transactions.FastPathEnabled &&
            !route.Limits.FirstInFirstOut &&
            transactions.DirectStepHub is { } hub &&
            hub.TryGetDirectLeaseDuration(visit, out var directLeaseDuration))
        {
            collector.Add(new PendingDirectSuccessor(visit, recordedAt, directLeaseDuration));
            return;
        }

        var outcome = await allocator.RecordWorkflowIntentAsync(context.Transaction, DurableDispatchRoutes.Request(visit),
            route.Pending, route.Priority, route.Limits, cancellationToken, adoptExisting: false, sharePool: this.ServesBatch(context, route.Pool));
        await this.StageWorkflowVisitAsync(context, visit, outcome, recordedAt, cancellationToken);
    }

    // In a batch-dispatch host the batch grant serves a recorded visit when the pool is pulsed. One timer at the
    // admission deadline still opens the review case if the visit is never granted, and because it is marked as a
    // capacity retry a per-visit fallback grant may serve the visit too. Such a visit skips eager admission: its recorder
    // holds the pool row FOR KEY SHARE, and two recorders upgrading to the grant's FOR UPDATE would deadlock.
    private async Task StageWorkflowVisitAsync(
        WorkflowTransactionContext context, WorkflowVisitDocument document, IntentStatus outcome,
        DateTimeOffset recordedAt, CancellationToken cancellationToken)
    {
        if (outcome is IntentStatus.Conflict or IntentStatus.PendingOverloaded)
        {
            bool overloaded = outcome == IntentStatus.PendingOverloaded;
            if (overloaded && context.RefuseOverloadedVisits)
            {
                throw new WorkflowStartOverloadedException();
            }

            context.Documents.Insert(document with
            {
                Visit = document.Visit with { Phase = DispatchPhase.AwaitingReview },
                PendingOverloaded = overloaded,
            });
            await DurableWorkflowDocuments.OpenCaseAsync(context, document.Visit.Intent.Address, 0,
                overloaded ? "pending-admission-overloaded" : "operation-key-collision", recordedAt, cancellationToken);
            return;
        }

        if (outcome != IntentStatus.Recorded)
        {
            throw new InvalidOperationException("A new workflow visit needs a fresh allocator intent under its active generation.");
        }

        var reservedVisit = document with { PendingReserved = true };
        bool batch = this.ServesBatch(context, reservedVisit.Route.Pool);
        if (!batch && transactions.FastPathEnabled &&
            transactions.EagerBridge is { } bridge &&
            bridge.CanEagerAdmit(reservedVisit))
        {
            var request = DurableDispatchRoutes.Request(reservedVisit);
            var now = transactions.Clock.GetUtcNow();
            if (request.Deadline > now && request.LatestExternalAdmission >= now)
            {
                var admission = await allocator.AdmitRecordedWorkflowIntentAsync(
                    context.Transaction,
                    request,
                    reservedVisit.Route.Limits,
                    cancellationToken,
                    releaseOnFailure: false);
                if (admission.Status == AdmissionStatus.Accepted && admission.Receipt is { } receipt)
                {
                    context.Documents.Insert(reservedVisit.LinkReceipt(receipt) with
                    {
                        WakeAt = null,
                        WakeToken = null,
                        CapacityRetry = false,
                    });
                    context.StageCommittedAdmission(admission);
                    return;
                }
            }
        }

        if (batch)
        {
            var due = reservedVisit.Visit.Intent.AdmissionDeadline;
            var token = Guid.NewGuid();
            context.Documents.Insert(reservedVisit with { WakeAt = due, WakeToken = token, CapacityRetry = true });
            context.StagePoolWake(reservedVisit.Route.Pool);
            return;
        }

        context.Documents.Insert(reservedVisit);
        context.StagePoolWake(reservedVisit.Route.Pool);
        await context.SendTracedAsync(new DurableAdmissionMessage(document.Visit.Intent.Address));
        await context.ObserveWriteAsync("admission-wake", cancellationToken);
    }

    private CoordinatorExecution RestoreExecution(WorkflowRunDocument run, DateTimeOffset recordedAt)
    {
        var plan = DurableActivationExecutionCache.Restore(activations, run, recordedAt);
        return new CoordinatorExecution(plan.Table, plan.Planner, plan.Bindings, plan.Activation, plan.Inputs, plan.IngressActor, run.WorkClass);
    }

    private CoordinatorExecution GetExecution(
        WorkflowActivation activation, WorkflowRunIdentity run, WorkflowActivationInputs inputs,
        DateTimeOffset? recordedAt = null, string? ingressActor = null, WorkflowWorkClass? workClass = null)
    {
        var plan = DurableActivationExecutionCache.ResolveCurrent(activations, activation, run, inputs, recordedAt, ingressActor);
        return new CoordinatorExecution(plan.Table, plan.Planner, plan.Bindings, plan.Activation, plan.Inputs, plan.IngressActor, workClass);
    }

    private static DispatchIntent? Prepare(
        CoordinatorExecution execution, WorkflowRunIdentity run, Cursor cursor, Guid? cursorId) =>
        cursor.Node is { } node && cursorId is { } id && execution.Table.Nodes[node].Kind == NodeKind.Dispatch
            ? execution.Planner.Prepare(run, node, id, cursor.State)
            : null;

    /// <summary>
    /// Moves a cursor over the nodes that need no host work, with the one planner of the workflow
    /// (<see cref="WorkflowPlanner.Walk"/>). This method only changes the form of the cursor: the node key becomes a slot
    /// index, and the loop counters become an array by loop slot. It decides nothing itself.
    /// </summary>
    /// <remarks>
    /// A node that is not a step, a branch or a loop is a boundary, so the planner is not called for it. The result has
    /// its own copy of the state unless <paramref name="stateAlreadyCloned"/> is true and no step ran. A loop that the
    /// walk left has no counter in the result, and a loop that the walk did not reach keeps its counter.
    /// </remarks>
    /// <exception cref="KeyNotFoundException">The node is not in the workflow.</exception>
    private static Cursor ResolveCursor(
        CoordinatorExecution execution, string? node, JsonElement state, ImmutableDictionary<string, int> iterations,
        bool stateAlreadyCloned = false)
    {
        var table = execution.Table;
        if (node is null)
        {
            return new Cursor(null, stateAlreadyCloned ? state : state.Clone(), iterations);
        }

        if (!table.TryGetNodeIndex(node, out int index))
        {
            _ = table.Nodes[node];
            throw new KeyNotFoundException($"The node '{node}' is not in the workflow.");
        }

        var kind = table.SlotAt(index).Definition.Kind;
        if (kind is not (NodeKind.Step or NodeKind.Branch or NodeKind.Loop))
        {
            return kind == NodeKind.End
                ? new Cursor(null, stateAlreadyCloned ? state : state.Clone(), iterations, End: node)
                : new Cursor(node, stateAlreadyCloned ? state : state.Clone(), iterations);
        }

        string[] loopKeys = LoopKeys(table);
        int[] counters = loopKeys.Length == 0 ? [] : new int[loopKeys.Length];
        if (!iterations.IsEmpty)
        {
            for (int slot = 0; slot < loopKeys.Length; slot++)
            {
                counters[slot] = iterations.GetValueOrDefault(loopKeys[slot]);
            }
        }

        var planner = execution.Walker;
        var cursor = new PlanCursor(index, state, counters);
        while (planner.Walk(ref cursor))
        {
        }

        for (int slot = 0; slot < loopKeys.Length; slot++)
        {
            int count = counters[slot];
            if (count != iterations.GetValueOrDefault(loopKeys[slot]))
            {
                iterations = count == 0 ? iterations.Remove(loopKeys[slot]) : iterations.SetItem(loopKeys[slot], count);
            }
        }

        JsonElement resolved = stateAlreadyCloned || !SharesDocument(cursor.State, state) ? cursor.State : cursor.State.Clone();
        if (cursor.Node < 0)
        {
            return new Cursor(null, resolved, iterations);
        }

        ref readonly var boundary = ref table.SlotAt(cursor.Node);
        return boundary.Definition.Kind == NodeKind.End
            ? new Cursor(null, resolved, iterations, End: boundary.Key)
            : new Cursor(boundary.Key, resolved, iterations);
    }

    /// <summary>Gives the key of the loop node of each loop slot of a workflow. The array is built once for each table.</summary>
    private static string[] LoopKeys(WorkflowTransitionTable table) =>
        LoopKeysByTable.GetValue(table, static source =>
        {
            if (source.LoopCount == 0)
            {
                return [];
            }

            string[] keys = new string[source.LoopCount];
            for (int index = 0; index < source.NodeCount; index++)
            {
                ref readonly var slot = ref source.SlotAt(index);
                if (slot.Definition.Kind == NodeKind.Loop && (uint)slot.LoopSlotIndex < (uint)keys.Length)
                {
                    keys[slot.LoopSlotIndex] = slot.Key;
                }
            }

            return keys;
        });

    /// <summary>Tells whether two elements read the same bytes, so that no step made a new state between them.</summary>
    private static bool SharesDocument(JsonElement left, JsonElement right)
    {
        var a = JsonMarshal.GetRawUtf8Value(left);
        var b = JsonMarshal.GetRawUtf8Value(right);
        return a.Length == b.Length && Unsafe.AreSame(ref MemoryMarshal.GetReference(a), ref MemoryMarshal.GetReference(b));
    }

    internal static JsonElement ParseSingleJsonValue(ReadOnlySpan<byte> utf8Json)
    {
        var reader = new Utf8JsonReader(utf8Json);
        var element = JsonElement.ParseValue(ref reader);
        if (reader.Read())
        {
            throw new JsonException("Unexpected trailing JSON content.");
        }

        return element;
    }

    private static bool MatchesLowercaseHex(ReadOnlySpan<byte> hash, string expectedHex)
    {
        if (expectedHex.Length != hash.Length * 2)
        {
            return false;
        }

        const string hexAlphabet = "0123456789abcdef";
        for (int i = 0; i < hash.Length; i++)
        {
            byte value = hash[i];
            if (expectedHex[i * 2] != hexAlphabet[value >> 4]
                || expectedHex[(i * 2) + 1] != hexAlphabet[value & 0xF])
            {
                return false;
            }
        }

        return true;
    }

    private static ContinuationDecision Reconcile(string reason) => new(ContinuationDisposition.Reconcile, Reason: reason);

    internal sealed record CoordinatorExecution(
        WorkflowTransitionTable Table,
        DurableActivationExecutionCache.BoundContinuationPlanner Planner,
        IContinuationBindings Bindings,
        WorkflowActivation Activation,
        WorkflowActivationInputs Inputs,
        string? IngressActor,
        WorkflowWorkClass? WorkClass = null)
    {
        private WorkflowPlanner? walker;

        /// <summary>Gets the one planner of the workflow, on the functions of this run. It is made at the first walk.</summary>
        internal WorkflowPlanner Walker => this.walker ??= new WorkflowPlanner(this.Table, this.Bindings);
    }

    private sealed record Cursor(string? Node, JsonElement State, ImmutableDictionary<string, int> Iterations, string? End = null);
}
