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

        var id = DurableWorkflowRunReader.Key(run);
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
                        async (context, ct) =>
                        {
                            var replay = await this.TryResolveExistingKernelCoordinatorStartAsync(
                                context, run, initialState, inputs, partition, ct);
                            if (replay.Found)
                            {
                                return replay.FirstIntent;
                            }

                            if (run.GraphDigest != activations.Current.Manifest.GraphDigest ||
                                (run.ActivationId is not null && run.ActivationId != activations.Current.Manifest.Identity))
                            {
                                throw new InvalidOperationException("The workflow activation is unavailable.");
                            }

                            throw new WorkflowStartOverloadedException();
                        },
                        cancellationToken);
                });
        }

        throw new InvalidOperationException("A ready kernel is required for workflow admission.");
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
            async () =>
            {
                DispatchIntent? buffered = null;
                var result = await transactions.ExecuteScopedAsync(
                    ExecutionTransaction.Resume, invocation, incoming, new RecoveryScope(notice.Address.Tenant, notice.Address.Scope),
                    (context, ct) => this.ResumeCoreAsync(context, notice, intent => buffered = intent, ct), cancellationToken);
                return buffered is not null && result.Mutation is { } mutation
                    ? result with { Mutation = mutation with { NextIntent = buffered } }
                    : result;
            });
    }

    internal async Task<ContinuationDecision> ResumeCoreAsync(
        WorkflowTransactionContext context, OutcomeNotification notice, Action<DispatchIntent> onDispatch, CancellationToken cancellationToken)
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

        if (transactions.EmbeddedKernel is { IsReady: true } kernel &&
            (kernel.AcceptsManualAdmission || receipt.Outcome.Kind == AllocationOutcomeKind.Cancelled) &&
            await EmbeddedWorkflowKernelStore.ReadManualIntentAsync(context.Transaction, address, cancellationToken) is { } carrier)
        {
            if (await kernel.ReadSupervisedStepAsync(context.Transaction, address, notice.WorkId, lockRun: true, cancellationToken, requireActivation: true) is not { } step ||
                !kernel.TryGetPoolKernel(carrier.Pool, out var pool))
            {
                return new(ContinuationDisposition.Ignored);
            }

            var committed = await ReadOutcomeAsync(context.Documents, step.Payload.Intent, notice, receipt, cancellationToken);
            if (committed is null)
            {
                return Reconcile("The committed success result could not be verified.");
            }

            var payload = step.Payload;
            ContinuationDecision? decision = null;
            bool draining = payload.CompensationStaged is null &&
                await EmbeddedWorkflowKernelStore.IsQuiescingArmAsync(context.Transaction, payload.RunIdentity, cancellationToken);
            var planned = payload.CompensationStaged is null
                ? PlanCommittedKernelOutcome(activations, routes, payload, committed, receipt.Outcome, receipt.RecordedAt, out decision, draining)
                : null;
            if (payload.CompensationStaged is not null ||
                planned is { IsSettled: true, Status: "Failed" } &&
                activations.FindPinned(payload.RunIdentity.ActivationId, payload.RunIdentity.GraphDigest)?.FindWorkflow(payload.RunIdentity.Workflow)
                    is { } table && table.Nodes.Values.Any(node => node.Compensation is not null))
            {
                var rollback = await EmbeddedWorkflowKernelStore.CompleteManualRollbackAsync(
                    context, transactions, activations, routes, kernel, pool, step, committed, receipt.Outcome, receipt.RecordedAt, cancellationToken);
                if (rollback is not null)
                {
                    if (!rollback.Applied)
                    {
                        return Reconcile("The rollback cursor changed before the outcome could commit.");
                    }

                    var next = rollback.FirstIntent;
                    var before = step.View.Visit;
                    return new(ContinuationDisposition.Selected, new(before,
                        before with { Phase = DispatchPhase.Completed, LastOutcomeRevision = receipt.Revision },
                        payload.State, next?.Node, next?.CursorId, next));
                }
            }

            if (planned is null || decision?.Mutation is not { } mutation)
            {
                return decision ?? Reconcile("The current activation could not plan the carrier outcome.");
            }

            if (mutation.After.Phase == DispatchPhase.AwaitingReview)
            {
                if (receipt.Outcome.Kind == AllocationOutcomeKind.ReviewRequired &&
                    !JsonElement.DeepEquals(payload.State, mutation.State) &&
                    !await EmbeddedWorkflowKernelStore.RecordManualReviewAsync(
                        context, payload.RunIdentity, step.ExpectedRevision, notice, mutation.State, cancellationToken))
                {
                    return new(ContinuationDisposition.Ignored);
                }

                return decision;
            }

            if (receipt.Outcome.Kind == AllocationOutcomeKind.Succeeded &&
                activations.FindPinned(payload.RunIdentity.ActivationId, payload.RunIdentity.GraphDigest)?.FindWorkflow(payload.RunIdentity.Workflow)
                    is { } completedTable &&
                completedTable.Nodes.TryGetValue(payload.Intent.Node, out var completedNode) && completedNode.Compensation is not null &&
                await EmbeddedWorkflowKernelStore.ReadKernelLedgerEntryAsync(transactions.DataSource,
                    new ScopedCompensationEvidenceProvider(transactions.Services), payload.RunIdentity, payload.Intent.Node,
                    payload.Intent.InvocationId, notice.WorkId, payload.EffectId, cancellationToken) is { } entry)
            {
                planned.Carry([entry]);
            }

            var header = await EmbeddedWorkflowKernelStore.TryReadKernelRunAsync(
                transactions.DataSource, context.Transaction.Connection!, context.Transaction, address.Tenant, step.Run.WorkflowName,
                step.Run.WorkflowVersion, address.Scope, cancellationToken);
            var origin = header?.Origin is { } stored
                ? JsonSerializer.Serialize(stored, DurableDefaultJsonContext.Default.EmbeddedKernelRunOrigin)
                : null;
            var applied = await EmbeddedWorkflowKernelStore.CommitManualOutcomeAsync(
                context, transactions, activations, routes, pool, step.Run, step.ExpectedRevision, origin, planned, receipt.RecordedAt, notice, onDispatch, cancellationToken);
            return applied.Applied
                ? decision with { Mutation = mutation with { NextIntent = applied.FirstIntent } }
                : Reconcile("The run changed before the outcome could commit.");
        }

        return new(ContinuationDisposition.Ignored);
    }

    internal static async Task<CommittedDispatchOutcome?> ReadOutcomeAsync(
        DurableRecordSession documents, DispatchIntent intent, OutcomeNotification notice,
        AllocationOutcomeReceipt receipt, CancellationToken cancellationToken)
    {
        var outcome = receipt.Outcome;
        if (outcome.Kind == AllocationOutcomeKind.Succeeded)
        {
            var record = await documents.LoadAsync<WorkflowResultDocument>(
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
