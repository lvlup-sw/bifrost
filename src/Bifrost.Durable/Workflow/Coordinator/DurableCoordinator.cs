using System.Collections.Immutable;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using System.Text.Json;

using Bifrost.Buffers;
using Bifrost.Durable.Allocation;
using Bifrost.Execution;
using Bifrost.Execution.Continuation;
using Bifrost.Postgres;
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

/// <summary>Owns the saved lifecycle of a compiled durable workflow on the shared workflow kernel.</summary>
[Bifrost.Conventions.WorkflowVerb(
    "start",
    RequiredMember = nameof(StartAsync),
    TestBinding = "Bifrost.Durable.Tests.WorkflowCoordinatorTests")]
[Bifrost.Conventions.WorkflowVerb(
    "signal",
    RequiredMember = nameof(DeliverSignalAsync),
    TestBinding = "Bifrost.Durable.Tests.BatchedSignalIngressAndFoldTests")]
[Bifrost.Conventions.WorkflowVerb(
    "approve",
    RequiredMember = nameof(DecideApprovalAsync),
    TestBinding = "Bifrost.Durable.Tests.WorkflowCoordinatorTests")]
[Bifrost.Conventions.WorkflowVerb(
    "migrate-reviewed",
    RequiredMember = nameof(MigrateReviewedRunAsync),
    TestBinding = "Bifrost.Durable.Tests.WorkflowCoordinatorTests")]
[Bifrost.Conventions.WorkflowVerb(
    "abandon-reviewed",
    RequiredMember = nameof(AbandonReviewedRunAsync),
    TestBinding = "Bifrost.Durable.Tests.WorkflowCoordinatorTests")]
public sealed partial class DurableCoordinator(
    WorkflowTransactions transactions,
    PostgresAllocator allocator,
    WorkflowActivationCatalog activations,
    DurableDispatchRoutes routes,
    IDurableCompensationEvidence? compensationEvidence = null)
{
    internal const string ChildScopePrefix = "bifrost-child:";

    private static readonly ConditionalWeakTable<WorkflowTransitionTable, string[]> LoopKeysByTable = new();

    internal static Guid ChildCallId(WorkflowRunIdentity parent, long revision, string node)
    {
        var identity = FormattableString.Invariant($"bifrost-child-call-v1:{WorkflowRunDocument.Key(parent):N}:{revision}:{node}");
        return Utf8Sha256.DeterministicGuid(identity);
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

    private async Task<DispatchIntent?> StartAuthorizedAsync(
        WorkflowRunIdentity run, JsonElement initialState, WorkflowActivationInputs inputs, string? ingressActor,
        CancellationToken cancellationToken, WorkflowWorkClass? workClass = null)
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

        if (transactions.EmbeddedKernel is { } deferredKernel)
        {
            await deferredKernel.EnsureReadyAsync(cancellationToken);
        }

        if (transactions.EmbeddedKernel is not { IsReady: true } kernelService || !transactions.KernelPathEnabled)
        {
            throw new InvalidOperationException("The embedded workflow kernel is not started on this host.");
        }

        var id = WorkflowRunDocument.Key(run);
        return await DurableTracing.TraceWorkflowStartAsync(
            run.Workflow.Name,
            run.Workflow.Version,
            run.Generation,
            id,
            (owner: this, kernelService, id, run, initialState, inputs, ingressActor, workClass, cancellationToken),
            static args => args.owner.StartOnKernelAsync(args.kernelService, args.id, args.run, args.initialState,
                args.inputs, args.ingressActor, args.workClass, args.cancellationToken));
    }

    private async Task<DispatchIntent?> StartOnKernelAsync(
        EmbeddedWorkflowKernelService kernelService, Guid id, WorkflowRunIdentity run, JsonElement initialState,
        WorkflowActivationInputs inputs, string? ingressActor, WorkflowWorkClass? workClass, CancellationToken cancellationToken)
    {
        var (handled, firstIntent) = await this.TryStartCoordinatorOnKernelAsync(
            kernelService,
            id,
            run,
            initialState,
            inputs,
            ingressActor,
            workClass,
            cancellationToken);
        if (handled)
        {
            return firstIntent;
        }

        await using var connScope = await WorkflowConnectionScope.OpenAsync(transactions.DataSource, cancellationToken);
        var conn = connScope.Connection;
        await using var tx = await conn.BeginTransactionAsync(cancellationToken);
        var (existingFound, existingIntent) = await this.TryResolveExistingKernelCoordinatorStartAsync(
            conn,
            tx,
            run,
            initialState,
            inputs,
            cancellationToken);
        if (existingFound)
        {
            return existingIntent;
        }

        throw new WorkflowStartConflictException();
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
            if (stateAlreadyCloned)
            {
                CheckIngestedInput(execution.Bindings, table.StateSchema, state);
            }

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
            if (stateAlreadyCloned)
            {
                CheckIngestedInput(execution.Bindings, table.StateSchema, state);
            }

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
        CheckIngestedInput(execution.Bindings, table.StateSchema, resolved);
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

    internal static JsonElement ParseSingleJsonValue(string json)
    {
        ArgumentNullException.ThrowIfNull(json);
        Span<byte> scratch = stackalloc byte[512];
        using var buffer = Bifrost.Buffers.ValueByteBuffer.Acquire(scratch, System.Text.Encoding.UTF8.GetMaxByteCount(json.Length));
        int written = System.Text.Encoding.UTF8.GetBytes(json, buffer.RawSpan);
        return ParseSingleJsonValue(buffer.RawSpan[..written]);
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

    private static readonly ConditionalWeakTable<WorkflowTransitionTable, System.Collections.Concurrent.ConcurrentDictionary<string, WorkflowForkPlan?>> ForkPlans = new();

    internal static WorkflowForkPlan? FindCachedFork(WorkflowTransitionTable table, string node)
    {
        var plans = ForkPlans.GetValue(table, static _ => new System.Collections.Concurrent.ConcurrentDictionary<string, WorkflowForkPlan?>(StringComparer.Ordinal));
        return plans.TryGetValue(node, out var plan)
            ? plan
            : plans.GetOrAdd(node, static (key, source) => source.FindFork(key), table);
    }

    internal static JsonElement InvokeJoinMerge(
        IContinuationBindings bindings,
        BindingReference merge,
        JsonElement seed,
        ImmutableArray<KernelForkArmOutcome> arms) =>
        TryInvokeJoinMerge(bindings, merge, seed, arms).Match(
            static merged => merged,
            static failure =>
            {
                failure.Throw();
                throw failure.Exception;
            });

    internal static WorkflowCodeOutcome<JsonElement> TryInvokeJoinMerge(
        IContinuationBindings bindings,
        BindingReference merge,
        JsonElement seed,
        ImmutableArray<KernelForkArmOutcome> arms)
    {
        int count = arms.Length;
        if (count <= 16)
        {
            InlineJoinArms16 inlineArms = default;
            Span<JoinArmOutcome> target = MemoryMarshal.CreateSpan(ref Unsafe.As<InlineJoinArms16, JoinArmOutcome>(ref inlineArms), count);
            FillJoinArms(arms, target);
            return WorkflowCodeGateway.TryInvokeJoin(bindings, merge, WorkflowStateValue.FromJson(seed), target, "join-merge");
        }

        using var rented = PooledArrayLease<JoinArmOutcome>.Rent(count);
        FillJoinArms(arms, rented.Span);
        return WorkflowCodeGateway.TryInvokeJoin(bindings, merge, WorkflowStateValue.FromJson(seed), rented.Span, "join-merge");
    }

    private static void FillJoinArms(ImmutableArray<KernelForkArmOutcome> source, Span<JoinArmOutcome> destination)
    {
        for (int i = 0; i < source.Length; i++)
        {
            var arm = source[i];
            destination[i] = new JoinArmOutcome(arm.Label, arm.Terminal ?? string.Empty, arm.State);
        }
    }

    [InlineArray(16)]
    private struct InlineJoinArms16
    {
        private JoinArmOutcome element0;
    }

    internal static string OutcomeName(EdgeKind outcome) => outcome switch
    {
        EdgeKind.Success or EdgeKind.Signaled => "succeeded",
        EdgeKind.Failure or EdgeKind.TimedOut => "failed",
        EdgeKind.Cancelled => "cancelled",
        EdgeKind.Superseded => "superseded",
        EdgeKind.ReviewRequired => "reviewRequired",
        _ => throw new InvalidOperationException("The fork received a non-outcome edge."),
    };
}

internal readonly record struct KernelForkArmOutcome(string Label, JsonElement State, string? Terminal);
