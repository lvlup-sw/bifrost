// -----------------------------------------------------------------------
// <copyright file="PortablePlan.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// -----------------------------------------------------------------------

using System.Buffers;
using System.Collections.Concurrent;
using System.Collections.Frozen;
using System.Collections.Immutable;
using System.Runtime.InteropServices;
using System.Text.Json;
using Bifrost.Collections;
using Bifrost.Execution.Continuation;
using Bifrost.Services;
using Bifrost.Services.Compilation;

namespace Bifrost.Execution.Portable;

/// <summary>
/// The functions of a format 4 program. Each function position of the program carries an expression, and this
/// class compiles each expression once into a flat program and evaluates it for the planner.
/// </summary>
/// <remarks>
/// A host gives an instance to <see cref="WorkflowPlanner"/> where a legacy catalog gives its generated delegates.
/// The planner stays the one walk. For the pure nodes of a walk it uses <see cref="PlanFor"/>, which finds the
/// program of a node by the integer slot of the node. Every other position goes through <see cref="Invoke"/>.
/// An instance is immutable after construction and serves every run of its program at the same time.
/// </remarks>
internal sealed class PortableFunctions : IContinuationBindings
{
    private static readonly string[] StateOnly = ["state"];

    private readonly Dictionary<string, PortableProgram> programs = new(StringComparer.Ordinal);
    private readonly Dictionary<string, PortableShape> schemas = new(StringComparer.Ordinal);
    private readonly Dictionary<WorkflowMigration, PortableProgram> migrations = [];
    private readonly ConcurrentDictionary<WorkflowTransitionTable, PortableWorkflowPlan> plans = new(ReferenceEqualityComparer.Instance);
    private readonly ConcurrentDictionary<WorkflowTransitionTable, PortableWorkflowCost> costs = new(ReferenceEqualityComparer.Instance);
    private readonly IContinuationBindings? host;
    private readonly CompiledService service;
    private readonly Func<string, string?>? sourcePrograms;
    private FrozenDictionary<VersionedKey, WorkflowPlanner>? planners;

    /// <summary>Compiles every expression of a program.</summary>
    /// <param name="service">A compiled format 4 service.</param>
    /// <param name="host">The functions of the host for a position that carries no expression, or null when the host has none.</param>
    /// <param name="sourcePrograms">Optional lookup returning canonical source program JSON by graph digest for cross-program migrations.</param>
    /// <exception cref="PortablePlanException">An expression is not in the contract, or it names an input that its position does not have.</exception>
    public PortableFunctions(CompiledService service, IContinuationBindings? host = null, Func<string, string?>? sourcePrograms = null)
    {
        ArgumentNullException.ThrowIfNull(service);
        this.host = host;
        this.service = service;
        this.sourcePrograms = sourcePrograms;
        var graph = service.Graph;
        foreach (var schema in graph.Schemas.IsDefault ? [] : graph.Schemas)
        {
            var shape = Bifrost.Buffers.DetachedJson.ParseElement(schema.Shape);
            this.schemas[schema.Id] = PortableShape.Read(shape);
        }

        foreach (var pool in graph.Pools)
        {
            this.Compile(pool.Tenant, false, null, "input");
            this.Compile(pool.FairnessKey, false, null, "input");
        }

        foreach (var schedule in graph.Schedules)
        {
            this.Compile(schedule.Input, false, null, "occurrence");
        }

        foreach (var workflow in graph.Workflows)
        {
            this.CompileWorkflow(workflow);
        }

        long bytes = 256;
        foreach (var program in this.programs.Values.Concat(this.migrations.Values))
        {
            bytes += program.EstimatedBytes;
        }

        foreach (var schema in graph.Schemas.IsDefault ? [] : graph.Schemas)
        {
            bytes += 64L + (schema.Shape.Length * 4L);
        }

        this.RetainedBytes = bytes;
    }

    /// <summary>Gets the counters of the evaluator.</summary>
    public PortableCounters Counters { get; } = new();

    /// <summary>
    /// Gets the bytes that the compiled programs and schemas hold, as an estimate. The cache of compiled programs
    /// charges this size against its limits.
    /// </summary>
    public long RetainedBytes { get; private set; }

    /// <summary>Gets a callback that sees each function before the evaluator runs it. A test uses it to record the order of evaluation.</summary>
    public Action<BindingReference>? Observer { get; init; }

    /// <summary>Tells whether a service is a format 4 program, whose function positions carry expressions.</summary>
    /// <param name="service">The compiled service.</param>
    /// <returns>True for format 4.</returns>
    public static bool IsPortable(CompiledService service) => service.Graph.FormatVersion == CanonicalGraphJson.PortableFormatVersion;

    /// <summary>Gives the functions that a host uses for a service: the evaluator for a format 4 program, or the functions of the host.</summary>
    /// <param name="service">The compiled service.</param>
    /// <param name="host">The functions of the host. A caller can give a prepared <see cref="PortableFunctions"/> here.</param>
    /// <returns>The functions for the planner.</returns>
    public static IContinuationBindings For(CompiledService service, IContinuationBindings host) =>
        host is PortableFunctions || !IsPortable(service) ? host : new PortableFunctions(service, host);

    /// <summary>Evaluates one function position.</summary>
    /// <param name="binding">The function. A function without an expression goes to the host.</param>
    /// <param name="arguments">The inputs in the order of the position, each in the wire shape that the contract gives it.</param>
    /// <returns>The result as JSON. It can be a part of an input.</returns>
    /// <exception cref="PortableEvaluationException">The expression gives no value for these inputs.</exception>
    public JsonElement Invoke(BindingReference binding, ReadOnlySpan<JsonElement> arguments)
    {
        ArgumentNullException.ThrowIfNull(binding);
        if (binding.Expression is null)
        {
            return this.host is { } functions
                ? functions.Invoke(binding, arguments)
                : throw new InvalidOperationException($"The function '{binding.Id}' has no expression, and the host has no function for it.");
        }

        var program = this.Program(binding);
        this.Observer?.Invoke(binding);
        using var rented = new RentedFrameScope(PortableFrame.Rent(
            this.Counters,
            arguments.Length > 0 ? arguments[0] : default,
            arguments.Length > 1 ? arguments[1] : default));
        return rented.Frame.Evaluate(program);
    }

    /// <inheritdoc />
    public WorkflowStateValue InvokeStateStep(BindingReference binding, in WorkflowStateValue state)
    {
        ArgumentNullException.ThrowIfNull(binding);
        if (binding.Expression is null)
        {
            return this.host is { } functions
                ? functions.InvokeStateStep(binding, in state)
                : throw new InvalidOperationException($"The function '{binding.Id}' has no expression, and the host has no function for it.");
        }

        var program = this.Program(binding);
        this.Observer?.Invoke(binding);
        using var rented = new RentedFrameScope(PortableFrame.Rent(this.Counters, this.MaterializeState(in state)));
        return WorkflowStateValue.FromJson(rented.Frame.Evaluate(program));
    }

    /// <inheritdoc />
    public bool InvokeGuard(BindingReference binding, in WorkflowStateValue state)
    {
        ArgumentNullException.ThrowIfNull(binding);
        if (binding.Expression is null)
        {
            return this.host is { } functions
                ? functions.InvokeGuard(binding, in state)
                : throw new InvalidOperationException($"The function '{binding.Id}' has no expression, and the host has no function for it.");
        }

        var program = this.Program(binding);
        this.Observer?.Invoke(binding);
        using var rented = new RentedFrameScope(PortableFrame.Rent(this.Counters, this.MaterializeState(in state)));
        return WorkflowCodeGateway.TestPortableGuard(rented.Frame, program, binding.Id).Match(
            static ok => ok,
            static failure =>
            {
                System.Runtime.ExceptionServices.ExceptionDispatchInfo.Capture(failure.Exception).Throw();
                return false;
            });
    }

    /// <inheritdoc />
    public DateTimeOffset InvokeInstant(BindingReference binding, in WorkflowStateValue state)
    {
        ArgumentNullException.ThrowIfNull(binding);
        if (binding.Expression is null)
        {
            return this.host is { } functions
                ? functions.InvokeInstant(binding, in state)
                : throw new InvalidOperationException($"The function '{binding.Id}' has no expression, and the host has no function for it.");
        }

        var program = this.Program(binding);
        this.Observer?.Invoke(binding);
        using var rented = new RentedFrameScope(PortableFrame.Rent(this.Counters, this.MaterializeState(in state)));
        return rented.Frame.Instant(program);
    }

    /// <inheritdoc />
    public OperationKey InvokeOperationKey(BindingReference binding, in WorkflowStateValue state)
    {
        ArgumentNullException.ThrowIfNull(binding);
        if (binding.Expression is null)
        {
            return this.host is { } functions
                ? functions.InvokeOperationKey(binding, in state)
                : throw new InvalidOperationException($"The function '{binding.Id}' has no expression, and the host has no function for it.");
        }

        JsonElement stateJson = this.MaterializeState(in state);
        var value = this.Invoke(binding, MemoryMarshal.CreateReadOnlySpan(ref stateJson, 1));
        return new OperationKey(value.GetString() ?? string.Empty);
    }

    /// <inheritdoc />
    public WorkflowStateValue InvokeJoin(BindingReference binding, in WorkflowStateValue seed, ReadOnlySpan<JoinArmOutcome> arms)
    {
        ArgumentNullException.ThrowIfNull(binding);
        if (binding.Expression is null)
        {
            return this.host is { } functions
                ? functions.InvokeJoin(binding, in seed, arms)
                : throw new InvalidOperationException($"The function '{binding.Id}' has no expression, and the host has no function for it.");
        }

        var program = this.Program(binding);
        this.Observer?.Invoke(binding);
        using var rented = new RentedFrameScope(PortableFrame.RentForJoin(this.Counters, this.MaterializeState(in seed), arms));
        return WorkflowStateValue.FromJson(rented.Frame.Evaluate(program));
    }

    /// <inheritdoc />
    public JsonElement MaterializeState(in WorkflowStateValue state)
    {
        if (state.HasJson)
        {
            return state.Json;
        }

        return this.host is { } functions
            ? functions.MaterializeState(in state)
            : throw new InvalidOperationException("PortableFunctions requires a JSON-backed state when no host bindings are attached.");
    }

    /// <summary>Evaluates a function that gives a duration, such as the function of a sleep.</summary>
    /// <param name="function">The function.</param>
    /// <param name="state">The state.</param>
    /// <returns>The duration.</returns>
    public TimeSpan Duration(BindingReference function, JsonElement state)
    {
        var program = this.Program(function);
        this.Observer?.Invoke(function);
        using var rented = new RentedFrameScope(PortableFrame.Rent(this.Counters, state));
        return rented.Frame.Span(program);
    }

    internal DateTimeOffset Instant(BindingReference function, JsonElement state, DateTimeOffset now)
    {
        var program = this.Program(function);
        this.Observer?.Invoke(function);
        var clockInput = PortableInputs.DatabaseClock(now);
        using var rented = new RentedFrameScope(PortableFrame.Rent(this.Counters, state, clockInput));
        return rented.Frame.Instant(program);
    }

    /// <summary>Evaluates the state function of a run migration.</summary>
    /// <param name="migration">A migration of a workflow of this program.</param>
    /// <param name="state">The state of the run in the schema of its source workflow.</param>
    /// <returns>The state in the schema of the target workflow.</returns>
    public JsonElement Migrate(WorkflowMigration migration, JsonElement state)
    {
        ArgumentNullException.ThrowIfNull(migration);
        var program = this.migrations.TryGetValue(migration, out var found)
            ? found
            : throw new InvalidOperationException("The migration is not part of this program.");
        using var rented = new RentedFrameScope(PortableFrame.Rent(this.Counters, state));
        return rented.Frame.Evaluate(program);
    }

    /// <summary>Checks an application input against a schema that the program pins, in one pass.</summary>
    /// <param name="schema">The id of the pinned schema, such as the result schema of a job.</param>
    /// <param name="utf8">The UTF-8 bytes of the input.</param>
    /// <returns>The first fault, or null when the input is accepted.</returns>
    /// <exception cref="KeyNotFoundException">The program does not pin the schema.</exception>
    public PortableInputFault? CheckInput(string schema, ReadOnlySpan<byte> utf8) =>
        PortableInputCheck.Check(utf8, this.schemas.TryGetValue(schema, out var shape) ? shape : throw new KeyNotFoundException($"The program does not pin the schema '{schema}'."));

    /// <summary>
    /// Gets the planner of each workflow of the program, built on these functions. The set is built once, so a host that
    /// takes this instance from <see cref="PortableProgramCache"/> finds its planners without an allocation.
    /// </summary>
    public FrozenDictionary<VersionedKey, WorkflowPlanner> Planners
    {
        get
        {
            if (Volatile.Read(ref this.planners) is { } built)
            {
                return built;
            }

            var created = WorkflowPlanner.CreateSet(this.service.Transitions, this);
            return Interlocked.CompareExchange(ref this.planners, created, null) ?? created;
        }
    }

    /// <summary>
    /// Checks an application input at ingestion, in one pass: against the schema when the program pins it, and otherwise
    /// for the size, repeated names, U+0000 and exponents only. A platform schema, such as a Boolean, is not pinned.
    /// </summary>
    /// <param name="schema">The id of the schema of the input.</param>
    /// <param name="utf8">The UTF-8 bytes of the input.</param>
    /// <returns>The first fault, or null when the input is accepted.</returns>
    public PortableInputFault? CheckIngested(string schema, ReadOnlySpan<byte> utf8) =>
        PortableInputCheck.Check(utf8, this.schemas.TryGetValue(schema, out var shape) ? shape : null);

    /// <summary>Gives the worst cases of the transitions of one workflow, which publication computed with the same model.</summary>
    /// <param name="table">The transition table of a workflow of this program.</param>
    /// <returns>The worst cases.</returns>
    public PortableWorkflowCost CostOf(WorkflowTransitionTable table) =>
        this.costs.GetOrAdd(table, static (key, functions) => PortableCostModel.Analyze(
            functions.service.Graph,
            functions.service.Graph.Workflows.First(key, static (key, workflow) => workflow.Key == key.Key)), this);

    /// <summary>Gives the plan of one workflow: the programs of its pure nodes by the integer slot of each node.</summary>
    /// <param name="table">The transition table of a workflow of this program.</param>
    /// <returns>The plan.</returns>
    public PortableWorkflowPlan PlanFor(WorkflowTransitionTable table) =>
        this.plans.GetOrAdd(table, static (key, functions) => new PortableWorkflowPlan(functions, key), this);

    /// <summary>Gives the compiled program of a function position.</summary>
    /// <param name="function">A function that carries an expression.</param>
    /// <returns>The program.</returns>
    public PortableProgram Program(BindingReference function) => this.programs.TryGetValue(function.Id, out var program)
        ? program
        : throw new InvalidOperationException($"The function '{function.Id}' is not part of this program.");

    internal bool HasCompiledProgram(string id) => this.programs.ContainsKey(id);

    internal int CompiledMigrationCount => this.migrations.Count;

    private void CompileWorkflow(WorkflowDefinition workflow)
    {
        var state = this.Shape(workflow.StateSchema);
        foreach (var node in workflow.Nodes)
        {
            switch (node.Kind)
            {
                case NodeKind.Join:
                    var arm = PortableShape.Object(("arm", PortableShape.PlainText), ("outcome", PortableShape.PlainText), ("state", state));
                    this.Compile(node.Function, true, [state, PortableShape.Array(arm)], "state", "arms");
                    break;
                case NodeKind.Sleep when node.Function?.OutputSchema == PlatformSchemas.Instant:
                    this.Compile(node.Function, false, null, "state", "now");
                    break;
                default:
                    this.Compile(node.Function, node.Kind == NodeKind.Step, null, "state");
                    break;
            }

            foreach (var edge in node.Edges)
            {
                string? second = edge.Kind switch
                {
                    EdgeKind.Success => "result",
                    EdgeKind.Failure => "failure",
                    EdgeKind.Cancelled => "cancellation",
                    EdgeKind.Superseded => "supersession",
                    EdgeKind.ReviewRequired => "review",
                    EdgeKind.Signaled => "payload",
                    _ => null,
                };
                bool reducer = edge.Kind is not (EdgeKind.Case or EdgeKind.Iterate);
                this.Compile(edge.Function, reducer, null, second is null ? StateOnly : ["state", second]);
            }

            if (node.Dispatch is { } dispatch)
            {
                this.Compile(dispatch.Request, false, null, "state");
                this.Compile(dispatch.Operation, false, null, "state");
                this.Compile(dispatch.Deadline, false, null, "state");
            }

            if (node.Subworkflow is { } call)
            {
                this.Compile(call.Input, false, null, "state");
                PortableShape?[]? shapes = call.MaxOutstanding is null && call.Completion.InputSchemas.Length > 1
                    ? [state, Completion(this.Shape(call.Completion.InputSchemas[1]))]
                    : null;
                this.Compile(call.Completion, true, shapes, "state", "child");
            }

            if (node.Compensation is { } compensation)
            {
                this.CompileCompensation(compensation);
            }

            this.Compile(node.Emit?.Projection, false, null, "state", "receipt");
        }

        foreach (var migration in workflow.Migrations.IsDefault ? [] : workflow.Migrations)
        {
            var expression = Bifrost.Buffers.DetachedJson.ParseElement(migration.State);
            this.migrations[migration] = PortableProgram.Compile(
                $"migration of {workflow.Key.Name}@{workflow.Key.Version}",
                expression,
                StateOnly,
                [this.ResolveMigrationSourceShape(migration)],
                state);
        }
    }

    private void CompileCompensation(CompensationDefinition compensation)
    {
        this.Compile(compensation.Function, true, null, "state", "compensation");
        if (compensation.Dispatch is not { } undo)
        {
            return;
        }

        this.Compile(undo.Request, false, null, "state", "compensation");
        this.Compile(undo.Operation, false, null, "state", "compensation");
        this.Compile(undo.Deadline, false, null, "state", "compensation");
        this.Compile(undo.OnSuccess, true, null, "state", "result");
    }

    private PortableShape? ResolveMigrationSourceShape(WorkflowMigration migration)
    {
        if (StringComparer.Ordinal.Equals(migration.SourceGraphDigest, this.service.Digest))
        {
            var sameProgramWorkflow = this.service.Graph.Workflows.FirstOrDefault(migration, static (migration, candidate) => candidate.Key == migration.SourceWorkflow);
            return sameProgramWorkflow is null ? null : this.Shape(sameProgramWorkflow.StateSchema);
        }

        if (PortableServiceReader.TryGetMigrationSourceShape(migration, out var recordedShapeJson) && recordedShapeJson is not null)
        {
            var recordedShape = Bifrost.Buffers.DetachedJson.ParseElement(recordedShapeJson);
            return PortableShape.Read(recordedShape);
        }

        if (!(this.sourcePrograms?.Invoke(migration.SourceGraphDigest) is { } sourceProgramJson
            && PortableServiceReader.TryExtractWorkflowStateShape(sourceProgramJson, migration.SourceWorkflow, out var extractedShapeJson)
            && extractedShapeJson is not null))
        {
            return null;
        }

        var extractedShape = Bifrost.Buffers.DetachedJson.ParseElement(extractedShapeJson);
        return PortableShape.Read(extractedShape);
    }

    /// <summary>Compiles the expression of one position. A position without an expression belongs to the host.</summary>
    private void Compile(BindingReference? function, bool state, PortableShape?[]? shapes, params string[] inputs)
    {
        if (function?.Expression is not { } text)
        {
            return;
        }

        if (shapes is null)
        {
            shapes = new PortableShape?[inputs.Length];
            for (int index = 0; index < shapes.Length && index < function.InputSchemas.Length; index++)
            {
                shapes[index] = this.Shape(function.InputSchemas[index]);
            }
        }

        var expression = Bifrost.Buffers.DetachedJson.ParseElement(text);
        this.programs[function.Id] = PortableProgram.Compile(
            function.Id, expression, inputs, shapes, this.Shape(function.OutputSchema), state);
    }

    private static PortableShape Completion(PortableShape? child) => PortableShape.Object(
        ("key", PortableShape.PlainText), ("callId", PortableShape.PlainText), ("outcome", PortableShape.PlainText), ("state", child));

    /// <summary>Gives the shape of a schema identifier: a pinned schema of the program, or a schema of the platform.</summary>
    private PortableShape? Shape(string schema)
    {
        if (this.schemas.TryGetValue(schema, out var pinned))
        {
            return pinned;
        }

        const string Selection = "child-selection.v1.";
        const string ChildCompletion = "child-completion.v1.";
        if (schema.StartsWith(Selection, StringComparison.Ordinal))
        {
            var start = PortableShape.Object(("key", PortableShape.PlainText), ("input", this.Shape(schema[Selection.Length..])));
            return PortableShape.Object(
                ("starts", PortableShape.Array(start)), ("eligible", PortableShape.Array(PortableShape.PlainText)), ("complete", PortableShape.Truth));
        }

        if (schema.StartsWith(ChildCompletion, StringComparison.Ordinal))
        {
            return Completion(this.Shape(schema[ChildCompletion.Length..]));
        }

        return schema switch
        {
            PlatformSchemas.Boolean => PortableShape.Truth,
            PlatformSchemas.Instant => PortableShape.InstantText,
            PlatformSchemas.Duration => PortableShape.DurationText,
            PlatformSchemas.OperationKey => PortableShape.IdentifierText,
            PlatformSchemas.Tenant or PlatformSchemas.FairnessKey => PortableShape.PlainText,
            _ => null,
        };
    }

    [Bifrost.Conventions.MustScopeResource]
    [Bifrost.Conventions.ResourcePrimitive]
    private readonly struct RentedFrameScope(PortableFrame frame) : IDisposable
    {
        public PortableFrame Frame => frame;

        public void Dispose() => frame.Return();
    }
}

/// <summary>
/// The flat plan of one workflow. It adds to the integer-slot transition table the program of each pure node:
/// the function of a step, the guards of a branch in route order, and the guard of a loop.
/// The walk of the planner reads it by slot, so a pure node needs no lookup by name.
/// </summary>
internal sealed class PortableWorkflowPlan
{
    private readonly PortableFunctions functions;
    private readonly PortableProgram?[] steps;
    private readonly PortableProgram[]?[] guards;

    /// <summary>Builds the plan of one workflow.</summary>
    /// <param name="functions">The compiled functions of the program.</param>
    /// <param name="table">The transition table of the workflow.</param>
    public PortableWorkflowPlan(PortableFunctions functions, WorkflowTransitionTable table)
    {
        this.functions = functions;
        this.steps = new PortableProgram?[table.NodeCount];
        this.guards = new PortableProgram[]?[table.NodeCount];
        for (int node = 0; node < table.NodeCount; node++)
        {
            ref readonly var slot = ref table.SlotAt(node);
            if (slot.Definition is { Kind: NodeKind.Step, Function.Expression: not null })
            {
                this.steps[node] = functions.Program(slot.Definition.Function);
            }
            else if (slot.IsBranchPrevalidated && slot.BranchCaseEdges.All(route => route.Function?.Expression is not null))
            {
                this.guards[node] = CompileBranchGuards(functions, in slot);
            }
            else if (slot.IsLoopPrevalidated && slot.IterateEdge?.Function?.Expression is not null)
            {
                this.guards[node] = [functions.Program(slot.IterateEdge.Function)];
            }
        }
    }

    /// <summary>Gets the counters of the evaluator.</summary>
    public PortableCounters Counters => this.functions.Counters;

    /// <summary>Gives the program of a step.</summary>
    /// <param name="node">The slot of the step.</param>
    /// <param name="function">The function of the step.</param>
    /// <returns>The program.</returns>
    public PortableProgram Step(int node, BindingReference function)
    {
        this.functions.Observer?.Invoke(function);
        return this.steps[node] ?? this.functions.Program(function);
    }

    /// <summary>Gives the program of a guard.</summary>
    /// <param name="node">The slot of the branch or the loop.</param>
    /// <param name="index">The position of the guard in the routes of the node, or a negative number when it is not known.</param>
    /// <param name="function">The guard function.</param>
    /// <returns>The program.</returns>
    public PortableProgram Guard(int node, int index, BindingReference function)
    {
        this.functions.Observer?.Invoke(function);
        return index >= 0 && this.guards[node] is { } programs ? programs[index] : this.functions.Program(function);
    }

    private static PortableProgram[] CompileBranchGuards(PortableFunctions functions, in WorkflowTransitionTable.NodeSlot slot) =>
        [.. slot.BranchCaseEdges.Select(functions, static (functions, route) => functions.Program(route.Function!))];
}

/// <summary>
/// Builds the named inputs of the function positions in the wire shape of the contract (DR-3). A member that has no
/// value is absent, never null. The planner uses these shapes for a format 4 program, where an expression reads them.
/// </summary>
internal static class PortableInputs
{
    /// <summary>Makes the input <c>failure</c>: <c>PortableFailureV1</c>.</summary>
    /// <param name="code">The failure code.</param>
    /// <param name="detail">The detail, or null.</param>
    /// <returns>The input.</returns>
    public static JsonElement Failure(string code, string? detail) => Build((code, detail), static (writer, value) =>
    {
        writer.WriteString("code"u8, value.code);
        Optional(writer, "detail"u8, value.detail);
    });

    /// <summary>Makes the input <c>cancellation</c>: <c>PortableCancellationV1</c>.</summary>
    /// <param name="reason">The reason, or null.</param>
    /// <returns>The input.</returns>
    public static JsonElement Cancellation(string? reason) => Build(reason, static (writer, value) => Optional(writer, "reason"u8, value));

    /// <summary>Makes the input <c>supersession</c>: <c>PortableSupersessionV1</c>.</summary>
    /// <param name="generation">The generation that replaced the job.</param>
    /// <returns>The input.</returns>
    public static JsonElement Supersession(long generation) => Build(generation, static (writer, value) => writer.WriteNumber("generation"u8, value));

    /// <summary>Makes the input <c>review</c>: <c>PortableReviewV1</c>.</summary>
    /// <param name="code">The code of the reason for review.</param>
    /// <param name="detail">The detail, or null.</param>
    /// <returns>The input.</returns>
    public static JsonElement Review(string code, string? detail) => Failure(code, detail);

    /// <summary>Makes the input <c>child</c>: <c>PortableChildCompletionV1</c>.</summary>
    /// <param name="key">The logical key of a first-child call, or null for a single call, which has no key.</param>
    /// <param name="callId">The identity of the call.</param>
    /// <param name="outcome">The route kind of the child outcome.</param>
    /// <param name="state">The final state of the child.</param>
    /// <returns>The input.</returns>
    public static JsonElement Child(string? key, Guid callId, EdgeKind outcome, JsonElement state) =>
        Build((key, callId, outcome, state), static (writer, value) =>
        {
            Optional(writer, "key"u8, value.key);
            writer.WriteString("callId"u8, value.callId);
            writer.WriteString("outcome"u8, value.outcome.ToString());
            writer.WritePropertyName("state"u8);
            writer.WriteRawValue(JsonMarshal.GetRawUtf8Value(value.state), skipInputValidation: true);
        });

    /// <summary>Makes the input <c>compensation</c>: <c>PortableCompensationV1</c>.</summary>
    /// <param name="context">The compensation context.</param>
    /// <returns>The input.</returns>
    /// <remarks>
    /// The contract requires an effect identity. A host that keeps none, such as the local runner, gives an empty one,
    /// and the input then carries the invocation identity in its place.
    /// </remarks>
    public static JsonElement Compensation(CompensationContext context) => Build(context, static (writer, value) =>
    {
        writer.WriteString("invocationId"u8, value.InvocationId);
        writer.WriteString("effectId"u8, value.EffectId.Length == 0 ? value.InvocationId : value.EffectId);
        writer.WriteString("rollbackId"u8, value.RollbackId);
        writer.WriteNumber("sequence"u8, value.Sequence);
        Optional(writer, "node"u8, value.Node);
    });

    /// <summary>Makes the input <c>occurrence</c>: <c>PortableOccurrenceV1</c>.</summary>
    /// <param name="occurrence">The schedule occurrence.</param>
    /// <returns>The input.</returns>
    /// <exception cref="PortableEvaluationException">The due instant is finer than a millisecond.</exception>
    public static JsonElement Occurrence(ScheduleOccurrence occurrence) => Build(occurrence, static (writer, value) =>
    {
        writer.WriteString("schedule"u8, value.Schedule);
        writer.WriteNumber("generation"u8, value.Generation);
        Instant(writer, "occursAt"u8, value.OccursAt);
    });

    internal static JsonElement DatabaseClock(DateTimeOffset now)
    {
        long ticks = now.UtcTicks - (now.UtcTicks % TimeSpan.TicksPerMillisecond);
        return Build(new DateTimeOffset(ticks, TimeSpan.Zero), static (writer, value) => Instant(writer, "now"u8, value));
    }

    /// <summary>Makes the input <c>receipt</c>: <c>PortableReceiptV1</c>.</summary>
    /// <param name="receipt">The completion receipt.</param>
    /// <returns>The input.</returns>
    /// <exception cref="PortableEvaluationException">The instant of the approval is finer than a millisecond.</exception>
    public static JsonElement Receipt(CompletionReceipt receipt) => Build(receipt, static (writer, value) =>
    {
        writer.WriteString("emissionId"u8, value.EmissionId);
        writer.WriteString("runId"u8, value.RunId);
        writer.WriteString("tenant"u8, value.Tenant);
        writer.WriteString("scope"u8, value.Scope);
        writer.WriteNumber("generation"u8, value.Generation);
        writer.WriteStartObject("workflow"u8);
        writer.WriteString("name"u8, value.Workflow.Name);
        writer.WriteNumber("version"u8, value.Workflow.Version);
        writer.WriteEndObject();
        writer.WriteString("graphDigest"u8, value.GraphDigest);
        writer.WriteString("activationId"u8, value.ActivationId);
        writer.WriteString("end"u8, value.End);
        writer.WriteNumber("revision"u8, value.Revision);
        if (value.Approval is { } approval)
        {
            writer.WriteStartObject("approval"u8);
            writer.WriteString("cursorId"u8, approval.CursorId);
            writer.WriteString("node"u8, approval.Node);
            writer.WriteString("grant"u8, approval.Grant);
            writer.WriteString("decisionId"u8, approval.DecisionId);
            writer.WriteString("outcome"u8, approval.Outcome);
            Optional(writer, "actor"u8, approval.Actor);
            Instant(writer, "decidedAt"u8, approval.DecidedAt);
            writer.WriteEndObject();
        }

        if (value.InvocationId is { } invocation)
        {
            writer.WriteString("invocationId"u8, invocation);
        }

        if (value.WorkId is { } work)
        {
            writer.WriteString("workId"u8, work);
        }

        if (value.OutcomeRevision is { } revision)
        {
            writer.WriteNumber("outcomeRevision"u8, revision);
        }

        if (value.ChildCallId is { } call)
        {
            writer.WriteString("childCallId"u8, call);
        }
    });

    /// <summary>Gives the name of the route kind that ended a fork arm, from the name that the local runner uses.</summary>
    /// <param name="outcome">The name of the local runner, such as <c>succeeded</c>.</param>
    /// <returns>The name of the route kind, such as <c>Success</c>.</returns>
    public static string ArmOutcome(string outcome) => outcome switch
    {
        "succeeded" => nameof(EdgeKind.Success),
        "failed" => nameof(EdgeKind.Failure),
        "cancelled" => nameof(EdgeKind.Cancelled),
        "superseded" => nameof(EdgeKind.Superseded),
        "reviewRequired" => nameof(EdgeKind.ReviewRequired),
        _ => outcome,
    };

    private static void Optional(Utf8JsonWriter writer, ReadOnlySpan<byte> name, string? value)
    {
        if (value is not null)
        {
            writer.WriteString(name, value);
        }
    }

    private static void Instant(Utf8JsonWriter writer, ReadOnlySpan<byte> name, DateTimeOffset value)
    {
        if (!PortableText.TryFromDateTime(value, out long milliseconds))
        {
            throw new PortableEvaluationException(PortableFaultKind.Form, "An instant is finer than a millisecond.");
        }

        Span<byte> text = stackalloc byte[24];
        writer.WriteString(name, text[..PortableText.WriteInstant(milliseconds, text)]);
    }

    private static JsonElement Build<T>(T value, Action<Utf8JsonWriter, T> members)
    {
        using var writerScope = Bifrost.Buffers.PooledJsonWriterScope.Rent(default);
        var writer = writerScope.Writer;
        writer.WriteStartObject();
        members(writer, value);
        writer.WriteEndObject();
        writer.Flush();

        var reader = new Utf8JsonReader(writerScope.WrittenSpan);
        return JsonElement.ParseValue(ref reader);
    }
}
