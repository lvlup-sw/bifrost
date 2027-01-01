// =============================================================================
// <copyright file="SerializationBoundaryConservationTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Text.Json;
using Bifrost.Builders;
using Bifrost.Execution.Continuation;
using Bifrost.Execution.Portable;
using Bifrost.Services;
using Bifrost.Services.Compilation;

namespace Bifrost.Services.Tests;

/// <summary>
/// U-22 runtime representation-conservation tests proving:
/// (1) at most two JSON conversions across a 10-step pure workflow carrying live typed state;
/// (2) zero <see cref="JsonDocument.Parse(string, JsonDocumentOptions)"/> calls across a 16-arm span join merge; and
/// (3) single-property early exit in <c>PortableFrame.TryMember</c> on first-field match.
/// </summary>
public sealed class SerializationBoundaryConservationTests
{
    private const string StateSchemaId = "conservation.state.v1";

    private static readonly JsonElement EmptySeed = Bifrost.Buffers.DetachedJson.ParseElement("""{"total":0}"""u8);

    /// <summary>
    /// Runs a 10-step pure workflow through <see cref="WorkflowPlanner"/> with live typed state in
    /// <see cref="WorkflowStateValue"/> and asserts at most two JSON boundary conversions occur.
    /// </summary>
    /// <returns>The asynchronous test.</returns>
    [Test]
    public async Task TenStepPureWorkflowPerformsAtMostTwoJsonConversions()
    {
        var compiled = CompileTenStepPureWorkflow();
        var table = compiled.Transitions.Single();
        var bindings = new CountingPureStepBindings();
        var planner = new WorkflowPlanner(table, bindings);

        var initialJson = Bifrost.Buffers.DetachedJson.ParseElement("""{"count":0}"""u8);
        var warmup = planner.Enter(initialJson);
        _ = planner.Walk(ref warmup);
        bindings.Reset();
        var cursor = planner.Enter(initialJson);
        long before = GC.GetAllocatedBytesForCurrentThread();
        while (planner.Walk(ref cursor))
        {
        }

        long allocated = GC.GetAllocatedBytesForCurrentThread() - before;
        await Assert.That(allocated).IsEqualTo(0L).Because("With prebuilt binding values, even a single planner JSON reparse allocates.");
        await Assert.That(cursor.State.GetProperty("count").GetInt32()).IsEqualTo(10);
        await Assert.That(bindings.TypedStepInvocations).IsEqualTo(10);
        await Assert.That(bindings.JsonConversions).IsLessThanOrEqualTo(2);
    }

    /// <summary>
    /// Runs a 16-arm join merge directly over <see cref="ReadOnlySpan{T}"/> of <see cref="JoinArmOutcome"/>
    /// and asserts zero <c>JsonDocument.Parse</c> or <c>JoinArmOutcome[]</c> JSON array conversions occur.
    /// </summary>
    /// <returns>The asynchronous test.</returns>
    [Test]
    public async Task SixteenArmJoinMergePerformsZeroJsonDocumentParses()
    {
        var compiled = CompileTenStepPureWorkflow();
        var table = compiled.Transitions.Single();
        var bindings = new CountingJoinBindings();
        var planner = new WorkflowPlanner(table, bindings);
        var mergeBinding = new BindingReference("conservation.join16", [StateSchemaId, "conservation.arms.v1"], StateSchemaId);

        var arms = new JoinArmOutcome[16];
        for (int i = 0; i < arms.Length; i++)
        {
            var armState = Bifrost.Buffers.DetachedJson.ParseElement(System.Text.Encoding.UTF8.GetBytes($"{{\"value\":{i + 1}}}"));
            arms[i] = new JoinArmOutcome($"arm-{i}", "Completed", armState);
        }

        _ = planner.Join(mergeBinding, EmptySeed, arms);
        bindings.Reset();
        long before = GC.GetAllocatedBytesForCurrentThread();
        var merged = planner.Join(mergeBinding, EmptySeed, arms);
        long allocated = GC.GetAllocatedBytesForCurrentThread() - before;

        await Assert.That(allocated).IsEqualTo(0L).Because("A seed reparse or a copy of the arms would allocate.");
        await Assert.That(bindings.Sum).IsEqualTo(136);

        await Assert.That(merged.GetProperty("total").GetInt32()).IsEqualTo(136);
        await Assert.That(bindings.SpanJoinInvocations).IsEqualTo(1);
        await Assert.That(bindings.JsonArrayFallbackInvocations).IsEqualTo(0);
    }

    /// <summary>
    /// Evaluates a portable expression that constructs a 32-field object and selects its first field,
    /// proving <c>PortableFrame.TryMember</c> exits on the first property match without scanning trailing fields.
    /// </summary>
    /// <returns>The asynchronous test.</returns>
    [Test]
    public async Task PortableFrameTryMemberExitsOnFirstFieldMatchWithoutScanningTrailingFields()
    {
        var members = new Dictionary<string, object>(32, StringComparer.Ordinal)
        {
            ["first"] = new { kind = "literal", value = new { type = "integer", value = 42 } },
        };
        for (int i = 1; i < 32; i++)
        {
            members[$"trailing_{i:D2}"] = new { kind = "literal", value = new { type = "integer", value = i } };
        }

        var exprObject = new
        {
            kind = "member",
            operand = new { kind = "object", members },
            path = new[] { "first" },
        };
        var exprBytes = JsonSerializer.SerializeToUtf8Bytes(exprObject);
        var exprElement = Bifrost.Buffers.DetachedJson.ParseElement(exprBytes);
        var program = PortableProgram.Compile(
            "conservation.first-field",
            exprElement,
            ["state"],
            [null],
            null,
            state: false);

        var counters = new PortableCounters();
        var frame = PortableFrame.Rent(counters, EmptySeed);
        JsonElement result;
        int reads;
        try
        {
            result = frame.Evaluate(program);
            reads = frame.MemberReads;
        }
        finally
        {
            frame.Return();
        }

        await Assert.That(result.GetInt32()).IsEqualTo(42);
        await Assert.That(reads).IsEqualTo(1);
    }

    /// <summary>An interrupted step keeps the live state at the last completed step visible to the host.</summary>
    [Test]
    public async Task CancellationMaterializesTypedStateBeforeRethrowing()
    {
        var table = CompileTenStepPureWorkflow().Transitions.Single();
        var bindings = new CountingPureStepBindings { CancelAt = 4 };
        var planner = new WorkflowPlanner(table, bindings);
        var cursor = planner.Enter(Bifrost.Buffers.DetachedJson.ParseElement("""{"count":0}"""u8));
        await Assert.That(() => planner.Walk(ref cursor)).Throws<OperationCanceledException>();
        await Assert.That(cursor.State.GetProperty("count").GetInt32()).IsEqualTo(3);
        bindings.CancelAt = 0;
        _ = planner.Walk(ref cursor);
        await Assert.That(cursor.State.GetProperty("count").GetInt32()).IsEqualTo(10);
    }

    /// <summary>A portable update can copy one indexed join arm and keep its other members.</summary>
    [Test]
    public async Task PortableUpdateTargetsAnIndexedJoinArm()
    {
        var expression = Bifrost.Buffers.DetachedJson.ParseElement("""
            {
              "kind":"update",
              "target":{"kind":"binary","op":"index",
                  "left":{"kind":"field","input":"arms","path":[]},
                  "right":{"kind":"literal","value":{"type":"integer","value":0}}},
              "set":[{"path":["state","total"],"value":{"kind":"literal","value":{"type":"integer","value":42}}}]
            }
            """u8);
        var program = PortableProgram.Compile("conservation.update-arm", expression, ["state", "arms"], [null, null], null, state: false);
        var frame = PortableFrame.RentForJoin(new PortableCounters(), EmptySeed, [new JoinArmOutcome("a", "Completed", EmptySeed)]);
        JsonElement result;
        try
        {
            result = frame.Evaluate(program);
        }
        finally
        {
            frame.Return();
        }

        await Assert.That(result.GetProperty("arm").GetString()).IsEqualTo("a");
        await Assert.That(result.GetProperty("outcome").GetString()).IsEqualTo("Completed");
        await Assert.That(result.GetProperty("state").GetProperty("total").GetInt32()).IsEqualTo(42);
        await Assert.That(EmptySeed.GetProperty("total").GetInt32()).IsEqualTo(0);
    }

    private static CompiledService CompileTenStepPureWorkflow()
    {
        var builder = Service.Create("conservation-service");
        var stateSchema = new Schema<TenStepState>(StateSchemaId);
        var workflow = builder.Workflow("ten-step-pure", 1, stateSchema);
        for (int i = 0; i < 10; i++)
        {
            string stepKey = $"step-{i}";
            string nextKey = i < 9 ? $"step-{i + 1}" : "finish";
            workflow.Step(stepKey, $"conservation.step.{i}", StepStub, nextKey);
        }

        workflow.End("finish");
        workflow.Entry("step-0");
        var compiled = ServiceCompiler.Compile(builder.Build());
        return compiled.Service ?? throw new InvalidOperationException(string.Join("; ", compiled.Diagnostics));
    }

    private static TenStepState StepStub(TenStepState state) => state;

    private sealed record TenStepState(int Count);

    private sealed class CountingPureStepBindings : IContinuationBindings
    {
        private readonly TenStepState[] states = Enumerable.Range(0, 11).Select(static i => new TenStepState(i)).ToArray();
        private readonly JsonElement[] materialized = Enumerable.Range(0, 11).Select(static i => SerializeState(new TenStepState(i))).ToArray();

        public int CancelAt { get; set; }

        public void Reset()
        {
            this.TypedStepInvocations = 0;
            this.JsonConversions = 0;
        }

        public int TypedStepInvocations { get; private set; }

        public int JsonConversions { get; private set; }

        public JsonElement Invoke(BindingReference binding, ReadOnlySpan<JsonElement> arguments)
        {
            this.JsonConversions++;
            int count = arguments[0].GetProperty("count").GetInt32();
            return SerializeState(new TenStepState(count + 1));
        }

        public WorkflowStateValue InvokeStateStep(BindingReference binding, in WorkflowStateValue state)
        {
            if (++this.TypedStepInvocations == this.CancelAt)
            {
                throw new OperationCanceledException();
            }

            TenStepState current = state.Typed is TenStepState typed
                ? typed
                : this.DeserializeFromJson(state.Json);
            return WorkflowStateValue.FromTyped(this.states[current.Count + 1], StateSchemaId);
        }

        public JsonElement MaterializeState(in WorkflowStateValue state)
        {
            if (state.HasJson)
            {
                return state.Json;
            }

            this.JsonConversions++;
            return this.materialized[((TenStepState)state.Typed!).Count];
        }

        private TenStepState DeserializeFromJson(JsonElement element)
        {
            this.JsonConversions++;
            return this.states[element.GetProperty("count").GetInt32()];
        }

        private static JsonElement SerializeState(TenStepState state) =>
            Bifrost.Buffers.DetachedJson.ParseElement(System.Text.Encoding.UTF8.GetBytes($"{{\"count\":{state.Count}}}"));
    }

    private sealed class CountingJoinBindings : IContinuationBindings
    {
        private readonly JsonElement result = Bifrost.Buffers.DetachedJson.ParseElement("""{"total":136}"""u8);

        public int Sum { get; private set; }

        public void Reset()
        {
            this.SpanJoinInvocations = 0;
            this.JsonArrayFallbackInvocations = 0;
            this.Sum = 0;
        }

        public int SpanJoinInvocations { get; private set; }

        public int JsonArrayFallbackInvocations { get; private set; }

        public JsonElement Invoke(BindingReference binding, ReadOnlySpan<JsonElement> arguments)
        {
            this.JsonArrayFallbackInvocations++;
            return arguments[0];
        }

        public WorkflowStateValue InvokeJoin(BindingReference binding, in WorkflowStateValue seed, ReadOnlySpan<JoinArmOutcome> arms)
        {
            this.SpanJoinInvocations++;
            int sum = seed.Json.GetProperty("total").GetInt32();
            for (int i = 0; i < arms.Length; i++)
            {
                sum += arms[i].State.GetProperty("value").GetInt32();
            }

            this.Sum = sum;
            return WorkflowStateValue.FromJson(this.result);
        }
    }
}
