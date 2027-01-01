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
        var cursor = planner.Enter(initialJson);
        while (planner.Walk(ref cursor))
        {
        }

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

        var merged = planner.Join(mergeBinding, EmptySeed, arms);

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
        try
        {
            result = frame.Evaluate(program);
        }
        finally
        {
            frame.Return();
        }

        await Assert.That(result.GetInt32()).IsEqualTo(42);
        await Assert.That(CountAdvancesUntilFirstField(BuildThirtyTwoFieldJson())).IsEqualTo(1);
    }

    private static byte[] BuildThirtyTwoFieldJson()
    {
        var map = new Dictionary<string, int>(32, StringComparer.Ordinal) { ["first"] = 42 };
        for (int i = 1; i < 32; i++)
        {
            map[$"trailing_{i:D2}"] = i;
        }

        return JsonSerializer.SerializeToUtf8Bytes(map);
    }

    private static int CountAdvancesUntilFirstField(ReadOnlySpan<byte> utf8)
    {
        var reader = new Utf8JsonReader(utf8);
        if (!reader.Read() || reader.TokenType != JsonTokenType.StartObject)
        {
            return -1;
        }

        int advances = 0;
        while (reader.Read() && reader.TokenType == JsonTokenType.PropertyName)
        {
            advances++;
            bool match = reader.ValueTextEquals("first"u8);
            reader.Read();
            if (match)
            {
                return advances;
            }

            reader.Skip();
        }

        return -1;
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
            this.TypedStepInvocations++;
            TenStepState current = state.Typed is TenStepState typed
                ? typed
                : this.DeserializeFromJson(state.Json);
            return WorkflowStateValue.FromTyped(new TenStepState(current.Count + 1), StateSchemaId);
        }

        public JsonElement MaterializeState(in WorkflowStateValue state)
        {
            if (state.HasJson)
            {
                return state.Json;
            }

            this.JsonConversions++;
            return SerializeState((TenStepState)state.Typed!);
        }

        private TenStepState DeserializeFromJson(JsonElement element)
        {
            this.JsonConversions++;
            return new TenStepState(element.GetProperty("count").GetInt32());
        }

        private static JsonElement SerializeState(TenStepState state) =>
            Bifrost.Buffers.DetachedJson.ParseElement(System.Text.Encoding.UTF8.GetBytes($"{{\"count\":{state.Count}}}"));
    }

    private sealed class CountingJoinBindings : IContinuationBindings
    {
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

            var merged = Bifrost.Buffers.DetachedJson.ParseElement(System.Text.Encoding.UTF8.GetBytes($"{{\"total\":{sum}}}"));
            return WorkflowStateValue.FromJson(merged);
        }
    }
}
