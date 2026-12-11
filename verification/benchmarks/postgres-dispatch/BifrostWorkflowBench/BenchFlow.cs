using System.Text.Json.Serialization;

using Bifrost.Services;
using Bifrost.Services.Routes;

namespace BifrostWorkflowBench;

/// <summary>
/// The workflow workload's service: one pool, one job, and a workflow of three sequential dispatches of that job, the
/// same shape as the Restate (three <c>ctx.Run</c>) and DBOS (three <c>RunAsStep</c>) arms. The job does no work.
/// </summary>
[Bifrost.Services.Service(Service)]
[IncludesWorkflow(typeof(ThreeSteps))]
internal static partial class BenchFlow
{
    internal const string Service = "bench-flow";
    internal const string PoolKey = "steps";
    internal const string StateSchema = "bench.flow.state.v1";
    internal const string NumberSchema = "bench.flow.number.v1";

    public static Pool Steps { get; } = new(PoolKey);

    public static Job<int, int> Step { get; } = new("step", 1)
    {
        InputSchema = NumberSchema,
        ResultSchema = NumberSchema,
        Pool = Steps,
        HandlerKey = "bench.step",
        Recovery = JobRecovery.Idempotent,
    };

    [Binding("bench.request")]
    internal static int Request(FlowState state) => state.Value;

    [Binding("bench.operation")]
    internal static OperationKey Operation(FlowState state) => new($"run-{state.Run}-{state.Value}");

    [Binding("bench.deadline")]
    internal static DateTimeOffset Deadline(FlowState state) => state.Deadline;

    [Binding("bench.record")]
    internal static FlowState Record(FlowState state, int result) => state with { Value = result };

    /// <summary>Keeps the state unchanged while a step waits for review; the bench step never asks for one.</summary>
    [Binding("bench.hold")]
    internal static FlowState Hold(FlowState state, DispatchReviewRequired review) => state;
}

[Workflow("three-steps", 1, BenchFlow.StateSchema)]
internal sealed class ThreeSteps : WorkflowDefinition<FlowState>
{
    public override void Define(WorkflowRoute<FlowState> flow)
    {
        flow.StartWith(First).Then(Second);
        flow.From(Second).Then(Third);
        flow.From(Third).FinishWith(Done);
    }

    [Node("first")]
    public Dispatch<FlowState, int, int> First { get; } = new()
    {
        Job = BenchFlow.Step,
        Request = BenchFlow.Request,
        OperationKey = BenchFlow.Operation,
        AdmissionDeadline = BenchFlow.Deadline,
        OnSuccess = BenchFlow.Record,
        OnReviewRequired = BenchFlow.Hold,
    };

    [Node("second")]
    public Dispatch<FlowState, int, int> Second { get; } = new()
    {
        Job = BenchFlow.Step,
        Request = BenchFlow.Request,
        OperationKey = BenchFlow.Operation,
        AdmissionDeadline = BenchFlow.Deadline,
        OnSuccess = BenchFlow.Record,
        OnReviewRequired = BenchFlow.Hold,
    };

    [Node("third")]
    public Dispatch<FlowState, int, int> Third { get; } = new()
    {
        Job = BenchFlow.Step,
        Request = BenchFlow.Request,
        OperationKey = BenchFlow.Operation,
        AdmissionDeadline = BenchFlow.Deadline,
        OnSuccess = BenchFlow.Record,
        OnReviewRequired = BenchFlow.Hold,
    };

    [Node("done")]
    public End<FlowState> Done { get; } = new();
}

internal sealed record FlowState(int Run, DateTimeOffset Deadline, int Value);

[JsonSourceGenerationOptions(PropertyNamingPolicy = JsonKnownNamingPolicy.CamelCase)]
[JsonSerializable(typeof(FlowState))]
[JsonSerializable(typeof(int))]
internal sealed partial class BenchJson : JsonSerializerContext;
