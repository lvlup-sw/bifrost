using System.Text.Json.Serialization;

using Bifrost.Execution;
using Bifrost.Services;
using Bifrost.Services.Routes;

// Benchmark graphs intentionally use simplified non-review terminal edges.
#pragma warning disable BF113

namespace BifrostWorkflowBench;

internal sealed record PayloadState(int Run, DateTimeOffset Deadline, int Value, string Body);

/// <summary>The input and the result of a step that carries a payload. <paramref name="Value"/> is the number of the last step.</summary>
internal sealed record PayloadStep(int Run, int Value, string Body);

[Bifrost.Services.Service("bench-suite-c")]
[IncludesWorkflow<StepsFlow>]
[IncludesWorkflow<PayloadFlow>]
[IncludesWorkflow<TurnsFlow>]
internal static partial class SuiteCService
{
    public static Pool Work { get; } = new(SuiteHost.PoolKey);

    public static Job<StepInput, int> Prepare { get; } = new("prepare", 1) { InputSchema = SuiteHost.InputSchema, ResultSchema = SuiteHost.NumberSchema, Pool = Work, HandlerKey = "bench.prepare", Recovery = JobRecovery.Idempotent };

    public static Job<StepInput, int> Hold { get; } = new("hold", 1) { InputSchema = SuiteHost.InputSchema, ResultSchema = SuiteHost.NumberSchema, Pool = Work, HandlerKey = "bench.hold", Recovery = JobRecovery.Idempotent };

    public static Job<StepInput, int> Finish { get; } = new("finish", 1) { InputSchema = SuiteHost.InputSchema, ResultSchema = SuiteHost.NumberSchema, Pool = Work, HandlerKey = "bench.finish", Recovery = JobRecovery.Idempotent };

    public static Job<PayloadStep, PayloadStep> Carry { get; } = new("carry", 1) { InputSchema = SuiteHost.PayloadSchema, ResultSchema = SuiteHost.PayloadSchema, Pool = Work, HandlerKey = "bench.carry", Recovery = JobRecovery.Idempotent };

    public static Job<StepInput, int> Turns { get; } = new("turns", 1) { InputSchema = SuiteHost.InputSchema, ResultSchema = SuiteHost.NumberSchema, Pool = Work, HandlerKey = "bench.turns", Recovery = JobRecovery.Idempotent };
}

/// <summary>The runs of <c>crash-takeover</c>, and the live runs of <c>run-search</c> and <c>schedules</c>.</summary>
[Workflow("steps", 1, SuiteCWork.StateSchema)]
internal sealed class StepsFlow : Workflow<RunState>
{
    public override WorkflowPlan<RunState> Flow =>
    [
        Dispatch("prepare", SuiteCService.Prepare, static s => new StepInput(s.Run, s.Value), static s => s.Deadline, static (s, r) => s with { Value = r }),
        Dispatch("hold", SuiteCService.Hold, static s => new StepInput(s.Run, s.Value), static s => s.Deadline, static (s, r) => s with { Value = r }),
        Dispatch("finish", SuiteCService.Finish, static s => new StepInput(s.Run, s.Value), static s => s.Deadline, static (s, r) => s with { Value = r }),
        Finish("done"),
    ];
}

[Workflow("payload", 1, "bench.payload-run.v1")]
internal sealed class PayloadFlow : Workflow<PayloadState>
{
    public override WorkflowPlan<PayloadState> Flow =>
    [
        Dispatch("carry-1", SuiteCService.Carry, static s => new PayloadStep(s.Run, s.Value, s.Body), static s => s.Deadline, static (s, r) => s with { Value = r.Value, Body = r.Body }),
        Dispatch("carry-2", SuiteCService.Carry, static s => new PayloadStep(s.Run, s.Value, s.Body), static s => s.Deadline, static (s, r) => s with { Value = r.Value, Body = r.Body }),
        Dispatch("carry-3", SuiteCService.Carry, static s => new PayloadStep(s.Run, s.Value, s.Body), static s => s.Deadline, static (s, r) => s with { Value = r.Value, Body = r.Body }),
        Finish("done"),
    ];
}

[Workflow("turns", 1, SuiteCWork.StateSchema)]
internal sealed class TurnsFlow : Workflow<RunState>
{
    public override WorkflowPlan<RunState> Flow =>
    [
        Dispatch("turns", SuiteCService.Turns, static s => new StepInput(s.Run, s.Value), static s => s.Deadline, static (s, r) => s with { Value = r }),
        Finish("done"),
    ];
}

[JsonSourceGenerationOptions(PropertyNamingPolicy = JsonKnownNamingPolicy.CamelCase)]
[JsonSerializable(typeof(StepInput))]
[JsonSerializable(typeof(RunState))]
[JsonSerializable(typeof(PayloadState))]
[JsonSerializable(typeof(PayloadStep))]
[JsonSerializable(typeof(string))]
[JsonSerializable(typeof(DateTimeOffset))]
[JsonSerializable(typeof(int))]
internal sealed partial class SuiteCJson : JsonSerializerContext;

#pragma warning restore BF113
