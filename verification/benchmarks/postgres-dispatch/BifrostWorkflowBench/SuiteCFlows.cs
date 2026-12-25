using System.Text.Json.Serialization;

using Bifrost.Execution;
using Bifrost.Services;
using Bifrost.Services.Routes;

// Benchmark graphs intentionally use simplified non-review terminal edges.
#pragma warning disable BF113

namespace BifrostWorkflowBench;

internal sealed record C2PayloadState(int Run, DateTimeOffset Deadline, string Payload, int DelayMs, int StepCount, int Checksum);

internal sealed record C2StepRequest(int Run, string Payload, int DelayMs, int StepIndex);

internal sealed record C2StepResult(string Payload, int Checksum);

internal sealed record C3OpsState(int Run, DateTimeOffset Deadline, int HoldMs, int Value);

internal sealed record C3StepRequest(int Run, int HoldMs, int Input);

[Bifrost.Services.Service(Service)]
[IncludesWorkflow<C2PayloadIoFlow>]
[IncludesWorkflow<C3OpsFlow>]
internal static partial class SuiteCService
{
    internal const string Service = "bench-suite-c";
    internal const string PoolKey = "suite-c";
    internal const string C2ReqSchema = "bench.suitec.c2req.v1";
    internal const string C2ResSchema = "bench.suitec.c2res.v1";
    internal const string C3ReqSchema = "bench.suitec.c3req.v1";
    internal const string NumberSchema = "bench.suitec.number.v1";

    public static Pool SuiteCPool { get; } = new(PoolKey);

    public static Job<C2StepRequest, C2StepResult> PayloadStepWork { get; } = new("c2-payload-step", 1)
    {
        InputSchema = C2ReqSchema,
        ResultSchema = C2ResSchema,
        Pool = SuiteCPool,
        HandlerKey = "bench.suitec.payload-step",
        Recovery = JobRecovery.Idempotent,
    };

    public static Job<C3StepRequest, int> OpsStepWork { get; } = new("c3-ops-step", 1)
    {
        InputSchema = C3ReqSchema,
        ResultSchema = NumberSchema,
        Pool = SuiteCPool,
        HandlerKey = "bench.suitec.ops-step",
        Recovery = JobRecovery.Idempotent,
    };
}

[Workflow("c2-payload-io", 1, "bench.suitec.c2state.v1")]
internal sealed class C2PayloadIoFlow : Workflow<C2PayloadState>
{
    public override WorkflowPlan<C2PayloadState> Flow =>
    [
        Dispatch(
            "step-1",
            SuiteCService.PayloadStepWork,
            static s => new C2StepRequest(s.Run, s.Payload, s.DelayMs, 1),
            static s => s.Deadline,
            static (s, r) => s with { Payload = r.Payload, StepCount = s.StepCount + 1, Checksum = r.Checksum }),
        Dispatch(
            "step-2",
            SuiteCService.PayloadStepWork,
            static s => new C2StepRequest(s.Run, s.Payload, s.DelayMs, 2),
            static s => s.Deadline,
            static (s, r) => s with { Payload = r.Payload, StepCount = s.StepCount + 1, Checksum = r.Checksum }),
        Dispatch(
            "step-3",
            SuiteCService.PayloadStepWork,
            static s => new C2StepRequest(s.Run, s.Payload, s.DelayMs, 3),
            static s => s.Deadline,
            static (s, r) => s with { Payload = r.Payload, StepCount = s.StepCount + 1, Checksum = r.Checksum }),
        Finish("done"),
    ];
}

[Workflow("c3-ops-flow", 1, "bench.suitec.c3state.v1")]
internal sealed class C3OpsFlow : Workflow<C3OpsState>
{
    public override WorkflowPlan<C3OpsState> Flow =>
    [
        Dispatch(
            "ops-1",
            SuiteCService.OpsStepWork,
            static s => new C3StepRequest(s.Run, s.HoldMs, s.Run),
            static s => s.Deadline,
            static (s, r) => s with { Value = r }),
        Dispatch(
            "ops-2",
            SuiteCService.OpsStepWork,
            static s => new C3StepRequest(s.Run, 0, s.Value),
            static s => s.Deadline,
            static (s, r) => s with { Value = r }),
        Finish("done"),
    ];
}

[JsonSourceGenerationOptions(PropertyNamingPolicy = JsonKnownNamingPolicy.CamelCase)]
[JsonSerializable(typeof(C2PayloadState))]
[JsonSerializable(typeof(C2StepRequest))]
[JsonSerializable(typeof(C2StepResult))]
[JsonSerializable(typeof(C3OpsState))]
[JsonSerializable(typeof(C3StepRequest))]
[JsonSerializable(typeof(DateTimeOffset))]
[JsonSerializable(typeof(int))]
internal sealed partial class SuiteCJson : JsonSerializerContext;

#pragma warning restore BF113
