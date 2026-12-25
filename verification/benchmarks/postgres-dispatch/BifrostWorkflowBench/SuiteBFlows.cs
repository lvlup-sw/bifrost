using System.Text.Json.Serialization;

using Bifrost.Execution;
using Bifrost.Services;
using Bifrost.Services.Routes;

// Benchmark graphs intentionally use simplified non-review terminal edges.
#pragma warning disable BF113

namespace BifrostWorkflowBench;

internal sealed record SleepState(int Run, DateTimeOffset Deadline, int DelayMs, int Value);

internal sealed record SignalState(int Run, DateTimeOffset Deadline, int Value, int SignalValue);

internal sealed record ApprovalState(int Run, DateTimeOffset Deadline, int Value, bool Approved);

internal sealed record TxEmitState(int Run, DateTimeOffset Deadline, int Value);

internal sealed record OrderCompleted(
    Guid EmissionId,
    string Scope,
    long Revision,
    string End,
    int Run,
    int Amount) : IWorkflowTerminalMessage;

[Bifrost.Services.Service(Service)]
[IncludesWorkflow<SleepTimerFlow>]
[IncludesWorkflow<SignalWaitFlow>]
[IncludesWorkflow<ApprovalWaitFlow>]
[IncludesWorkflow<TxEmitFlow>]
internal static partial class SuiteBService
{
    internal const string Service = "bench-suite-b";
    internal const string PoolKey = "suite-b";
    internal const string NumberSchema = "bench.suiteb.number.v1";

    public static Pool SuiteBPool { get; } = new(PoolKey);

    public static MessageContract<int> NumberContract { get; } = new(NumberSchema, 1);

    public static WorkflowSignal<int> ReadySignal { get; } = new("bench.ready", NumberContract);

    public static MessageContract<OrderCompleted> OrderCompletedContract { get; } = new("bench.suiteb.order-completed.v1", 1);

    public static Job<int, int> AfterWakeWork { get; } = new("after-wake", 1)
    {
        InputSchema = NumberSchema,
        ResultSchema = NumberSchema,
        Pool = SuiteBPool,
        HandlerKey = "bench.suiteb.after-wake",
        Recovery = JobRecovery.Idempotent,
    };

    public static Job<int, int> RequestWork { get; } = new("request-work", 1)
    {
        InputSchema = NumberSchema,
        ResultSchema = NumberSchema,
        Pool = SuiteBPool,
        HandlerKey = "bench.suiteb.request",
        Recovery = JobRecovery.Idempotent,
    };

    public static Job<int, int> ApplyWork { get; } = new("apply-work", 1)
    {
        InputSchema = NumberSchema,
        ResultSchema = NumberSchema,
        Pool = SuiteBPool,
        HandlerKey = "bench.suiteb.apply",
        Recovery = JobRecovery.Idempotent,
    };

    public static Job<int, int> ProcessOrderWork { get; } = new("process-order", 1)
    {
        InputSchema = NumberSchema,
        ResultSchema = NumberSchema,
        Pool = SuiteBPool,
        HandlerKey = "bench.suiteb.process-order",
        Recovery = JobRecovery.Idempotent,
    };

    [Binding("bench.suiteb.sleep-duration")]
    internal static TimeSpan SelectSleepDuration(SleepState state) => TimeSpan.FromMilliseconds(state.DelayMs);

    [Binding("bench.suiteb.emit-order")]
    internal static OrderCompleted ProjectOrderCompleted(TxEmitState state, CompletionReceipt receipt) =>
        new(receipt.EmissionId, receipt.Scope, receipt.Revision, receipt.End, state.Run, state.Value);
}

[Workflow("b1-sleep", 1, "bench.suiteb.sleep.v1")]
internal sealed class SleepTimerFlow : Workflow<SleepState>
{
    public override WorkflowPlan<SleepState> Flow =>
    [
        Step("prepare", static s => s with { Value = s.Run + 1 }),
        Delay("sleep-timer", SuiteBService.SelectSleepDuration),
        Dispatch("after-wake", SuiteBService.AfterWakeWork, static s => s.Value, static s => s.Deadline, static (s, r) => s with { Value = r }),
        Finish("done"),
    ];
}

[Workflow("b2-signal", 1, "bench.suiteb.signal.v1")]
internal sealed class SignalWaitFlow : Workflow<SignalState>
{
    public override WorkflowPlan<SignalState> Flow =>
    [
        Dispatch("request", SuiteBService.RequestWork, static s => s.Run, static s => s.Deadline, static (s, r) => s with { Value = r }),
        AwaitSignal<int>(
            "wait-signal",
            SuiteBService.ReadySignal,
            static (s, payload) => s with { SignalValue = payload }),
        Dispatch("apply", SuiteBService.ApplyWork, static s => s.Value + s.SignalValue, static s => s.Deadline, static (s, r) => s with { Value = r }),
        Finish("done"),
    ];
}

[Workflow("b2-approval", 1, "bench.suiteb.approval.v1")]
internal sealed class ApprovalWaitFlow : Workflow<ApprovalState>
{
    public override WorkflowPlan<ApprovalState> Flow =>
    [
        Dispatch("request", SuiteBService.RequestWork, static s => s.Run, static s => s.Deadline, static (s, r) => s with { Value = r }),
        Approve("approve-gate", "bench.approve"),
        Dispatch("apply", SuiteBService.ApplyWork, static s => s.Value + 500, static s => s.Deadline, static (s, r) => s with { Value = r, Approved = true }),
        Finish("done"),
    ];
}

[Workflow("b3-tx-emit", 1, "bench.suiteb.txemit.v1")]
internal sealed class TxEmitFlow : Workflow<TxEmitState>
{
    public override WorkflowPlan<TxEmitState> Flow =>
    [
        Dispatch("process", SuiteBService.ProcessOrderWork, static s => s.Run, static s => s.Deadline, static (s, r) => s with { Value = r }),
        Emit("emitted", SuiteBService.OrderCompletedContract, SuiteBService.ProjectOrderCompleted),
    ];
}

[JsonSourceGenerationOptions(PropertyNamingPolicy = JsonKnownNamingPolicy.CamelCase)]
[JsonSerializable(typeof(SleepState))]
[JsonSerializable(typeof(SignalState))]
[JsonSerializable(typeof(ApprovalState))]
[JsonSerializable(typeof(TxEmitState))]
[JsonSerializable(typeof(OrderCompleted))]
[JsonSerializable(typeof(CompletionReceipt))]
[JsonSerializable(typeof(DateTimeOffset))]
[JsonSerializable(typeof(TimeSpan))]
[JsonSerializable(typeof(int))]
[JsonSerializable(typeof(bool))]
internal sealed partial class SuiteBJson : JsonSerializerContext;

#pragma warning restore BF113
