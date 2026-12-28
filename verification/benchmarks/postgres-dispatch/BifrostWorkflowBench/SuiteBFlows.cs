using System.Text.Json.Serialization;

using Bifrost.Execution;
using Bifrost.Services;
using Bifrost.Services.Routes;

// Benchmark graphs intentionally use simplified non-review terminal edges.
#pragma warning disable BF113

namespace BifrostWorkflowBench;

internal sealed record SignalState(int Run, DateTimeOffset Deadline, int Value, int Signal);

internal sealed record SleepState(int Run, DateTimeOffset Deadline, int Value, DateTimeOffset Due);

[Bifrost.Services.Service("bench-suite-b")]
[IncludesWorkflow<SleepFlow>]
[IncludesWorkflow<SignalFlow>]
[IncludesWorkflow<ApprovalFlow>]
internal static partial class SuiteBService
{
    internal const string ApprovalGrant = "bench.approver";

    public static Pool Work { get; } = new(SuiteHost.PoolKey);

    public static WorkflowSignal<int> Ready { get; } = new("bench.ready", new MessageContract<int>(SuiteHost.NumberSchema, 1));

    public static Job<StepInput, int> Before { get; } = new("before", 1) { InputSchema = SuiteHost.InputSchema, ResultSchema = SuiteHost.NumberSchema, Pool = Work, HandlerKey = "bench.before", Recovery = JobRecovery.Idempotent };

    public static Job<StepInput, int> After { get; } = new("after", 1) { InputSchema = SuiteHost.InputSchema, ResultSchema = SuiteHost.NumberSchema, Pool = Work, HandlerKey = "bench.after", Recovery = JobRecovery.Idempotent };

    public static Job<StepInput, int> Request { get; } = new("request", 1) { InputSchema = SuiteHost.InputSchema, ResultSchema = SuiteHost.NumberSchema, Pool = Work, HandlerKey = "bench.request", Recovery = JobRecovery.Idempotent };

    public static Job<StepInput, int> Apply { get; } = new("apply", 1) { InputSchema = SuiteHost.InputSchema, ResultSchema = SuiteHost.NumberSchema, Pool = Work, HandlerKey = "bench.apply", Recovery = JobRecovery.Idempotent };

    // The engine evaluates the duration once and stores the due time of the timer.
    [Binding("bench.until-due")]
    internal static TimeSpan UntilDue(SleepState state) => state.Due - DateTimeOffset.UtcNow;
}

[Workflow("sleep", 1, "bench.sleep.v1")]
internal sealed class SleepFlow : Workflow<SleepState>
{
    public override WorkflowPlan<SleepState> Flow =>
    [
        Dispatch("before", SuiteBService.Before, static s => new StepInput(s.Run, s.Value), static s => s.Deadline, static (s, r) => s with { Value = r }),
        Delay("sleep", SuiteBService.UntilDue),
        Dispatch("after", SuiteBService.After, static s => new StepInput(s.Run, s.Value), static s => s.Deadline, static (s, r) => s with { Value = r }),
        Finish("done"),
    ];
}

/// <summary>The driver replaces the wait timeout with the timeout of the profile.</summary>
[Workflow("signal", 1, "bench.signal.v1")]
internal sealed class SignalFlow : Workflow<SignalState>
{
    public override WorkflowPlan<SignalState> Flow =>
    [
        Dispatch("request", SuiteBService.Request, static s => new StepInput(s.Run, s.Value), static s => s.Deadline, static (s, r) => s with { Value = r }),
        AwaitSignal<int>("wait", SuiteBService.Ready, static (s, value) => s with { Signal = value }, timeout: TimeSpan.FromMinutes(1)),
        Dispatch("apply", SuiteBService.Apply, static s => new StepInput(s.Run, s.Value, s.Signal), static s => s.Deadline, static (s, r) => s with { Value = r }),
        Finish("done"),
    ];
}

/// <summary>The driver replaces the wait timeout with the timeout of the profile.</summary>
[Workflow("approval", 1, "bench.run.v1")]
internal sealed class ApprovalFlow : Workflow<RunState>
{
    public override WorkflowPlan<RunState> Flow =>
    [
        Dispatch("request", SuiteBService.Request, static s => new StepInput(s.Run, s.Value), static s => s.Deadline, static (s, r) => s with { Value = r }),
        Approve("wait", SuiteBService.ApprovalGrant, timeout: TimeSpan.FromMinutes(1)),
        Dispatch("apply", SuiteBService.Apply, static s => new StepInput(s.Run, s.Value, 1), static s => s.Deadline, static (s, r) => s with { Value = r }),
        Finish("done"),
    ];
}

[JsonSourceGenerationOptions(PropertyNamingPolicy = JsonKnownNamingPolicy.CamelCase)]
[JsonSerializable(typeof(StepInput))]
[JsonSerializable(typeof(RunState))]
[JsonSerializable(typeof(SignalState))]
[JsonSerializable(typeof(SleepState))]
[JsonSerializable(typeof(DateTimeOffset))]
[JsonSerializable(typeof(TimeSpan))]
[JsonSerializable(typeof(int))]
[JsonSerializable(typeof(bool))]
internal sealed partial class SuiteBJson : JsonSerializerContext;

#pragma warning restore BF113
