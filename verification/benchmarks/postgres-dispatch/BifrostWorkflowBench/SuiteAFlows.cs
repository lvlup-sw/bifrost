using System.Collections.Immutable;
using System.Text.Json.Serialization;

using Bifrost.Execution;
using Bifrost.Services;
using Bifrost.Services.Routes;

// Benchmark graphs intentionally use simplified non-review terminal edges.
#pragma warning disable BF113

namespace BifrostWorkflowBench;

internal sealed record LoopState(int Run, DateTimeOffset Deadline, int Value, int Iteration);

[Bifrost.Services.Service("bench-suite-a")]
[IncludesWorkflow<Fork4Flow>]
[IncludesWorkflow<Fork8Flow>]
[IncludesWorkflow<BranchLoopFlow>]
[IncludesWorkflow<EscalationFlow>]
[IncludesWorkflow<SagaFlow>]
internal static partial class SuiteAService
{
    public static Pool Work { get; } = new(SuiteHost.PoolKey);

    public static Job<StepInput, int> Prepare { get; } = new("prepare", 1) { InputSchema = SuiteHost.InputSchema, ResultSchema = SuiteHost.NumberSchema, Pool = Work, HandlerKey = "bench.prepare", Recovery = JobRecovery.Idempotent };

    public static Job<StepInput, int> Arm { get; } = new("arm", 1) { InputSchema = SuiteHost.InputSchema, ResultSchema = SuiteHost.NumberSchema, Pool = Work, HandlerKey = "bench.arm", Recovery = JobRecovery.Idempotent };

    public static Job<StepInput, int> Finalize { get; } = new("finalize", 1) { InputSchema = SuiteHost.InputSchema, ResultSchema = SuiteHost.NumberSchema, Pool = Work, HandlerKey = "bench.finalize", Recovery = JobRecovery.Idempotent };

    public static Job<StepInput, int> Validate { get; } = new("validate", 1) { InputSchema = SuiteHost.InputSchema, ResultSchema = SuiteHost.NumberSchema, Pool = Work, HandlerKey = "bench.validate", Recovery = JobRecovery.Idempotent };

    public static Job<StepInput, int> Process { get; } = new("process", 1) { InputSchema = SuiteHost.InputSchema, ResultSchema = SuiteHost.NumberSchema, Pool = Work, HandlerKey = "bench.process", Recovery = JobRecovery.Idempotent };

    public static Job<StepInput, int> Review { get; } = new("review", 1) { InputSchema = SuiteHost.InputSchema, ResultSchema = SuiteHost.NumberSchema, Pool = Work, HandlerKey = "bench.review", Recovery = JobRecovery.Idempotent };

    public static Job<StepInput, int> Audit { get; } = new("audit", 1) { InputSchema = SuiteHost.InputSchema, ResultSchema = SuiteHost.NumberSchema, Pool = Work, HandlerKey = "bench.audit", Recovery = JobRecovery.Idempotent };

    public static Job<StepInput, int> Approve { get; } = new("approve", 1) { InputSchema = SuiteHost.InputSchema, ResultSchema = SuiteHost.NumberSchema, Pool = Work, HandlerKey = "bench.approve", Recovery = JobRecovery.Idempotent };

    public static Job<StepInput, int> Reserve { get; } = new("reserve", 1) { InputSchema = SuiteHost.InputSchema, ResultSchema = SuiteHost.NumberSchema, Pool = Work, HandlerKey = "bench.reserve", Recovery = JobRecovery.Idempotent };

    public static Job<StepInput, int> Charge { get; } = new("charge", 1) { InputSchema = SuiteHost.InputSchema, ResultSchema = SuiteHost.NumberSchema, Pool = Work, HandlerKey = "bench.charge", Recovery = JobRecovery.Idempotent };

    public static Job<StepInput, int> Fulfill { get; } = new("fulfill", 1) { InputSchema = SuiteHost.InputSchema, ResultSchema = SuiteHost.NumberSchema, Pool = Work, HandlerKey = "bench.fulfill", Recovery = JobRecovery.Idempotent };

    public static Job<StepInput, int> Release { get; } = new("release", 1) { InputSchema = SuiteHost.InputSchema, ResultSchema = SuiteHost.NumberSchema, Pool = Work, HandlerKey = "bench.release", Recovery = JobRecovery.Idempotent };

    [Binding("bench.join")]
    internal static RunState Join(RunState seed, ImmutableArray<JoinedWorkflowArm<RunState>> arms) => seed with { Value = arms.Sum(static arm => arm.State.Value) };

    [Binding("bench.release-input")]
    internal static StepInput ReleaseInput(RunState state, CompensationContext _) => new(state.Run, state.Value);

    [Binding("bench.release-result")]
    internal static RunState ReleaseResult(RunState state, int result) => state with { Value = result };

    [Binding("bench.release-deadline")]
    internal static DateTimeOffset ReleaseDeadline(RunState state, CompensationContext _) => state.Deadline;
}

[Workflow("fork4", 1, "bench.run.v1")]
internal sealed class Fork4Flow : Workflow<RunState>
{
    public override WorkflowPlan<RunState> Flow =>
    [
        Dispatch("prepare", SuiteAService.Prepare, static s => new StepInput(s.Run, 0, 4), static s => s.Deadline, static (s, r) => s with { Value = r }),
        Parallel(
            "fork",
            "join",
            [
                Arm("arm-0", [Dispatch("arm-0", SuiteAService.Arm, static s => new StepInput(s.Run, s.Value, 0), static s => s.Deadline, static (s, r) => s with { Value = r })]),
                Arm("arm-1", [Dispatch("arm-1", SuiteAService.Arm, static s => new StepInput(s.Run, s.Value, 1), static s => s.Deadline, static (s, r) => s with { Value = r })]),
                Arm("arm-2", [Dispatch("arm-2", SuiteAService.Arm, static s => new StepInput(s.Run, s.Value, 2), static s => s.Deadline, static (s, r) => s with { Value = r })]),
                Arm("arm-3", [Dispatch("arm-3", SuiteAService.Arm, static s => new StepInput(s.Run, s.Value, 3), static s => s.Deadline, static (s, r) => s with { Value = r })]),
            ],
            SuiteAService.Join),
        Dispatch("finalize", SuiteAService.Finalize, static s => new StepInput(s.Run, s.Value, 4), static s => s.Deadline, static (s, r) => s with { Value = r }),
        Finish("done"),
    ];
}

[Workflow("fork8", 1, "bench.run.v1")]
internal sealed class Fork8Flow : Workflow<RunState>
{
    public override WorkflowPlan<RunState> Flow =>
    [
        Dispatch("prepare", SuiteAService.Prepare, static s => new StepInput(s.Run, 0, 8), static s => s.Deadline, static (s, r) => s with { Value = r }),
        Parallel(
            "fork",
            "join",
            [
                Arm("arm-0", [Dispatch("arm-0", SuiteAService.Arm, static s => new StepInput(s.Run, s.Value, 0), static s => s.Deadline, static (s, r) => s with { Value = r })]),
                Arm("arm-1", [Dispatch("arm-1", SuiteAService.Arm, static s => new StepInput(s.Run, s.Value, 1), static s => s.Deadline, static (s, r) => s with { Value = r })]),
                Arm("arm-2", [Dispatch("arm-2", SuiteAService.Arm, static s => new StepInput(s.Run, s.Value, 2), static s => s.Deadline, static (s, r) => s with { Value = r })]),
                Arm("arm-3", [Dispatch("arm-3", SuiteAService.Arm, static s => new StepInput(s.Run, s.Value, 3), static s => s.Deadline, static (s, r) => s with { Value = r })]),
                Arm("arm-4", [Dispatch("arm-4", SuiteAService.Arm, static s => new StepInput(s.Run, s.Value, 4), static s => s.Deadline, static (s, r) => s with { Value = r })]),
                Arm("arm-5", [Dispatch("arm-5", SuiteAService.Arm, static s => new StepInput(s.Run, s.Value, 5), static s => s.Deadline, static (s, r) => s with { Value = r })]),
                Arm("arm-6", [Dispatch("arm-6", SuiteAService.Arm, static s => new StepInput(s.Run, s.Value, 6), static s => s.Deadline, static (s, r) => s with { Value = r })]),
                Arm("arm-7", [Dispatch("arm-7", SuiteAService.Arm, static s => new StepInput(s.Run, s.Value, 7), static s => s.Deadline, static (s, r) => s with { Value = r })]),
            ],
            SuiteAService.Join),
        Dispatch("finalize", SuiteAService.Finalize, static s => new StepInput(s.Run, s.Value, 8), static s => s.Deadline, static (s, r) => s with { Value = r }),
        Finish("done"),
    ];
}

[Workflow("escalation", 1, "bench.run.v1")]
internal sealed class EscalationFlow : Workflow<RunState>
{
    public override WorkflowPlan<RunState> Flow =>
    [
        Dispatch("audit", SuiteAService.Audit, static s => new StepInput(s.Run, s.Value), static s => s.Deadline, static (s, r) => s with { Value = r }),
        Dispatch("approve", SuiteAService.Approve, static s => new StepInput(s.Run, s.Value), static s => s.Deadline, static (s, r) => s with { Value = r }),
        Finish("done"),
    ];
}

[Workflow("branch-loop", 1, "bench.loop.v1")]
internal sealed class BranchLoopFlow : Workflow<LoopState>
{
    public override WorkflowPlan<LoopState> Flow =>
    [
        Dispatch("validate", SuiteAService.Validate, static s => new StepInput(s.Run, s.Value), static s => s.Deadline, static (s, r) => s with { Value = r }),
        Switch(
            "route",
            [
                When(
                    "standard",
                    static s => s.Run % 10 < 7,
                    [
                        RepeatWhile(
                            "process-loop",
                            2,
                            static s => s.Iteration < 2,
                            [Dispatch("process", SuiteAService.Process, static s => new StepInput(s.Run, s.Value), static s => s.Deadline, static (s, r) => s with { Value = r, Iteration = s.Iteration + 1 })]),
                    ]),
            ],
            otherwise:
            [
                RepeatWhile(
                    "review-loop",
                    3,
                    static s => s.Iteration < 3,
                    [Dispatch("review", SuiteAService.Review, static s => new StepInput(s.Run, s.Value), static s => s.Deadline, static (s, r) => s with { Value = r, Iteration = s.Iteration + 1 })]),
                Call<RunState, EscalationFlow>("escalate", static s => new RunState(s.Run, s.Deadline, s.Value), static (s, child) => s with { Value = child.Value }),
            ]),
        Finish("done"),
    ];
}

[Workflow("saga", 1, "bench.run.v1")]
internal sealed class SagaFlow : Workflow<RunState>
{
    public override WorkflowPlan<RunState> Flow =>
    [
        Dispatch(
            "reserve",
            SuiteAService.Reserve,
            static s => new StepInput(s.Run, s.Value),
            static s => s.Deadline,
            static (s, r) => s with { Value = r },
            policy: new VisitPolicy<RunState>(Compensation: CompensateJob("release", SuiteAService.Release, SuiteAService.ReleaseInput, onSuccess: SuiteAService.ReleaseResult, admissionDeadline: SuiteAService.ReleaseDeadline))),
        Dispatch("charge", SuiteAService.Charge, static s => new StepInput(s.Run, s.Value), static s => s.Deadline, static (s, r) => s with { Value = r }),
        Dispatch("fulfill", SuiteAService.Fulfill, static s => new StepInput(s.Run, s.Value), static s => s.Deadline, static (s, r) => s with { Value = r }),
        Finish("done"),
    ];
}

[JsonSourceGenerationOptions(PropertyNamingPolicy = JsonKnownNamingPolicy.CamelCase)]
[JsonSerializable(typeof(StepInput))]
[JsonSerializable(typeof(RunState))]
[JsonSerializable(typeof(JoinedWorkflowArm<RunState>))]
[JsonSerializable(typeof(ImmutableArray<JoinedWorkflowArm<RunState>>))]
[JsonSerializable(typeof(LoopState))]
[JsonSerializable(typeof(CompensationContext))]
[JsonSerializable(typeof(DateTimeOffset))]
[JsonSerializable(typeof(int))]
[JsonSerializable(typeof(bool))]
internal sealed partial class SuiteAJson : JsonSerializerContext;

#pragma warning restore BF113
