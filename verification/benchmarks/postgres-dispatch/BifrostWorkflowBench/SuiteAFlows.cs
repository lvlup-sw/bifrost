using System.Collections.Immutable;
using System.Text.Json.Serialization;

using Bifrost.Execution;
using Bifrost.Services;
using Bifrost.Services.Routes;

// Benchmark graphs intentionally use simplified non-review terminal edges.
#pragma warning disable BF113

namespace BifrostWorkflowBench;

internal sealed record ForkState(int Run, DateTimeOffset Deadline, int Value);

internal sealed record BranchLoopState(int Run, DateTimeOffset Deadline, int Iter, int Value, bool Escalated);

internal sealed record ChildState(int Run, DateTimeOffset Deadline, int Value);

internal sealed record SagaState(int Run, DateTimeOffset Deadline, int Value, bool Reserved, bool Compensated);

[Bifrost.Services.Service(Service)]
[IncludesWorkflow<Fork4Flow>]
[IncludesWorkflow<Fork8Flow>]
[IncludesWorkflow<BranchLoopFlow>]
[IncludesWorkflow<EscalationChildFlow>]
[IncludesWorkflow<SagaFlow>]
internal static partial class SuiteAService
{
    internal const string Service = "bench-suite-a";
    internal const string PoolKey = "suite-a";
    internal const string NumberSchema = "bench.suitea.number.v1";

    public static Pool SuiteAPool { get; } = new(PoolKey);

    public static Job<int, int> ArmWork { get; } = new("arm-work", 1)
    {
        InputSchema = NumberSchema,
        ResultSchema = NumberSchema,
        Pool = SuiteAPool,
        HandlerKey = "bench.suitea.arm",
        Recovery = JobRecovery.Idempotent,
    };

    public static Job<int, int> FinalizeWork { get; } = new("finalize-work", 1)
    {
        InputSchema = NumberSchema,
        ResultSchema = NumberSchema,
        Pool = SuiteAPool,
        HandlerKey = "bench.suitea.finalize",
        Recovery = JobRecovery.Idempotent,
    };

    public static Job<int, int> LoopWork { get; } = new("loop-work", 1)
    {
        InputSchema = NumberSchema,
        ResultSchema = NumberSchema,
        Pool = SuiteAPool,
        HandlerKey = "bench.suitea.loop",
        Recovery = JobRecovery.Idempotent,
    };

    public static Job<int, int> ChildWork { get; } = new("child-work", 1)
    {
        InputSchema = NumberSchema,
        ResultSchema = NumberSchema,
        Pool = SuiteAPool,
        HandlerKey = "bench.suitea.child",
        Recovery = JobRecovery.Idempotent,
    };

    public static Job<int, int> ReserveWork { get; } = new("reserve-work", 1)
    {
        InputSchema = NumberSchema,
        ResultSchema = NumberSchema,
        Pool = SuiteAPool,
        HandlerKey = "bench.suitea.reserve",
        Recovery = JobRecovery.Idempotent,
    };

    public static Job<int, int> ChargeWork { get; } = new("charge-work", 1)
    {
        InputSchema = NumberSchema,
        ResultSchema = NumberSchema,
        Pool = SuiteAPool,
        HandlerKey = "bench.suitea.charge",
        Recovery = JobRecovery.Idempotent,
    };

    public static Job<int, int> FulfillWork { get; } = new("fulfill-work", 1)
    {
        InputSchema = NumberSchema,
        ResultSchema = NumberSchema,
        Pool = SuiteAPool,
        HandlerKey = "bench.suitea.fulfill",
        Recovery = JobRecovery.Idempotent,
    };

    public static Job<int, int> ReleaseWork { get; } = new("release-work", 1)
    {
        InputSchema = NumberSchema,
        ResultSchema = NumberSchema,
        Pool = SuiteAPool,
        HandlerKey = "bench.suitea.release",
        Recovery = JobRecovery.Idempotent,
    };

    internal static int ExpectedForkChecksum(int runIndex, int arms)
    {
        int sum = 0;
        int seed = runIndex + 1;
        for (int a = 0; a < arms; a++)
        {
            sum += (seed * arms) + a + 1;
        }

        return (sum * 10) + arms;
    }

    internal static int ExpectedBranchLoopChecksum(int runIndex) =>
        (runIndex % 10) < 7
            ? 1000 + (runIndex * 10) + 2
            : 2000 + (runIndex * 10) + 5;

    [Binding("bench.suitea.merge-fork")]
    internal static ForkState MergeForkArms(ForkState seed, ImmutableArray<JoinedWorkflowArm<ForkState>> arms)
    {
        int sum = 0;
        foreach (var arm in arms)
        {
            sum += arm.State.Value;
        }

        return seed with { Value = sum };
    }

    [Binding("bench.suitea.release-req")]
    internal static int ReleaseRequest(SagaState state, CompensationContext _) => state.Run;

    [Binding("bench.suitea.release-apply")]
    internal static SagaState ReleaseApply(SagaState state, int result) => state with { Value = result, Compensated = true };

    [Binding("bench.suitea.release-deadline")]
    internal static DateTimeOffset ReleaseDeadline(SagaState state, CompensationContext _) => state.Deadline;
}

[Workflow("fork4", 1, "bench.suitea.fork.v1")]
internal sealed class Fork4Flow : Workflow<ForkState>
{
    public override WorkflowPlan<ForkState> Flow =>
    [
        Step("prepare", static s => s with { Value = s.Run + 1 }),
        Parallel(
            "fork",
            "join",
            [
                Arm("arm0", [Dispatch("arm-0", SuiteAService.ArmWork, static s => (s.Value * 4) + 0, static s => s.Deadline, static (s, r) => s with { Value = r })]),
                Arm("arm1", [Dispatch("arm-1", SuiteAService.ArmWork, static s => (s.Value * 4) + 1, static s => s.Deadline, static (s, r) => s with { Value = r })]),
                Arm("arm2", [Dispatch("arm-2", SuiteAService.ArmWork, static s => (s.Value * 4) + 2, static s => s.Deadline, static (s, r) => s with { Value = r })]),
                Arm("arm3", [Dispatch("arm-3", SuiteAService.ArmWork, static s => (s.Value * 4) + 3, static s => s.Deadline, static (s, r) => s with { Value = r })]),
            ],
            SuiteAService.MergeForkArms),
        Dispatch("finalize", SuiteAService.FinalizeWork, static s => s.Value, static s => s.Deadline, static (s, r) => s with { Value = r }),
        Finish("done"),
    ];
}

[Workflow("fork8", 1, "bench.suitea.fork.v1")]
internal sealed class Fork8Flow : Workflow<ForkState>
{
    public override WorkflowPlan<ForkState> Flow =>
    [
        Step("prepare", static s => s with { Value = s.Run + 1 }),
        Parallel(
            "fork",
            "join",
            [
                Arm("arm0", [Dispatch("arm-0", SuiteAService.ArmWork, static s => (s.Value * 8) + 0, static s => s.Deadline, static (s, r) => s with { Value = r })]),
                Arm("arm1", [Dispatch("arm-1", SuiteAService.ArmWork, static s => (s.Value * 8) + 1, static s => s.Deadline, static (s, r) => s with { Value = r })]),
                Arm("arm2", [Dispatch("arm-2", SuiteAService.ArmWork, static s => (s.Value * 8) + 2, static s => s.Deadline, static (s, r) => s with { Value = r })]),
                Arm("arm3", [Dispatch("arm-3", SuiteAService.ArmWork, static s => (s.Value * 8) + 3, static s => s.Deadline, static (s, r) => s with { Value = r })]),
                Arm("arm4", [Dispatch("arm-4", SuiteAService.ArmWork, static s => (s.Value * 8) + 4, static s => s.Deadline, static (s, r) => s with { Value = r })]),
                Arm("arm5", [Dispatch("arm-5", SuiteAService.ArmWork, static s => (s.Value * 8) + 5, static s => s.Deadline, static (s, r) => s with { Value = r })]),
                Arm("arm6", [Dispatch("arm-6", SuiteAService.ArmWork, static s => (s.Value * 8) + 6, static s => s.Deadline, static (s, r) => s with { Value = r })]),
                Arm("arm7", [Dispatch("arm-7", SuiteAService.ArmWork, static s => (s.Value * 8) + 7, static s => s.Deadline, static (s, r) => s with { Value = r })]),
            ],
            SuiteAService.MergeForkArms),
        Dispatch("finalize", SuiteAService.FinalizeWork, static s => s.Value, static s => s.Deadline, static (s, r) => s with { Value = r }),
        Finish("done"),
    ];
}

[Workflow("escalation-child", 1, "bench.suitea.child.v1")]
internal sealed class EscalationChildFlow : Workflow<ChildState>
{
    public override WorkflowPlan<ChildState> Flow =>
    [
        Dispatch("child-audit", SuiteAService.ChildWork, static s => s.Value, static s => s.Deadline, static (s, r) => s with { Value = r }),
        Dispatch("child-approve", SuiteAService.ChildWork, static s => s.Value, static s => s.Deadline, static (s, r) => s with { Value = r }),
        Finish("child-done"),
    ];
}

[Workflow("branch-loop", 1, "bench.suitea.branchloop.v1")]
internal sealed class BranchLoopFlow : Workflow<BranchLoopState>
{
    public override WorkflowPlan<BranchLoopState> Flow =>
    [
        Step("validate", static s => (s.Run % 10) < 7
            ? s with { Escalated = false, Value = 1000 + (s.Run * 10) }
            : s with { Escalated = true, Value = 2000 + (s.Run * 10) }),
        Switch(
            "route",
            [
                When(
                    "standard",
                    static s => !s.Escalated,
                    [
                        RepeatWhile(
                            "std-loop",
                            2,
                            static s => s.Iter < 2,
                            [
                                Dispatch(
                                    "std-step",
                                    SuiteAService.LoopWork,
                                    static s => s.Value,
                                    static s => s.Deadline,
                                    static (s, r) => s with { Iter = s.Iter + 1, Value = r }),
                            ]),
                    ]),
            ],
            otherwise:
            [
                RepeatWhile(
                    "esc-loop",
                    3,
                    static s => s.Iter < 3,
                    [
                        Dispatch(
                            "esc-step",
                            SuiteAService.LoopWork,
                            static s => s.Value,
                            static s => s.Deadline,
                            static (s, r) => s with { Iter = s.Iter + 1, Value = r }),
                    ]),
                Call<ChildState, EscalationChildFlow>(
                    "escalate-child",
                    static s => new ChildState(s.Run, s.Deadline, s.Value),
                    static (s, child) => s with { Value = child.Value }),
            ]),
        Finish("done"),
    ];
}

[Workflow("saga", 1, "bench.suitea.saga.v1")]
internal sealed class SagaFlow : Workflow<SagaState>
{
    public override WorkflowPlan<SagaState> Flow =>
    [
        Dispatch(
            "reserve",
            SuiteAService.ReserveWork,
            static s => s.Run,
            static s => s.Deadline,
            static (s, r) => s with { Value = r, Reserved = true },
            policy: new VisitPolicy<SagaState>(Compensation: CompensateJob(
                "release-reserve",
                SuiteAService.ReleaseWork,
                SuiteAService.ReleaseRequest,
                onSuccess: SuiteAService.ReleaseApply,
                admissionDeadline: SuiteAService.ReleaseDeadline))),
        Dispatch(
            "charge",
            SuiteAService.ChargeWork,
            static s => s.Run,
            static s => s.Deadline,
            static (s, r) => s with { Value = r },
            policy: new(Retry: new RetryPolicy(3, TimeSpan.Zero))),
        Dispatch(
            "fulfill",
            SuiteAService.FulfillWork,
            static s => s.Run,
            static s => s.Deadline,
            static (s, r) => s with { Value = r }),
        Finish("done"),
    ];
}

[JsonSourceGenerationOptions(PropertyNamingPolicy = JsonKnownNamingPolicy.CamelCase)]
[JsonSerializable(typeof(ForkState))]
[JsonSerializable(typeof(JoinedWorkflowArm<ForkState>))]
[JsonSerializable(typeof(ImmutableArray<JoinedWorkflowArm<ForkState>>))]
[JsonSerializable(typeof(BranchLoopState))]
[JsonSerializable(typeof(ChildState))]
[JsonSerializable(typeof(SagaState))]
[JsonSerializable(typeof(CompensationContext))]
[JsonSerializable(typeof(DateTimeOffset))]
[JsonSerializable(typeof(int))]
[JsonSerializable(typeof(bool))]
internal sealed partial class SuiteAJson : JsonSerializerContext;

#pragma warning restore BF113
