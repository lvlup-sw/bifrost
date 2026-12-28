using Bifrost.Durable.Workflow.Supervisor;

using PostgresDispatchBench;

namespace BifrostWorkflowBench;

/// <summary>The handlers of Suite A. All arms share the service and its handlers.</summary>
internal abstract class SuiteAWork : SuiteWork
{
    private static readonly SuiteService Shared = new(
        SuiteAService.CompiledService, SuiteAJson.Default.Options, new SuiteAServiceContinuationBindings(SuiteAJson.Default.Options).Activate);

    public override SuiteService Service => Shared;

    /// <summary>The attempts of <c>charge</c> that fail in this run.</summary>
    protected virtual int FailedCharges(int run) => 0;

    public override void Bind(SuiteHost host, DurableWorkerHandlerBuilder worker)
    {
        host.Step(worker, SuiteAService.Jobs.PrepareV1, "prepare", static input => input.Run * input.Operand);
        host.Step(worker, SuiteAService.Jobs.ArmV1, "arm", static input => input.Value + input.Operand);
        host.Step(worker, SuiteAService.Jobs.FinalizeV1, "finalize", static input => input.Value + input.Operand, static _ => true);
        host.Step(worker, SuiteAService.Jobs.ValidateV1, "validate", static input => 10 * input.Run);
        host.Step(worker, SuiteAService.Jobs.ProcessV1, "process", static input => input.Value + 1, static input => input.Value > 10 * input.Run);
        host.Step(worker, SuiteAService.Jobs.ReviewV1, "review", static input => input.Value + 1);
        host.Step(worker, SuiteAService.Jobs.AuditV1, "audit", static input => input.Value + 1);
        host.Step(worker, SuiteAService.Jobs.ApproveV1, "approve", static input => input.Value + 1, static _ => true);
        host.Step(worker, SuiteAService.Jobs.ReserveV1, "reserve", static input => 1000 + input.Run);
        host.Step(worker, SuiteAService.Jobs.ChargeV1, "charge", (input, attempt) => attempt <= FailedCharges(input.Run)
            ? throw new InvalidOperationException("The benchmark declines this charge.")
            : 2000 + input.Run);
        host.Step(worker, SuiteAService.Jobs.FulfillV1, "fulfill", static input => 3000 + input.Run, static _ => true);
        host.Step(worker, SuiteAService.Jobs.ReleaseV1, "release", static input => -input.Value, static _ => true);
    }
}

internal sealed class ForkWork(int arms) : SuiteAWork
{
    public override Task StartAsync(SuiteHost host, string scope, int run, DateTimeOffset due) =>
        host.StartRunAsync(arms == 4 ? SuiteAService.Workflows.Fork4V1 : SuiteAService.Workflows.Fork8V1, new RunState(run, host.Deadline, 0), scope);

    public override IEnumerable<WantRun> Want(int run) =>
    [
        new(string.Empty, $"fork{arms}", "Succeeded", Enumerable.Range(0, arms).Sum(arm => (run * arms) + arm) + arms, "prepare fork finalize end", "prepare finalize"),
        .. Enumerable.Range(0, arms).Select(arm => new WantRun($"fork:*:{arm}", $"fork{arms}", "Succeeded", (run * arms) + arm, $"arm-{arm} end", $"arm-{arm}")),
    ];
}

internal sealed class BranchLoopWork : SuiteAWork
{
    public override Task StartAsync(SuiteHost host, string scope, int run, DateTimeOffset due) =>
        host.StartRunAsync(SuiteAService.Workflows.BranchLoopV1, new LoopState(run, host.Deadline, 0, 0), scope);

    public override IEnumerable<WantRun> Want(int run) => run % 10 < 7
        ? [new(string.Empty, "branch-loop", "Succeeded", (10 * run) + 2, "validate process process end", "validate process process")]
        :
        [
            new(string.Empty, "branch-loop", "Succeeded", (10 * run) + 5, "validate review review review escalate end", "validate review review review"),
            new("escalate", "escalation", "Succeeded", (10 * run) + 5, "audit approve end", "audit approve"),
        ];

    public override Task<Action<SuiteRow>> CensusAsync(SuiteHost host, IReadOnlyList<StoredRun> runs)
    {
        int children = runs.Count(run => run.Branch.Length > 0);
        return Task.FromResult<Action<SuiteRow>>(row => row.Set("children", children));
    }
}

/// <summary>A retry run fails its first charge. A compensated run may charge only once and fails.</summary>
internal sealed class SagaWork(BenchProfile profile, bool retry, bool compensate) : SuiteAWork
{
    private readonly int _faultEvery = profile.Int("contract.retry.fault_every");

    public override int Attempts(BenchProfile limits) => compensate ? limits.Int("contract.terminal.max_attempts") : base.Attempts(limits);

    public override Task StartAsync(SuiteHost host, string scope, int run, DateTimeOffset due) =>
        host.StartRunAsync(SuiteAService.Workflows.SagaV1, new RunState(run, host.Deadline, 0), scope);

    public override IEnumerable<WantRun> Want(int run) => [BuildSagaWant(run)];

    private WantRun BuildSagaWant(int run)
    {
        if (compensate && Faulty(run))
        {
            return new(string.Empty, "saga", "Failed", -(1000 + run), "reserve charge reserve end", "reserve charge release");
        }

        string steps = retry && Faulty(run) ? "reserve charge charge fulfill" : "reserve charge fulfill";
        return new(string.Empty, "saga", "Succeeded", 3000 + run, "reserve charge fulfill end", steps);
    }

    public override IEnumerable<string> WantRetries(int run) => retry && Faulty(run) ? ["charge"] : [];

    public override IEnumerable<string> WantCompensations(int run) => compensate && Faulty(run) ? ["reserve"] : [];

    protected override int FailedCharges(int run) => (retry || compensate) && Faulty(run) ? 1 : 0;

    private bool Faulty(int run) => run % _faultEvery == 0;
}
