using System.Collections.Immutable;
using Bifrost.Builders;
using Bifrost.Services;
using Bifrost.Services.Compilation;

namespace Bifrost.Tests.Traces;

/// <summary>A job that a compiled trace program declares, with the node that it serves.</summary>
public sealed record TraceJob(string NodeKey, string Workflow, bool Compensation, VersionedKey Key, string HandlerId);

/// <summary>A trace program after compilation by the present service compiler.</summary>
public sealed record TraceProgram(CompiledService Service, ImmutableArray<TraceJob> Jobs, string StateSchema, string PoolName);

/// <summary>Builds a real service catalog from the data of a trace. Every function is a named binding that the host interprets.</summary>
public static class TraceProgramBuilder
{
    /// <summary>The schema id of the integer state and of every job.</summary>
    public const string NumberSchema = "trace.number.v1";

    /// <summary>The pool that holds every job.</summary>
    public const string Pool = "main";

    /// <summary>The binding id of a role of a node.</summary>
    public static string Binding(string workflow, string node, string role) => $"t.{workflow}.{node}.{role}";

    /// <summary>Compiles a trace into a service. Fails the test when the compiler rejects it.</summary>
    public static TraceProgram Build(TraceDocument document)
    {
        var svc = Service.Create("trace-" + document.Name);
        var number = new Schema<int>(NumberSchema);
        var pool = svc.Pool(Pool).PerTenantConcurrency(8);
        var builders = new Dictionary<string, WorkflowBuilder<int>>(StringComparer.Ordinal);
        var jobs = ImmutableArray.CreateBuilder<TraceJob>();

        foreach (var workflow in document.Workflows)
        {
            var wf = svc.Workflow(workflow.Name, 1, number);
            builders[workflow.Name] = wf;
            foreach (var node in workflow.Nodes)
            {
                Declare(svc, pool, number, document, workflow.Name, wf, node, builders, jobs);
            }

            wf.Entry(workflow.Entry);
        }

        var compiled = ServiceCompiler.Compile(svc.Build());
        var service = compiled.Service
            ?? throw new InvalidOperationException("The trace '" + document.Name + "' does not compile: " + string.Join("; ", compiled.Diagnostics));
        return new TraceProgram(service, jobs.ToImmutable(), NumberSchema, Pool);
    }

    private static void Declare(
        ServiceBuilder svc,
        PoolBuilder pool,
        Schema<int> number,
        TraceDocument document,
        string wfName,
        WorkflowBuilder<int> wf,
        TraceNode node,
        Dictionary<string, WorkflowBuilder<int>> builders,
        ImmutableArray<TraceJob>.Builder jobs)
    {
        string key = node.Key;
        switch (node.Kind)
        {
            case "step":
                wf.Step(key, Binding(wfName, key, "step"), Unbound.Step, node.Next);
                break;

            case "dispatch":
                DeclareDispatch(svc, pool, number, wfName, wf, node, jobs);
                break;

            case "branch":
                wf.Branch(key, branch =>
                {
                    for (int i = 0; i < node.Cases.Length; i++)
                    {
                        branch.When("case" + i, Binding(wfName, key, "case" + i), Unbound.Guard, node.Cases[i].Next!);
                    }

                    branch.Otherwise(node.Otherwise!);
                });
                break;

            case "loop":
                wf.Loop(key, node.Max, Binding(wfName, key, "guard"), Unbound.Guard, node.Body!, node.Exit!);
                break;

            case "fork":
                wf.Fork(key, node.Arms);
                break;

            case "join":
                wf.JoinAll(key, node.Next, Binding(wfName, key, "merge"), Unbound.Merge, node.Sources);
                break;

            case "approval":
                wf.Approval(key, "approvers", node.Approved, node.Rejected,
                    node.TimeoutSeconds > 0 ? (Action<NodePolicyBuilder<int>>)(policy => policy.Timeout(TimeSpan.FromSeconds(node.TimeoutSeconds))) : null);
                break;

            case "subworkflow":
                wf.Subworkflow(
                    key,
                    builders[node.Child!],
                    Binding(wfName, key, "input"),
                    Unbound.Step,
                    Binding(wfName, key, "completion"),
                    Unbound.Reduce,
                    node.Next);
                break;

            case "firstchild":
                wf.AwaitFirstChild(
                    key,
                    builders[node.Child!],
                    node.Limit,
                    Binding(wfName, key, "select"),
                    Unbound.Select,
                    Binding(wfName, key, "fold"),
                    Unbound.Fold,
                    node.Next);
                break;

            case "sleep":
                wf.Sleep(key, Binding(wfName, key, "duration"), Unbound.Duration, node.Next);
                break;

            case "signal":
                wf.Signal(
                    key,
                    node.SignalName!,
                    number,
                    Binding(wfName, key, "signaled"),
                    Unbound.Reduce,
                    node.OnSignal?.Next,
                    node.OnTimeout?.Next,
                    node.OnTimeout is null ? null : Binding(wfName, key, "timedout"),
                    node.OnTimeout is null ? null : Unbound.Step,
                    node.TimeoutSeconds > 0 ? (Action<NodePolicyBuilder<int>>)(policy => policy.Timeout(TimeSpan.FromSeconds(node.TimeoutSeconds))) : null);
                break;

            case "end":
                wf.End(key);
                break;

            default:
                throw new InvalidOperationException($"Unknown trace node kind '{node.Kind}'.");
        }
    }

    private static void DeclareDispatch(
        ServiceBuilder svc,
        PoolBuilder pool,
        Schema<int> number,
        string wfName,
        WorkflowBuilder<int> wf,
        TraceNode node,
        ImmutableArray<TraceJob>.Builder jobs)
    {
        string key = node.Key;
        string jobName = $"j-{wfName}-{key}";
        string handler = $"h.{wfName}.{key}";
        var job = svc.Job(jobName, 1, number, number).In(pool).Recovery(JobRecovery.Idempotent).Handler(handler);
        jobs.Add(new TraceJob(key, wfName, false, job.Key, handler));

        JobBuilder<int, int>? undo = null;
        if (node.Compensation is not null)
        {
            string undoHandler = $"hu.{wfName}.{key}";
            undo = svc.Job($"u-{wfName}-{key}", 1, number, number).In(pool).Recovery(JobRecovery.Idempotent).Handler(undoHandler);
            jobs.Add(new TraceJob(key, wfName, true, undo.Key, undoHandler));
        }

        wf.Dispatch(
            key,
            job,
            d =>
            {
                d.Request(Binding(wfName, key, "request"), Unbound.Step);
                d.Deadline(Binding(wfName, key, "deadline"), Unbound.Deadline);
                if (node.Operation is not null)
                {
                    d.Operation(Binding(wfName, key, "operation"), Unbound.Operation);
                }

                d.OnSuccess(Binding(wfName, key, "success"), Unbound.Reduce, node.Success?.Next);
                if (node.Failure is not null)
                {
                    d.OnFailure(Binding(wfName, key, "failure"), Unbound.ReduceFailure, node.Failure.Next);
                }

                if (node.Cancelled is not null)
                {
                    d.OnCancelled(Binding(wfName, key, "cancelled"), Unbound.ReduceCancelled, node.Cancelled.Next);
                }

                if (node.Superseded is not null)
                {
                    d.OnSuperseded(Binding(wfName, key, "superseded"), Unbound.ReduceSuperseded, node.Superseded.Next);
                }

                if (node.Review is not null)
                {
                    d.OnReviewRequired(Binding(wfName, key, "review"), Unbound.ReduceReview, node.Review.Next);
                }
            },
            policy =>
            {
                if (node.Retry is { } attempts)
                {
                    policy.Retry(attempts, TimeSpan.Zero);
                }

                if (undo is not null)
                {
                    policy.CompensateJob(
                        "undo-" + key,
                        undo,
                        Binding(wfName, key, "undo-request"),
                        Unbound.CompensationRequest,
                        onSuccessBinding: Binding(wfName, key, "undo-apply"),
                        onSuccess: Unbound.Reduce);
                }
            });
    }

    /// <summary>
    /// Static methods with the signatures that the builder wants. The host interprets the binding, so none of them ever runs.
    /// </summary>
    private static class Unbound
    {
        public static int Step(int state) => throw new NotSupportedException();

        public static bool Guard(int state) => throw new NotSupportedException();

        public static DateTimeOffset Deadline(int state) => throw new NotSupportedException();

        public static TimeSpan Duration(int state) => throw new NotSupportedException();

        public static OperationKey Operation(int state) => throw new NotSupportedException();

        public static int Reduce(int state, int result) => throw new NotSupportedException();

        public static int ReduceFailure(int state, DispatchFailure failure) => throw new NotSupportedException();

        public static int ReduceCancelled(int state, DispatchCancellation cancellation) => throw new NotSupportedException();

        public static int ReduceSuperseded(int state, DispatchSupersession supersession) => throw new NotSupportedException();

        public static int ReduceReview(int state, DispatchReviewRequired review) => throw new NotSupportedException();

        public static int CompensationRequest(int state, CompensationContext context) => throw new NotSupportedException();

        public static int Merge(int state, ImmutableArray<JoinedWorkflowArm<int>> arms) => throw new NotSupportedException();

        public static ChildSelection<int> Select(int state) => throw new NotSupportedException();

        public static int Fold(int state, ChildCompletion<int> completion) => throw new NotSupportedException();
    }
}
