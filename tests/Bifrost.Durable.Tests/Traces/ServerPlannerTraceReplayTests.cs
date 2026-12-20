using System.Text.Json;
using Bifrost.Durable.Allocation;
using Bifrost.Durable.Workflow;
using Bifrost.Durable.Workflow.Kernel;
using Bifrost.Durable.Workflow.Registry;
using Bifrost.Execution.Continuation;
using Bifrost.Services.Tests.Traces;
using Bifrost.Tests.Traces;

namespace Bifrost.Durable.Tests.Traces;

/// <summary>Replays planner and wait cases through the server's published-program planner with scripted worker results.</summary>
public sealed class ServerPlannerTraceReplayTests
{
    private static readonly DateTimeOffset Now = new(2028, 3, 15, 10, 0, 0, TimeSpan.Zero);

    /// <summary>The planner goldens plus the approval, signal and sleep goldens recorded by the local host.</summary>
    public static IEnumerable<Func<TraceDocument>> ServerTraces() =>
        TraceFiles.LoadAll(typeof(ServerPlannerTraceReplayTests).Assembly)
            .Where(trace => trace.Hosts.Contains("planner") || trace.Workflows.SelectMany(w => w.Nodes)
                .Any(node => node.Kind is "approval" or "signal" or "sleep"))
            .Select<TraceDocument, Func<TraceDocument>>(trace => () => trace);

    [Test]
    public async Task APureForkFoldsBothArmsAndJoinsAtEntry()
    {
        var source = TraceFiles.LoadAll(typeof(ServerPlannerTraceReplayTests).Assembly).Single(trace => trace.Name == "fork-join-sum");
        var workflow = source.Workflows.Single();
        var left = workflow.Nodes.Single(node => node.Key == "left");
        var nodes = workflow.Nodes.Select(node => node.Key == "right" ? left with { Key = "right" } : node).ToArray();
        var trace = source with { Workflows = [workflow with { Nodes = nodes }] };
        var lowered = TracePortableProgram.Lower(trace, TraceProgramBuilder.Build(trace).Service, TraceMutation.None);
        var program = ServerProgram.Create(new ResolvedProgram.Published("trace-tenant", lowered.Service));
        var run = program.Run("pure-fork", 1, trace.Workflow, 1);
        var result = program.PlanStart(run, JsonSerializer.SerializeToElement(trace.Initial), Now);
        await Assert.That(result.Status).IsEqualTo("Succeeded");
        await Assert.That(result.StateElement.GetInt64()).IsEqualTo(102L);
    }

    [Test]
    [MethodDataSource(nameof(ServerTraces))]
    public async Task ServerPlansTheGoldenTransitions(TraceDocument trace)
    {
        var lowered = TracePortableProgram.Lower(trace, TraceProgramBuilder.Build(trace).Service, TraceMutation.None);
        var program = ServerProgram.Create(new ResolvedProgram.Published("trace-tenant", lowered.Service));
        var functions = WorkflowProgramResolver.For(program.Catalog).FunctionsOf(program.Activation)!;
        var calls = new List<string>();
        functions.Observer = function => calls.Add(lowered.LegacyIds[function.Id]);
        var run = program.Run("trace-" + trace.Name, 1, trace.Workflow, 1);
        var transition = program.PlanStart(run, JsonSerializer.SerializeToElement(trace.Initial), Now);
        var cursors = new Dictionary<string, int>(StringComparer.Ordinal);
        int approval = 0;
        int revision = 0;
        while (!transition.IsSettled)
        {
            if (++revision > 256 || transition.NextNode is not { } node)
            {
                throw new InvalidOperationException("The server did not reach a terminal state for " + trace.Name);
            }

            var state = transition.StateElement;
            var loops = transition.LoopIterations;
            if (transition.NextIntent is { } intent)
            {
                int index = cursors.GetValueOrDefault(node);
                cursors[node] = index + 1;
                var kind = trace.Script[node][index] switch
                {
                    "ok" => AllocationOutcomeKind.Succeeded,
                    "cancel" => AllocationOutcomeKind.Cancelled,
                    "supersede" => AllocationOutcomeKind.Superseded,
                    "review" => AllocationOutcomeKind.ReviewRequired,
                    _ => AllocationOutcomeKind.Failed,
                };
                DurableTypedResult? result = null;
                if (kind == AllocationOutcomeKind.Succeeded)
                {
                    var definition = trace.Workflows.Single(w => w.Name == trace.Workflow).Nodes.Single(n => n.Key == node);
                    using var request = JsonDocument.Parse(intent.InputBytes.AsMemory());
                    long value = (request.RootElement.GetInt64() + definition.Add) % TraceEval.Modulus;
                    result = new DurableTypedResult(intent.ResultSchema, JsonSerializer.SerializeToElement(value));
                }

                transition = program.PlanStepOutcome(run, revision, node, state, loops, intent.InvocationId,
                    Guid.NewGuid(), new AllocationOutcome(kind), result, Now);
            }
            else if (transition.WaitKind == KernelWaitKind.Approval)
            {
                var decision = trace.Approvals[approval++] switch
                {
                    "approved" => DurableApprovalOutcome.Approved,
                    "rejected" => DurableApprovalOutcome.Rejected,
                    "timeout" => DurableApprovalOutcome.TimedOut,
                    _ => throw new InvalidOperationException(trace.Name),
                };
                transition = program.PlanApproval(run, revision, node, state, loops, decision, Now);
            }
            else if (transition.WaitKind == KernelWaitKind.Signal && trace.Signals[node].StartsWith("deliver:", StringComparison.Ordinal))
            {
                var payload = JsonSerializer.Deserialize<JsonElement>(trace.Signals[node]["deliver:".Length..]);
                transition = program.PlanSignal(run, revision, node, state, loops, payload, "trace-delivery", Now);
            }
            else if (transition.WaitKind is KernelWaitKind.Signal or KernelWaitKind.Sleep)
            {
                var address = new WorkflowKernel.Run(run.Workflow.Name, 1, run.Scope, run.ActivationId!, run.GraphDigest, 1);
                var due = new WorkflowKernel.DueSleepCursor(run.Tenant, address, Guid.NewGuid(), revision, node, null,
                    transition.StateJson, transition.LoopsJson, null, null, (short)transition.WaitKind);
                transition = program.PlanTimer(due, Now);
            }
            else
            {
                throw new InvalidOperationException($"Unexpected wait in {trace.Name} at {node}.");
            }

            ArgumentNullException.ThrowIfNull(transition);
        }

        var observed = new TraceObservation
        {
            Terminal = transition.Status switch { "Succeeded" => "Success", "Failed" => "Failure", var other => other },
            State = transition.StateElement.GetInt64(),
            Calls = [.. calls],
        };
        await TraceChecks.AssertEqualAsync(trace.Golden.GetValueOrDefault("planner") ?? trace.Golden["local"], observed, trace.Name);
    }
}
