using System.Collections.Immutable;
using System.Security.Cryptography;
using System.Text;
using System.Text.Json;
using Bifrost.Durable.Allocation;
using Bifrost.Durable.Workflow;
using Bifrost.Execution.Continuation;
using Bifrost.Services;
using Bifrost.Services.Compilation;
using Bifrost.Tests.Traces;

namespace Bifrost.Durable.Tests.Traces;

/// <summary>
/// Replays a trace on the durable planner without a database. It walks the pure nodes with the coordinator's own cursor
/// resolution, plans each dispatch with the coordinator's own continuation planning, and answers each job from the script.
/// </summary>
internal static class PlannerTraceHost
{
    private static readonly DateTimeOffset Now = new(2028, 3, 15, 10, 0, 0, TimeSpan.Zero);

    /// <summary>Runs the trace once and reports what the planner did.</summary>
    public static TraceObservation Replay(TraceDocument document, TraceMutation mutation = TraceMutation.None)
    {
        var program = TraceProgramBuilder.Build(document);
        var service = program.Service;
        var bindings = new TraceBindings(document, () => Now) { Mutation = mutation };
        var activated = new ActivatedTraceBindings(service.Coordinator, bindings);
        var manifest = ActivationManifest.Create(
            service.Coordinator,
            service.Worker,
            activated.ArtifactDigest,
            activated.Bindings,
            activated.Readers,
            [.. service.Worker.Jobs.Select(job => new ActivatedJobExecutable(
                job.Key, job.Handler.Id, Hash("worker"), Hash("handler"), Hash("input"), Hash(TraceProgramBuilder.NumberSchema)))],
            JsonSerializer.SerializeToElement(new { }));
        var catalog = new WorkflowActivationCatalog(new WorkflowActivation(manifest, service.Coordinator, activated));
        var run = new WorkflowRunIdentity("trace-tenant", "trace-" + document.Name, 1, new VersionedKey(document.Workflow, 1), service.Digest)
        {
            ActivationId = manifest.Identity,
        };

        var execution = DurableCoordinator.CreateKernelExecutionStatic(catalog, run, null, Now)
            ?? throw new InvalidOperationException("The activation is missing from its own catalog.");
        var nodes = document.Workflows.SelectMany(w => w.Nodes).ToDictionary(n => n.Key, StringComparer.Ordinal);
        var cursors = new Dictionary<string, int>(StringComparer.Ordinal);
        JsonElement state = JsonSerializer.SerializeToElement(document.Initial);
        var loops = ImmutableDictionary<string, int>.Empty;

        var resolved = DurableCoordinator.ResolveKernelCursorStatic(execution, execution.Table.Entry, state, loops);
        var transition = resolved.Node is null
            ? DurableCoordinator.PlanResolvedKernelCursorStatic(execution, null, 0, run, null, resolved.State, resolved.Iterations, Now, "Succeeded", resolved.End)
            : DurableCoordinator.PlanResolvedKernelCursorStatic(execution, null, 0, run, resolved.Node, resolved.State, resolved.Iterations, Now, "Succeeded", resolved.End);

        int revision = 0;
        while (transition is { NextIntent: { } intent })
        {
            var node = nodes[intent.Node];
            int index = cursors.GetValueOrDefault(intent.Node);
            cursors[intent.Node] = index + 1;
            if (!document.Script.TryGetValue(intent.Node, out var steps) || index >= steps.Length)
            {
                throw new TraceScriptExhaustedException(intent.Node);
            }

            string outcome = steps[index];
            var payload = new EmbeddedKernelStepPayload(
                run,
                execution.Inputs,
                null,
                null,
                revision,
                transition.StateElement,
                transition.LoopIterations,
                intent,
                Guid.NewGuid(),
                "trace",
                1);
            var kind = outcome switch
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
                using var requestDocument = JsonDocument.Parse(intent.InputBytes.AsMemory());
                long request = requestDocument.RootElement.GetInt64();
                result = new DurableTypedResult(intent.ResultSchema, JsonSerializer.SerializeToElement((request + node.Add) % TraceEval.Modulus));
            }

            transition = DurableCoordinator.PlanEmbeddedKernelContinuation(
                catalog,
                null,
                payload,
                Guid.NewGuid(),
                new AllocationOutcome(kind, Reason: kind == AllocationOutcomeKind.Failed ? "scripted failure" : null),
                result,
                Now)
                ?? throw new InvalidOperationException("The planner returned no transition for node " + intent.Node);
            revision++;
        }

        string terminal = transition!.Status switch
        {
            "Succeeded" => "Success",
            "Failed" => "Failure",
            var other => other,
        };
        return new TraceObservation
        {
            Terminal = terminal,
            State = transition.StateElement.GetInt64(),
            Calls = [.. bindings.Calls],
        };
    }

    private static string Hash(string text) => Convert.ToHexStringLower(SHA256.HashData(Encoding.UTF8.GetBytes(text)));

    private sealed class ActivatedTraceBindings(CoordinatorManifest coordinator, TraceBindings inner) : IActivatedContinuationBindings
    {
        public string ArtifactDigest { get; } = Hash("trace-coordinator-artifact");

        public ImmutableArray<ActivationComponent> Bindings { get; } =
            [.. RoleArtifacts.Requirements(coordinator).Bindings.Select(b => new ActivationComponent(b.Id, Hash(b.Id)))];

        public ImmutableArray<ActivationComponent> Readers { get; } =
            [.. RoleArtifacts.Requirements(coordinator).SchemaIds.Select(s => new ActivationComponent(s, Hash(s)))];

        public JsonElement Invoke(BindingReference binding, ImmutableArray<JsonElement> arguments, WorkflowActivationContext context) =>
            inner.Evaluate(binding, arguments, context.CapturedAt);
    }
}
