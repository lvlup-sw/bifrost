using Strategos.Abstractions;
using Strategos.Builders;
using Strategos.Services;
using Strategos.Services.Compilation;
using Strategos.Steps;

// This assembly is compiled once, against the baseline archive. The script runs that same DLL twice.
var catalog = Service.Create("binary-consumer");
var schema = new Schema<int>("binary.count");
catalog.Workflow("count", 1, schema).Step("advance", "binary.increment", Increment, "done").End("done");
var graph = ServiceCompiler.Compile(catalog.Build()).Service ?? throw new InvalidOperationException();
Console.WriteLine(graph.Digest);
Console.WriteLine(RoleArtifacts.Write(graph.Coordinator));

var builder = Workflow<Counter>.Create("old-consumer").StartWith<OpenCounter>();
Configure(builder);
var steps = builder.Finally<CloseCounter>();
var gate = steps.ApprovalPoints.Single();
if (steps.EntryStep?.StepType != typeof(OpenCounter) || steps.TerminalStep?.StepType != typeof(CloseCounter)
    || gate.ApproverType != typeof(Reviewer) || gate.Configuration.StaticContext != "Check count"
    || gate.Configuration.Options.Single().IsDefault != true)
{
    throw new InvalidOperationException("Previously compiled builder calls changed their meaning.");
}

static int Increment(int count) => count + 1;
static void Configure(IWorkflowBuilder<Counter> builder) => builder.AwaitApproval<Reviewer>(
    review => review.WithContext("Check count").WithOption("yes", "Approve", "Keep count", true));

internal sealed class Reviewer;
internal sealed record Counter(Guid WorkflowId) : IWorkflowState;
internal class OpenCounter : IWorkflowStep<Counter>
{
    public Task<StepResult<Counter>> ExecuteAsync(Counter state, StepContext context, CancellationToken ct) =>
        Task.FromResult(StepResult<Counter>.FromState(state));
}

internal sealed class CloseCounter : OpenCounter;
