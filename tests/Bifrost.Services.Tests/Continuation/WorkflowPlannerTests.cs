using System.Collections.Immutable;
using System.Runtime.InteropServices;
using System.Text.Json;

using Bifrost.Builders;
using Bifrost.Execution;
using Bifrost.Execution.Continuation;
using Bifrost.Services;
using Bifrost.Services.Compilation;
using Bifrost.Tests.Traces;

namespace Bifrost.Services.Tests.Continuation;

/// <summary>
/// Tests of <see cref="WorkflowPlanner"/>, the one place that walks pure nodes, selects edges and prepares a dispatch.
/// Each test builds a real service, so the planner reads a transition table that the compiler made.
/// </summary>
public sealed class WorkflowPlannerTests
{
    private const string NumberSchema = "planner.number.v1";
    private const int Iterations = 1000;

    /// <summary>
    /// One call of the walk visits at most <see cref="WorkflowPlanner.SegmentLimit"/> nodes and then returns true.
    /// The next calls continue from the cursor, and the result is the same as one long walk.
    /// </summary>
    [Test]
    public async Task WalkStopsAtTheSegmentLimitAndTheNextCallContinues()
    {
        var bindings = new Bindings();
        var planner = Planner("count", bindings);
        var cursor = planner.Enter(JsonSerializer.SerializeToElement(0));

        bool moved = planner.Walk(ref cursor);
        int callsOfFirstSegment = bindings.Calls.Count;
        int segments = 1;
        while (planner.Walk(ref cursor))
        {
            segments++;
        }

        int visited = (Iterations * 2) + 1;
        await Assert.That(moved).IsTrue();
        await Assert.That(callsOfFirstSegment).IsEqualTo(WorkflowPlanner.SegmentLimit);
        await Assert.That(segments).IsEqualTo((visited + WorkflowPlanner.SegmentLimit - 1) / WorkflowPlanner.SegmentLimit);
        await Assert.That(cursor.State.GetInt64()).IsEqualTo(Iterations);
        await Assert.That(cursor.Node).IsEqualTo(Index(planner, "done"));
        await Assert.That(bindings.Calls.Count(call => call.Id == "p.inc")).IsEqualTo(Iterations);
        await Assert.That(bindings.Calls.Count(call => call.Id == "p.guard")).IsEqualTo(Iterations);
    }

    /// <summary>
    /// A guard and the step after it read the same state through a stack <see cref="ReadOnlySpan{T}"/> without allocating argument arrays.
    /// The branch has two cases and the loop runs three times: eight calls reading three distinct states.
    /// </summary>
    [Test]
    public async Task WalkPassesZeroAllocArgumentSpansAcrossGuardsAndSteps()
    {
        var bindings = new Bindings();
        var planner = Planner("shared", bindings);
        var cursor = planner.Enter(JsonSerializer.SerializeToElement(0));

        while (planner.Walk(ref cursor))
        {
        }

        await Assert.That(string.Join(",", bindings.Calls.Select(call => call.Id)))
            .IsEqualTo("p.false,p.true,p.guard,p.inc,p.guard,p.inc,p.guard,p.inc");
        await Assert.That(bindings.Calls.Select(call => call.Arguments[0].GetInt64()).Distinct().Count()).IsEqualTo(3);
        await Assert.That(bindings.Calls[0].Arguments[0].GetInt64()).IsEqualTo(bindings.Calls[3].Arguments[0].GetInt64());
        await Assert.That(bindings.Calls[3].Arguments[0].GetInt64()).IsNotEqualTo(bindings.Calls[4].Arguments[0].GetInt64());
        await Assert.That(cursor.State.GetInt64()).IsEqualTo(3);
    }

    /// <summary>When a step throws, the cursor stays on that step and keeps the state from before it.</summary>
    [Test]
    public async Task WalkKeepsTheFailedNodeAndTheStateBeforeItWhenAStepThrows()
    {
        var planner = Planner("broken", new Bindings());
        var cursor = planner.Enter(JsonSerializer.SerializeToElement(4));

        InvalidOperationException? thrown = null;
        try
        {
            planner.Walk(ref cursor);
        }
        catch (InvalidOperationException exception)
        {
            thrown = exception;
        }

        await Assert.That(thrown?.Message).IsEqualTo("scripted failure");
        await Assert.That(cursor.Node).IsEqualTo(Index(planner, "s2"));
        await Assert.That(cursor.State.GetInt64()).IsEqualTo(5);
    }

    /// <summary>The walk stops before the node that the caller names, as a fork arm stops before its join.</summary>
    [Test]
    public async Task WalkStopsBeforeTheNodeThatTheCallerNames()
    {
        var bindings = new Bindings();
        var planner = Planner("chain", bindings);
        int stop = Index(planner, "s2");
        var cursor = planner.Enter(JsonSerializer.SerializeToElement(0));

        bool first = planner.Walk(ref cursor, stop);
        bool second = planner.Walk(ref cursor, stop);

        await Assert.That(first).IsTrue();
        await Assert.That(second).IsFalse();
        await Assert.That(cursor.Node).IsEqualTo(stop);
        await Assert.That(cursor.State.GetInt64()).IsEqualTo(1);
        await Assert.That(bindings.Calls.Count).IsEqualTo(1);
    }

    /// <summary>
    /// Dispatch preparation evaluates the request, asks the host for the invocation identity, then evaluates the deadline.
    /// A dispatch without an operation function uses the identity as its operation key. The planner makes no identity itself.
    /// </summary>
    [Test]
    public async Task PrepareDispatchAsksTheHostForTheIdentityAfterTheRequest()
    {
        var bindings = new Bindings();
        var planner = Planner("send", bindings);
        var identities = new Identities(bindings);
        var definition = planner.Table.Nodes["plain"];

        var prepared = planner.PrepareDispatch(definition.Dispatch!, "plain", JsonSerializer.SerializeToElement(7), identities);

        await Assert.That(string.Join(",", bindings.Calls.Select(call => call.Id))).IsEqualTo("p.request,identity,p.deadline");
        await Assert.That(identities.Requests.Single()).IsEqualTo((WorkflowIdentityRole.Invocation, planner.Table.Key, "plain"));
        await Assert.That(prepared.InvocationId).IsEqualTo(identities.Given.Single());
        await Assert.That(prepared.Operation).IsEqualTo(identities.Given.Single().ToString("N"));
        await Assert.That(prepared.Request.GetInt64()).IsEqualTo(7);
        await Assert.That(prepared.Deadline).IsEqualTo(Bindings.Deadline);
    }

    /// <summary>A dispatch with an operation function takes its key from that function, after the identity and before the deadline.</summary>
    [Test]
    public async Task PrepareDispatchTakesAnAuthoredOperationKeyFromItsFunction()
    {
        var bindings = new Bindings();
        var planner = Planner("send", bindings);
        var identities = new Identities(bindings);
        var definition = planner.Table.Nodes["keyed"];

        var prepared = planner.PrepareDispatch(definition.Dispatch!, "keyed", JsonSerializer.SerializeToElement(7), identities);

        await Assert.That(string.Join(",", bindings.Calls.Select(call => call.Id))).IsEqualTo("p.request,identity,p.operation,p.deadline");
        await Assert.That(prepared.Operation).IsEqualTo("order-7");
        await Assert.That(prepared.InvocationId).IsEqualTo(identities.Given.Single());
    }

    /// <summary>A request function that gives no JSON value fails the preparation before the planner asks for an identity.</summary>
    [Test]
    public async Task PrepareDispatchFailsBeforeItAsksForAnIdentityWhenTheRequestIsMissing()
    {
        var bindings = new Bindings { MissingRequest = true };
        var planner = Planner("send", bindings);
        var identities = new Identities(bindings);
        var definition = planner.Table.Nodes["plain"];

        var thrown = Assert.Throws<InvalidOperationException>(
            () => planner.PrepareDispatch(definition.Dispatch!, "plain", JsonSerializer.SerializeToElement(7), identities));

        await Assert.That(thrown.Message).IsEqualTo("The request binding did not return its declared JSON value.");
        await Assert.That(identities.Requests).IsEmpty();
    }

    /// <summary>
    /// The local runner checks for cancellation between two calls of the walk. A token that is cancelled inside a long loop
    /// of pure nodes stops the run at the end of the current segment, long before the loop ends.
    /// One iteration is two nodes, so a segment of 256 nodes holds at most 128 increments.
    /// The limit is a literal here, so that a planner with a larger segment fails this test.
    /// </summary>
    [Test]
    public async Task LocalRunnerChecksCancellationBetweenWalkSegments()
    {
        using var cancel = new CancellationTokenSource();
        var bindings = new Bindings
        {
            OnIncrement = count =>
            {
                if (count == 10)
                {
                    cancel.Cancel();
                }
            },
        };
        var service = Compile();
        await using var dispatcher = Dispatcher(service);
        var runner = new LocalWorkflowRunner(service, bindings, dispatcher, new LocalWorkflowJobs());

        OperationCanceledException? thrown = null;
        try
        {
            await runner.RunJsonAsync(
                new VersionedKey("count", 1),
                new LocalWorkflowScope { Tenant = "tenant-a", Scope = "run-1" },
                JsonSerializer.SerializeToElement(0),
                cancel.Token);
        }
        catch (OperationCanceledException exception)
        {
            thrown = exception;
        }

        int increments = bindings.Calls.Count(call => call.Id == "p.inc");
        await Assert.That(thrown).IsNotNull();
        await Assert.That(increments).IsGreaterThanOrEqualTo(10);
        await Assert.That(increments).IsLessThanOrEqualTo(128);
        await Assert.That(increments).IsLessThan(Iterations);
    }

    /// <summary>
    /// A run with a lifetime rolls back from its recorded position. When a step throws in the middle of a walk,
    /// the position is the state from before that step, not the state from the start of the walk.
    /// The job gives 100, the first step gives 101, the second step throws, and the undo function adds 1000 to 101.
    /// </summary>
    [Test]
    public async Task RollbackStartsFromTheStateBeforeTheStepThatThrew()
    {
        var service = Compile();
        await using var dispatcher = Dispatcher(service);
        var jobs = new LocalWorkflowJobs().Bind(Job, TraceJsonContext.Default.Int32, TraceJsonContext.Default.Int32);
        var initial = JsonSerializer.SerializeToElement(0);
        var runner = new LocalWorkflowRunner(service, new Bindings(), dispatcher, jobs) { Lifetime = new LocalWorkflowLifetime(initial) };

        var result = await runner.RunJsonAsync(
            new VersionedKey("undo", 1),
            new LocalWorkflowScope { Tenant = "tenant-a", Scope = "run-2" },
            initial);

        await Assert.That(result.Outcome).IsEqualTo(EdgeKind.Failure);
        await Assert.That(result.RolledBack).IsTrue();
        await Assert.That(result.State.GetInt64()).IsEqualTo(1101);
    }

    private static TypedJob<int, int> Job => new(new VersionedKey("j", 1), new Schema<int>(NumberSchema), new Schema<int>(NumberSchema));

    private static LocalDispatcher Dispatcher(CompiledService service) => new(
        service.Dispatcher,
        new WorkerBindings(service.Worker, service.Digest).Bind(Job, "h", (_, input, _) => ValueTask.FromResult(input)).Build(),
        service.Digest,
        new Dictionary<string, LocalPoolLimits> { ["main"] = new() { Pending = 8, PendingPerTenant = 8, Concurrency = 2 } });

    private static int Step(int state) => throw new NotSupportedException();

    private static int Undo(int state, CompensationContext context) => throw new NotSupportedException();

    private static bool Guard(int state) => throw new NotSupportedException();

    private static DateTimeOffset Due(int state) => throw new NotSupportedException();

    private static OperationKey Operation(int state) => throw new NotSupportedException();

    private static int Reduce(int state, int result) => throw new NotSupportedException();

    private static WorkflowPlanner Planner(string workflow, IContinuationBindings bindings) =>
        new(Compile().Transitions.Single(table => table.Key.Name == workflow), bindings);

    private static int Index(WorkflowPlanner planner, string node) =>
        planner.Table.TryGetNodeIndex(node, out int index) ? index : throw new InvalidOperationException($"No node '{node}'.");

    private static CompiledService Compile()
    {
        var svc = Service.Create("planner-svc");
        var number = new Schema<int>(NumberSchema);
        var pool = svc.Pool("main").PerTenantConcurrency(8);
        var job = svc.Job("j", 1, number, number).In(pool).Recovery(JobRecovery.Idempotent).Handler("h");

        var count = svc.Workflow("count", 1, number);
        count.Loop("l", Iterations, "p.guard", Guard, "body", "done");
        count.Step("body", "p.inc", Step, "l");
        count.End("done");
        count.Entry("l");

        var shared = svc.Workflow("shared", 1, number);
        shared.Branch("b", branch =>
        {
            branch.When("c0", "p.false", Guard, "done");
            branch.When("c1", "p.true", Guard, "l");
            branch.Otherwise("done");
        });
        shared.Loop("l", 3, "p.guard", Guard, "body", "done");
        shared.Step("body", "p.inc", Step, "l");
        shared.End("done");
        shared.Entry("b");

        var broken = svc.Workflow("broken", 1, number);
        broken.Step("s1", "p.inc", Step, "s2");
        broken.Step("s2", "p.throw", Step, "done");
        broken.End("done");
        broken.Entry("s1");

        var chain = svc.Workflow("chain", 1, number);
        chain.Step("s1", "p.inc", Step, "s2");
        chain.Step("s2", "p.inc", Step, "done");
        chain.End("done");
        chain.Entry("s1");

        var send = svc.Workflow("send", 1, number);
        send.Dispatch("plain", job, dispatch =>
        {
            dispatch.Request("p.request", Step);
            dispatch.Deadline("p.deadline", Due);
            dispatch.OnSuccess("p.reduce", Reduce, "keyed");
        });
        send.Dispatch("keyed", job, dispatch =>
        {
            dispatch.Request("p.request", Step);
            dispatch.Deadline("p.deadline", Due);
            dispatch.Operation("p.operation", Operation);
            dispatch.OnSuccess("p.reduce", Reduce, "done");
        });
        send.End("done");
        send.Entry("plain");

        var undo = svc.Workflow("undo", 1, number);
        undo.Dispatch(
            "d",
            job,
            dispatch =>
            {
                dispatch.Request("p.request", Step);
                dispatch.Deadline("p.deadline", Due);
                dispatch.OnSuccess("p.reduce", Reduce, "s1");
            },
            policy => policy.Compensate("undo-d", "p.undo", Undo));
        undo.Step("s1", "p.inc", Step, "s2");
        undo.Step("s2", "p.throw", Step, "done");
        undo.End("done");
        undo.Entry("d");

        var compiled = ServiceCompiler.Compile(svc.Build());
        return compiled.Service ?? throw new InvalidOperationException(string.Join("; ", compiled.Diagnostics));
    }

    /// <summary>Gives fixed identities and writes each request into the call list of the bindings, so a test sees the order.</summary>
    private sealed class Identities(Bindings bindings) : IWorkflowIdentitySource
    {
        public List<(WorkflowIdentityRole Role, VersionedKey Workflow, string Node)> Requests { get; } = [];

        public List<Guid> Given { get; } = [];

        public Guid Next(WorkflowIdentityRole role, VersionedKey workflow, string node)
        {
            this.Requests.Add((role, workflow, node));
            bindings.Calls.Add(("identity", []));
            var id = new Guid(this.Given.Count + 1, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1);
            this.Given.Add(id);
            return id;
        }
    }

    /// <summary>Interprets the functions of the test workflows and records each call with its argument array.</summary>
    private sealed class Bindings : IContinuationBindings
    {
        public static readonly DateTimeOffset Deadline = new(2030, 1, 2, 3, 4, 5, TimeSpan.Zero);

        private int increments;

        public List<(string Id, JsonElement[] Arguments)> Calls { get; } = [];

        public bool MissingRequest { get; init; }

        public Action<int>? OnIncrement { get; init; }

        public JsonElement Invoke(BindingReference binding, ReadOnlySpan<JsonElement> arguments)
        {
            this.Calls.Add((binding.Id, arguments.ToArray()));
            long state = arguments[0].GetInt64();
            switch (binding.Id)
            {
                case "p.inc":
                    this.OnIncrement?.Invoke(++this.increments);
                    return JsonSerializer.SerializeToElement(state + 1);
                case "p.guard" or "p.true":
                    return JsonSerializer.SerializeToElement(true);
                case "p.false":
                    return JsonSerializer.SerializeToElement(false);
                case "p.throw":
                    throw new InvalidOperationException("scripted failure");
                case "p.request":
                    return this.MissingRequest ? default : JsonSerializer.SerializeToElement(state);
                case "p.deadline":
                    return JsonSerializer.SerializeToElement(Deadline);
                case "p.operation":
                    return JsonSerializer.SerializeToElement("order-" + state);
                case "p.reduce":
                    return JsonSerializer.SerializeToElement(state + 100);
                case "p.undo":
                    return JsonSerializer.SerializeToElement(state + 1000);
                default:
                    throw new InvalidOperationException($"Unknown binding '{binding.Id}'.");
            }
        }
    }
}
