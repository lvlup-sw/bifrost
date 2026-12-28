// -----------------------------------------------------------------------
// <copyright file="PortableLocalHostTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// -----------------------------------------------------------------------

using System.Security.Cryptography;
using System.Text;
using System.Text.Json;
using System.Text.Json.Serialization;
using Bifrost.Execution;
using Bifrost.Execution.Portable;
using Bifrost.Services.Compilation;

namespace Bifrost.Services.Tests.Portable;

[JsonSerializable(typeof(int))]
internal sealed partial class PortableHostJsonContext : JsonSerializerContext;

/// <summary>
/// The local host of a format 4 program (PR 2): the budget of each transition and the expired-dispatch fold (DR-4), the
/// check of each input at ingestion and of each new state before it is committed (DR-5), the cache of compiled programs,
/// the role digests of the dispatcher and the worker, and a signal route without a reducer.
/// </summary>
public sealed class PortableLocalHostTests
{
    private const string StateShape =
        """{"closed":true,"properties":{"count":{"type":"integer"},"note":{"maxLength":16,"type":"string"}},"required":["count","note"],"type":"object"}""";

    private const string SmallInteger = """{"maximum":10,"type":"integer"}""";
    private const string AnyInteger = """{"type":"integer"}""";
    private const string Past = "\"2000-01-01T00:00:00.000Z\"";
    private const string Future = "\"9000-01-01T00:00:00.000Z\"";
    private const int Rounds = 200;

    private static readonly VersionedKey Flow = new("count", 1);

    /// <summary>
    /// An expired dispatch folds its failure into the transition that runs only while the worst case of the hop fits the
    /// budget that is left, so a chain of expired dispatches with long loops completes. The broken control folds without
    /// the check: the transition passes its node limit at run time and the run ends in review with the limit, the node
    /// and the state that was committed before it, as DR-5 names.
    /// </summary>
    /// <returns>A task that completes after the assertions.</returns>
    [Test]
    public async Task TheExpiredDispatchFoldAsksTheBudgetAndALimitAtRunTimeEndsInReview()
    {
        const int Iterations = 1200;
        var service = Compile(FoldDocument(dispatches: 6, Iterations));
        var functions = new PortableFunctions(service);
        var cost = functions.CostOf(service.Transitions.Single());
        var hop = cost.Hop("d0", EdgeKind.Failure);

        var folded = await RunFoldAsync(service, ignoreBudget: false);
        var broken = await RunFoldAsync(service, ignoreBudget: true);

        await Assert.That(hop.Fits).IsTrue();
        await Assert.That(hop.Nodes * 4).IsLessThan(PortableLimits.MaximumNodes);
        await Assert.That(hop.Nodes * 5).IsGreaterThan(PortableLimits.MaximumNodes);
        await Assert.That(folded.Outcome).IsEqualTo(EdgeKind.Success).Because(folded.ReviewReason ?? string.Empty);
        await Assert.That(folded.State.GetRawText()).IsEqualTo("""{"count":1,"note":"start"}""");
        await Assert.That(broken.Outcome).IsEqualTo(EdgeKind.ReviewRequired);
        await Assert.That(broken.ReviewReason).Contains("Limit").And.Contains(service.Digest).And.Contains("node 'd4'").And.Contains("Failure outcome of work");
        await Assert.That(broken.State.GetRawText()).IsEqualTo("""{"count":1,"note":"start"}""");
    }

    /// <summary>
    /// A new state that does not fit the state schema is not committed: the run ends in review with the last committed
    /// state. The same program with a shorter note completes, so the check can fail.
    /// </summary>
    /// <returns>A task that completes after the assertions.</returns>
    [Test]
    public async Task ANewStateThatDoesNotFitItsSchemaIsNotCommitted()
    {
        string append = Update(Field("state"), ("note", "{\"kind\":\"text\",\"parts\":[" + Field("state", "note") + "," + Literal("string", "\"-appended\"") + "]}"));
        var service = Compile(Document(
            "grow",
            [("counter.v1", StateShape)],
            jobs: false,
            Step("Step", "grow", "\"expression\":" + append, Route("Next", "done", null)),
            End("done")));
        await using var host = Host.Create(service);

        var refused = await host.Runner.RunJsonAsync(Flow, Scope(), Json("""{"count":1,"note":"longer-note"}"""));
        var accepted = await host.Runner.RunJsonAsync(Flow, Scope(), Json("""{"count":1,"note":"ab"}"""));

        await Assert.That(refused.Outcome).IsEqualTo(EdgeKind.ReviewRequired);
        await Assert.That(refused.State.GetRawText()).IsEqualTo("""{"count":1,"note":"longer-note"}""");
        await Assert.That(refused.ReviewReason).Contains("Schema /note").And.Contains("start input");
        await Assert.That(accepted.Outcome).IsEqualTo(EdgeKind.Success);
        await Assert.That(accepted.State.GetRawText()).IsEqualTo("""{"count":1,"note":"ab-appended"}""");
    }

    /// <summary>
    /// The start input is checked once at ingestion: a start that does not fit stores nothing and the caller gets the
    /// fault. A job result that does not fit its result schema is a final failure of the visit, and its route runs with
    /// the failure code; the handler ran once, so the authored retry did not run.
    /// </summary>
    /// <returns>A task that completes after the assertions.</returns>
    [Test]
    public async Task AStartInputAndAJobResultAreCheckedOnceAtIngestion()
    {
        var service = Compile(Document(
            "d0",
            [("counter.v1", StateShape), ("bump.request", AnyInteger), ("bump.result", SmallInteger)],
            jobs: true,
            Step(
                "Dispatch",
                "d0",
                "\"dispatch\":{\"deadline\":" + Literal("instant", Future) + ",\"job\":{\"name\":\"bump\",\"version\":1},\"request\":" + Field("state", "count") + "},\"retry\":{\"delay\":\"PT0S\",\"maxAttempts\":3}",
                Route("Success", "done", Update(Field("state"), ("count", Field("result")))),
                Route("Failure", "done", Update(Field("state"), ("note", Field("failure", "code")))),
                Terminal("Cancelled"),
                Terminal("Superseded"),
                Terminal("ReviewRequired")),
            End("done")));
        await using var host = Host.Create(service, handler: input => input * 10);

        var fits = await host.Runner.RunJsonAsync(Flow, Scope(), Json("""{"count":1,"note":"x"}"""));
        int callsBefore = host.Calls;
        var refused = await host.Runner.RunJsonAsync(Flow, Scope(), Json("""{"count":2,"note":"x"}"""));
        int callsOfRefused = host.Calls - callsBefore;

        await Assert.That(fits.Outcome).IsEqualTo(EdgeKind.Success);
        await Assert.That(fits.State.GetRawText()).IsEqualTo("""{"count":10,"note":"x"}""");
        await Assert.That(refused.Outcome).IsEqualTo(EdgeKind.Success);
        await Assert.That(refused.State.GetRawText()).IsEqualTo("""{"count":2,"note":"invalid-result"}""");
        await Assert.That(callsOfRefused).IsEqualTo(1);
        await Assert.That(async () => await host.Runner.RunJsonAsync(Flow, Scope(), Json("""{"count":1,"note":"far-too-long-for-the-note"}""")))
            .Throws<ArgumentException>();
        await Assert.That(async () => await host.Runner.RunJsonAsync(Flow, Scope(), Json("""{"count":1,"note":"x","extra":1}""")))
            .Throws<ArgumentException>();
    }

    /// <summary>
    /// A job result that does not fit its result schema, on a visit that holds a compensable effect, ends the run in
    /// review with the result as evidence: the visit is recorded and is not rolled back. The broken control is the same
    /// program without the compensation: the visit holds no effect, so the result is a final failure with its code.
    /// A copy of the review result keeps the reason, and equality compares it.
    /// </summary>
    /// <returns>A task that completes after the assertions.</returns>
    [Test]
    public async Task AResultThatDoesNotFitOnAVisitWithAnEffectEndsInReview()
    {
        string DispatchWith(string compensation) => Document(
            "d0",
            [("counter.v1", StateShape), ("bump.request", AnyInteger), ("bump.result", SmallInteger)],
            jobs: true,
            Step(
                "Dispatch",
                "d0",
                "\"dispatch\":{\"deadline\":" + Literal("instant", Future) + ",\"job\":{\"name\":\"bump\",\"version\":1},\"request\":" + Field("state", "count") + "}" + compensation,
                Route("Success", "done", Update(Field("state"), ("count", Field("result")))),
                Route("Failure", "done", Update(Field("state"), ("note", Field("failure", "code")))),
                Terminal("Cancelled"),
                Terminal("Superseded"),
                Terminal("ReviewRequired")),
            End("done"));
        var compensable = Compile(DispatchWith(",\"compensation\":{\"key\":\"undo-d0\",\"expression\":" + Field("state") + "}"));
        var plain = Compile(DispatchWith(string.Empty));
        await using var held = Host.Create(compensable, handler: input => input * 10);
        await using var control = Host.Create(plain, handler: input => input * 10);

        var review = await held.Runner.RunJsonAsync(Flow, Scope(), Json("""{"count":2,"note":"x"}"""));
        var failure = await control.Runner.RunJsonAsync(Flow, Scope(), Json("""{"count":2,"note":"x"}"""));
        var copy = review with { RolledBack = false };

        await Assert.That(review.Outcome).IsEqualTo(EdgeKind.ReviewRequired);
        await Assert.That(review.RolledBack).IsFalse();
        await Assert.That(review.State.GetRawText()).IsEqualTo("""{"count":2,"note":"x"}""");
        await Assert.That(review.CompletedVisits.Length).IsEqualTo(1);
        await Assert.That(review.CompletedVisits[0].RolledBack).IsFalse();
        await Assert.That(review.ReviewReason).Contains("node 'd0'").And.Contains("bump.result").And.Contains("compensable effect").And.Contains("with result 20");
        await Assert.That(copy.ReviewReason).IsEqualTo(review.ReviewReason);
        await Assert.That(copy).IsEqualTo(review);
        await Assert.That(review with { ReviewReason = null }).IsNotEqualTo(review);
        await Assert.That(failure.Outcome).IsEqualTo(EdgeKind.Success);
        await Assert.That(failure.State.GetRawText()).IsEqualTo("""{"count":2,"note":"invalid-result"}""");
        await Assert.That(failure.ReviewReason).IsNull();
    }

    /// <summary>
    /// A signal payload is checked once at delivery: a payload that does not fit is refused and the run keeps waiting
    /// for one that fits. The signaled route has no reducer, so the state stays as it was, as the contract says.
    /// </summary>
    /// <returns>A task that completes after the assertions.</returns>
    [Test]
    public async Task ASignalPayloadIsCheckedAtDeliveryAndARouteWithoutAReducerKeepsTheState()
    {
        var service = Compile(Document(
            "wait",
            [("counter.v1", StateShape), ("poke.v1", SmallInteger)],
            jobs: false,
            Step("Signal", "wait", "\"signal\":{\"payloadSchema\":\"poke.v1\",\"signalName\":\"poke\"}", Route("Signaled", "done", null), Route("TimedOut", "done", null)),
            End("done")));
        await using var host = Host.Create(service);
        var scope = Scope();
        WorkflowSignal Poke(string key) => new() { Name = "poke", PayloadSchema = "poke.v1", DeliveryKey = key };

        await Assert.That(async () => await host.Runner.DeliverSignalJsonAsync(scope, Poke("too-large"), Json("11"))).Throws<ArgumentException>();
        var buffered = await host.Runner.DeliverSignalJsonAsync(scope, Poke("fits"), Json("5"));
        var result = await host.Runner.RunJsonAsync(Flow, scope, Json("""{"count":1,"note":"x"}"""));

        await Assert.That(buffered.Disposition).IsEqualTo(LocalSignalDeliveryDisposition.Buffered);
        await Assert.That(result.Outcome).IsEqualTo(EdgeKind.Success);
        await Assert.That(result.State.GetRawText()).IsEqualTo("""{"count":1,"note":"x"}""");
    }

    /// <summary>An approval decision that is not a decision of the contract is refused at ingestion, and the run ends in review.</summary>
    /// <returns>A task that completes after the assertions.</returns>
    [Test]
    public async Task AnApprovalDecisionIsCheckedAtIngestion()
    {
        var service = Compile(Document(
            "ask",
            [("counter.v1", StateShape)],
            jobs: false,
            Step("Approval", "ask", "\"approvalGrant\":\"grant\"", Route("Approved", "yes", null), Route("Rejected", "done", null)),
            Step("Step", "yes", "\"expression\":" + Update(Field("state"), ("note", Literal("string", "\"approved\""))), Route("Next", "done", null)),
            End("done")));
        await using var approved = Host.Create(service, decision: LocalApprovalDecision.Approved);
        await using var unknown = Host.Create(service, decision: (LocalApprovalDecision)7);

        var yes = await approved.Runner.RunJsonAsync(Flow, Scope(), Json("""{"count":1,"note":"x"}"""));
        var refused = await unknown.Runner.RunJsonAsync(Flow, Scope(), Json("""{"count":1,"note":"x"}"""));

        await Assert.That(yes.State.GetRawText()).IsEqualTo("""{"count":1,"note":"approved"}""");
        await Assert.That(refused.Outcome).IsEqualTo(EdgeKind.ReviewRequired);
        await Assert.That(refused.ReviewReason).Contains("approval decision").And.Contains("node 'ask'");
        await Assert.That(refused.State.GetRawText()).IsEqualTo("""{"count":1,"note":"x"}""");
    }

    /// <summary>
    /// A runner with the cache of compiled programs compiles each program once for each tenant, gives the results of a
    /// runner that compiles its own, and allocates nothing more for a warm run.
    /// </summary>
    /// <returns>A task that completes after the assertions.</returns>
    [Test]
    public async Task TheRunnerTakesItsProgramsFromTheCache()
    {
        var service = Compile(PortableEvaluatorTests.CounterDocument(6));
        var cache = new PortableProgramCache(PortableProgramCacheLimits.Default);
        var state = Json("""{"count":1000,"note":"x"}""");
        await using var host = Host.Create(service);
        var cached = new LocalWorkflowRunner(service, new PortableFunctions(service), host.Dispatcher, new LocalWorkflowJobs(), null, null, cache);

        var first = await cached.RunJsonAsync(Flow, new LocalWorkflowScope { Tenant = "a", Scope = "s" }, state);
        _ = await cached.RunJsonAsync(Flow, new LocalWorkflowScope { Tenant = "a", Scope = "t" }, state);
        _ = await cached.RunJsonAsync(Flow, new LocalWorkflowScope { Tenant = "b", Scope = "s" }, state);
        var own = await host.Runner.RunJsonAsync(Flow, Scope(), state);
        long warm = MeasureRuns(cached, state);
        long compiled = MeasureRuns(host.Runner, state);

        await Assert.That(cache.Compiles).IsEqualTo(2L);
        await Assert.That(cache.Count).IsEqualTo(2);
        await Assert.That(first.State.GetRawText()).IsEqualTo(own.State.GetRawText());
        await Assert.That(warm).IsEqualTo(compiled);
    }

    /// <summary>
    /// The local dispatcher accepts the role digests of a format 4 program, where the dispatcher and the worker each carry
    /// the digest of their own manifest. It still refuses a real mismatch: the program digest in place of the role digest,
    /// a worker manifest whose header names the program digest as a legacy worker does, and a worker manifest whose header names the digest of the dispatcher.
    /// </summary>
    /// <returns>A task that completes after the assertions.</returns>
    [Test]
    public async Task TheLocalDispatcherAcceptsTheRoleDigestsOfAFormat4ProgramAndRefusesAMismatch()
    {
        var service = Compile(Document(
            "d0",
            [("counter.v1", StateShape), ("bump.request", AnyInteger), ("bump.result", SmallInteger)],
            jobs: true,
            Step(
                "Dispatch",
                "d0",
                "\"dispatch\":{\"deadline\":" + Literal("instant", Future) + ",\"job\":{\"name\":\"bump\",\"version\":1},\"request\":" + Field("state", "count") + "}",
                Route("Success", "done", null),
                Route("Failure", "done", null),
                Terminal("Cancelled"),
                Terminal("Superseded"),
                Terminal("ReviewRequired")),
            End("done")));
        var limits = new Dictionary<string, LocalPoolLimits> { ["work"] = new() { Pending = 4, PendingPerTenant = 4, Concurrency = 1 } };
        var typed = new TypedJob<int, int>(new VersionedKey("bump", 1), new Schema<int>("bump.request"), new Schema<int>("bump.result"));
        BoundWorker Worker(WorkerManifest manifest) =>
            new WorkerBindings(manifest, manifest.Header.GraphDigest).Bind(typed, "bump", (_, input, _) => ValueTask.FromResult(input)).Build();
        var renamed = service.Worker with { Header = service.Worker.Header with { GraphDigest = service.Dispatcher.Header.GraphDigest } };
        var asLegacy = service.Worker with { Header = service.Worker.Header with { GraphDigest = service.Digest } };

        await using (var accepted = new LocalDispatcher(service.Dispatcher, Worker(service.Worker), service.Dispatcher.Header.GraphDigest, limits))
        {
            await Assert.That(accepted).IsNotNull();
        }

        await Assert.That(service.Dispatcher.Header.GraphDigest).IsNotEqualTo(service.Worker.Header.GraphDigest);
        await Assert.That(() => new LocalDispatcher(service.Dispatcher, Worker(service.Worker), service.Digest, limits)).Throws<InvalidOperationException>();
        await Assert.That(() => new LocalDispatcher(service.Dispatcher, Worker(renamed), service.Dispatcher.Header.GraphDigest, limits)).Throws<InvalidOperationException>();
        await Assert.That(() => new LocalDispatcher(service.Dispatcher, Worker(asLegacy), service.Dispatcher.Header.GraphDigest, limits)).Throws<InvalidOperationException>();
    }

    /// <summary>
    /// The preflight of a format 4 dispatcher takes the role digest of its manifest, and a worker deployment advertises the
    /// role digest of the worker manifest. A deployment that advertises the program digest is refused with BF212.
    /// </summary>
    /// <returns>A task that completes after the assertions.</returns>
    [Test]
    public async Task ThePreflightOfAFormat4DispatcherChecksTheRoleDigestOfTheWorker()
    {
        var service = Compile(Document(
            "d0",
            [("counter.v1", StateShape), ("bump.request", AnyInteger), ("bump.result", SmallInteger)],
            jobs: true,
            Step(
                "Dispatch",
                "d0",
                "\"dispatch\":{\"deadline\":" + Literal("instant", Future) + ",\"job\":{\"name\":\"bump\",\"version\":1},\"request\":" + Field("state", "count") + "}",
                Route("Success", "done", null),
                Route("Failure", "done", null),
                Terminal("Cancelled"),
                Terminal("Superseded"),
                Terminal("ReviewRequired")),
            End("done")));
        var requirements = RoleArtifacts.Requirements(service.Dispatcher);
        var check = new HostActivationCheck(
            requirements,
            new HostRegistration(HostExecutionMode.Local, requirements.Bindings, requirements.SchemaIds, requirements.Header.RequiredCapabilities, requirements.Resources),
            ServiceRole.Dispatcher,
            service.Dispatcher.Header.GraphDigest,
            HostConfigurationSource.Json)
        {
            WorkerGraphDigest = service.Worker.Header.GraphDigest,
        };
        var profile = new HostProfile { RequiresDurableContinuation = false, RequiresWorkerDeployment = true };

        var ready = HostPreflight.Check(check, profile, new HostWorkerDeployment(service.Graph.ServiceKey, service.Worker.Header.GraphDigest, 1));
        var program = HostPreflight.Check(check, profile, new HostWorkerDeployment(service.Graph.ServiceKey, service.Digest, 1));

        await Assert.That(ready.ConfigurationErrors).IsEmpty();
        await Assert.That(program.ConfigurationErrors.Select(error => error.Code)).IsEquivalentTo(["BF212"]);
    }

    private static async Task<LocalWorkflowJsonResult> RunFoldAsync(CompiledService service, bool ignoreBudget)
    {
        await using var host = Host.Create(service, ignoreBudget: ignoreBudget);
        return await host.Runner.RunJsonAsync(Flow, Scope(), Json("""{"count":1,"note":"start"}"""));
    }

    /// <summary>
    /// Writes a chain of dispatches whose deadline has passed. The failure route of each goes through a loop of pure nodes
    /// to the next dispatch, so each hop of the fold has a large worst case.
    /// </summary>
    private static string FoldDocument(int dispatches, int iterations)
    {
        var steps = new List<string>();
        for (int index = 0; index < dispatches; index++)
        {
            string next = index + 1 < dispatches ? "d" + (index + 1) : "done";
            steps.Add(Step(
                "Dispatch",
                "d" + index,
                "\"dispatch\":{\"deadline\":" + Literal("instant", Past) + ",\"job\":{\"name\":\"bump\",\"version\":1},\"request\":" + Field("state", "count") + "}",
                Route("Success", "done", null),
                Route("Failure", "l" + index, null),
                Terminal("Cancelled"),
                Terminal("Superseded"),
                Terminal("ReviewRequired")));
            steps.Add(Step("Loop", "l" + index, "\"maxIterations\":" + iterations, Route("Iterate", "b" + index, Literal("boolean", "true")), Route("Exit", next, null)));
            steps.Add(Step("Step", "b" + index, "\"expression\":" + Field("state"), Route("Next", "l" + index, null)));
        }

        steps.Add(End("done"));
        return Document("d0", [("counter.v1", StateShape), ("bump.request", AnyInteger), ("bump.result", SmallInteger)], jobs: true, [.. steps]);
    }

    private static LocalWorkflowScope Scope() => new() { Tenant = "tenant", Scope = "scope-" + Guid.NewGuid().ToString("N") };

    private static long MeasureRuns(LocalWorkflowRunner runner, JsonElement state)
    {
        var scope = new LocalWorkflowScope { Tenant = "a", Scope = "measure" };
        void Run()
        {
            var task = runner.RunJsonAsync(Flow, scope, state);
            if (!task.IsCompletedSuccessfully || task.Result.Outcome != EdgeKind.Success)
            {
                throw new InvalidOperationException("A run of pure nodes must complete on the calling thread.");
            }
        }

        for (int round = 0; round < 20; round++)
        {
            Run();
        }

        long least = long.MaxValue;
        for (int round = 0; round < Rounds; round++)
        {
            long before = GC.GetAllocatedBytesForCurrentThread();
            Run();
            least = Math.Min(least, GC.GetAllocatedBytesForCurrentThread() - before);
        }

        return least;
    }

    private static JsonElement Json(string json)
    {
        var reader = new Utf8JsonReader(Encoding.UTF8.GetBytes(json));
        return JsonElement.ParseValue(ref reader);
    }

    private static CompiledService Compile(string document)
    {
        var compilation = ServiceCompiler.CompileJson(document);
        return compilation.Service ?? throw new InvalidOperationException(string.Join("; ", compilation.Diagnostics));
    }

    private static string Field(string input, params string[] path) =>
        "{\"kind\":\"field\",\"input\":\"" + input + "\",\"path\":[" + string.Join(",", path.Select(segment => "\"" + segment + "\"")) + "]}";

    private static string Literal(string type, string value) => "{\"kind\":\"literal\",\"value\":{\"type\":\"" + type + "\",\"value\":" + value + "}}";

    private static string Update(string target, params (string Path, string Value)[] set) =>
        "{\"kind\":\"update\",\"target\":" + target + ",\"set\":[" + string.Join(",", set.Select(member =>
            "{\"path\":[" + string.Join(",", member.Path.Split('.').Select(segment => "\"" + segment + "\"")) + "],\"value\":" + member.Value + "}")) + "]}";

    private static string Route(string kind, string target, string? expression) =>
        "{\"kind\":\"" + kind + "\",\"label\":\"" + kind.ToLowerInvariant() + "-" + target + "\",\"target\":\"" + target + "\""
        + (expression is null ? string.Empty : ",\"expression\":" + expression) + "}";

    private static string Terminal(string kind) => "{\"kind\":\"" + kind + "\",\"label\":\"" + kind.ToLowerInvariant() + "\"}";

    private static string Step(string kind, string key, string? members, params string[] routes) =>
        "{\"kind\":\"" + kind + "\",\"key\":\"" + key + "\",\"routes\":[" + string.Join(",", routes) + "]" + (members is null ? string.Empty : "," + members) + "}";

    private static string End(string key) => "{\"kind\":\"End\",\"key\":\"" + key + "\"}";

    /// <summary>Writes a format 4 service with one workflow over the counter state, and with the job <c>bump</c> when asked.</summary>
    private static string Document(string entry, (string Id, string Shape)[] schemas, bool jobs, params string[] steps) =>
        "{\"serviceKey\":\"counter\",\"formatVersion\":4,\"schemas\":["
        + string.Join(",", schemas.Select(schema => "{\"id\":\"" + schema.Id + "\",\"digest\":\"" + Convert.ToHexStringLower(SHA256.HashData(Encoding.UTF8.GetBytes(schema.Shape))) + "\",\"shape\":" + schema.Shape + "}"))
        + "],\"pools\":[" + (jobs ? "{\"capacity\":4,\"key\":\"work\",\"maximumCapacity\":4,\"minimumCapacity\":1,\"ordering\":\"TenantRotation\",\"perTenantConcurrency\":1}" : string.Empty)
        + "],\"jobs\":[" + (jobs ? "{\"handler\":\"bump\",\"inputSchema\":\"bump.request\",\"key\":{\"name\":\"bump\",\"version\":1},\"pool\":\"work\",\"recovery\":\"Idempotent\",\"resultSchema\":\"bump.result\"}" : string.Empty)
        + "],\"workflows\":[{\"key\":{\"name\":\"count\",\"version\":1},\"stateSchema\":\"counter.v1\",\"entry\":\"" + entry
        + "\",\"steps\":[" + string.Join(",", steps) + "]}],\"schedules\":[],\"requiredCapabilities\":[],\"roleContracts\":[],\"imports\":[]}";

    /// <summary>A local dispatcher, a worker for the job <c>bump</c> when the program has it, and a runner over a format 4 program.</summary>
    private sealed class Host(LocalDispatcher dispatcher, LocalWorkflowRunner runner, int[] calls) : IAsyncDisposable
    {
        public LocalDispatcher Dispatcher { get; } = dispatcher;

        public LocalWorkflowRunner Runner { get; } = runner;

        public int Calls => Volatile.Read(ref calls[0]);

        public static Host Create(CompiledService service, Func<int, int>? handler = null, LocalApprovalDecision decision = LocalApprovalDecision.Approved, bool ignoreBudget = false)
        {
            var worker = new WorkerBindings(service.Worker, service.Worker.Header.GraphDigest);
            var jobs = new LocalWorkflowJobs();
            var limits = new Dictionary<string, LocalPoolLimits>();
            int[] calls = [0];
            if (!service.Graph.Jobs.IsDefaultOrEmpty)
            {
                var typed = new TypedJob<int, int>(new VersionedKey("bump", 1), new Schema<int>("bump.request"), new Schema<int>("bump.result"));
                worker.Bind(typed, "bump", (_, input, _) =>
                {
                    return ProcessInterlocked(handler, calls, input);
                });
                jobs.Bind(typed, PortableHostJsonContext.Default.Int32, PortableHostJsonContext.Default.Int32);
                limits["work"] = new() { Pending = 4, PendingPerTenant = 4, Concurrency = 1 };
            }

            var dispatcher = new LocalDispatcher(service.Dispatcher, worker.Build(), service.Dispatcher.Header.GraphDigest, limits);
            var runner = new LocalWorkflowRunner(
                service,
                new PortableFunctions(service),
                dispatcher,
                jobs,
                approvalHandler: (_, _) => ValueTask.FromResult(decision))
            {
                FoldIgnoresBudget = ignoreBudget,
            };
            return new Host(dispatcher, runner, calls);

            static ValueTask<int> ProcessInterlocked(Func<int, int>? handler, int[] calls, int input)
            {
                Interlocked.Increment(ref calls[0]);
                return ValueTask.FromResult((handler ?? (value => value))(input));
            }
        }

        public ValueTask DisposeAsync() => this.Dispatcher.DisposeAsync();
    }
}
