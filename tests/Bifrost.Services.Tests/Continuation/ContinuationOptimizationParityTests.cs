// -----------------------------------------------------------------------
// <copyright file="ContinuationOptimizationParityTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// -----------------------------------------------------------------------

using System.Collections.Immutable;
using System.Security.Cryptography;
using System.Text;
using System.Text.Json;
using System.Text.Json.Serialization.Metadata;
using Bifrost.Builders;
using Bifrost.Execution;
using Bifrost.Execution.Continuation;
using Bifrost.Services;
using Bifrost.Services.Compilation;

namespace Bifrost.Services.Tests.Continuation;

/// <summary>Verifies parity and strict validation of optimized activation binding and continuation planning paths.</summary>
public sealed class ContinuationOptimizationParityTests
{
    private static readonly DateTimeOffset CapturedAt = new(2032, 4, 10, 8, 30, 0, TimeSpan.Zero);
    private static readonly VersionedKey WorkflowKey = new("parity-flow", 1);

    /// <summary>Verifies freshly deserialized inputs across empty, null, probation, promoted, cold, and oversized payloads.</summary>
    /// <returns>The asynchronous test.</returns>
    [Test]
    public async Task BindFreshDeserializedInputsAcrossEmptyNullRepeatedAndColdPayloads()
    {
        var compiled = CompileFixture();
        var runtime = new EchoFactsBindings(compiled.Coordinator);
        var activation = CreateActivation(compiled, runtime);
        var echoRef = new BindingReference("parity.echo-facts", ["parity.state.v1"], "parity.input.v1");
        var dummyState = ParseCloned("""{"seed":1}""");

        var emptyBound = activation.Bind(new WorkflowActivationInputs(CapturedAt, new string(['{', '}'])), CapturedAt.AddSeconds(1));
        await Assert.That(emptyBound.Invoke(echoRef, [dummyState]).GetRawText()).IsEqualTo("{}");

        var nullBound = activation.Bind(new WorkflowActivationInputs(CapturedAt, new string("null".ToCharArray())), CapturedAt.AddSeconds(2));
        await Assert.That(nullBound.Invoke(echoRef, [dummyState]).ValueKind).IsEqualTo(JsonValueKind.Null);

        const string repeatedTemplate = """{"customer":"cust-77","tags":["alpha","beta"],"escaped":"a`b<c>&d+e'f"}""";
        for (int attempt = 0; attempt < 4; attempt++)
        {
            string freshCopy = new(repeatedTemplate.ToCharArray());
            var outcomeTime = CapturedAt.AddSeconds(10 + attempt);
            var bound = activation.Bind(new WorkflowActivationInputs(CapturedAt, freshCopy), outcomeTime);
            var echoed = bound.Invoke(echoRef, [dummyState]);
            await Assert.That(echoed.GetProperty("customer").GetString()).IsEqualTo("cust-77");
            await Assert.That(echoed.GetProperty("escaped").GetString()).IsEqualTo("a`b<c>&d+e'f");
            await Assert.That(echoed.GetProperty("outcomeAt").GetDateTimeOffset()).IsEqualTo(outcomeTime);
        }

        for (int cold = 0; cold < 320; cold++)
        {
            string coldJson = $$"""{"coldIndex":{{cold}},"token":"tok-{{cold:X4}}"}""";
            var bound = activation.Bind(new WorkflowActivationInputs(CapturedAt, coldJson), CapturedAt);
            var echoed = bound.Invoke(echoRef, [dummyState]);
            await Assert.That(echoed.GetProperty("coldIndex").GetInt32()).IsEqualTo(cold);
        }

        string oversizedJson = JsonSerializer.Serialize(new { marker = "large", pad = new string('p', 5000) });
        var oversizedBound = activation.Bind(new WorkflowActivationInputs(CapturedAt, oversizedJson), CapturedAt);
        await Assert.That(oversizedBound.Invoke(echoRef, [dummyState]).GetProperty("marker").GetString()).IsEqualTo("large");
    }

    /// <summary>Verifies strict duplicate-property and trailing-token rejection in <see cref="WorkflowActivation.Bind"/>.</summary>
    /// <returns>The asynchronous test.</returns>
    [Test]
    public async Task BindRejectsDuplicatePropertiesAndTrailingTokens()
    {
        var compiled = CompileFixture();
        var activation = CreateActivation(compiled, new EchoFactsBindings(compiled.Coordinator));

        await Assert.That(() => activation.Bind(new WorkflowActivationInputs(CapturedAt, """{"dup":1,"dup":2}""")))
            .Throws<JsonException>();
        await Assert.That(() => activation.Bind(new WorkflowActivationInputs(CapturedAt, """{"dup":1,"\u0064up":2}""")))
            .Throws<JsonException>();
        await Assert.That(() => activation.Bind(new WorkflowActivationInputs(CapturedAt, """{"ok":1} {"trailing":2}""")))
            .Throws<JsonException>();
    }

    /// <summary>Verifies manifest caching, scope UTF-8 byte bounds, and exact UTF-8 request byte parity in <see cref="ContinuationPlanner"/>.</summary>
    /// <returns>The asynchronous test.</returns>
    [Test]
    public async Task PlannerPreservesValidationScopeBoundsAndExactRawUtf8Bytes()
    {
        var compiled = CompileFixture();
        var other = CompileOtherFixture();
        var runtime = new EchoFactsBindings(compiled.Coordinator);
        var activation = CreateActivation(compiled, runtime);
        var table = activation.FindWorkflow(WorkflowKey)!;
        var bound = activation.Bind(new WorkflowActivationInputs(CapturedAt, "{}"), CapturedAt);

        _ = new ContinuationPlanner(table, activation.Coordinator, bound, activation.Manifest, null);
        await Assert.That(() => new ContinuationPlanner(other.Transitions.Single(), activation.Coordinator, bound))
            .Throws<ArgumentException>();

        var nonCoordinator = activation.Coordinator with
        {
            Header = activation.Coordinator.Header with { Role = ServiceRole.Worker },
        };
        await Assert.That(() => new ContinuationPlanner(table, nonCoordinator, bound))
            .Throws<ArgumentException>();

        var planner = new ContinuationPlanner(table, activation.Coordinator, bound, activation.Manifest, Guid.NewGuid);
        var complexState = ParseCloned("""{ "nested" : [ 1, true, null, "émoji-🚀-`-<>&+" ], "amount" : 12.50 }""");

        string ascii512 = new('s', 512);
        string ascii513 = new('s', 513);
        string utf8510 = new('€', 170);
        string utf8513 = new('€', 171);

        var validRun512 = new WorkflowRunIdentity("tenant", ascii512, 1, WorkflowKey, activation.Manifest.GraphDigest)
        {
            ActivationId = activation.Manifest.Identity,
        };
        var intent = planner.Prepare(validRun512, "step-0", Guid.NewGuid(), complexState);
        byte[] expectedBytes = Encoding.UTF8.GetBytes(complexState.GetRawText());
        await Assert.That(intent.InputBytes.AsSpan().SequenceEqual(expectedBytes)).IsTrue();

        var validRunUtf8 = validRun512 with { Scope = utf8510 };
        _ = planner.Prepare(validRunUtf8, "step-0", Guid.NewGuid(), complexState);

        await Assert.That(() => planner.Prepare(validRun512 with { Scope = ascii513 }, "step-0", Guid.NewGuid(), complexState))
            .Throws<ArgumentException>();
        await Assert.That(() => planner.Prepare(validRun512 with { Scope = utf8513 }, "step-0", Guid.NewGuid(), complexState))
            .Throws<ArgumentException>();
    }

    /// <summary>Verifies flat integer loop-counter isolation across nested outer loops and parallel fork arms.</summary>
    /// <returns>The asynchronous test.</returns>
    [Test]
    public async Task NestedLoopsAcrossParallelForkArmsPreserveIsolatedIterationCountersAndPrecomputedTransitions()
    {
        const string stateSchema = "nested.fork.loop.v1";
        var wfKey = new VersionedKey("nested-fork-loop", 1);
        var outerGuard = new BindingReference("loop.always", [stateSchema], PlatformSchemas.Boolean);
        var incA = new BindingReference("step.inc-a", [stateSchema], stateSchema);
        var incB = new BindingReference("step.inc-b", [stateSchema], stateSchema);
        var incOuter = new BindingReference("step.inc-outer", [stateSchema], stateSchema);
        var joinMerge = new BindingReference("join.merge", [stateSchema, PlatformSchemas.JoinArms], stateSchema);

        var nodes = ImmutableArray.Create(
            new NodeDefinition(
                "outer-loop",
                NodeKind.Loop,
                [
                    new EdgeDefinition(EdgeKind.Iterate, "iterate", "fork-arms", outerGuard),
                    new EdgeDefinition(EdgeKind.Exit, "exit", "done"),
                ],
                MaxIterations: 2),
            new NodeDefinition(
                "fork-arms",
                NodeKind.Fork,
                [
                    new EdgeDefinition(EdgeKind.Next, "arm-a", "loop-a"),
                    new EdgeDefinition(EdgeKind.Next, "arm-b", "loop-b"),
                ]),
            new NodeDefinition(
                "loop-a",
                NodeKind.Loop,
                [
                    new EdgeDefinition(EdgeKind.Iterate, "iterate-a", "step-a", outerGuard),
                    new EdgeDefinition(EdgeKind.Exit, "exit-a", "join-arms"),
                ],
                MaxIterations: 3),
            new NodeDefinition(
                "step-a",
                NodeKind.Step,
                [new EdgeDefinition(EdgeKind.Next, "back-a", "loop-a")],
                Function: incA),
            new NodeDefinition(
                "loop-b",
                NodeKind.Loop,
                [
                    new EdgeDefinition(EdgeKind.Iterate, "iterate-b", "step-b", outerGuard),
                    new EdgeDefinition(EdgeKind.Exit, "exit-b", "join-arms"),
                ],
                MaxIterations: 4),
            new NodeDefinition(
                "step-b",
                NodeKind.Step,
                [new EdgeDefinition(EdgeKind.Next, "back-b", "loop-b")],
                Function: incB),
            new NodeDefinition(
                "join-arms",
                NodeKind.Join,
                [new EdgeDefinition(EdgeKind.Next, "after-join", "bump-outer")],
                Function: joinMerge,
                JoinSources: ["loop-a", "loop-b"]),
            new NodeDefinition(
                "bump-outer",
                NodeKind.Step,
                [new EdgeDefinition(EdgeKind.Next, "repeat-outer", "outer-loop")],
                Function: incOuter),
            new NodeDefinition("done", NodeKind.End, []));

        var wf = new WorkflowDefinition(wfKey, stateSchema, "outer-loop", nodes);
        var compiled = ServiceCompiler.Compile(new ServiceDefinition("nested-svc", 1, [], [], [wf], [], [], [], [])).Service
            ?? throw new InvalidOperationException("The test workflow failed to compile.");
        await using var dispatcher = new LocalDispatcher(
            compiled.Dispatcher,
            new WorkerBindings(compiled.Worker, compiled.Digest).Build(),
            compiled.Digest,
            new Dictionary<string, LocalPoolLimits>());
        var runner = new LocalWorkflowRunner(compiled, new NestedLoopForkBindings(), dispatcher, new LocalWorkflowJobs());

        var result = await runner.RunJsonAsync(
            wfKey,
            new LocalWorkflowScope { Tenant = "tenant-a", Scope = "nested-1" },
            ParseCloned("""{"outer":0,"a":0,"b":0}"""));

        await Assert.That(result.Outcome).IsEqualTo(EdgeKind.Success);
        await Assert.That(result.State.GetProperty("outer").GetInt32()).IsEqualTo(2);
        await Assert.That(result.State.GetProperty("a").GetInt32()).IsEqualTo(6);
        await Assert.That(result.State.GetProperty("b").GetInt32()).IsEqualTo(8);
    }

    /// <summary>Verifies zero-allocation empty <see cref="InMemoryAttemptStepMemoizer"/> release fast path and populated GUID release parity.</summary>
    /// <returns>The asynchronous test.</returns>
    [Test]
    public async Task EmptyMemoizerReleaseEffectAllocatesZeroBytesAndPopulatedMemoizerReleasesCleanly()
    {
        var memoizer = new InMemoryAttemptStepMemoizer();
        Guid effectId = Guid.NewGuid();
        memoizer.ReleaseEffect("tenant-a", effectId);

        long before = GC.GetAllocatedBytesForCurrentThread();
        for (int i = 0; i < 64; i++)
        {
            memoizer.ReleaseEffect("tenant-a", effectId);
        }

        long after = GC.GetAllocatedBytesForCurrentThread();
        await Assert.That(after - before).IsEqualTo(0L);
        await Assert.That(() => memoizer.ReleaseEffect(" ", "scope")).Throws<ArgumentException>();

        var stepKey = new AttemptStepKey("tenant-a", effectId.ToString("N"), "step-1");
        var first = await memoizer.StoreIfAbsentAsync(stepKey, ParseCloned("""{"v":42}"""), "int.v1");
        var replay = await memoizer.StoreIfAbsentAsync(stepKey, ParseCloned("""{"v":999}"""), "int.v1");
        await Assert.That(first.GetProperty("v").GetInt32()).IsEqualTo(42);
        await Assert.That(replay.GetProperty("v").GetInt32()).IsEqualTo(42);
        await Assert.That(memoizer.Count).IsEqualTo(1);

        var retainedOther = new AttemptStepKey("tenant-a", Guid.NewGuid().ToString("N"), "other-step");
        _ = await memoizer.StoreIfAbsentAsync(retainedOther, ParseCloned("""{"keep":1}"""), "int.v1");
        Guid unmemoizedEffectId = Guid.NewGuid();
        memoizer.ReleaseEffect("tenant-a", unmemoizedEffectId);

        long populatedBefore = GC.GetAllocatedBytesForCurrentThread();
        for (int i = 0; i < 64; i++)
        {
            memoizer.ReleaseEffect("tenant-a", unmemoizedEffectId);
        }

        long populatedAfter = GC.GetAllocatedBytesForCurrentThread();
        await Assert.That(populatedAfter - populatedBefore).IsEqualTo(0L);
        await Assert.That(memoizer.Count).IsEqualTo(2);

        memoizer.ReleaseEffect("tenant-a", effectId);
        await Assert.That(memoizer.Count).IsEqualTo(1);
        await Assert.That(await memoizer.TryReadAsync(stepKey, "int.v1")).IsNull();
    }

    /// <summary>Verifies exact outcome and state parity between C# <see cref="IContinuationBindings"/> and Format-4 portable continuation evaluation.</summary>
    /// <returns>The asynchronous test.</returns>
    [Test]
    public async Task PortableProgramAndCSharpContinuationBindingsProduceIdenticalOutcomesAndStates()
    {
        const string stateSchema = "parity.portable.state.v1";
        const string reqSchema = "parity.charge.req.v1";
        const string resSchema = "parity.charge.res.v1";
        var wfKey = new VersionedKey("portable-parity-flow", 1);
        var jobKey = new VersionedKey("charge", 1);
        var pool = new PoolDefinition("work", PoolOrdering.TenantRotation, 16, 4, 1, 16);
        var jobDef = new JobDefinition(
            jobKey,
            pool.Key,
            reqSchema,
            resSchema,
            JobRecovery.Idempotent,
            null,
            null,
            new BindingReference("charge.handler", [reqSchema], resSchema));
        var typedJob = new TypedJob<int, int>(jobKey, new Schema<int>(reqSchema), new Schema<int>(resSchema));

        var csharpWf = new WorkflowDefinition(
            wfKey,
            stateSchema,
            "init",
            [
                new NodeDefinition("init", NodeKind.Step, [new EdgeDefinition(EdgeKind.Next, "to-route", "route")], Function: new BindingReference("fn.init", [stateSchema], stateSchema)),
                new NodeDefinition("route", NodeKind.Branch, [
                    new EdgeDefinition(EdgeKind.Case, "when-vip", "vip-boost", new BindingReference("fn.is-vip", [stateSchema], PlatformSchemas.Boolean)),
                    new EdgeDefinition(EdgeKind.Otherwise, "otherwise", "loop-head")]),
                new NodeDefinition("vip-boost", NodeKind.Step, [new EdgeDefinition(EdgeKind.Next, "to-loop", "loop-head")], Function: new BindingReference("fn.vip-boost", [stateSchema], stateSchema)),
                new NodeDefinition("loop-head", NodeKind.Loop, [
                    new EdgeDefinition(EdgeKind.Iterate, "iter", "loop-body", new BindingReference("fn.loop-guard", [stateSchema], PlatformSchemas.Boolean)),
                    new EdgeDefinition(EdgeKind.Exit, "exit", "charge-step")], MaxIterations: 4),
                new NodeDefinition("loop-body", NodeKind.Step, [new EdgeDefinition(EdgeKind.Next, "back", "loop-head")], Function: new BindingReference("fn.loop-step", [stateSchema], stateSchema)),
                new NodeDefinition("charge-step", NodeKind.Dispatch, [
                    new EdgeDefinition(EdgeKind.Success, "ok", "done", new BindingReference("fn.apply-charge", [stateSchema, resSchema], stateSchema)),
                    new EdgeDefinition(EdgeKind.Failure, "fail"),
                    new EdgeDefinition(EdgeKind.Cancelled, "cancel"),
                    new EdgeDefinition(EdgeKind.Superseded, "superseded"),
                    new EdgeDefinition(EdgeKind.ReviewRequired, "review")],
                    Dispatch: new DispatchDefinition(
                        jobKey,
                        new BindingReference("fn.charge-req", [stateSchema], reqSchema),
                        null,
                        new BindingReference("fn.deadline", [stateSchema], PlatformSchemas.Instant))),
                new NodeDefinition("done", NodeKind.End, []),
            ]);

        var csharpCompiled = ServiceCompiler.Compile(new ServiceDefinition("portable-parity-svc", 1, [pool], [jobDef], [csharpWf], [], [], [], [])).Service
            ?? throw new InvalidOperationException("The C# parity service failed to compile.");
        var portableCompiled = CompilePortableOrderParityService(wfKey, stateSchema, reqSchema, resSchema);

        var intTypeInfo = (JsonTypeInfo<int>)JsonSerializerOptions.Web.GetTypeInfo(typeof(int));
        var csJobs = new LocalWorkflowJobs();
        csJobs.Bind(typedJob, intTypeInfo, intTypeInfo);
        var ptJobs = new LocalWorkflowJobs();
        ptJobs.Bind(typedJob, intTypeInfo, intTypeInfo);

        var limits = new Dictionary<string, LocalPoolLimits>
        {
            ["work"] = new() { Pending = 16, PendingPerTenant = 16, Concurrency = 4 },
        };
        await using var csDispatcher = new LocalDispatcher(
            csharpCompiled.Dispatcher,
            new WorkerBindings(csharpCompiled.Worker, csharpCompiled.Digest)
                .Bind(typedJob, "charge.handler", static (_, amount, _) => ValueTask.FromResult(amount * 2))
                .Build(),
            csharpCompiled.Digest,
            limits);
        await using var ptDispatcher = new LocalDispatcher(
            portableCompiled.Dispatcher,
            new WorkerBindings(portableCompiled.Worker, portableCompiled.Worker.Header.GraphDigest)
                .Bind(typedJob, "charge.handler", static (_, amount, _) => ValueTask.FromResult(amount * 2))
                .Build(),
            portableCompiled.Dispatcher.Header.GraphDigest,
            limits);

        var csRunner = new LocalWorkflowRunner(csharpCompiled, new PortableOrderParityCSharpBindings(), csDispatcher, csJobs);
        var ptRunner = new LocalWorkflowRunner(portableCompiled, new ThrowingContinuationBindings(), ptDispatcher, ptJobs);

        for (int i = 0; i < 64; i++)
        {
            int amount = (i * 17) % 240;
            string tier = (i & 1) == 0 ? "vip" : "std";
            var input = ParseCloned($$"""{"amount":{{amount}},"charged":0,"loops":0,"tier":"{{tier}}"}""");
            var scope = new LocalWorkflowScope { Tenant = "tenant-parity", Scope = $"ord-{i}" };

            var csResult = await csRunner.RunJsonAsync(wfKey, scope, input);
            var ptResult = await ptRunner.RunJsonAsync(wfKey, scope, input);

            await Assert.That(csResult.Outcome).IsEqualTo(EdgeKind.Success);
            await Assert.That(ptResult.Outcome).IsEqualTo(EdgeKind.Success);
            await Assert.That(ptResult.State.GetProperty("amount").GetInt32()).IsEqualTo(csResult.State.GetProperty("amount").GetInt32());
            await Assert.That(ptResult.State.GetProperty("charged").GetInt32()).IsEqualTo(csResult.State.GetProperty("charged").GetInt32());
            await Assert.That(ptResult.State.GetProperty("loops").GetInt32()).IsEqualTo(csResult.State.GetProperty("loops").GetInt32());
            await Assert.That(ptResult.State.GetProperty("tier").GetString()).IsEqualTo(csResult.State.GetProperty("tier").GetString());
        }
    }

    /// <summary>Verifies quiescent signal mailbox pruning bounds memory while preserving pre-buffered future deliveries.</summary>
    /// <returns>The asynchronous test.</returns>
    [Test]
    public async Task SignalMailboxRetentionEvictsCompletedQuiescentScopesWhilePreservingPreBufferedSignals()
    {
        var svc = Service.Create("mailbox-retention-svc");
        var intSchema = new Schema<int>("ret.int.v1");
        var unusedJob = svc.Job("noop", 1, intSchema, intSchema).In(svc.Pool("main")).Handler("worker.noop");
        var flowKey = new VersionedKey("sig-flow", 1);
        svc.Workflow(flowKey.Name, flowKey.Version, intSchema)
            .Signal("wait", "ping", intSchema, "sig.add", AddSignalPayload, signaled: "done")
            .End("done");

        var compiled = ServiceCompiler.Compile(svc.Build()).Service
            ?? throw new InvalidOperationException("The test workflow failed to compile.");
        var typedJob = new TypedJob<int, int>(unusedJob.Key, intSchema, intSchema);
        await using var dispatcher = new LocalDispatcher(
            compiled.Dispatcher,
            new WorkerBindings(compiled.Worker, compiled.Digest)
                .Bind(typedJob, "worker.noop", static (_, v, _) => ValueTask.FromResult(v))
                .Build(),
            compiled.Digest,
            new Dictionary<string, LocalPoolLimits> { ["main"] = new() { Pending = 8, PendingPerTenant = 8, Concurrency = 2 } });
        var intTypeInfo = (JsonTypeInfo<int>)JsonSerializerOptions.Web.GetTypeInfo(typeof(int));
        var runner = new LocalWorkflowRunner(compiled, new SimpleAddBindings(), dispatcher, new LocalWorkflowJobs())
        {
            MaxRetainedSignalMailboxes = 6,
        };

        var futureA = new LocalWorkflowScope { Tenant = "tenant-a", Scope = "future-a" };
        var futureB = new LocalWorkflowScope { Tenant = "tenant-a", Scope = "future-b" };
        await runner.DeliverSignalAsync(futureA, new WorkflowSignal { Name = "ping", DeliveryKey = "fa-1", PayloadSchema = "ret.int.v1" }, 100, intTypeInfo);
        await runner.DeliverSignalAsync(futureB, new WorkflowSignal { Name = "ping", DeliveryKey = "fb-1", PayloadSchema = "ret.int.v1" }, 200, intTypeInfo);

        for (int i = 0; i < 24; i++)
        {
            var scope = new LocalWorkflowScope { Tenant = "tenant-a", Scope = $"ephemeral-{i}" };
            await runner.DeliverSignalAsync(scope, new WorkflowSignal { Name = "ping", DeliveryKey = $"d-{i}", PayloadSchema = "ret.int.v1" }, i + 1, intTypeInfo);
            var completed = await runner.RunAsync(flowKey, scope, 10, intTypeInfo);
            await Assert.That(completed.Outcome).IsEqualTo(EdgeKind.Success);
            await Assert.That(completed.State).IsEqualTo(10 + i + 1);
        }

        await Assert.That(runner.RetainedSignalMailboxCount).IsLessThanOrEqualTo(8);
        var first = new LocalWorkflowScope { Tenant = "tenant-a", Scope = "ephemeral-0" };
        var retry = new WorkflowSignal { Name = "ping", DeliveryKey = "d-0", PayloadSchema = "ret.int.v1" };
        var duplicate = await runner.DeliverSignalAsync(first, retry, 1, intTypeInfo);
        await Assert.That(duplicate.Disposition).IsEqualTo(LocalSignalDeliveryDisposition.Duplicate);
        await Assert.ThrowsAsync<InvalidOperationException>(async () => await runner.DeliverSignalAsync(first, retry, 2, intTypeInfo));

        for (int i = 0; i < 7; i++)
        {
            var scope = new LocalWorkflowScope { Tenant = "tenant-a", Scope = $"buffered-{i}" };
            var delivery = await Task.Run(async () => await runner.DeliverSignalAsync(scope, retry, i, intTypeInfo))
                .WaitAsync(TimeSpan.FromSeconds(5));
            await Assert.That(delivery.Disposition).IsEqualTo(LocalSignalDeliveryDisposition.Buffered);
        }

        var resA = await runner.RunAsync(flowKey, futureA, 5, intTypeInfo);
        var resB = await runner.RunAsync(flowKey, futureB, 7, intTypeInfo);
        await Assert.That(resA.State).IsEqualTo(105);
        await Assert.That(resB.State).IsEqualTo(207);
    }

    [Test]
    public async Task CancelledWaitBuffersRacingSignalAndDetachesReducerState()
    {
        var svc = Service.Create("signal-cancellation");
        var schema = new Schema<int>("ret.int.v1");
        var flow = new VersionedKey("wait-flow", 1);
        svc.Workflow(flow.Name, flow.Version, schema)
            .Signal("wait", "ping", schema, "sig.add", AddSignalPayload, signaled: "done")
            .End("done");
        var compiled = ServiceCompiler.Compile(svc.Build()).Service
            ?? throw new InvalidOperationException("The signal workflow failed to compile.");
        await using var dispatcher = new LocalDispatcher(compiled.Dispatcher,
            new WorkerBindings(compiled.Worker, compiled.Digest).Build(), compiled.Digest, new Dictionary<string, LocalPoolLimits>());
        using var cancel = new CancellationTokenSource();
        using var resume = new ManualResetEventSlim();
        var waiting = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var scope = new LocalWorkflowScope { Tenant = "tenant-a", Scope = "cancelled" };
        var initial = JsonSerializer.SerializeToElement(1);
        JsonElement retained;
        using (var document = JsonDocument.Parse("42"))
        {
            var runner = new LocalWorkflowRunner(compiled, new BorrowedBindings(document), dispatcher, new LocalWorkflowJobs())
            {
                UntimedSignalWaiting = () =>
                {
                    waiting.TrySetResult();
                    resume.Wait(TimeSpan.FromSeconds(10));
                },
            };
            var run = Task.Run(() => runner.RunJsonAsync(flow, scope, initial, cancel.Token));
            try
            {
                await waiting.Task.WaitAsync(TimeSpan.FromSeconds(5));
                await cancel.CancelAsync();
                var delivery = await runner.DeliverSignalAsync(scope,
                    new WorkflowSignal { Name = "ping", DeliveryKey = "d", PayloadSchema = "ret.int.v1" },
                    41, (JsonTypeInfo<int>)JsonSerializerOptions.Web.GetTypeInfo(typeof(int)));
                await Assert.That(delivery.Disposition).IsEqualTo(LocalSignalDeliveryDisposition.Buffered);
            }
            finally
            {
                resume.Set();
            }

            await Assert.ThrowsAsync<OperationCanceledException>(() => run.WaitAsync(TimeSpan.FromSeconds(5)));
            retained = (await runner.RunJsonAsync(flow, scope, initial).WaitAsync(TimeSpan.FromSeconds(5))).State;
        }

        await Assert.That(retained.GetInt32()).IsEqualTo(42);
    }

    private sealed class BorrowedBindings(JsonDocument document) : IContinuationBindings
    {
        public JsonElement Invoke(BindingReference binding, ImmutableArray<JsonElement> arguments) => document.RootElement;
    }

    private static CompiledService CompileFixture()
    {
        const string stateSchema = "parity.state.v1";
        const string inputSchema = "parity.input.v1";
        const string resultSchema = "parity.result.v1";
        var pool = new PoolDefinition("default", PoolOrdering.TenantRotation, 16, 2, 1, 16);
        var job = new JobDefinition(
            new VersionedKey("work", 1),
            pool.Key,
            inputSchema,
            resultSchema,
            JobRecovery.Reconcile,
            null,
            null,
            new BindingReference("parity.handler", [inputSchema], resultSchema));
        var req = new BindingReference("parity.request", [stateSchema], inputSchema);
        var dl = new BindingReference("parity.deadline", [stateSchema], PlatformSchemas.Instant);
        var red = new BindingReference("parity.reduce", [stateSchema, resultSchema], stateSchema);
        var node = new NodeDefinition(
            "step-0",
            NodeKind.Dispatch,
            [
                new EdgeDefinition(EdgeKind.Success, "success", null, red),
                new EdgeDefinition(EdgeKind.Failure, "failure"),
                new EdgeDefinition(EdgeKind.Cancelled, "cancelled"),
                new EdgeDefinition(EdgeKind.Superseded, "superseded"),
                new EdgeDefinition(EdgeKind.ReviewRequired, "review-required"),
            ],
            Dispatch: new DispatchDefinition(job.Key, req, null, dl));
        var wf = new WorkflowDefinition(WorkflowKey, stateSchema, "step-0", [node]);
        return ServiceCompiler.Compile(new ServiceDefinition("parity-svc", 1, [pool], [job], [wf], [], [], [], [])).Service
            ?? throw new InvalidOperationException("The test workflow failed to compile.");
    }

    private static CompiledService CompileOtherFixture()
    {
        var wf = new WorkflowDefinition(new VersionedKey("other-flow", 1), "parity.state.v1", "done", [new NodeDefinition("done", NodeKind.End, [])]);
        return ServiceCompiler.Compile(new ServiceDefinition("other-svc", 1, [], [], [wf], [], [], [], [])).Service
            ?? throw new InvalidOperationException("The test workflow failed to compile.");
    }

    private static WorkflowActivation CreateActivation(CompiledService compiled, EchoFactsBindings runtime)
    {
        using var settings = JsonDocument.Parse("""{"mode":"parity"}""");
        var manifest = ActivationManifest.Create(
            compiled.Coordinator,
            compiled.Worker,
            runtime.ArtifactDigest,
            runtime.Bindings,
            runtime.Readers,
            compiled.Worker.Jobs.Select(j => new ActivatedJobExecutable(
                j.Key,
                j.Handler!.Id,
                Digest("worker"),
                Digest("handler"),
                Digest("in"),
                Digest("out"))),
            settings.RootElement);
        return new WorkflowActivation(manifest, compiled.Coordinator, runtime);
    }

    private static int AddSignalPayload(int state, int payload) => state + payload;

    private static JsonElement ParseCloned(string json)
    {
        using var doc = JsonDocument.Parse(json);
        return doc.RootElement.Clone();
    }

    private static string Digest(string value) =>
        Convert.ToHexStringLower(SHA256.HashData(Encoding.UTF8.GetBytes(value)));

    private sealed class EchoFactsBindings : IActivatedContinuationBindings
    {
        private static readonly JsonElement FixedDeadline = JsonSerializer.SerializeToElement(CapturedAt.AddMinutes(5));

        public EchoFactsBindings(CoordinatorManifest coordinator)
        {
            var reqs = RoleArtifacts.Requirements(coordinator);
            this.ArtifactDigest = Digest("parity-coord");
            this.Bindings = reqs.Bindings.Select(b => new ActivationComponent(b.Id, Digest(b.Id))).ToImmutableArray();
            this.Readers = reqs.SchemaIds.Select(s => new ActivationComponent(s, Digest(s))).ToImmutableArray();
        }

        public string ArtifactDigest { get; }

        public ImmutableArray<ActivationComponent> Bindings { get; }

        public ImmutableArray<ActivationComponent> Readers { get; }

        public JsonElement Invoke(BindingReference binding, ImmutableArray<JsonElement> arguments, WorkflowActivationContext context)
        {
            if (binding.Id == "parity.deadline")
            {
                return FixedDeadline;
            }

            if (binding.Id == "parity.echo-facts")
            {
                if (context.Facts.ValueKind == JsonValueKind.Object && context.Facts.TryGetProperty("customer", out var cust))
                {
                    return JsonSerializer.SerializeToElement(new
                    {
                        customer = cust.GetString(),
                        escaped = context.Facts.GetProperty("escaped").GetString(),
                        outcomeAt = context.OutcomeRecordedAt,
                    });
                }

                return context.Facts;
            }

            return arguments[0];
        }
    }

    private sealed class NestedLoopForkBindings : IContinuationBindings
    {
        private static readonly JsonElement TrueJson = ParseCloned("true");

        public JsonElement Invoke(BindingReference binding, ImmutableArray<JsonElement> arguments)
        {
            var s = arguments[0];
            int outer = s.GetProperty("outer").GetInt32();
            int a = s.GetProperty("a").GetInt32();
            int b = s.GetProperty("b").GetInt32();
            return binding.Id switch
            {
                "loop.always" => TrueJson,
                "step.inc-a" => JsonSerializer.SerializeToElement(new { outer, a = a + 1, b }),
                "step.inc-b" => JsonSerializer.SerializeToElement(new { outer, a, b = b + 1 }),
                "step.inc-outer" => JsonSerializer.SerializeToElement(new { outer = outer + 1, a, b }),
                "join.merge" => MergeArms(outer, a, b, arguments[1]),
                _ => throw new InvalidOperationException(binding.Id),
            };
        }

        private static JsonElement MergeArms(int seedOuter, int seedA, int seedB, JsonElement arms)
        {
            int mergedA = seedA;
            int mergedB = seedB;
            foreach (var arm in arms.EnumerateArray())
            {
                string label = arm.GetProperty("arm").GetString()
                    ?? throw new InvalidOperationException("Missing fork arm label.");
                var armState = arm.GetProperty("state");
                if (label == "arm-a")
                {
                    mergedA = armState.GetProperty("a").GetInt32();
                }
                else if (label == "arm-b")
                {
                    mergedB = armState.GetProperty("b").GetInt32();
                }
            }

            return JsonSerializer.SerializeToElement(new { outer = seedOuter, a = mergedA, b = mergedB });
        }
    }

    private sealed class SimpleAddBindings : IContinuationBindings
    {
        public JsonElement Invoke(BindingReference binding, ImmutableArray<JsonElement> arguments) =>
            binding.Id == "sig.add"
                ? JsonSerializer.SerializeToElement(arguments[0].GetInt32() + arguments[1].GetInt32())
                : throw new InvalidOperationException(binding.Id);
    }

    private static CompiledService CompilePortableOrderParityService(
        VersionedKey wfKey,
        string stateSchema,
        string reqSchema,
        string resSchema)
    {
        const string stateShape = """{"closed":true,"properties":{"amount":{"type":"integer"},"charged":{"type":"integer"},"loops":{"type":"integer"},"tier":{"type":"string"}},"required":["amount","charged","loops","tier"],"type":"object"}""";
        const string intShape = """{"type":"integer"}""";
        static string Digest(string s) => Convert.ToHexStringLower(SHA256.HashData(Encoding.UTF8.GetBytes(s)));
        static string Field(string input, params string[] path) =>
            "{\"kind\":\"field\",\"input\":\"" + input + "\",\"path\":[" + string.Join(",", path.Select(static p => "\"" + p + "\"")) + "]}";
        static string LitInt(int v) => "{\"kind\":\"literal\",\"value\":{\"type\":\"integer\",\"value\":" + v + "}}";
        static string LitStr(string v) => "{\"kind\":\"literal\",\"value\":{\"type\":\"string\",\"value\":\"" + v + "\"}}";
        static string LitInst(string v) => "{\"kind\":\"literal\",\"value\":{\"type\":\"instant\",\"value\":\"" + v + "\"}}";
        static string Bin(string op, string l, string r) => "{\"kind\":\"binary\",\"left\":" + l + ",\"op\":\"" + op + "\",\"right\":" + r + "}";
        static string All(params string[] ops) => "{\"kind\":\"all\",\"operands\":[" + string.Join(",", ops) + "]}";
        static string Upd(params (string K, string V)[] set) =>
            "{\"kind\":\"update\",\"target\":" + Field("state") + ",\"set\":[" + string.Join(",", set.Select(static m => "{\"path\":[\"" + m.K + "\"],\"value\":" + m.V + "}")) + "]}";

        string initExpr = Upd(("amount", Bin("add", Field("state", "amount"), LitInt(5))));
        string isVipGuard = All(
            Bin("equal", Field("state", "tier"), LitStr("vip")),
            Bin("greater-than", Field("state", "amount"), LitInt(99)));
        string vipBoostExpr = Upd(("amount", Bin("add", Field("state", "amount"), LitInt(20))));
        string loopGuard = Bin("less-than", Field("state", "loops"), LitInt(3));
        string loopBodyExpr = Upd(
            ("loops", Bin("add", Field("state", "loops"), LitInt(1))),
            ("amount", Bin("add", Field("state", "amount"), LitInt(2))));
        string applyChargeExpr = Upd(("charged", Field("result")));

        var steps = new[]
        {
            "{\"kind\":\"Step\",\"key\":\"init\",\"expression\":" + initExpr + ",\"routes\":[{\"kind\":\"Next\",\"label\":\"to-route\",\"target\":\"route\"}]}",
            "{\"kind\":\"Branch\",\"key\":\"route\",\"routes\":[{\"kind\":\"Case\",\"label\":\"when-vip\",\"target\":\"vip-boost\",\"expression\":" + isVipGuard + "},{\"kind\":\"Otherwise\",\"label\":\"otherwise\",\"target\":\"loop-head\"}]}",
            "{\"kind\":\"Step\",\"key\":\"vip-boost\",\"expression\":" + vipBoostExpr + ",\"routes\":[{\"kind\":\"Next\",\"label\":\"to-loop\",\"target\":\"loop-head\"}]}",
            "{\"kind\":\"Loop\",\"key\":\"loop-head\",\"maxIterations\":4,\"routes\":[{\"kind\":\"Iterate\",\"label\":\"iter\",\"target\":\"loop-body\",\"expression\":" + loopGuard + "},{\"kind\":\"Exit\",\"label\":\"exit\",\"target\":\"charge-step\"}]}",
            "{\"kind\":\"Step\",\"key\":\"loop-body\",\"expression\":" + loopBodyExpr + ",\"routes\":[{\"kind\":\"Next\",\"label\":\"back\",\"target\":\"loop-head\"}]}",
            "{\"kind\":\"Dispatch\",\"key\":\"charge-step\",\"dispatch\":{\"deadline\":" + LitInst("9000-01-01T00:00:00.000Z") + ",\"job\":{\"name\":\"charge\",\"version\":1},\"request\":" + Field("state", "amount") + "},\"routes\":["
                + "{\"kind\":\"Success\",\"label\":\"ok\",\"target\":\"done\",\"expression\":" + applyChargeExpr + "},"
                + "{\"kind\":\"Failure\",\"label\":\"fail\"},{\"kind\":\"Cancelled\",\"label\":\"cancel\"},{\"kind\":\"Superseded\",\"label\":\"superseded\"},{\"kind\":\"ReviewRequired\",\"label\":\"review\"}]}",
            "{\"kind\":\"End\",\"key\":\"done\"}",
        };

        var schemas = new (string Id, string Shape)[]
        {
            (stateSchema, stateShape),
            (reqSchema, intShape),
            (resSchema, intShape),
        };

        string doc = "{\"serviceKey\":\"portable-parity-svc\",\"formatVersion\":4,\"schemas\":["
            + string.Join(",", schemas.Select(static s => "{\"id\":\"" + s.Id + "\",\"digest\":\"" + Digest(s.Shape) + "\",\"shape\":" + s.Shape + "}"))
            + "],\"pools\":[{\"capacity\":16,\"key\":\"work\",\"maximumCapacity\":16,\"minimumCapacity\":4,\"ordering\":\"TenantRotation\",\"perTenantConcurrency\":4}]"
            + ",\"jobs\":[{\"handler\":\"charge.handler\",\"inputSchema\":\"" + reqSchema + "\",\"key\":{\"name\":\"charge\",\"version\":1},\"pool\":\"work\",\"recovery\":\"Idempotent\",\"resultSchema\":\"" + resSchema + "\"}]"
            + ",\"workflows\":[{\"key\":{\"name\":\"" + wfKey.Name + "\",\"version\":" + wfKey.Version + "},\"stateSchema\":\"" + stateSchema + "\",\"entry\":\"init\",\"steps\":["
            + string.Join(",", steps) + "]}],\"schedules\":[],\"requiredCapabilities\":[],\"roleContracts\":[],\"imports\":[]}";

        var compiled = ServiceCompiler.CompileJson(doc);
        return compiled.Service ?? throw new InvalidOperationException(string.Join("; ", compiled.Diagnostics));
    }

    private sealed class ThrowingContinuationBindings : IContinuationBindings
    {
        public JsonElement Invoke(BindingReference binding, ImmutableArray<JsonElement> arguments) =>
            throw new NotSupportedException($"Portable workflow should not invoke C# binding '{binding.Id}'.");
    }

    private sealed class PortableOrderParityCSharpBindings : IContinuationBindings
    {
        private static readonly JsonElement TrueJson = ParseCloned("true");
        private static readonly JsonElement FalseJson = ParseCloned("false");
        private static readonly JsonElement FixedDeadline = ParseCloned("\"9000-01-01T00:00:00.000Z\"");

        public JsonElement Invoke(BindingReference binding, ImmutableArray<JsonElement> arguments)
        {
            if (binding.Id == "fn.deadline")
            {
                return FixedDeadline;
            }

            var s = arguments[0];
            int amount = s.GetProperty("amount").GetInt32();
            int charged = s.GetProperty("charged").GetInt32();
            int loops = s.GetProperty("loops").GetInt32();
            string tier = s.GetProperty("tier").GetString() ?? string.Empty;

            return binding.Id switch
            {
                "fn.init" => JsonSerializer.SerializeToElement(new { amount = amount + 5, charged, loops, tier }),
                "fn.is-vip" => (tier == "vip" && amount > 99) ? TrueJson : FalseJson,
                "fn.vip-boost" => JsonSerializer.SerializeToElement(new { amount = amount + 20, charged, loops, tier }),
                "fn.loop-guard" => loops < 3 ? TrueJson : FalseJson,
                "fn.loop-step" => JsonSerializer.SerializeToElement(new { amount = amount + 2, charged, loops = loops + 1, tier }),
                "fn.charge-req" => JsonSerializer.SerializeToElement(amount),
                "fn.apply-charge" => JsonSerializer.SerializeToElement(new { amount, charged = arguments[1].GetInt32(), loops, tier }),
                _ => throw new InvalidOperationException(binding.Id),
            };
        }
    }
}
