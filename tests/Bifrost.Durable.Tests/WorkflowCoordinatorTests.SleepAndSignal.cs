using System.Collections.Immutable;
using System.Data;
using System.Globalization;
using System.Text.Json;
using System.Text.Json.Serialization;

using Bifrost.Builders;
using Bifrost.Contracts;
using Bifrost.Durable.Workflow;
using Bifrost.Durable.Workflow.Supervisor;
using Bifrost.Execution;
using Bifrost.Execution.Continuation;
using Bifrost.Schema;
using Bifrost.Services;
using Bifrost.Services.Compilation;
using Microsoft.Extensions.DependencyInjection;
using Npgsql;

namespace Bifrost.Durable.Tests;

public sealed partial class WorkflowCoordinatorTests
{
    [Test]
    public async Task DurableSleepStagesSchedulesProtectsEarlyWakeAndAdvancesAtomicallyUnderFaultCuts()
    {
        var compiled = CompileDurableSleepAndSignalWorkflow(includeSignal: false);
        await using var fixture = await Fixture.StartAsync(
            service: compiled,
            allocationLimits: new() { Pool = 4, PerTenant = 4 },
            customBindings: InvokeSleepAndSignalBindings);
        var run = fixture.NewRun();
        var inputs = Inputs(DateTimeOffset.UtcNow.AddMinutes(5));

        var initial = await fixture.Coordinator.StartAsync(run, Json(2), inputs);
        await Assert.That(initial).IsNull();

        var sleepingRun = (await fixture.ReadRunAsync(run))!;
        await Assert.That(sleepingRun.NextNode).IsEqualTo("dynamic-sleep");
        var sleepCursorId = sleepingRun.CursorId!.Value;
        var sleepTicket = (await ReadSleepAsync(fixture, sleepCursorId))!;
        await Assert.That(sleepTicket.Outcome).IsNull();
        await Assert.That(sleepTicket.Duration).IsEqualTo(TimeSpan.FromMilliseconds(120));

        sleepTicket = sleepTicket with { WakeAt = sleepTicket.OpenedAt - TimeSpan.FromMinutes(1) };
        await SetDeadlineAsync(fixture, sleepTicket);

        fixture.Fault.Cut(ExecutionTransaction.Resume);
        await Assert.ThrowsAsync<FixtureFault>(() =>
            fixture.Coordinator.CompleteSleepAsync(new DurableSleepWake(sleepingRun.Run, sleepCursorId, sleepTicket.WakeToken)));
        await Assert.That((await ReadSleepAsync(fixture, sleepCursorId))!.Outcome).IsNull();

        var wrongToken = await fixture.Coordinator.CompleteSleepAsync(
            new DurableSleepWake(sleepingRun.Run, sleepCursorId, Guid.NewGuid()));
        await Assert.That(wrongToken.Receipt).IsNull();

        var completed = await fixture.Coordinator.CompleteSleepAsync(
            new DurableSleepWake(sleepingRun.Run, sleepCursorId, sleepTicket.WakeToken));
        await Assert.That(completed.Receipt).IsNotNull();
        await Assert.That(completed.Receipt!.Outcome).IsEqualTo(DurableSleepOutcome.Completed);
        var nextDispatch = completed.NextIntent!;
        await Assert.That(nextDispatch.Node).IsEqualTo("settle");

        var replayed = await fixture.Coordinator.CompleteSleepAsync(
            new DurableSleepWake(sleepingRun.Run, sleepCursorId, sleepTicket.WakeToken));
        await Assert.That(replayed.Receipt!.Outcome).IsEqualTo(DurableSleepOutcome.Completed);
        await Assert.That(replayed.NextIntent!.InvocationId).IsEqualTo(nextDispatch.InvocationId);

        var settleProof = await CompleteDispatchAsync(fixture, nextDispatch, succeeded: true, resultValue: 15);
        await fixture.Coordinator.ResumeAsync(settleProof);
        var terminal = (await fixture.ReadRunAsync(run))!;
        await Assert.That(terminal.TerminalOutcome).IsEqualTo(EdgeKind.Success);
        await Assert.That(terminal.State.GetInt32()).IsEqualTo(17);
    }

    [Test]
    public async Task DurableSignalSupportsEarlyBufferingActiveDeliveryIdempotencyAndTimeoutArbitration()
    {
        var compiled = CompileDurableSleepAndSignalWorkflow(includeSignal: true);
        await using var fixture = await Fixture.StartAsync(
            service: compiled,
            allocationLimits: new() { Pool = 4, PerTenant = 4 },
            customBindings: InvokeSleepAndSignalBindings);
        var inputs = Inputs(DateTimeOffset.UtcNow.AddMinutes(5));

        var bufferedRun = fixture.NewRun("tenant-buffered");
        var firstDispatch = (await fixture.Coordinator.StartAsync(bufferedRun, Json(10), inputs))!;
        await Assert.That(firstDispatch.Node).IsEqualTo("prepare");
        var openBufferedRun = (await fixture.ReadRunAsync(bufferedRun))!;

        await Assert.ThrowsAsync<InvalidOperationException>(() =>
            fixture.Coordinator.DeliverSignalAsync(
                openBufferedRun.Run,
                new WorkflowSignal { Name = "payment.captured", DeliveryKey = "sig-early-bad", PayloadSchema = Schema },
                JsonSerializer.SerializeToElement("not-an-integer"),
                actor: "webhook-gateway"));

        var earlyBuffered = await fixture.Coordinator.DeliverSignalAsync(
            openBufferedRun.Run,
            new WorkflowSignal { Name = "payment.captured", DeliveryKey = "sig-early-1", PayloadSchema = Schema },
            Json(25),
            actor: "webhook-gateway");
        await Assert.That(earlyBuffered.Status).IsEqualTo(DurableSignalDeliveryStatus.Buffered);

        var duplicateBuffered = await fixture.Coordinator.DeliverSignalAsync(
            openBufferedRun.Run,
            new WorkflowSignal { Name = "payment.captured", DeliveryKey = "sig-early-1", PayloadSchema = Schema },
            Json(25),
            actor: "webhook-gateway");
        await Assert.That(duplicateBuffered.Status).IsEqualTo(DurableSignalDeliveryStatus.Duplicate);

        await Assert.ThrowsAsync<InvalidOperationException>(() =>
            fixture.Coordinator.DeliverSignalAsync(
                openBufferedRun.Run,
                new WorkflowSignal { Name = "payment.captured", DeliveryKey = "sig-early-1", PayloadSchema = Schema },
                Json(999),
                actor: "webhook-gateway"));

        var prepareProof = await CompleteDispatchAsync(fixture, firstDispatch, succeeded: true, resultValue: 5);
        var resumedFromBuffered = await fixture.Coordinator.ResumeAsync(prepareProof);
        await Assert.That(resumedFromBuffered.Disposition).IsEqualTo(ContinuationDisposition.Selected);
        var settleAfterBuffered = resumedFromBuffered.Mutation!.NextIntent!;
        await Assert.That(settleAfterBuffered.Node).IsEqualTo("settle");
        var midState = (await fixture.ReadRunAsync(bufferedRun))!;
        await Assert.That(midState.State.GetInt32()).IsEqualTo(40);
        var replayedBuffered = await fixture.Coordinator.DeliverSignalAsync(
            openBufferedRun.Run,
            new WorkflowSignal { Name = "payment.captured", DeliveryKey = "sig-early-1", PayloadSchema = Schema },
            Json(25),
            actor: "webhook-gateway");
        await Assert.That(replayedBuffered.Status).IsEqualTo(DurableSignalDeliveryStatus.Duplicate);
        await Assert.That(replayedBuffered.CursorReceipt!.Outcome).IsEqualTo(DurableSignalOutcome.Signaled);
        await Assert.That(replayedBuffered.NextIntent!.InvocationId).IsEqualTo(settleAfterBuffered.InvocationId);
        var bufferedSettleProof = await CompleteDispatchAsync(fixture, settleAfterBuffered, succeeded: true, resultValue: 2);
        await fixture.Coordinator.ResumeAsync(bufferedSettleProof);
        var completedBuffered = (await fixture.ReadRunAsync(bufferedRun))!;
        await Assert.That(completedBuffered.TerminalOutcome).IsEqualTo(EdgeKind.Success);
        await Assert.That(completedBuffered.State.GetInt32()).IsEqualTo(42);

        var activeRun = fixture.NewRun("tenant-active");
        var activePrepare = (await fixture.Coordinator.StartAsync(activeRun, Json(3), inputs))!;
        var activePrepareProof = await CompleteDispatchAsync(fixture, activePrepare, succeeded: true, resultValue: 7);
        var parkedAtSignal = await fixture.Coordinator.ResumeAsync(activePrepareProof);
        await Assert.That(parkedAtSignal.Mutation!.NextIntent).IsNull();

        var waitingDoc = (await fixture.ReadRunAsync(activeRun))!;
        await Assert.That(waitingDoc.NextNode).IsEqualTo("await-capture");
        var signalCursorId = waitingDoc.CursorId!.Value;
        var signalTicket = (await ReadSignalCursorAsync(fixture, signalCursorId))!;
        await Assert.That(signalTicket.Outcome).IsNull();

        fixture.Fault.Cut(ExecutionTransaction.Resume);
        await Assert.ThrowsAsync<FixtureFault>(() =>
            fixture.Coordinator.DeliverSignalAsync(waitingDoc.Run, new WorkflowSignal { Name = "payment.captured", DeliveryKey = "sig-live-1", PayloadSchema = Schema }, Json(50), "webhook-gateway"));
        await Assert.That((await ReadSignalCursorAsync(fixture, signalCursorId))!.Outcome).IsNull();

        var consumed = await fixture.Coordinator.DeliverSignalAsync(
            waitingDoc.Run,
            new WorkflowSignal { Name = "payment.captured", DeliveryKey = "sig-live-1", PayloadSchema = Schema },
            Json(50),
            "webhook-gateway");
        await Assert.That(consumed.Status).IsEqualTo(DurableSignalDeliveryStatus.Consumed);
        await Assert.That(consumed.CursorReceipt!.Outcome).IsEqualTo(DurableSignalOutcome.Signaled);
        await Assert.That(consumed.NextIntent!.Node).IsEqualTo("settle");

        var duplicateConsumed = await fixture.Coordinator.DeliverSignalAsync(
            waitingDoc.Run,
            new WorkflowSignal { Name = "payment.captured", DeliveryKey = "sig-live-1", PayloadSchema = Schema },
            Json(50),
            "webhook-gateway");
        await Assert.That(duplicateConsumed.Status).IsEqualTo(DurableSignalDeliveryStatus.Duplicate);
        await Assert.That(duplicateConsumed.NextIntent!.InvocationId).IsEqualTo(consumed.NextIntent.InvocationId);

        var timeoutRun = fixture.NewRun("tenant-timeout");
        var timeoutPrepare = (await fixture.Coordinator.StartAsync(timeoutRun, Json(4), inputs))!;
        var timeoutPrepareProof = await CompleteDispatchAsync(fixture, timeoutPrepare, succeeded: true, resultValue: 6);
        await fixture.Coordinator.ResumeAsync(timeoutPrepareProof);
        var waitingTimeoutDoc = (await fixture.ReadRunAsync(timeoutRun))!;
        var timeoutCursorId = waitingTimeoutDoc.CursorId!.Value;
        var timeoutTicket = (await ReadSignalCursorAsync(fixture, timeoutCursorId))!;

        timeoutTicket = timeoutTicket with { Deadline = timeoutTicket.OpenedAt - TimeSpan.FromMinutes(1) };
        await SetDeadlineAsync(fixture, timeoutTicket);
        var expired = await fixture.Coordinator.ExpireSignalAsync(
            new DurableSignalTimeout(waitingTimeoutDoc.Run, timeoutCursorId, timeoutTicket.WakeToken!.Value));
        await Assert.That(expired.Receipt).IsNotNull();
        await Assert.That(expired.Receipt!.Outcome).IsEqualTo(DurableSignalOutcome.TimedOut);
        await Assert.That(expired.NextIntent).IsNull();

        var terminalTimeoutDoc = (await fixture.ReadRunAsync(timeoutRun))!;
        await Assert.That(terminalTimeoutDoc.TerminalOutcome).IsEqualTo(EdgeKind.TimedOut);
        await Assert.That(terminalTimeoutDoc.State.GetInt32()).IsEqualTo(-10);
    }

    [Test]
    public async Task ConsecutiveWaitsForOneSignalConsumeDistinctBufferedDeliveries()
    {
        var compiled = CompileConsecutiveSignalWorkflow();
        await using var fixture = await Fixture.StartAsync(
            service: compiled,
            allocationLimits: new() { Pool = 4, PerTenant = 4 },
            customBindings: InvokeSleepAndSignalBindings);
        var inputs = Inputs(DateTimeOffset.UtcNow.AddMinutes(5));

        var oneBuffered = fixture.NewRun("tenant-one-buffered");
        var prepare = (await fixture.Coordinator.StartAsync(oneBuffered, Json(1), inputs))!;
        var open = (await fixture.ReadRunAsync(oneBuffered))!;
        var first = await fixture.Coordinator.DeliverSignalAsync(open.Run, new WorkflowSignal { Name = "payment.captured", DeliveryKey = "sig-a", PayloadSchema = Schema }, Json(10));
        await Assert.That(first.Status).IsEqualTo(DurableSignalDeliveryStatus.Buffered);

        await fixture.Coordinator.ResumeAsync(await CompleteDispatchAsync(fixture, prepare, succeeded: true, resultValue: 0));
        var parked = (await fixture.ReadRunAsync(oneBuffered))!;
        await Assert.That(parked.NextNode).IsEqualTo("await-second");
        await Assert.That(parked.State.GetInt32()).IsEqualTo(11);

        var twoBuffered = fixture.NewRun("tenant-two-buffered");
        var prepareTwo = (await fixture.Coordinator.StartAsync(twoBuffered, Json(1), inputs))!;
        var openTwo = (await fixture.ReadRunAsync(twoBuffered))!;
        await fixture.Coordinator.DeliverSignalAsync(openTwo.Run, new WorkflowSignal { Name = "payment.captured", DeliveryKey = "sig-a", PayloadSchema = Schema }, Json(10));
        await fixture.Coordinator.DeliverSignalAsync(openTwo.Run, new WorkflowSignal { Name = "payment.captured", DeliveryKey = "sig-b", PayloadSchema = Schema }, Json(100));

        var resumed = await fixture.Coordinator.ResumeAsync(await CompleteDispatchAsync(fixture, prepareTwo, succeeded: true, resultValue: 0));
        await Assert.That(resumed.Mutation!.NextIntent!.Node).IsEqualTo("settle");
        await Assert.That((await fixture.ReadRunAsync(twoBuffered))!.State.GetInt32()).IsEqualTo(111);
    }

    [Test]
    public async Task SignalTimeoutThatReachesEndCompletesTheRunSuccessfully()
    {
        var compiled = CompileDurableSleepAndSignalWorkflow(includeSignal: true, timedOutTarget: "timed-out-end");
        await using var fixture = await Fixture.StartAsync(
            service: compiled,
            allocationLimits: new() { Pool = 4, PerTenant = 4 },
            customBindings: InvokeSleepAndSignalBindings);
        var run = fixture.NewRun("tenant-timeout-end");
        var prepare = (await fixture.Coordinator.StartAsync(run, Json(4), Inputs(DateTimeOffset.UtcNow.AddMinutes(5))))!;
        await fixture.Coordinator.ResumeAsync(await CompleteDispatchAsync(fixture, prepare, succeeded: true, resultValue: 6));
        var waiting = (await fixture.ReadRunAsync(run))!;
        var ticket = (await ReadSignalCursorAsync(fixture, waiting.CursorId!.Value))!;
        await SetDeadlineAsync(fixture, ticket with { Deadline = ticket.OpenedAt - TimeSpan.FromMinutes(1) });

        var expired = await fixture.Coordinator.ExpireSignalAsync(
            new DurableSignalTimeout(waiting.Run, ticket.Id, ticket.WakeToken!.Value));
        await Assert.That(expired.Receipt!.Outcome).IsEqualTo(DurableSignalOutcome.TimedOut);
        var terminal = (await fixture.ReadRunAsync(run))!;
        await Assert.That(terminal.TerminalOutcome).IsEqualTo(EdgeKind.Success);
        await Assert.That(terminal.State.GetInt32()).IsEqualTo(-10);
    }

    [Test]
    public async Task ClientSignalDeliveryRejectsAnotherTenantAndRecordsTheAuthenticatedActor()
    {
        var compiled = CompileDurableSleepAndSignalWorkflow(includeSignal: true);
        await using var fixture = await Fixture.StartAsync(
            service: compiled,
            allocationLimits: new() { Pool = 4, PerTenant = 4 },
            customBindings: InvokeSleepAndSignalBindings);
        var run = fixture.NewRun("tenant-client");
        await fixture.Coordinator.StartAsync(run, Json(1), Inputs(DateTimeOffset.UtcNow.AddMinutes(5)));
        var open = (await fixture.ReadRunAsync(run))!;
        var deliveryId = (open.Run, "payment.captured", "client-sig-1");

        var outsider = new DurableWorkflowClient(
            fixture.Coordinator, new ProducerPolicy(), new RemoteJobPrincipal { TenantId = "tenant-other", ActorId = "intruder" }, FixtureFairnessJson.Default.Options);
        await Assert.ThrowsAsync<UnauthorizedAccessException>(async () =>
            await outsider.SendSignalAsync(open.Run, new WorkflowSignal { Name = "payment.captured", DeliveryKey = "client-sig-1", PayloadSchema = Schema }, 5));
        await Assert.That(await ReadSignalAsync(fixture, deliveryId)).IsNull();

        var insider = new DurableWorkflowClient(
            fixture.Coordinator, new ProducerPolicy(), new RemoteJobPrincipal { TenantId = "tenant-client", ActorId = "webhook-gateway" }, FixtureFairnessJson.Default.Options);
        var delivered = await insider.SendSignalAsync(open.Run, new WorkflowSignal { Name = "payment.captured", DeliveryKey = "client-sig-1", PayloadSchema = Schema }, 5);
        await Assert.That(delivered.Status).IsEqualTo(DurableSignalDeliveryStatus.Buffered);
        var recorded = await ReadSignalAsync(fixture, deliveryId);
        await Assert.That(recorded!.Actor).IsEqualTo("webhook-gateway");
    }

    [Test]
    public async Task PostgresAttemptStepMemoizerStoresRowsInTheVersionedEffectsStore()
    {
        await using var fixture = await Fixture.StartAsync(service: Compile());
        await using var connection = await fixture.Database.OpenConnectionAsync();
        await using (var transaction = await connection.BeginTransactionAsync(IsolationLevel.ReadCommitted))
        {
            var plan = await SchemaMigrator.PlanAsync("effects", transaction);
            await Assert.That(plan.State).IsEqualTo("current");
        }

        await using var placement = new NpgsqlCommand("""
            SELECT pg_catalog.to_regclass('bifrost_effects.attempt_step_memo') IS NOT NULL
                AND NOT EXISTS (SELECT 1 FROM pg_catalog.pg_class WHERE relname = 'bifrost_attempt_step_memo')
            """, connection);
        await Assert.That(await placement.ExecuteScalarAsync() is true).IsTrue();
    }

    [Test]
    public async Task PostgresAttemptStepMemoizerPersistsAndReplaysAcrossIsolatedWorkerRetryLaunches()
    {
        var compiled = Compile();
        await using var fixture = await Fixture.StartAsync(service: compiled);
        var memoizer = fixture.Services.GetRequiredService<IAttemptStepMemoizer>();
        await Assert.That(memoizer).IsTypeOf<PostgresAttemptStepMemoizer>();

        var workerJob = compiled.Worker.Jobs.Single();
        var bindings = new FixtureBindings(compiled.Coordinator);
        var executable = new ActivatedJobExecutable(
            workerJob.Key,
            workerJob.Handler.Id,
            Digest("worker"),
            Digest("handler"),
            Digest("input"),
            Digest(Schema));
        var activation = ActivationManifest.Create(
            compiled.Coordinator,
            compiled.Worker,
            bindings.ArtifactDigest,
            bindings.Bindings,
            bindings.Readers,
            [executable],
            JsonSerializer.SerializeToElement(new { }));

        int expensiveExternalCalls = 0;
        int secondStepCalls = 0;
        var handle = new JobHandle<int, int>(
            new JobKeyV1(compiled.Graph.ServiceKey, workerJob.Key.Name, workerJob.Key.Version),
            workerJob.InputSchema,
            workerJob.ResultSchema);

        var services = new ServiceCollection();
        services.AddSingleton(memoizer);
        services.AddBifrostDurableWorker(compiled.Worker, activation, [executable], FixtureFairnessJson.Default.Options)
            .Bind(handle, async (_, input, ctx, ct) =>
            {
                int step1 = await ctx.RunAsync(
                    "external-quote",
                    FixtureFairnessJson.Default.Int32,
                    _ =>
                    {
                        int n = Interlocked.Increment(ref expensiveExternalCalls);
                        return ValueTask.FromResult(input + (n * 1000));
                    },
                    schemaId: Schema,
                    cancellationToken: ct);

                int step2 = await ctx.RunAsync(
                    "finalize-quote",
                    FixtureFairnessJson.Default.Int32,
                    _ =>
                    {
                        if (Interlocked.Increment(ref secondStepCalls) == 1)
                        {
                            throw new InvalidOperationException("Simulated crash after step 1 committed.");
                        }

                        return ValueTask.FromResult(step1 + 7);
                    },
                    schemaId: Schema,
                    cancellationToken: ct);

                return step2;
            });

        await using var workerProvider = services.BuildServiceProvider();
        var handlers = workerProvider.GetRequiredService<DurableWorkerHandlers>();

        Guid workId = Guid.NewGuid();
        Guid invocationId = Guid.NewGuid();
        Guid sharedEffectId = Guid.NewGuid();
        var address = new DispatchAddress("tenant-memo", "scope-memo", 1, invocationId);

        var launch1 = new IsolatedWorkerRequest(
            Guid.NewGuid(),
            address,
            sharedEffectId,
            activation.Identity,
            executable,
            workerJob.InputSchema,
            workerJob.ResultSchema,
            Json(5),
            DateTimeOffset.UtcNow.AddMinutes(5),
            SpendLimit: 100)
        {
            WorkId = workId,
            OperationKey = "op-memo-1",
        };

        await Assert.ThrowsAsync<InvalidOperationException>(async () => await handlers.InvokeAsync(launch1));
        await Assert.That(expensiveExternalCalls).IsEqualTo(1);
        await Assert.That(secondStepCalls).IsEqualTo(1);

        var launch2 = launch1 with { LaunchId = Guid.NewGuid() };
        var output = await handlers.InvokeAsync(launch2);
        await Assert.That(output.GetInt32()).IsEqualTo(1012);
        await Assert.That(expensiveExternalCalls).IsEqualTo(1);
        await Assert.That(secondStepCalls).IsEqualTo(2);
    }

    private static CompiledService CompileConsecutiveSignalWorkflow()
    {
        var service = Service.Create("durable-sleep-signal");
        var pool = service.Pool("logical");
        var schema = new Schema<int>(Schema);
        var prepareJob = service.Job("prepare-job", 1, schema, schema).In(pool).Handler("worker.prepare");
        var settleJob = service.Job("settle-job", 1, schema, schema).In(pool).Handler("worker.settle");
        service.Workflow("flow", 1, schema)
            .Dispatch(
                "prepare",
                prepareJob,
                static d => d
                    .Request("ss.req", ProjectSleepSignalRequest)
                    .Deadline("ss.dl", SelectSleepSignalDeadline)
                    .OnSuccess("ss.add", ApplySleepSignalDelta, "await-first"))
            .Signal("await-first", "payment.captured", schema, "ss.on-signal", ApplySleepSignalDelta, signaled: "await-second")
            .Signal("await-second", "payment.captured", schema, "ss.on-signal", ApplySleepSignalDelta, signaled: "settle")
            .Dispatch(
                "settle",
                settleJob,
                static d => d
                    .Request("ss.req", ProjectSleepSignalRequest)
                    .Deadline("ss.dl", SelectSleepSignalDeadline)
                    .OnSuccess("ss.add", ApplySleepSignalDelta));
        return ServiceCompiler.Compile(service.Build()).Service!;
    }

    private static CompiledService CompileDurableSleepAndSignalWorkflow(bool includeSignal, string? timedOutTarget = null)
    {
        var service = Service.Create("durable-sleep-signal");
        var pool = service.Pool("logical");
        var schema = new Schema<int>(Schema);
        var prepareJob = service.Job("prepare-job", 1, schema, schema).In(pool).Handler("worker.prepare");
        var settleJob = service.Job("settle-job", 1, schema, schema).In(pool).Handler("worker.settle");

        var wf = service.Workflow("flow", 1, schema);
        if (includeSignal)
        {
            wf.Dispatch(
                "prepare",
                prepareJob,
                static d => d
                    .Request("ss.req", ProjectSleepSignalRequest)
                    .Deadline("ss.dl", SelectSleepSignalDeadline)
                    .OnSuccess("ss.add", ApplySleepSignalDelta, "await-capture"))
              .Signal(
                "await-capture",
                "payment.captured",
                schema,
                "ss.on-signal",
                ApplySleepSignalDelta,
                signaled: "settle",
                timedOut: timedOutTarget,
                onTimedOutBinding: "ss.on-timeout",
                onTimedOut: NegateSleepSignalState,
                policy: static p => p.Timeout(TimeSpan.FromMinutes(10)))
              .Dispatch(
                "settle",
                settleJob,
                static d => d
                    .Request("ss.req", ProjectSleepSignalRequest)
                    .Deadline("ss.dl", SelectSleepSignalDeadline)
                    .OnSuccess("ss.add", ApplySleepSignalDelta));
            if (timedOutTarget is not null)
            {
                wf.End(timedOutTarget);
            }
        }
        else
        {
            wf.Sleep("dynamic-sleep", "ss.duration", SelectSleepDuration, "settle")
              .Dispatch(
                "settle",
                settleJob,
                static d => d
                    .Request("ss.req", ProjectSleepSignalRequest)
                    .Deadline("ss.dl", SelectSleepSignalDeadline)
                    .OnSuccess("ss.add", ApplySleepSignalDelta));
        }

        return ServiceCompiler.Compile(service.Build()).Service!;
    }

    private static int ProjectSleepSignalRequest(int state) => state;

    private static DateTimeOffset SelectSleepSignalDeadline(int state) => DateTimeOffset.UnixEpoch;

    private static int ApplySleepSignalDelta(int state, int delta) => state + delta;

    private static int NegateSleepSignalState(int state) => -state;

    private static TimeSpan SelectSleepDuration(int state) => TimeSpan.FromMilliseconds(120);

    private static JsonElement InvokeSleepAndSignalBindings(
        BindingReference binding,
        ImmutableArray<JsonElement> args,
        WorkflowActivationContext context) =>
        binding.Id switch
        {
            "ss.req" => args[0],
            "ss.dl" => context.Facts,
            "ss.add" => Json(args[0].GetInt32() + args[1].GetInt32()),
            "ss.on-signal" => Json(args[0].GetInt32() + args[1].GetInt32()),
            "ss.on-timeout" => Json(-args[0].GetInt32()),
            "ss.duration" => JsonSerializer.SerializeToElement(TimeSpan.FromMilliseconds(120).ToString("c", CultureInfo.InvariantCulture)),
            _ => throw new InvalidOperationException($"Unknown sleep/signal fixture binding '{binding.Id}'."),
        };

    /// <summary>
    /// Verifies that the context overload registers the worker and that the host declares capabilities with the builder.
    /// </summary>
    [Test]
    public async Task DurableWorkerWithContextAdmitsOnlyDeclaredCapabilities()
    {
        var compiled = Compile();
        var workerJob = compiled.Worker.Jobs.Single();
        var bindings = new FixtureBindings(compiled.Coordinator);
        var executable = new ActivatedJobExecutable(
            workerJob.Key, workerJob.Handler.Id, Digest("worker"), Digest("handler"), Digest("input"), Digest(Schema));
        var activation = ActivationManifest.Create(
            compiled.Coordinator, compiled.Worker, bindings.ArtifactDigest, bindings.Bindings, bindings.Readers, [executable],
            JsonSerializer.SerializeToElement(new { }));
        var role = compiled.Worker with { Header = compiled.Worker.Header with { RequiredCapabilities = ["gpu"] } };

        var undeclared = new ServiceCollection();
        undeclared.AddBifrostDurableWorker(role, activation, [executable], FixtureFairnessJson.Default);
        await using (var provider = undeclared.BuildServiceProvider())
        {
            await Assert.That(() => provider.GetRequiredService<DurableWorkerHandlers>()).Throws<NotSupportedException>();
        }

        var declared = new ServiceCollection();
        var builder = declared.AddBifrostDurableWorker(role, activation, [executable], FixtureFairnessJson.Default);
        var handle = new JobHandle<int, int>(
            new JobKeyV1(compiled.Graph.ServiceKey, workerJob.Key.Name, workerJob.Key.Version), workerJob.InputSchema, workerJob.ResultSchema);
        builder.Bind(handle, static (_, input, _, _) => ValueTask.FromResult(input));
        await Assert.That(builder.WithCapabilities(new HashSet<string>(StringComparer.Ordinal) { "gpu" })).IsSameReferenceAs(builder);
        await using (var provider = declared.BuildServiceProvider())
        {
            await Assert.That(provider.GetRequiredService<DurableWorkerHandlers>()).IsNotNull();
        }

        await Assert.That(() => builder.WithCapabilities(null!)).Throws<ArgumentNullException>();
        await Assert.That(() => new ServiceCollection().AddBifrostDurableWorker(role, activation, [executable], (JsonSerializerContext)null!))
            .Throws<ArgumentNullException>();
    }

    /// <summary>
    /// Verifies that the context overloads for producers register the same clients as the options overloads.
    /// </summary>
    [Test]
    public async Task ProducerContextOverloadsRegisterTheClients()
    {
        var starts = new ServiceCollection().AddDurableWorkflowStarts(FixtureFairnessJson.Default);
        await Assert.That(starts.Any(descriptor => descriptor.ServiceType == typeof(IWorkflowClient))).IsTrue();
        var jobs = new ServiceCollection().AddBifrostJobClient(FixtureFairnessJson.Default);
        await Assert.That(jobs.Any(descriptor => descriptor.ServiceType == typeof(IJobClient))).IsTrue();

        await Assert.That(() => new ServiceCollection().AddDurableWorkflowStarts((JsonSerializerContext)null!))
            .Throws<ArgumentNullException>();
        await Assert.That(() => new ServiceCollection().AddBifrostJobClient((JsonSerializerContext)null!))
            .Throws<ArgumentNullException>();
    }

    private static Task SetDeadlineAsync(Fixture fixture, WorkflowSignalCursorDocument ticket) =>
        SetDeadlineAsync(fixture, "UPDATE bifrost_server.workflow_signal_cursor SET timeout_at = $1 WHERE cursor_id = $2", ticket.Deadline!.Value, ticket.Id);

    private static Task SetDeadlineAsync(Fixture fixture, WorkflowApprovalDocument ticket) =>
        SetDeadlineAsync(fixture, "UPDATE bifrost_server.workflow_approval SET timeout_at = $1 WHERE approval_id = $2", ticket.Deadline!.Value, ticket.Id);

    private static Task SetDeadlineAsync(Fixture fixture, WorkflowSleepDocument ticket) =>
        SetDeadlineAsync(fixture, "UPDATE bifrost_server.workflow_timer SET due_at = $1 WHERE timer_id = $2", ticket.WakeAt, ticket.Id);

    private static async Task SetDeadlineAsync(Fixture fixture, string sql, DateTimeOffset at, Guid id)
    {
        await using var command = fixture.Documents.DataSource.CreateCommand(sql);
        command.Parameters.AddWithValue(at);
        command.Parameters.AddWithValue(id);
        await Assert.That(await command.ExecuteNonQueryAsync()).IsEqualTo(1);
    }

    private sealed record StoredSignal(string? Actor);

    private static async Task<StoredSignal?> ReadSignalAsync(
        Fixture fixture, (WorkflowRunIdentity Run, string Name, string Delivery) key)
    {
        await using var command = fixture.Documents.DataSource.CreateCommand(
            """
            SELECT actor FROM bifrost_server.workflow_signal
            WHERE service_schema = $1 AND tenant = $2 AND scope = $3 AND workflow_name = $4 AND workflow_version = $5
                AND awakeable_generation = $6 AND signal_name = $7 AND deduplication_id = $8
            """);
        command.Parameters.AddWithValue(fixture.Documents.SchemaName);
        command.Parameters.AddWithValue(key.Run.Tenant);
        command.Parameters.AddWithValue(key.Run.Scope);
        command.Parameters.AddWithValue(key.Run.Workflow.Name);
        command.Parameters.AddWithValue(key.Run.Workflow.Version);
        command.Parameters.AddWithValue(key.Run.Generation);
        command.Parameters.AddWithValue(key.Name);
        command.Parameters.AddWithValue(key.Delivery);
        await using var row = await command.ExecuteReaderAsync();
        return await row.ReadAsync() ? new(row.IsDBNull(0) ? null : row.GetString(0)) : null;
    }

    private static async Task<WorkflowSleepDocument?> ReadSleepAsync(Fixture fixture, Guid cursorId)
    {
        await using var command = fixture.Documents.DataSource.CreateCommand(
            """
            SELECT t.tenant, t.scope, t.generation, t.workflow_name, t.workflow_version, r.graph_digest, r.deployment_id,
                   t.node_key, t.opened_at, t.due_at, t.wake_token, t.status, t.resolved_at, t.successor_invocation
            FROM bifrost_server.workflow_timer AS t
            JOIN bifrost_server.workflow_run_generations AS r USING (service_schema, tenant, scope, generation, workflow_name, workflow_version)
            WHERE t.service_schema = $1 AND t.timer_id = $2
            """);
        command.Parameters.AddWithValue(fixture.Documents.SchemaName);
        command.Parameters.AddWithValue(cursorId);
        await using var row = await command.ExecuteReaderAsync();
        if (!await row.ReadAsync())
        {
            return null;
        }

        var run = new WorkflowRunIdentity(row.GetString(0), row.GetString(1), row.GetInt64(2), new(row.GetString(3), row.GetInt32(4)), row.GetString(5))
        {
            ActivationId = row.GetString(6),
        };
        var opened = row.GetFieldValue<DateTimeOffset>(8);
        var due = row.GetFieldValue<DateTimeOffset>(9);
        return new(cursorId, run, row.GetString(7), opened, due - opened, due, row.GetGuid(10),
            row.GetString(11) == "Fired" ? DurableSleepOutcome.Completed : null, row.IsDBNull(12) ? null : row.GetFieldValue<DateTimeOffset>(12))
        {
            SuccessorInvocation = row.IsDBNull(13) ? null : row.GetGuid(13),
        };
    }

    private static async Task<WorkflowSignalCursorDocument?> ReadSignalCursorAsync(Fixture fixture, Guid cursorId)
    {
        await using var connection = await fixture.Documents.DataSource.OpenConnectionAsync();
        return await EmbeddedWorkflowKernelStore.TryLoadKernelSignalCursorDocumentAsync(connection, null, cursorId, CancellationToken.None);
    }
}
