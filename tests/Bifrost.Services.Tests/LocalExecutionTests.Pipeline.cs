using System.Collections.Concurrent;
using System.Diagnostics.Metrics;
using System.Text.Json;
using System.Text.Json.Serialization.Metadata;
using Bifrost.Contracts;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Time.Testing;
using Bifrost.Builders;
using Bifrost.Execution;
using Bifrost.Execution.Scheduling;
using Bifrost.Services;
using Bifrost.Services.Compilation;
using Bifrost.Services.Scheduling;

namespace Bifrost.Services.Tests;

public sealed partial class LocalExecutionTests
{
    [Test]
    public async Task PropertyDeclaredJobPreservesVersionAndBothSchemasForLocalDispatch()
    {
        var declaration = new Routes.Job<int, string>("convert", 3)
        {
            InputSchema = "number.v2",
            ResultSchema = "text.v1",
            Pool = new("conversion"),
            HandlerKey = "convert.number",
        };

        var job = declaration.ToTypedJob();
        await Assert.That(job.Key).IsEqualTo(new VersionedKey("convert", 3));
        await Assert.That(job.Input.Id).IsEqualTo("number.v2");
        await Assert.That(job.Result.Id).IsEqualTo("text.v1");
    }

    /// <summary>
    /// Verifies that each binding applies its work class before admission and ranking.
    /// The normal job names no class, so it runs in the Default class and is not held by the batch limit.
    /// </summary>
    [Test]
    public async Task StandaloneAndCalendarBindingsApplyTheTrustedClassBeforeAdmissionAndRanking()
    {
        var declaration = Service.Create("source-classes");
        var pool = declaration.Pool("shared");
        declaration.Job("batch", 1, ValueSchema, ValueSchema).In(pool).Handler("batch");
        var normal = declaration.Job("normal", 1, ValueSchema, ValueSchema).In(pool).Handler("normal");
        declaration.Job("high", 1, ValueSchema, ValueSchema).In(pool).Handler("high");
        var later = Start.AddDays(1);
        declaration.Schedule("calendar", 1, normal, CadenceDefinition.Once(later)).Input("calendar.input", ProjectClass);
        var graph = ServiceCompiler.Compile(declaration.Build()).Service!;
        var catalog = graph.JobsFor(ServiceRole.Worker);
        var batchId = catalog.ResolveJob(new("batch", 1), ValueSchema, ValueSchema);
        var normalId = catalog.ResolveJob(new("normal", 1), ValueSchema, ValueSchema);
        var highId = catalog.ResolveJob(new("high", 1), ValueSchema, ValueSchema);
        var schedules = new LocalScheduleBindings(graph.Dispatcher, [LocalScheduleBinding.Create(
            "calendar", "calendar.input", TypedJob<string, string>.From(normal), PoolWorkClass.Default, ProjectClass)]);
        var limits = Limits(8, 8, 1, TimeSpan.FromSeconds(3));
        limits["shared"] = limits["shared"] with { TerminalHistoryCapacity = 16, BatchPenalty = TimeSpan.FromSeconds(3), BatchPendingPerTenant = 1 };
        var app = Host.CreateApplicationBuilder();
        app.Services.AddSingleton<TimeProvider>(new FakeTimeProvider(Start));
        app.Services.AddSingleton<IJobStartPolicy, PipelinePolicy>();
        app.Services.AddScoped(_ => new RemoteJobPrincipal { TenantId = "tenant", ActorId = "app" });
        var order = new ConcurrentQueue<string>();
        var bindings = app.Services.AddBifrost(graph, LocalCommandJson.Default.Options).UseLocalExecution(options =>
        {
            options.Schedules = schedules;
            options.ConfigurePool("shared", _ => limits["shared"]);
        });
        await Assert.ThrowsAsync<ArgumentOutOfRangeException>(() => Task.FromResult(bindings.Bind(highId, (PoolWorkClass)99, Run)));
        bindings.Bind(batchId, PoolWorkClass.Batch, Run).Bind(normalId, Run)
            .BindPipeline(highId, PoolWorkClass.Interactive, Run, []);
        using var host = app.Build();
        await host.StartAsync();
        var dispatcher = host.Services.GetRequiredService<LocalDispatcher>();
        dispatcher.SetPoolConcurrencyTarget("shared", 0);
        await using var scope = host.Services.CreateAsyncScope();
        var client = scope.ServiceProvider.GetRequiredService<IJobClient>();
        await Assert.That(await client.StartJobAsync(batchId, "batch", "b")).IsTypeOf<JobStartResult<string>.Accepted>();
        await Assert.That(await client.StartJobAsync(batchId, "blocked", "b2")).IsEqualTo(new JobStartResult<string>.Rejected(JobStartFailure.Full));
        await Assert.That(await client.StartJobAsync(normalId, "normal", "n")).IsTypeOf<JobStartResult<string>.Accepted>();
        await Assert.That(await client.StartJobAsync(highId, "interactive", "h")).IsTypeOf<JobStartResult<string>.Accepted>();
        var ops = host.Services.GetRequiredService<IWorkflowScheduleOperations>();
        var journal = host.Services.GetRequiredService<IWorkflowScheduleJournal>();
        var owner = new ScheduleScope("source-classes", "tenant", "calendar");
        await journal.RegisterAsync(new(owner, graph.Dispatcher.Schedules.Single(), graph.Digest, Start, TimeSpan.Zero, TimeSpan.FromMinutes(1)));
        var manual = await ops.TriggerAsync(owner, new(1, 0), "manual", Start);
        await host.Services.GetRequiredService<LocalScheduleDelivery>().RunDueAsync(8);
        await Assert.That((await ops.ReadOccurrenceAsync(owner, manual.OccurrenceId!))!.Status).IsEqualTo(WorkflowOccurrenceStatus.Delivered);
        dispatcher.SetPoolConcurrencyTarget("shared", 1);
        await host.StopAsync();
        await Assert.That(order.SequenceEqual(["interactive", "normal", "calendar", "batch"])).IsTrue();

        ValueTask<string> Run(IServiceProvider services, string input, JobAttemptContext context, CancellationToken token)
        {
            order.Enqueue(input);
            return ValueTask.FromResult(input);
        }
    }

    private static string ProjectClass(ScheduleOccurrence occurrence) => occurrence.Schedule;

    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task ProducerReadsTheFrozenResultAfterTheHandlerScopeIsDisposed(bool useTypedWorker)
    {
        var definition = Service.Create("snapshot");
        definition.Job("copy", 1, new Schema<int>("int"), new Schema<JsonElement>("json"))
            .In(definition.Pool("shared")).Handler("copy");
        var graph = ServiceCompiler.Compile(definition.Build()).Service ?? throw new InvalidOperationException("Expected non-null value.");
        var handle = graph.JobsFor(ServiceRole.Worker).ResolveJob(new("copy", 1), new Schema<int>("int"), new Schema<JsonElement>("json"));
        var builder = Host.CreateApplicationBuilder();
        builder.Services.AddSingleton<IJobStartPolicy, PipelinePolicy>();
        builder.Services.AddScoped(_ => new RemoteJobPrincipal { TenantId = "tenant", ActorId = "app" });
        builder.Services.AddScoped(_ => JsonDocument.Parse("42"));
        builder.Services.AddScoped<SnapshotWorker>();
        var jobs = builder.Services.AddBifrost(graph, new JsonSerializerOptions { TypeInfoResolver = new DefaultJsonTypeInfoResolver() })
            .UseLocalExecution();
        if (useTypedWorker)
        {
            jobs.For(handle).Use<SnapshotWorker>();
        }
        else
        {
            jobs.Bind(handle, (services, _, _, _) => ValueTask.FromResult(services.GetRequiredService<JsonDocument>().RootElement));
        }

        using var host = builder.Build();
        await host.StartAsync();
        await using var scope = host.Services.CreateAsyncScope();
        var client = scope.ServiceProvider.GetRequiredService<IJobClient>();
        var accepted = (JobStartResult<JsonElement>.Accepted)await client.StartJobAsync(handle, 1, "scope");
        await host.StopAsync();
        var first = await client.GetResultAsync(accepted.Ticket);
        var replay = await client.GetResultAsync(accepted.Ticket);
        await Assert.That((first ?? throw new InvalidOperationException("Expected non-null value.")).Value.GetInt32()).IsEqualTo(42);
        await Assert.That((replay ?? throw new InvalidOperationException("Expected non-null value.")).Value.GetInt32()).IsEqualTo(42);
    }

    private sealed class SnapshotWorker(JsonDocument document) : IJobHandler<int, JsonElement>
    {
        public ValueTask<JsonElement> HandleAsync(int request, JobAttemptContext context, CancellationToken cancellationToken) =>
            ValueTask.FromResult(document.RootElement);
    }

    [Test]
    public async Task UseLocalExecutionDefaultsPoolConcurrencyAcrossProcessorsWhilePreservingPerTenantConcurrency()
    {
        var definition = Service.Create("default-concurrency");
        var pool = definition.Pool("shared").PerTenantConcurrency(1).PendingCapacity(16, 1, 64);
        definition.Job("work", 1, new Schema<int>("int"), new Schema<int>("int"))
            .In(pool)
            .Handler("work");
        var graph = ServiceCompiler.Compile(definition.Build()).Service ?? throw new InvalidOperationException("Expected non-null value.");
        var declaredPool = graph.Dispatcher.Pools.Single();

        await Assert.That(BifrostServiceBuilder.ResolveDefaultPoolConcurrency(declaredPool, 1)).IsEqualTo(1);
        await Assert.That(BifrostServiceBuilder.ResolveDefaultPoolConcurrency(declaredPool, 8)).IsEqualTo(8);
        await Assert.That(BifrostServiceBuilder.ResolveDefaultPoolConcurrency(declaredPool, 64)).IsEqualTo(16);

        var highPerTenant = declaredPool with { Capacity = 4, PerTenantConcurrency = 6 };
        await Assert.That(BifrostServiceBuilder.ResolveDefaultPoolConcurrency(highPerTenant, 2)).IsEqualTo(6);

        var handle = graph.JobsFor(ServiceRole.Worker).ResolveJob(new("work", 1), new Schema<int>("int"), new Schema<int>("int"));
        var builder = Host.CreateApplicationBuilder();
        builder.Services.AddSingleton<IJobStartPolicy, PipelinePolicy>();
        builder.Services.AddBifrost(graph, new JsonSerializerOptions { TypeInfoResolver = new DefaultJsonTypeInfoResolver() })
            .UseLocalExecution()
            .Bind(handle, static (_, input, _, _) => ValueTask.FromResult(input));

        using var host = builder.Build();
        await host.StartAsync();
        var dispatcher = host.Services.GetRequiredService<LocalDispatcher>();
        int expectedCeiling = Math.Max(1, Math.Min(16, Environment.ProcessorCount));
        await Assert.That(dispatcher.ReadPoolConcurrency("shared")).IsEqualTo(new LocalPoolConcurrency(expectedCeiling, 0, expectedCeiling));
        await host.StopAsync();
    }

    [Test]
    public async Task StandaloneRetryReentersBothDecoratorsWithFreshScopesAndOneReceipt()
    {
        var order = new ConcurrentQueue<string>();
        var attempts = new List<JobAttemptContext>();
        var (graph, handle, _) = PipelineGraph();
        var builder = Host.CreateApplicationBuilder();
        builder.Services.AddSingleton<IJobStartPolicy, PipelinePolicy>();
        builder.Services.AddScoped(_ => new RemoteJobPrincipal { TenantId = "tenant", ActorId = "app" });
        builder.Services.AddScoped(_ => new PipelineScope(order));
        var limits = Limits(4, 4, 1);
        limits["shared"] = limits["shared"] with { TerminalHistoryCapacity = 16, Observation = new() { SubscriberLimit = 4, BufferPerSubscriber = 32, DeadLetterCapacity = 4, IncludePayload = true } };
        var retry = new LocalHandlerRetry { MaximumAttempts = 2, Budget = TimeSpan.FromSeconds(5), Delay = TimeSpan.Zero, ShouldRetry = e => e is IOException };
        builder.Services.AddBifrost(graph, LocalCommandJson.Default.Options).UseLocalExecution(options => options.ConfigurePool("shared", _ => limits["shared"]))
            .BindPipeline(handle, (services, input, context, _) =>
            {
                services.GetRequiredService<PipelineScope>();
                order.Enqueue("handler");
                attempts.Add(context);
                return attempts.Count == 1 ? ValueTask.FromException<string>(new IOException("retry")) : ValueTask.FromResult(input);
            }, [Decorate("A"), Decorate("B")], retry);
        using var host = builder.Build();
        await host.StartAsync();
        await using var scope = host.Services.CreateAsyncScope();
        var client = scope.ServiceProvider.GetRequiredService<IJobClient>();
        var dispatcher = host.Services.GetRequiredService<LocalDispatcher>();
        using var stream = (dispatcher.GetPoolObserver("shared") ?? throw new InvalidOperationException("Expected non-null value.")).SubscribeWork("tenant");
        var accepted = (JobStartResult<string>.Accepted)await client.StartJobAsync(handle, "value", "stable-delivery");
        await Assert.That(await client.StartJobAsync(handle, "value", "stable-delivery")).IsEqualTo(accepted with { Replayed = true });
        await host.StopAsync();
        var terminal = (await stream.ReadAllAsync().OfType<LocalWorkNotification>().ToListAsync()).Last();
        await Assert.That(terminal.State).IsEqualTo(LocalWorkState.Succeeded);
        await Assert.That(terminal.AttemptCount).IsEqualTo(2);
        await Assert.That(terminal.Stage).IsEqualTo(LocalTerminalStage.Handler);
        await Assert.That(terminal.Duration.HasValue).IsTrue();
        await Assert.That(order.SequenceEqual(new[] { "A+", "B+", "created", "handler", "B-", "A-", "disposed" }
            .Concat(new[] { "A+", "B+", "created", "handler", "B-", "A-", "disposed" }))).IsTrue();
        await Assert.That(attempts[0].AttemptId).IsNotEqualTo(attempts[1].AttemptId);
        await Assert.That(attempts[0] with { AttemptId = attempts[1].AttemptId }).IsEqualTo(attempts[1]);
        var result = await client.GetResultAsync(handle.Ticket(accepted.Receipt));
        await Assert.That(result?.Value).IsEqualTo("value");

        LocalJobDecorator<string, string> Decorate(string label) => next => async (provider, item, context, ct) =>
        {
            order.Enqueue(label + "+");
            try
            {
                return await next(provider, item, context, ct);
            }
            finally
            {
                order.Enqueue(label + "-");
            }
        };
    }

    [Test]
    public async Task TotalBudgetAndCallerCancellationStopRetryingAndKeepTheSlotUntilExit()
    {
        var (graph, handle, typed) = PipelineGraph();
        var clock = new FakeTimeProvider(Start);
        var builder = Host.CreateApplicationBuilder();
        builder.Services.AddSingleton<TimeProvider>(clock);
        builder.Services.AddSingleton<IJobStartPolicy, PipelinePolicy>();
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var cancelled = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var exit = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        int calls = 0;
        var limits = Limits(4, 4, 1);
        limits["shared"] = limits["shared"] with
        {
            TerminalHistoryCapacity = 16,
            Observation = new() { SubscriberLimit = 2, BufferPerSubscriber = 16, DeadLetterCapacity = 4, IncludePayload = true, SnapshotPayload = _ => throw new IOException("payload unavailable") },
        };
        builder.Services.AddBifrost(graph, LocalCommandJson.Default.Options).UseLocalExecution(options => options.ConfigurePool("shared", _ => limits["shared"]))
            .BindPipeline(handle, async (_, input, _, token) =>
            {
                Interlocked.Increment(ref calls);
                if (input == "timeout")
                {
                    entered.TrySetResult();
                    using var watch = token.Register(() => cancelled.TrySetResult());
                    await exit.Task.WaitAsync(Timeout);
                    token.ThrowIfCancellationRequested();
                }

                if (input == "cancel")
                {
                    await Bifrost.Tests.Shared.DeterministicLatch.WaitUntilCanceledAsync(token);
                }

                return input;
            }, [], new() { MaximumAttempts = 3, Budget = TimeSpan.FromSeconds(1), Delay = TimeSpan.Zero, ShouldRetry = _ => true });
        using var host = builder.Build();
        await host.StartAsync();
        var local = host.Services.GetRequiredService<LocalDispatcher>();
        var observer = local.GetPoolObserver("shared") ?? throw new InvalidOperationException("Expected non-null value.");
        try
        {
            var held = local.TryDispatch(typed, Request("tenant", "timeout", clock));
            await entered.Task.WaitAsync(Timeout);
            var queued = local.TryDispatch(typed, Request("tenant", "after", clock));
            clock.Advance(TimeSpan.FromSeconds(1));
            await cancelled.Task.WaitAsync(Timeout);
            await Assert.That(calls).IsEqualTo(1);
            await Assert.That((queued.Ticket ?? throw new InvalidOperationException("Expected non-null value.")).Completion.IsCompleted).IsFalse();
            exit.TrySetResult();
            await Assert.ThrowsAsync<TimeoutException>(() => TestValue.Required(held.Ticket).Completion.WaitAsync(Timeout));
            await Completion(queued);
            using var caller = new CancellationTokenSource();
            var abort = local.TryDispatch(typed, Request("tenant", "cancel", clock), caller.Token);
            await caller.CancelAsync();
            await AssertCancelledAsync(abort);
            var failure = observer.ReadDeadLetters("tenant").Single();
            await Assert.That(failure.Capture).IsEqualTo(LocalCaptureDisposition.PayloadCaptureFailed);
            await Assert.That(failure.Payload).IsNull();
            await Assert.That(failure.FailureType).IsEqualTo(typeof(TimeoutException).FullName);
            await Assert.That(failure.AttemptCount).IsEqualTo(1);
        }
        finally
        {
            exit.TrySetResult();
            await host.StopAsync();
        }
    }

    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task ClassesRespectBoostDefaultAndBatchPenaltyWithStableSaturation(bool poolWide)
    {
        var credit = TimeSpan.FromTicks(100);
        var penalty = TimeSpan.FromTicks(300);
        await Assert.That(DispatchRank.Create(long.MaxValue - 1, 1, PoolWorkClass.Batch, credit, penalty)).IsEqualTo(new DispatchRank(long.MaxValue, 1));
        await Assert.That(DispatchRank.Create(long.MinValue + 1, 3, PoolWorkClass.Interactive, credit, penalty)).IsEqualTo(new DispatchRank(long.MinValue, 3));
        await Assert.That(DispatchRank.Create(10, 5, PoolWorkClass.Default, credit, penalty)).IsEqualTo(new DispatchRank(10, 5));
        var fixture = Compile(poolWide ? PoolOrdering.PoolWidePriority : PoolOrdering.TenantRotation);
        var clock = new FakeTimeProvider(Start);
        var limits = Limits(8, 8, 1, credit);
        limits["shared"] = limits["shared"] with { BatchPenalty = penalty };
        var order = new ConcurrentQueue<string>();
        var worker = Bind(fixture, (_, input, _) =>
        {
            order.Enqueue(input);
            return ValueTask.FromResult(input);
        });
        await using var dispatcher = new LocalDispatcher(fixture.Service.Dispatcher, worker, fixture.Service.Digest, limits, clock);
        dispatcher.SetPoolConcurrencyTarget("shared", 0);
        foreach (var (label, kind) in new[] { ("b1", PoolWorkClass.Batch), ("b2", PoolWorkClass.Batch), ("d", PoolWorkClass.Default), ("i", PoolWorkClass.Interactive) })
        {
            dispatcher.TryDispatch(fixture.First, Request(poolWide ? label : "tenant", label, clock) with { Class = kind });
        }

        await dispatcher.DisposeAsync();
        await Assert.That(order.SequenceEqual(["i", "d", "b1", "b2"])).IsTrue();
    }

    [Test]
    public async Task DispatchRankSurrogatePreservesGlobalMonotonicityAndZeroAllocationDequeue()
    {
        const long activeBound = 1L << 45;
        long[] virtualTimes =
        [
            long.MinValue,
            long.MinValue + 1,
            -activeBound - 100,
            -activeBound - 1,
            -activeBound,
            -activeBound + 1,
            -1_000_000L,
            -1L,
            0L,
            1L,
            1_000_000L,
            activeBound - 1,
            activeBound,
            activeBound + 1,
            activeBound + 100,
            long.MaxValue - 1,
            long.MaxValue,
        ];
        long[] sequences =
        [
            long.MinValue,
            -1L,
            0L,
            1L,
            2L,
            4_095L,
            4_096L,
            65_535L,
            65_536L,
            65_537L,
            1_000_000L,
            (1L << 59) - 1,
            1L << 59,
            (1L << 59) + 16,
            long.MaxValue - 1,
            long.MaxValue,
        ];

        var ranks = new List<DispatchRank>(virtualTimes.Length * sequences.Length);
        foreach (long vt in virtualTimes)
        {
            foreach (long seq in sequences)
            {
                ranks.Add(new DispatchRank(vt, seq));
            }
        }

        ranks.Sort();
        for (int i = 0; i < ranks.Count - 1; i++)
        {
            DispatchRank left = ranks[i];
            DispatchRank right = ranks[i + 1];
            ulong leftKey = DispatchRank.EncodeOrderPreservingUInt64(left.VirtualTime, left.AdmissionSequence);
            ulong rightKey = DispatchRank.EncodeOrderPreservingUInt64(right.VirtualTime, right.AdmissionSequence);
            await Assert.That(leftKey <= rightKey).IsTrue();

            if (left.VirtualTime < right.VirtualTime
                && left.VirtualTime >= -activeBound
                && right.VirtualTime <= activeBound)
            {
                await Assert.That(leftKey < rightKey).IsTrue();
            }

            if (left.VirtualTime == 0L
                && right.VirtualTime == 0L
                && left.AdmissionSequence >= 0L
                && right.AdmissionSequence < (1L << 59)
                && left.AdmissionSequence < right.AdmissionSequence)
            {
                await Assert.That(leftKey < rightKey).IsTrue();
            }
        }

        var queue = Bifrost.Concurrency.ConcurrentPriorityQueue<int, DispatchRank>.Create(new()
        {
            StripeCount = 4,
            LocalityMode = Bifrost.Concurrency.PriorityQueueLocalityMode.Disabled,
        });
        await Assert.That(queue.BufferCapacity).IsEqualTo(8);
        for (int i = 0; i < 1_400; i++)
        {
            queue.Enqueue(i, new DispatchRank(i * 10L, i));
        }

        for (int i = 0; i < 700; i++)
        {
            queue.TryDequeue(out _, out _);
        }

        for (int i = 0; i < 2_048; i++)
        {
            queue.Enqueue(i, new DispatchRank(20_000L + (i * 10L), 1_400L + i));
            queue.TryDequeue(out _, out _);
        }

        long before = GC.GetAllocatedBytesForCurrentThread();
        for (int i = 0; i < 2_048; i++)
        {
            queue.Enqueue(i, new DispatchRank(50_000L + (i * 10L), 4_096L + i));
            queue.TryDequeue(out _, out _);
        }

        long allocated = GC.GetAllocatedBytesForCurrentThread() - before;
        await Assert.That(allocated).IsEqualTo(0L);
    }

    [Test]
    [NotInParallel]
    public async Task ObserverReportsStableWorkerSlotsAndMeterCapturePressureWithoutPayloadTags()
    {
        var fixture = Compile();
        var clock = new FakeTimeProvider(Start);
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var worker = Bind(fixture, async (_, input, ct) =>
        {
            if (input == "held")
            {
                entered.TrySetResult();
                await release.Task.WaitAsync(Timeout, ct);
            }

            if (input == "private-failure")
            {
                throw new InvalidOperationException(input);
            }

            return input;
        });
        var limits = Limits(4, 4, 1);
        limits["shared"] = limits["shared"] with
        {
            Observation = new() { SubscriberLimit = 2, BufferPerSubscriber = 32, DeadLetterCapacity = 1, IncludePayload = true, SnapshotPayload = _ => throw new IOException("private-snapshot") },
        };
        await using var local = new LocalDispatcher(fixture.Service.Dispatcher, worker, fixture.Service.Digest, limits, clock);
        var metrics = new Dictionary<string, long>();
        var dimensions = new List<string>();
        var units = new Dictionary<string, string?>();
        using var listener = new MeterListener
        {
            InstrumentPublished = (instrument, owner) =>
            {
                if (instrument.Meter.Name != "Bifrost.Execution")
                {
                    return;
                }

                units[instrument.Name] = instrument.Unit;
                owner.EnableMeasurementEvents(instrument);
            },
        };
        listener.SetMeasurementEventCallback<long>((instrument, value, tags, _) =>
        {
            metrics[instrument.Name] = value;
            foreach (var tag in tags)
            {
                dimensions.Add(tag.Key + "=" + tag.Value);
            }
        });
        listener.Start();
        listener.RecordObservableInstruments();
        foreach (string name in new[]
        {
            "orchestrator.items.enqueued", "orchestrator.items.processed", "orchestrator.items.failed",
            "orchestrator.items.deadlettered", "bifrost.orchestrator.rejected", "orchestrator.queue.pending",
            "bifrost.orchestrator.queue.ready", "bifrost.orchestrator.queue.blocked", "bifrost.orchestrator.outcomes",
            "bifrost.orchestrator.deadletter.captured", "bifrost.orchestrator.deadletter.capture_errors",
            "bifrost.orchestrator.deadletter.evictions",
            "orchestrator.dlq.depth",
        })
        {
            await Assert.That(units[name]).IsEqualTo("{item}");
        }

        await Assert.That(units["bifrost.orchestrator.deadletter.notifications_dropped"]).IsEqualTo("{notification}");
        await Assert.That(units["bifrost.orchestrator.handler.attempts"]).IsEqualTo("{attempt}");
        await Assert.That(units["orchestrator.workers.active"]).IsEqualTo("{worker}");
        await Assert.That(units["orchestrator.processing.duration"]).IsEqualTo("ms");
        await Assert.That(units["bifrost.orchestrator.queue_wait"]).IsEqualTo("ms");
        long depth = metrics["orchestrator.dlq.depth"];
        long errors = metrics["bifrost.orchestrator.deadletter.capture_errors"];
        long failed = metrics["orchestrator.items.failed"];
        long succeeded = metrics["orchestrator.items.processed"];
        long captured = metrics["orchestrator.items.deadlettered"];
        try
        {
            await Completion(local.TryDispatch(fixture.First, Request("tenant", "first", clock)));
            var first = (local.ReadPoolWorkers("shared") ?? throw new InvalidOperationException("Expected non-null value.")).Workers.Single();
            await Assert.That(first.Completed).IsEqualTo(1L);
            var failure = local.TryDispatch(fixture.First, Request("tenant", "private-failure", clock));
            await Assert.ThrowsAsync<InvalidOperationException>(() => (failure.Ticket ?? throw new InvalidOperationException("Expected non-null value.")).Completion.WaitAsync(Timeout));
            var held = local.TryDispatch(fixture.First, Request("tenant", "held", clock));
            await entered.Task.WaitAsync(Timeout);
            await Assert.That(local.TryRetirePoolWorker("shared", Guid.Empty)).IsFalse();
            await Assert.That(local.TryRetirePoolWorker("shared", first.WorkerId)).IsTrue();
            await Assert.That(local.TryRetirePoolWorker("shared", first.WorkerId)).IsFalse();
            var retiring = TestValue.Required(local.ReadPoolWorkers("shared")).Workers.Single();
            local.SetPoolConcurrencyTarget("shared", 1);
            await Assert.That(TestValue.Required(local.ReadPoolWorkers("shared")).Workers.Single().Retiring).IsTrue();
            await Assert.That(retiring.WorkerId).IsEqualTo(first.WorkerId);
            await Assert.That(retiring.WorkId).IsEqualTo(TestValue.Required(held.Ticket).WorkId);
            await Assert.That(retiring.Retiring && retiring.Completed == 2 && retiring.Attempts == 2 && retiring.Failed == 1).IsTrue();
            listener.RecordObservableInstruments();
            await Assert.That(metrics["orchestrator.dlq.depth"]).IsEqualTo(depth + 1);
            await Assert.That(metrics["orchestrator.items.failed"]).IsEqualTo(failed + 1);
            await Assert.That(metrics["orchestrator.items.processed"]).IsEqualTo(succeeded + 1);
            await Assert.That(metrics["orchestrator.items.deadlettered"]).IsEqualTo(captured + 1);
            await Assert.That(metrics["bifrost.orchestrator.deadletter.capture_errors"]).IsEqualTo(errors + 1);
            await Assert.That(dimensions.All(tag => !tag.Contains("private", StringComparison.Ordinal) && !tag.Contains("tenant", StringComparison.Ordinal))).IsTrue();
            release.TrySetResult();
            await Completion(held);
            await local.DisposeAsync();
            await Assert.That(TestValue.Required(local.ReadPoolWorkers("shared")).Workers.Count).IsEqualTo(0);
            listener.RecordObservableInstruments();
            await Assert.That(metrics["orchestrator.dlq.depth"]).IsEqualTo(depth);
        }
        finally
        {
            release.TrySetResult();
        }
    }

    private static (CompiledService Graph, JobHandle<string, string> Handle, TypedJob<string, string> Typed) PipelineGraph()
    {
        var service = Service.Create("retry-proof");
        var declaration = service.Job("one", 1, ValueSchema, ValueSchema).In(service.Pool("shared"))
            .Handler("run.one").Recovery(JobRecovery.Idempotent);
        return (ServiceCompiler.Compile(service.Build()).Service ?? throw new InvalidOperationException("Expected non-null value."), new(new("retry-proof", "one", 1), ValueSchema.Id, ValueSchema.Id),
            TypedJob<string, string>.From(declaration));
    }

    private sealed class PipelinePolicy : IJobStartPolicy
    {
        public ValueTask<JobStartAccess> AuthorizeAsync(RemoteJobPrincipal principal, JobKeyV1 job, JobStartOperation operation,
            CancellationToken cancellationToken) => ValueTask.FromResult(JobStartAccess.Allowed);
    }

    private sealed class PipelineScope : IAsyncDisposable
    {
        private readonly ConcurrentQueue<string> order;
        internal PipelineScope(ConcurrentQueue<string> order)
        {
            this.order = order;
            order.Enqueue("created");
        }

        public ValueTask DisposeAsync()
        {
            order.Enqueue("disposed");
            return ValueTask.CompletedTask;
        }
    }
}
