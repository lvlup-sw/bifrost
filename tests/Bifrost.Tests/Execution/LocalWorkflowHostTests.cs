using System.Collections;
using System.Collections.Concurrent;
using System.Collections.Immutable;
using System.Text.Json;
using System.Text.Json.Serialization.Metadata;

using Bifrost.Contracts;
using Bifrost.Execution;
using Bifrost.Execution.Continuation;
using Bifrost.Services;
using Bifrost.Services.Compilation;

using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;

namespace Bifrost.Tests.Execution;

public sealed class LocalWorkflowHostTests
{
    private static readonly WorkflowHandle<int> Handle = new("billing", "reminder", 1, "invoice.v1");
    private static readonly WorkflowSignal<int> Payment = new("payment", new("payment.v1", 1));
    private static readonly JobHandle<int, int> Send = new(new("billing", "send", 1), "invoice.v1", "invoice.v1");
    private static readonly RemoteJobPrincipal Author = new() { TenantId = "tenant", ActorId = "author" };

    [Test]
    public async Task RegisteredHandlersAndSignalReadersExecuteOnceAcrossAuthorizedScopes()
    {
        await using var host = new LocalHost();
        var policy = new Access();
        var client = host.Client(Author, policy);
        var started = (WorkflowStartResult<int>.Accepted)await client.StartAsync(Handle, 10, "invoice");
        var run = started.Run;
        await Assert.That((await run.GetSnapshotAsync()).Completion).IsNull();
        policy.CanRead = false;
        await Assert.ThrowsAsync<UnauthorizedAccessException>(async () => await run.RequestCancellationAsync());
        policy.CanRead = true;
        var fresh = host.Client(Author, new Access());
        var replay = (WorkflowStartResult<int>.Accepted)await fresh.StartAsync(Handle, 10, "invoice");
        await Assert.That(replay.Replayed).IsTrue();
        await Assert.That(replay.Receipt).IsEqualTo(started.Receipt);
        await Assert.That(replay.Run.Id).IsEqualTo(run.Id);
        var second = await fresh.GetRunAsync(Handle, run.Id);
        await Assert.That(second).IsNotNull();
        var conflict = (WorkflowStartResult<int>.Rejected)await fresh.StartAsync(Handle, 11, "invoice");
        await Assert.That(conflict.Reason).IsEqualTo(JobStartFailure.Conflict);
        await Assert.That(await second!.SignalAsync(Payment, 3, "payment") is
            WorkflowSignalDisposition.Buffered or WorkflowSignalDisposition.Consumed).IsTrue();
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(10));
        var completion = await run.WaitForCompletionAsync(timeout.Token);
        await Assert.That(completion).IsTypeOf<WorkflowCompletion<int>.Succeeded>();
        await Assert.That(completion.State).IsEqualTo(8);
        await Assert.That((await second.GetSnapshotAsync()).Completion).IsEqualTo(completion);
        await Assert.That(await run.SignalAsync(Payment, 3, "payment")).IsEqualTo(WorkflowSignalDisposition.Duplicate);
        await Assert.That(await run.SignalAsync(Payment, 4, "payment")).IsEqualTo(WorkflowSignalDisposition.Conflict);
        await Assert.That(await run.SignalAsync(Payment, 4, "late")).IsEqualTo(WorkflowSignalDisposition.Ignored);
        await Assert.That(host.HandlerScopes.Count).IsEqualTo(1);
        var other = (WorkflowStartResult<int>.Accepted)await client.StartAsync(Handle, 30, "other");
        await other.Run.SignalAsync(Payment, 5, "payment");
        await Assert.That((await other.Run.WaitForCompletionAsync(timeout.Token)).State).IsEqualTo(26);
        await Assert.That(host.HandlerScopes.Distinct().Count()).IsEqualTo(2);
    }

    [Test]
    public async Task AccessIsRecheckedAndObserverCancellationLeavesExecutionRunning()
    {
        await using var host = new LocalHost(capacity: 1);
        var policy = new Access();
        var client = host.Client(Author, policy);
        var started = (WorkflowStartResult<int>.Accepted)await client.StartAsync(Handle, 9, "invoice");
        var run = started.Run;
        await host.Sent.Task.WaitAsync(TimeSpan.FromSeconds(10));
        var full = (WorkflowStartResult<int>.Rejected)await client.StartAsync(Handle, 9, "other");
        await Assert.That(full.Reason).IsEqualTo(JobStartFailure.Full);
        var other = host.Client(Author with { TenantId = "other" }, policy);
        await Assert.That(await other.GetRunAsync(Handle, run.Id)).IsNull();
        await Assert.That(await client.GetRunAsync(Handle with { Version = 2 }, run.Id)).IsNull();
        var anonymous = host.Client(InProcessJobAccess.Principal, policy);
        var denied = (WorkflowStartResult<int>.Rejected)await anonymous.StartAsync(Handle, 9, "invoice");
        await Assert.That(denied.Reason).IsEqualTo(JobStartFailure.Unauthenticated);
        policy.Allowed = false;
        await Assert.That(await client.GetRunAsync(Handle, run.Id)).IsNull();
        await Assert.That(await client.StartAsync(Handle, 9, "invoice")).IsTypeOf<WorkflowStartResult<int>.Rejected>();
        await Assert.ThrowsAsync<UnauthorizedAccessException>(async () => await run.GetSnapshotAsync());
        await Assert.ThrowsAsync<UnauthorizedAccessException>(async () => await run.RequestCancellationAsync());
        await Assert.ThrowsAsync<UnauthorizedAccessException>(async () => await run.SignalAsync(Payment, 9, "payment"));
        policy.Allowed = true;
        using var observer = new CancellationTokenSource();
        var wait = run.WaitForCompletionAsync(observer.Token).AsTask();
        await observer.CancelAsync();
        await Assert.ThrowsAsync<TaskCanceledException>(() => wait.WaitAsync(TimeSpan.FromSeconds(10)));
        await Assert.That((await run.GetSnapshotAsync()).Completion).IsNull();
        await Assert.That(() => run.WatchAsync()).Throws<NotSupportedException>();
        await run.RequestCancellationAsync();
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(10));
        await Assert.That(await run.WaitForCompletionAsync(timeout.Token)).IsTypeOf<WorkflowCompletion<int>.Cancelled>();
        await Assert.That(await run.RequestCancellationAsync()).IsTypeOf<WorkflowCancellationResult<int>.Completed>();
    }

    [Test]
    public async Task PreflightNamesMissingHandlersReadersAndRegistrationOrder()
    {
        var missingIdentity = Create(false).UseLocalExecution();
        await Assert.That(() => missingIdentity.AddLocalWorkflows<Access>(new Bindings())).Throws<InvalidOperationException>();
        var builder = Create();
        await Assert.That(() => builder.AddLocalWorkflows<Access>(new Bindings())).Throws<InvalidOperationException>();
        builder.UseLocalExecution();
        var reader = await Assert.ThrowsAsync<InvalidOperationException>(() =>
            Task.FromResult(builder.AddLocalWorkflows<Access>(Substitute.For<IContinuationBindings>())));
        await Assert.That(reader!.Message).Contains("payment.v1");
        builder.AddLocalWorkflows<Access>(new Bindings());
        await Assert.That(() => builder.AddLocalWorkflows<Access>(new Bindings())).Throws<InvalidOperationException>();
        var provider = Substitute.For<IServiceProvider>();
        provider.GetService(typeof(IServiceScopeFactory)).Returns(Substitute.For<IServiceScopeFactory>());
        var missing = await Assert.ThrowsAsync<InvalidOperationException>(() =>
            Task.FromResult(Resolve<BoundWorker>(builder.Services, provider)));
        await Assert.That(missing!.Message).Contains("send@1");
    }

    [Test]
    public async Task DeniedCompensationLeavesTheCommittedEffectAndSignalIntact()
    {
        await using var host = new LocalHost();
        var policy = new Access { CanCompensate = false };
        var run = await host.StartAsync(policy);
        await host.Sent.Task.WaitAsync(TimeSpan.FromSeconds(10));
        await Assert.That(await run.RequestCancellationAsync()).IsTypeOf<WorkflowCancellationResult<int>.Refused>();
        await Assert.That(host.Undone).IsEmpty();
        await run.SignalAsync(Payment, 2, "signal");
        await Assert.That((await run.WaitForCompletionAsync()).State).IsEqualTo(9);
    }

    [Test]
    public async Task LateSuccessIsCompensatedOnceAndCancellationStaysPendingDuringUnwind()
    {
        var effect = new BarrierPoint();
        var rollback = new BarrierPoint();
        await using var host = new LocalHost(effect: effect, rollback: rollback);
        var run = await host.StartAsync(new Access());
        try
        {
            await effect.Reached;
            await Assert.That(await run.RequestCancellationAsync()).IsTypeOf<WorkflowCancellationResult<int>.Pending>();
            effect.Release();
            await rollback.Reached;
            await Assert.That(await run.RequestCancellationAsync()).IsTypeOf<WorkflowCancellationResult<int>.Pending>();
            await Assert.That((await run.GetSnapshotAsync()).Completion).IsNull();
        }
        finally
        {
            effect.Release();
            rollback.Release();
        }

        var completion = await run.WaitForCompletionAsync().AsTask().WaitAsync(TimeSpan.FromSeconds(10));
        await Assert.That(completion).IsTypeOf<WorkflowCompletion<int>.Cancelled>();
        await Assert.That(completion.State).IsEqualTo(10);
        await Assert.That(host.Undone.ToArray()).IsEquivalentTo([11]);
    }

    [Test]
    [Arguments(true)]
    [Arguments(false)]
    public async Task AuthorizationCannotReserveAStaleRevision(bool complete)
    {
        var effect = new BarrierPoint();
        var auth = new BarrierPoint();
        await using var host = new LocalHost(effect: effect);
        var policy = new Access { Authorization = auth };
        var run = await host.StartAsync(policy);
        try
        {
            await effect.Reached;
            var request = run.RequestCancellationAsync().AsTask();
            await auth.Reached;
            effect.Release();
            await host.Sent.Task.WaitAsync(TimeSpan.FromSeconds(10));
            if (complete)
            {
                await run.SignalAsync(Payment, 2, "signal");
                await Assert.That(await run.WaitForCompletionAsync()).IsTypeOf<WorkflowCompletion<int>.Succeeded>();
            }

            auth.Release();
            if (complete)
            {
                await Assert.That(await request).IsTypeOf<WorkflowCancellationResult<int>.Completed>();
                await Assert.That(host.Undone).IsEmpty();
            }
            else
            {
                await request;
                await Assert.That(await run.WaitForCompletionAsync()).IsTypeOf<WorkflowCompletion<int>.Cancelled>();
                await Assert.That(policy.CancelChecks).IsEqualTo(2);
            }
        }
        finally
        {
            effect.Release();
            auth.Release();
        }
    }

    [Test]
    public async Task ShutdownDrainsTheSignalHolderAndCancelsTheQueueBeforeDisposing()
    {
        var held = new BarrierPoint();
        await using var host = new LocalHost(blockingSignal: true);
        var run = await host.StartAsync(new Access());
        await host.Sent.Task.WaitAsync(TimeSpan.FromSeconds(10));
        var signal = new WorkflowSignal<BlockingPayment>(Payment.Name, new(Payment.Contract.Schema, Payment.Contract.Version));
        var holder = Task.Run(async () => await run.SignalAsync(signal, new BlockingPayment(held), "held"));
        try
        {
            await held.Reached;
            var queued = run.SignalAsync(signal, new BlockingPayment(held), "queued").AsTask();
            var observer = run.WaitForCompletionAsync().AsTask();
            host.Registry.Dispose();
            var first = host.Registry.DisposeAsync().AsTask();
            var second = host.Registry.DisposeAsync().AsTask();
            await Assert.That(first.IsCompleted).IsFalse();
            await Assert.That(second.IsCompleted).IsFalse();
            await Assert.ThrowsAsync<OperationCanceledException>(() => queued.WaitAsync(TimeSpan.FromSeconds(10)));
            await Assert.ThrowsAsync<OperationCanceledException>(() => observer.WaitAsync(TimeSpan.FromSeconds(10)));
            await Assert.ThrowsAsync<ObjectDisposedException>(async () => await run.GetSnapshotAsync());
            held.Release();
            await holder.WaitAsync(TimeSpan.FromSeconds(10));
            await Task.WhenAll(first, second).WaitAsync(TimeSpan.FromSeconds(10));
            await Assert.That(host.Undone.ToArray()).IsEquivalentTo([11]);
        }
        finally
        {
            held.Release();
        }
    }

    [Test]
    public async Task FailedRollbackIsNeverReportedAsCancelled()
    {
        await using var host = new LocalHost(failRollback: true);
        var run = await host.StartAsync(new Access());
        await host.Sent.Task.WaitAsync(TimeSpan.FromSeconds(10));
        await run.RequestCancellationAsync();
        var completion = await run.WaitForCompletionAsync().AsTask().WaitAsync(TimeSpan.FromSeconds(10));
        await Assert.That(completion).IsTypeOf<WorkflowCompletion<int>.Failed>();
        await Assert.That(completion.State).IsEqualTo(11);
        await Assert.That(host.Undone.ToArray()).IsEquivalentTo([11]);
    }

    [Test]
    public async Task LocalAdmissionValidatesTheTypedStateBeforeStarting()
    {
        await using var host = new LocalHost();
        var unsafeHandle = new WorkflowHandle<object>(Handle.Service, Handle.Workflow, Handle.Version, Handle.StateSchema);
        var client = host.Client(Author, new Access());
        await Assert.ThrowsAsync<InvalidOperationException>(async () => await client.StartAsync(unsafeHandle, 10, "invoice"));
        await Assert.That(host.HandlerScopes).IsEmpty();
        var run = await host.StartAsync(new Access());
        await run.RequestCancellationAsync();
    }

    [Test]
    public async Task PreflightRejectsAttemptTimeoutOnCompensableDispatchBeforeRegistration()
    {
        var builder = Create(firstPolicy: policy => policy.Timeout(TimeSpan.FromSeconds(1))
            .Compensate("reverse", "undo", Undo)).UseLocalExecution();
        var error = await Assert.ThrowsAsync<InvalidOperationException>(() =>
            Task.FromResult(builder.AddLocalWorkflows<Access>(new Bindings())));
        await Assert.That(error!.Message).Contains("attempt timeout");
        await Assert.That(builder.Services.Any(service => service.ServiceType == typeof(IWorkflowRunClient))).IsFalse();
    }

    [Test]
    public async Task PreflightAllowsAttemptTimeoutWhenCompensationBelongsToAnotherDispatch()
    {
        var builder = Create(twoEffects: true, firstPolicy: policy => policy.Timeout(TimeSpan.FromSeconds(1)))
            .UseLocalExecution().AddLocalWorkflows<Access>(new Bindings());
        await Assert.That(builder.Services.Any(service => service.ServiceType == typeof(IWorkflowRunClient))).IsTrue();
    }

    [Test]
    public async Task PreflightRejectsAnIndependentChildCompensationStack()
    {
        var builder = Create(child: true).UseLocalExecution();
        var error = await Assert.ThrowsAsync<InvalidOperationException>(() =>
            Task.FromResult(builder.AddLocalWorkflows<Access>(new Bindings())));
        await Assert.That(error!.Message).Contains("child workflow");
    }

    [Test]
    public async Task CancellationReversesMultipleVisitsInSequence()
    {
        await using var host = new LocalHost(twoEffects: true);
        var run = await host.StartAsync(new Access());
        await host.Sent.Task.WaitAsync(TimeSpan.FromSeconds(10));
        await run.RequestCancellationAsync();
        var completion = await run.WaitForCompletionAsync().AsTask().WaitAsync(TimeSpan.FromSeconds(10));
        await Assert.That(completion).IsTypeOf<WorkflowCompletion<int>.Cancelled>();
        await Assert.That(completion.State).IsEqualTo(10);
        await Assert.That(host.Undone.SequenceEqual([12, 11])).IsTrue();
    }

    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task ReentrantShutdownDoesNotWaitForTheCallingLease(bool cancellable)
    {
        await using var host = new LocalHost();
        var policy = new Access { DuringRead = host.Registry.DisposeAsync };
        var run = await host.StartAsync(policy);
        await host.Sent.Task.WaitAsync(TimeSpan.FromSeconds(10));
        using var caller = new CancellationTokenSource();
        await Assert.ThrowsAsync<OperationCanceledException>(() =>
            run.WaitForCompletionAsync(cancellable ? caller.Token : default).AsTask().WaitAsync(TimeSpan.FromSeconds(10)));
        await host.Registry.DisposeAsync().AsTask().WaitAsync(TimeSpan.FromSeconds(10));
        await Assert.That(host.Undone.ToArray()).IsEquivalentTo([11]);
    }

    [Test]
    public async Task HostedShutdownDrainsJobCompensationBeforeStoppingDispatcher()
    {
        await using var host = new LocalHost(jobRollback: true);
        await host.Startup.StartingAsync(default);
        await host.StartAsync(new Access());
        await host.Sent.Task.WaitAsync(TimeSpan.FromSeconds(10));
        await host.Startup.StoppingAsync(default).WaitAsync(TimeSpan.FromSeconds(10));
        await host.Startup.StopAsync(default).WaitAsync(TimeSpan.FromSeconds(10));
        await Assert.That(host.Undone.ToArray()).IsEquivalentTo([10]);
    }

    private sealed class BlockingPayment(BarrierPoint barrier)
    {
        public int Amount
        {
            get
            {
                barrier.Pause();
                return 2;
            }
        }
    }

    private static int Undo(int state, CompensationContext context) => state - 1;

    private static int Request(int state) => state;

    private static DateTimeOffset Deadline(int state) => DateTimeOffset.UtcNow.AddMinutes(1);

    private static int Sent(int state, int value) => value;

    private static int Pay(int state, int amount) => state - amount;

    private static BifrostServiceBuilder Create(bool identity = true, bool child = false, bool twoEffects = false,
        Action<NodePolicyBuilder<int>>? firstPolicy = null, bool jobRollback = false)
    {
        var service = Builders.Service.Create(Handle.Service);
        var schema = new Schema<int>(Handle.StateSchema);
        var job = service.Job("send", 1, schema, schema).In(service.Pool("main")).Handler("billing.send");
        var flow = service.Workflow(Handle.Workflow, Handle.Version, schema);
        if (twoEffects)
        {
            flow.Dispatch("earlier", job, node => node.Request("request", Request).Deadline("deadline", Deadline)
                .OnSuccess("earlier-sent", Sent, "first"), policy => policy.Compensate("reverse-earlier", "undo", Undo));
        }

        if (jobRollback)
        {
            var undo = service.Job("undo", 1, schema, schema).In(service.Pool("rollback")).Handler("billing.undo");
            firstPolicy = policy => policy.CompensateJob("reverse", undo, "undo-request", Undo);
        }

        flow.Dispatch("first", job, node => node.Request("request", Request).Deadline("deadline", Deadline)
                .OnSuccess("sent", Sent, "wait"), firstPolicy ?? (policy => policy.Compensate("reverse", "undo", Undo)))
            .Signal("wait", Payment.Name, new Schema<int>(Payment.Contract.Schema), "pay", Pay, signaled: "done")
            .End("done");
        if (child)
        {
            service.Workflow("parent", 1, schema)
                .Subworkflow("child", flow, "begin", Request, "complete", Sent, "done").End("done");
        }

        var compiled = ServiceCompiler.Compile(service.Build()).Service ?? throw new InvalidOperationException("Expected non-null value.");
        var services = new ServiceCollection();
        if (identity)
        {
            services.AddScoped(_ => Author);
        }

        services.AddSingleton(Substitute.For<IJobStartPolicy>());
        return services.AddBifrost(compiled, JsonSerializerOptions.Web);
    }

    private static T Resolve<T>(IServiceCollection services, IServiceProvider provider) =>
        (T)(services.Single(descriptor => descriptor.ServiceType == typeof(T)).ImplementationFactory ?? throw new InvalidOperationException("Expected non-null value."))(provider);

    private sealed class LocalHost : IAsyncDisposable
    {
        private readonly LocalDispatcher dispatcher;
        internal LocalWorkflowRegistry Registry { get; }

        internal IHostedLifecycleService Startup { get; }

        internal LocalHost(int capacity = 4, BarrierPoint? effect = null, BarrierPoint? rollback = null,
            bool blockingSignal = false, bool failRollback = false, bool twoEffects = false, bool jobRollback = false)
        {
            var bindings = new Bindings(this.Sent, this.Undone, rollback, blockingSignal, failRollback);
            var builder = Create(twoEffects: twoEffects, jobRollback: jobRollback).UseLocalExecution().AddLocalWorkflows<Access>(bindings, capacity)
                .Bind(Send, async (services, amount, _, _) =>
                {
                    this.HandlerScopes.Enqueue(services);
                    if (effect is not null)
                    {
                        await effect.PauseAsync();
                    }

                    return amount + 1;
                });
            if (jobRollback)
            {
                builder.Bind(new JobHandle<int, int>(new("billing", "undo", 1), Handle.StateSchema, Handle.StateSchema),
                    (_, amount, _, _) =>
                    {
                        this.Undone.Enqueue(amount);
                        return ValueTask.FromResult(amount);
                    });
            }

            var provider = Substitute.For<IServiceProvider>();
            var scopes = Substitute.For<IServiceScopeFactory>();
            scopes.CreateScope().Returns(_ =>
            {
                var scope = Substitute.For<IServiceScope>();
                scope.ServiceProvider.Returns(Substitute.For<IServiceProvider>());
                return scope;
            });
            provider.GetService(typeof(IServiceScopeFactory)).Returns(scopes);
            var worker = Resolve<BoundWorker>(builder.Services, provider);
            provider.GetService(typeof(BoundWorker)).Returns(worker);
            this.dispatcher = Resolve<LocalDispatcher>(builder.Services, provider);
            provider.GetService(typeof(LocalDispatcher)).Returns(this.dispatcher);
            this.Registry = Resolve<LocalWorkflowRegistry>(builder.Services, provider);
            provider.GetService(typeof(LocalWorkflowRegistry)).Returns(this.Registry);
            this.Startup = builder.Services.Where(descriptor => descriptor.ServiceType == typeof(IHostedService))
                .Select(descriptor => descriptor.ImplementationFactory?.Invoke(provider))
                .OfType<IHostedLifecycleService>().Single();
        }

        internal ConcurrentQueue<int> Undone { get; } = new();

        internal async Task<WorkflowRun<int>> StartAsync(Access policy) =>
            ((WorkflowStartResult<int>.Accepted)await this.Client(Author, policy).StartAsync(Handle, 10, "invoice")).Run;

        internal TaskCompletionSource Sent { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        internal ConcurrentQueue<IServiceProvider> HandlerScopes { get; } = new();

        internal IWorkflowRunClient Client(RemoteJobPrincipal principal, Access policy) =>
            new LocalWorkflowClient(this.Registry, principal, policy);

        public async ValueTask DisposeAsync()
        {
            await this.Registry.DisposeAsync();
            await this.dispatcher.DisposeAsync();
        }
    }

    private sealed class Access : IWorkflowRunAccess
    {
        internal bool Allowed { get; set; } = true;

        internal bool CanRead { get; set; } = true;

        internal Func<ValueTask>? DuringRead { get; init; }

        internal bool CanCompensate { get; set; } = true;

        internal BarrierPoint? Authorization { get; init; }

        internal int CancelChecks { get; private set; }

        public async ValueTask<bool> AuthorizeAsync(RemoteJobPrincipal principal, WorkflowRunIdentity run,
            WorkflowRunOperation operation, CancellationToken cancellationToken)
        {
            if (operation == WorkflowRunOperation.Read && this.DuringRead is { } duringRead)
            {
                await duringRead();
            }

            if (operation == WorkflowRunOperation.Cancel && ++this.CancelChecks == 1 && this.Authorization is { } auth)
            {
                await auth.PauseAsync();
            }

            return this.Allowed && (operation != WorkflowRunOperation.Read || this.CanRead) &&
                (operation != WorkflowRunOperation.Compensate || this.CanCompensate);
        }
    }

    private sealed class BarrierPoint
    {
        private readonly TaskCompletionSource reached = new(TaskCreationOptions.RunContinuationsAsynchronously);
        private readonly TaskCompletionSource release = new(TaskCreationOptions.RunContinuationsAsynchronously);

        internal Task Reached => this.reached.Task.WaitAsync(TimeSpan.FromSeconds(10));

        internal Task PauseAsync()
        {
            this.reached.TrySetResult();
            return this.release.Task.WaitAsync(TimeSpan.FromSeconds(15));
        }

        internal void Pause()
        {
            this.reached.TrySetResult();
            if (!((IAsyncResult)this.release.Task).AsyncWaitHandle.WaitOne(TimeSpan.FromSeconds(15)))
            {
                throw new TimeoutException();
            }
        }

        internal void Release() => this.release.TrySetResult();
    }

    private sealed class Bindings(TaskCompletionSource? sent = null, ConcurrentQueue<int>? undone = null,
        BarrierPoint? rollback = null, bool blockingSignal = false, bool failRollback = false) : IContinuationBindings, IEnumerable<(string, string, int, JsonTypeInfo)>
    {
        public IEnumerator<(string, string, int, JsonTypeInfo)> GetEnumerator()
        {
            yield return (Payment.Name, Payment.Contract.Schema, Payment.Contract.Version, JsonSerializerOptions.Web.GetTypeInfo(blockingSignal ? typeof(BlockingPayment) : typeof(int)));
        }

        IEnumerator IEnumerable.GetEnumerator() => this.GetEnumerator();

        private JsonElement Record(JsonElement state)
        {
            sent?.TrySetResult();
            return state;
        }

        private JsonElement Reverse(int state)
        {
            (undone ?? throw new InvalidOperationException("Expected non-null value.")).Enqueue(state);
            rollback?.Pause();
            if (failRollback)
            {
                throw new InvalidOperationException("Rollback failed.");
            }

            return JsonSerializer.SerializeToElement(state - 1);
        }

        public JsonElement Invoke(BindingReference binding, ImmutableArray<JsonElement> arguments) => binding.Id switch
        {
            "request" => arguments[0],
            "deadline" => JsonSerializer.SerializeToElement(Deadline(0)),
            "earlier-sent" => arguments[1],
            "sent" => this.Record(arguments[1]),
            "undo-request" => JsonSerializer.SerializeToElement(arguments[0].GetInt32() - 1),
            "undo" => this.Reverse(arguments[0].GetInt32()),
            "pay" => JsonSerializer.SerializeToElement(Pay(arguments[0].GetInt32(), arguments[1].GetInt32())),
            _ => throw new InvalidOperationException(binding.Id),
        };
    }
}
