using System.Collections;
using System.Collections.Concurrent;
using System.Collections.Immutable;
using System.Text.Json;
using System.Text.Json.Serialization.Metadata;

using Bifrost.Contracts;
using Bifrost.Execution;
using Bifrost.Execution.Continuation;
using Bifrost.Services.Compilation;

using Microsoft.Extensions.DependencyInjection;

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

    private static int Request(int state) => state;

    private static DateTimeOffset Deadline(int state) => DateTimeOffset.UtcNow.AddMinutes(1);

    private static int Sent(int state, int value) => value;

    private static int Pay(int state, int amount) => state - amount;

    private static BifrostServiceBuilder Create(bool identity = true)
    {
        var service = Builders.Service.Create(Handle.Service);
        var schema = new Schema<int>(Handle.StateSchema);
        var job = service.Job("send", 1, schema, schema).In(service.Pool("main")).Handler("billing.send");
        service.Workflow(Handle.Workflow, Handle.Version, schema)
            .Dispatch("first", job, node => node.Request("request", Request).Deadline("deadline", Deadline)
                .OnSuccess("sent", Sent, "wait"))
            .Signal("wait", Payment.Name, new Schema<int>(Payment.Contract.Schema), "pay", Pay, signaled: "done")
            .End("done");
        var compiled = ServiceCompiler.Compile(service.Build()).Service!;
        var services = new ServiceCollection();
        if (identity)
        {
            services.AddScoped(_ => Author);
        }

        services.AddSingleton(Substitute.For<IJobStartPolicy>());
        return services.AddBifrost(compiled, JsonSerializerOptions.Web);
    }

    private static T Resolve<T>(IServiceCollection services, IServiceProvider provider) =>
        (T)services.Single(descriptor => descriptor.ServiceType == typeof(T)).ImplementationFactory!(provider);

    private sealed class LocalHost : IAsyncDisposable
    {
        private readonly LocalDispatcher dispatcher;
        private readonly LocalWorkflowRegistry registry;

        internal LocalHost(int capacity = 4)
        {
            var builder = Create().UseLocalExecution().AddLocalWorkflows<Access>(new Bindings(this.Sent), capacity)
                .Bind(Send, (services, amount, _, _) =>
                {
                    this.HandlerScopes.Enqueue(services);
                    return ValueTask.FromResult(amount + 1);
                });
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
            this.registry = Resolve<LocalWorkflowRegistry>(builder.Services, provider);
        }

        internal TaskCompletionSource Sent { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        internal ConcurrentQueue<IServiceProvider> HandlerScopes { get; } = new();

        internal IWorkflowRunClient Client(RemoteJobPrincipal principal, Access policy) =>
            new LocalWorkflowClient(this.registry, principal, policy);

        public ValueTask DisposeAsync()
        {
            this.registry.Dispose();
            return this.dispatcher.DisposeAsync();
        }
    }

    private sealed class Access : IWorkflowRunAccess
    {
        internal bool Allowed { get; set; } = true;

        internal bool CanRead { get; set; } = true;

        public ValueTask<bool> AuthorizeAsync(RemoteJobPrincipal principal, WorkflowRunIdentity run,
            WorkflowRunOperation operation, CancellationToken cancellationToken) => ValueTask.FromResult(this.Allowed &&
                (operation != WorkflowRunOperation.Read || this.CanRead));
    }

    private sealed class Bindings(TaskCompletionSource? sent = null) : IContinuationBindings, IEnumerable<(string, string, int, JsonTypeInfo)>
    {
        public IEnumerator<(string, string, int, JsonTypeInfo)> GetEnumerator()
        {
            yield return (Payment.Name, Payment.Contract.Schema, Payment.Contract.Version, JsonSerializerOptions.Web.GetTypeInfo(typeof(int)));
        }

        IEnumerator IEnumerable.GetEnumerator() => this.GetEnumerator();

        private JsonElement Record(JsonElement state)
        {
            sent?.TrySetResult();
            return state;
        }

        public JsonElement Invoke(BindingReference binding, ImmutableArray<JsonElement> arguments) => binding.Id switch
        {
            "request" => arguments[0],
            "deadline" => JsonSerializer.SerializeToElement(Deadline(0)),
            "sent" => this.Record(arguments[1]),
            "pay" => JsonSerializer.SerializeToElement(Pay(arguments[0].GetInt32(), arguments[1].GetInt32())),
            _ => throw new InvalidOperationException(binding.Id),
        };
    }
}
