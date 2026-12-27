using System.Collections.Immutable;
using System.Text.Json;
using System.Text.Json.Serialization.Metadata;
using Bifrost.Execution;
using Bifrost.Execution.Continuation;
using Bifrost.Services.Compilation;

namespace Bifrost.Tests.Execution;

public sealed class LocalTypedSignalTests
{
    private static readonly WorkflowSignal<int> Payment = new("payment", new("payment.v1", 1));
    private static readonly VersionedKey Reminder = new("reminder", 1);
    private static readonly LocalWorkflowScope Scope = new() { Tenant = "tenant", Scope = "invoice" };

    [Test]
    public async Task EarlySignalAndLegacyDeliveryShareOneMailboxAndOneDeduplicationKey()
    {
        await using var fixture = new Fixture();
        var metadata = (JsonTypeInfo<int>)JsonSerializerOptions.Web.GetTypeInfo(typeof(int));
        var legacy = new WorkflowSignal { Name = Payment.Name, PayloadSchema = Payment.Contract.Schema, DeliveryKey = "early" };
        await Assert.That(await fixture.SendAsync(5, "early")).IsEqualTo(WorkflowSignalDisposition.Buffered);
        await Assert.That(await fixture.SendAsync(5, "early")).IsEqualTo(WorkflowSignalDisposition.Duplicate);
        await Assert.That(await fixture.SendAsync(7, "early")).IsEqualTo(WorkflowSignalDisposition.Conflict);
        var duplicate = await fixture.Runner.DeliverSignalAsync(Scope, legacy, 5, metadata);
        await Assert.That(duplicate.Disposition).IsEqualTo(LocalSignalDeliveryDisposition.Duplicate);
        await Assert.That(async () => await fixture.Runner.DeliverSignalAsync(Scope, legacy, 7, metadata))
            .Throws<InvalidOperationException>();
        var first = await fixture.RunAsync();
        await Assert.That(first.State).IsEqualTo(5);
        var second = fixture.RunAsync();
        await Assert.That(second.IsCompleted).IsFalse();
        await Assert.That(await fixture.SendAsync(2, "next")).IsEqualTo(WorkflowSignalDisposition.Consumed);
        await Assert.That((await second).State).IsEqualTo(8);
    }

    [Test]
    public async Task IncompatibleReaderSchemaVersionAndWorkflowDoNotReserveTheKey()
    {
        await using var fixture = new Fixture();
        var changed = new WorkflowSignal<int>("payment", new("payment.v2", 2));
        var wrongVersion = new WorkflowSignal<int>("payment", new("payment.v1", 2));
        var wrongType = new WorkflowSignal<string>("payment", new("payment.v1", 1));
        var runner = fixture.Runner;
        var catalog = fixture.Catalog;
        await Assert.That(await runner.SignalAsync(Reminder, Scope, catalog, changed, 5, "key")).IsEqualTo(WorkflowSignalDisposition.Conflict);
        await Assert.That(await runner.SignalAsync(Reminder, Scope, catalog, wrongVersion, 5, "key")).IsEqualTo(WorkflowSignalDisposition.Conflict);
        await Assert.That(await runner.SignalAsync(Reminder, Scope, catalog, wrongType, "5", "key")).IsEqualTo(WorkflowSignalDisposition.Conflict);
        await Assert.That(await runner.SignalAsync(new("reminder", 2), Scope, catalog, Payment, 5, "key")).IsEqualTo(WorkflowSignalDisposition.Conflict);
        await Assert.That(await fixture.SendAsync(5, "key")).IsEqualTo(WorkflowSignalDisposition.Buffered);
        await Assert.That((await fixture.RunAsync()).State).IsEqualTo(5);
    }

    [Test]
    public async Task PreflightRejectsMissingAndAmbiguousSignalReaders()
    {
        await using var fixture = new Fixture();
        var catalog = new WorkflowSignalCatalog(fixture.Service, new Reducers());
        await Assert.That(catalog.Validate).Throws<InvalidOperationException>();
        await Assert.That(() => catalog.Add(Payment, new JsonSerializerOptions())).Throws<NotSupportedException>();
        catalog.Add(Payment, JsonSerializerOptions.Web);
        catalog.Validate();
        await Assert.That(() => catalog.Add(new WorkflowSignal<int>("late", new("payment.v1", 1)), JsonSerializerOptions.Web))
            .Throws<InvalidOperationException>();
        await Assert.That(await fixture.Runner.SignalAsync(Reminder, Scope, catalog, Payment, 1, "swap"))
            .IsEqualTo(WorkflowSignalDisposition.Conflict);
        await Assert.That(() => catalog.Add(new WorkflowSignal<string>("other", new("payment.v1", 1)), JsonSerializerOptions.Web))
            .Throws<InvalidOperationException>();
    }

    [Test]
    [Arguments(true)]
    [Arguments(false)]
    public async Task SignalAndTimeoutSelectExactlyOneReducer(bool signalFirst)
    {
        await using var fixture = new Fixture();
        var task = fixture.RunAsync();
        if (signalFirst)
        {
            await Assert.That(await fixture.SendAsync(3, "deadline")).IsEqualTo(WorkflowSignalDisposition.Consumed);
        }

        fixture.Clock.Fire();
        var result = await task;
        if (!signalFirst)
        {
            await Assert.That(await fixture.SendAsync(3, "deadline")).IsEqualTo(WorkflowSignalDisposition.Buffered);
        }

        await Assert.That(result.Outcome).IsEqualTo(signalFirst ? EdgeKind.Success : EdgeKind.TimedOut);
        await Assert.That(result.State).IsEqualTo(signalFirst ? 7 : -1);
        await Assert.That(fixture.Bindings.Invocations).IsEqualTo(1);
    }

    [Test]
    public async Task ConcurrentDeadlineAndDeliveryNeverApplyBothReducers()
    {
        await using var fixture = new Fixture();
        var run = fixture.RunAsync();
        var deadline = Task.Run(fixture.Clock.Fire);
        var disposition = await fixture.SendAsync(3, "deadline");
        await deadline;
        var result = await run;
        await Assert.That((disposition, result.Outcome, result.State) is
            (WorkflowSignalDisposition.Consumed, EdgeKind.Success, 7) or
            (WorkflowSignalDisposition.Buffered, EdgeKind.TimedOut, -1)).IsTrue();
        await Assert.That(fixture.Bindings.Invocations).IsEqualTo(1);
    }

    private static int Pay(int state, int amount) => state - amount;

    private static int Expire(int state) => -1;

    private sealed class Fixture : IAsyncDisposable
    {
        private readonly LocalDispatcher dispatcher;

        internal Fixture()
        {
            var builder = Builders.Service.Create("billing");
            var schema = new Schema<int>("invoice.v1");
            var job = builder.Job("send", 1, schema, schema).In(builder.Pool("main")).Handler("billing.send");
            builder.Workflow(Reminder.Name, Reminder.Version, schema)
                .Signal("wait", Payment.Name, new Schema<int>(Payment.Contract.Schema), "pay", Pay,
                    signaled: "done", timedOut: null, onTimedOutBinding: "expire", onTimedOut: Expire,
                    policy: static policy => policy.Timeout(TimeSpan.FromDays(1)))
                .End("done");
            this.Service = ServiceCompiler.Compile(builder.Build()).Service ?? throw new InvalidOperationException("Expected non-null value.");
            var worker = new WorkerBindings(this.Service.Worker, this.Service.Digest)
                .Bind(new TypedJob<int, int>(job.Key, schema, schema), "billing.send", static (_, value, _) => ValueTask.FromResult(value))
                .Build();
            this.dispatcher = new LocalDispatcher(this.Service.Dispatcher, worker, this.Service.Digest,
                new Dictionary<string, LocalPoolLimits> { ["main"] = new() { Pending = 4, PendingPerTenant = 4, Concurrency = 1 } });
            this.Runner = new(this.Service, this.Bindings, this.dispatcher, new LocalWorkflowJobs(), this.Clock);
            this.Catalog = new(this.Service, this.Bindings);
            this.Catalog.Add(Payment, JsonSerializerOptions.Web);
            this.Catalog.Validate();
        }

        internal CompiledService Service { get; }

        internal LocalWorkflowRunner Runner { get; }

        internal WorkflowSignalCatalog Catalog { get; }

        internal DeadlineClock Clock { get; } = new();

        internal Reducers Bindings { get; } = new();

        internal ValueTask<WorkflowSignalDisposition> SendAsync(int amount, string key) =>
            this.Runner.SignalAsync(Reminder, Scope, this.Catalog, Payment, amount, key);

        internal Task<LocalWorkflowRunResult<int>> RunAsync() =>
            this.Runner.RunAsync(Reminder, Scope, 10, (JsonTypeInfo<int>)JsonSerializerOptions.Web.GetTypeInfo(typeof(int)));

        public ValueTask DisposeAsync() => this.dispatcher.DisposeAsync();
    }

    private sealed class Reducers : IContinuationBindings
    {
        internal int Invocations { get; private set; }

        public JsonElement Invoke(BindingReference binding, ImmutableArray<JsonElement> arguments)
        {
            this.Invocations++;
            return JsonSerializer.SerializeToElement(binding.Id switch
            {
                "pay" => Pay(arguments[0].GetInt32(), arguments[1].GetInt32()),
                "expire" => Expire(arguments[0].GetInt32()),
                _ => throw new InvalidOperationException(binding.Id),
            });
        }
    }

    private sealed class DeadlineClock : TimeProvider
    {
        private Action? fire;

        public override ITimer CreateTimer(TimerCallback callback, object? state, TimeSpan dueTime, TimeSpan period)
        {
            this.fire = () => callback(state);
            return new DeadlineTimer();
        }

        internal void Fire() => (this.fire ?? throw new InvalidOperationException("The signal timer was never armed."))();

        private sealed class DeadlineTimer : ITimer
        {
            public bool Change(TimeSpan dueTime, TimeSpan period) => throw new NotSupportedException();

            public void Dispose() { }

            public ValueTask DisposeAsync() => ValueTask.CompletedTask;
        }
    }
}
