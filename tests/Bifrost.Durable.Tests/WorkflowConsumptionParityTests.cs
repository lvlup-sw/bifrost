using System.Text.Json;

using Bifrost.Contracts;
using Bifrost.Durable.Workflow;
using Bifrost.Durable.Workflow.Supervisor;
using Bifrost.Execution;
using Bifrost.Services;
using Bifrost.Services.Compilation;
using Bifrost.Services.Routes;

using Marten;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Time.Testing;
using Npgsql;
using Wolverine;

namespace Bifrost.Durable.Tests;

internal sealed record ConsumptionInvoice(int Balance, DateTimeOffset Deadline, string Status);

[Service("consumption")]
[IncludesWorkflow<ConsumptionReminder>]
internal static partial class ConsumptionBilling
{
    public static Pool Billing { get; } = new("billing");

    public static Job<int, int> Send { get; } = new("send", 1)
    {
        InputSchema = "durable.value",
        ResultSchema = "durable.value",
        Pool = Billing,
        HandlerKey = "consumption.send",
        Recovery = JobRecovery.Idempotent,
    };

    public static WorkflowSignal<int> Payment { get; } = new("payment", new("durable.value", 1));
}

[Workflow("reminder", 1, "invoice.v1")]
internal sealed class ConsumptionReminder : Workflow<ConsumptionInvoice>
{
    public override WorkflowPlan<ConsumptionInvoice> Flow =>
    [
        Dispatch(ConsumptionBilling.Send, static s => s.Balance, static s => s.Deadline,
            static (s, balance) => s with { Balance = balance, Status = "reminded" },
            onReviewRequired: static (s, _) => s with { Status = "review" }),
        AwaitSignal("payment", ConsumptionBilling.Payment,
            static (s, paid) => s with { Balance = s.Balance - paid, Status = "paid" },
            timeout: TimeSpan.FromDays(1), onTimedOut: static s => s with { Status = "overdue" },
            ifTimedOut: [Finish("unpaid")]),
        Finish("settled"),
    ];
}

public sealed partial class WorkflowCoordinatorTests
{
    private sealed class PaymentClock : TimeProvider
    {
        internal FakeTimeProvider Clock { get; } = new(DateTimeOffset.UtcNow);

        internal TaskCompletionSource Waiting { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public override DateTimeOffset GetUtcNow() => this.Clock.GetUtcNow();

        public override ITimer CreateTimer(TimerCallback callback, object? state, TimeSpan dueTime, TimeSpan period)
        {
            var timer = this.Clock.CreateTimer(callback, state, dueTime, period);
            if (dueTime == TimeSpan.FromDays(1)) this.Waiting.TrySetResult();
            return timer;
        }
    }

    [Test]
    [Arguments("paid")]
    [Arguments("overdue")]
    [Arguments("cancelled")]
    public async Task WorkflowConsumptionMatchesLocalAndRestartedPostgres(string outcome)
    {
        using var timeout = new CancellationTokenSource(TestTiming.Deadline(TimeSpan.FromSeconds(60)));
        var ct = timeout.Token;
        var invoice = new ConsumptionInvoice(50, DateTimeOffset.UtcNow.AddHours(1), "issued");
        var principal = new RemoteJobPrincipal { TenantId = Guid.NewGuid().ToString("N"), ActorId = "author" };
        var handle = ConsumptionBilling.Workflows.ReminderV1;
        var service = ConsumptionBilling.CompiledService;
        var serializers = JsonSerializerOptions.Web;
        var clock = new PaymentClock();
        var local = Host.CreateApplicationBuilder();
        local.Logging.ClearProviders();
        local.Services.AddBifrostHostProfile(HostProfile.Development);
        local.Services.AddSingleton<TimeProvider>(clock);
        local.Services.AddScoped(_ => principal);
        local.Services.AddSingleton<IJobStartPolicy>(new ProducerPolicy());
        int localInvocations = 0;
        local.Services.AddBifrost(service, serializers).UseLocalExecution()
            .AddLocalWorkflows<RunGrants>(new ConsumptionBillingContinuationBindings(serializers))
            .Bind(ConsumptionBilling.Jobs.SendV1, (_, amount, _, _) =>
            {
                Interlocked.Increment(ref localInvocations);
                return ValueTask.FromResult(amount);
            });
        var host = local.Build();
        await using var owner = (IAsyncDisposable)host;
        await host.StartAsync(ct);
        await using var localScope = host.Services.CreateAsyncScope();
        var memory = localScope.ServiceProvider.GetRequiredService<IWorkflowRunClient>();
        var started = await AdmitInvoiceAsync(memory, invoice, ct);
        await clock.Waiting.Task.WaitAsync(ct);
        var localRun = (await memory.GetRunAsync(handle, started.Run.Id, ct))!;
        await Assert.That((await localRun.GetSnapshotAsync(ct)).State.Status).IsEqualTo("reminded");
        if (outcome == "overdue") clock.Clock.Advance(TimeSpan.FromDays(1));
        await ResolveInvoiceAsync(localRun, outcome, ct);
        var expected = await localRun.WaitForCompletionAsync(ct);
        await Assert.That(expected.State.Status).IsEqualTo(outcome == "cancelled" ? "reminded" : outcome);
        await Assert.That(expected.State.Balance).IsEqualTo(outcome == "paid" ? 0 : 50);
        await Assert.That(expected is WorkflowCompletion<ConsumptionInvoice>.Cancelled).IsEqualTo(outcome == "cancelled");
        await Assert.That(expected is WorkflowCompletion<ConsumptionInvoice>.Succeeded).IsEqualTo(outcome != "cancelled");
        await Assert.That(localInvocations).IsEqualTo(1);
        await host.StopAsync(ct);

        string prefix = "p" + Guid.NewGuid().ToString("N");
        var schemas = new DurableWorkflowSchemas { Documents = prefix + "doc", Messages = prefix + "msg", Queues = prefix + "queue" };
        int durableInvocations = 0;
        IHost Open(NpgsqlDataSource source) =>
            Host.CreateDefaultBuilder().ConfigureLogging(logging => logging.ClearProviders()).UseWolverine(options =>
            {
                var deployment = new WorkflowDeployment
                {
                    Bindings = new ConsumptionBillingContinuationBindings(serializers).Activate(service.Coordinator, Digest(Schema)),
                    Workers = Deployment(service).Workers,
                    Settings = JsonSerializer.SerializeToElement(new { }),
                    Capabilities = [],
                };
                var routes = new DurableDispatchRoutes([service.Dispatcher],
                    [.. service.Dispatcher.Jobs.Select(job => new DurableJobRoute(service.Digest, job.Key, prefix, new() { Pool = 2, PerTenant = 1 }))]);
                options.Services.AddScoped(_ => principal);
                options.Services.AddSingleton<IDurableWorkflowStartPolicy>(new ProducerPolicy());
                options.Services.AddSingleton<IDurableResultReader>(new FixtureBindings(service.Coordinator));
                options.Services.AddSingleton<IWorkerEffectReconciler>(new SupervisorRunner());
                options.Services.AddWorkflowHistory();
                options.Services.AddBifrost(service, serializers).UsePostgres(options, source, schemas)
                    .AddAllRoles<RunGrants>(deployment, routes, NewSupervisorLimits(),
                        new() { Interval = TimeSpan.FromMilliseconds(50), MaxOwned = 1, ScanBatch = 2 })
                    .Bind(ConsumptionBilling.Jobs.SendV1, (_, amount, _, _) =>
                    {
                        Interlocked.Increment(ref durableInvocations);
                        return ValueTask.FromResult(amount);
                    });
            }).Build();

        var connection = Environment.GetEnvironmentVariable(ConnectionVariable)!;
        WorkflowRunId id;
        WorkflowCursor? checkpoint = null;
        await using (var source = NpgsqlDataSource.Create(connection))
        using (var first = Open(source))
        {
            await first.Services.MigrateBifrostWorkflowStorageAsync(ct);
            await first.StartAsync(ct);
            await using var scope = first.Services.CreateAsyncScope();
            var client = scope.ServiceProvider.GetRequiredService<IWorkflowRunClient>();
            var admitted = await AdmitInvoiceAsync(client, invoice, ct);
            await Assert.That(admitted.Receipt.GraphDigest).IsEqualTo(started.Receipt.GraphDigest);
            id = admitted.Run.Id;
            await foreach (var update in admitted.Run.WatchAsync(cancellationToken: ct))
            {
                if (update.Kind != "SignalWaiting") continue;
                checkpoint = update.Cursor;
                break;
            }

            await Assert.That(checkpoint).IsNotNull();
            await first.StopAsync(ct);
        }

        await using var replacementSource = NpgsqlDataSource.Create(connection);
        using var replacement = Open(replacementSource);
        await replacement.StartAsync(ct);
        await using var fresh = replacement.Services.CreateAsyncScope();
        var reconnected = fresh.ServiceProvider.GetRequiredService<IWorkflowRunClient>();
        var run = (await reconnected.GetRunAsync(handle, id, ct))!;
        await Assert.That(run.Id).IsEqualTo(id);
        var replay = (WorkflowStartResult<ConsumptionInvoice>.Accepted)await reconnected.StartAsync(handle, invoice, "invoice-1", ct);
        await Assert.That(replay.Replayed).IsTrue();
        await Assert.That(replay.Run.Id).IsEqualTo(id);
        if (outcome == "overdue") await ExpireInvoicePaymentAsync(fresh.ServiceProvider, ct);
        await ResolveInvoiceAsync(run, outcome, ct);
        var updates = await run.WatchAsync(checkpoint, pageSize: 1, cancellationToken: ct).ToListAsync(ct);
        var last = updates.Single();
        await Assert.That(last.Cursor).IsEqualTo(new WorkflowCursor(id, checkpoint!.Sequence + 1));
        await Assert.That(last.Kind).IsEqualTo(outcome switch
        {
            "paid" => "SignalConsumed",
            "overdue" => "SignalTimedOut",
            _ => "CancellationRequested",
        });
        var snapshot = await run.GetSnapshotAsync(ct);
        await Assert.That(snapshot.Completion).IsEqualTo(expected);
        await Assert.That(snapshot.State).IsEqualTo(expected.State);
        await Assert.That(await run.WaitForCompletionAsync(ct)).IsEqualTo(expected);
        await Assert.That(durableInvocations).IsEqualTo(1);
        await replacement.StopAsync(ct);
    }

    private static async Task<WorkflowStartResult<ConsumptionInvoice>.Accepted> AdmitInvoiceAsync(
        IWorkflowRunClient client, ConsumptionInvoice invoice, CancellationToken ct)
    {
        var handle = ConsumptionBilling.Workflows.ReminderV1;
        var accepted = (WorkflowStartResult<ConsumptionInvoice>.Accepted)await client.StartAsync(handle, invoice, "invoice-1", ct);
        await Assert.That(accepted.Replayed).IsFalse();
        var repeated = (WorkflowStartResult<ConsumptionInvoice>.Accepted)await client.StartAsync(handle, invoice, "invoice-1", ct);
        await Assert.That(repeated.Replayed).IsTrue();
        await Assert.That(repeated.Run.Id).IsEqualTo(accepted.Run.Id);
        await Assert.That(repeated.Receipt).IsEqualTo(accepted.Receipt);
        var rejected = (WorkflowStartResult<ConsumptionInvoice>.Rejected)await client.StartAsync(handle,
            invoice with { Balance = 99 }, "invoice-1", ct);
        await Assert.That(rejected.Reason).IsEqualTo(JobStartFailure.Conflict);
        return accepted;
    }

    private static async Task ResolveInvoiceAsync(WorkflowRun<ConsumptionInvoice> run, string outcome, CancellationToken ct)
    {
        if (outcome == "paid")
        {
            var payment = ConsumptionBilling.Payment;
            await Assert.That(await run.SignalAsync(payment, 50, "payment-1", ct)).IsEqualTo(WorkflowSignalDisposition.Consumed);
            await Assert.That(await run.SignalAsync(payment, 50, "payment-1", ct)).IsEqualTo(WorkflowSignalDisposition.Duplicate);
            await Assert.That(await run.SignalAsync(payment, 49, "payment-1", ct)).IsEqualTo(WorkflowSignalDisposition.Conflict);
        }
        else if (outcome == "cancelled")
        {
            await Assert.That(await run.RequestCancellationAsync(ct) is WorkflowCancellationResult<ConsumptionInvoice>.Refused).IsFalse();
        }
    }

    private static async Task ExpireInvoicePaymentAsync(IServiceProvider services, CancellationToken ct)
    {
        await using var session = services.GetRequiredService<IDocumentStore>().LightweightSession();
        var wait = await session.Query<WorkflowSignalCursorDocument>().SingleAsync(ct);
        session.Store(wait with { Deadline = wait.OpenedAt - TimeSpan.FromMinutes(1) });
        await session.SaveChangesAsync(ct);
        var coordinator = services.GetRequiredService<DurableCoordinator>();
        var expiration = await coordinator.ExpireSignalAsync(new(wait.Run, wait.Id, wait.WakeToken!.Value), cancellationToken: ct);
        await Assert.That(expiration.Receipt!.Outcome).IsEqualTo(DurableSignalOutcome.TimedOut);
    }
}
