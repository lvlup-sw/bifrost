extern alias invoiceprobe;

using System.Diagnostics;
using System.Text;
using System.Text.Json;
using Bifrost.Contracts;
using Bifrost.Durable.Allocation;
using Bifrost.Durable.Workflow;
using Bifrost.Durable.Workflow.Effects;
using Bifrost.Durable.Workflow.Supervisor;
using Bifrost.Execution;
using Bifrost.Execution.Continuation;
using Bifrost.ImperativeProbe;
using Bifrost.Services;
using Bifrost.Services.Compilation;
using Microsoft.Extensions.DependencyInjection;
using Npgsql;
using Method = invoiceprobe::Bifrost.ImperativeProbe;
using Probe = Bifrost.ImperativeProbe.ExecutionFixtures;

namespace Bifrost.Durable.Tests;

public sealed partial class WorkflowCoordinatorTests
{
    private const string CrashInvoiceFilter = "/*/*/WorkflowCoordinatorTests/ImperativeInvoiceSurvivesThreeProcessDeaths";
    private const string CrashInvoice = "BIFROST_INVOICE_CRASH_CHILD";

    private static CompiledService InvoiceGraph(bool method) => method ? Method.Billing.CompiledService : Billing.CompiledService;
    private static IContinuationBindings ReminderBindings(bool method) => method
        ? new Method.BillingContinuationBindings(JsonSerializerOptions.Web)
        : new BillingContinuationBindings(JsonSerializerOptions.Web);

    private static Task<Fixture> OpenReminderAsync(bool method, string schema, string? connection = null,
        ITransactionObserver? observer = null, SupervisorRunner? runner = null)
    {
        var bindings = ReminderBindings(method);
        return Fixture.StartAsync(service: InvoiceGraph(method), effects: true, providerSchema: schema,
            coordinatorArtifact: Digest(method ? "method-v1" : "plan-v1"),
            customBindings: (binding, args, _) => bindings.Invoke(binding, args),
            configureProducer: services => services.AddWorkflowHistory(),
            configureHost: options => options.Services.AddSingleton<IDurableResultReader>(new ProbeReader()),
            connectionString: connection, transactionObserver: observer, supervisedRunner: runner,
            supervisedLimits: runner == null ? null : NewSupervisorLimits());
    }

    private sealed class InvoicePolicy(string scope) : IDurableWorkflowStartPolicy
    {
        public ValueTask<DurableWorkflowStartGrant> AuthorizeAsync(RemoteJobPrincipal principal, string service, VersionedKey workflow,
            string stateSchema, JsonElement initialState, string deliveryKey, CancellationToken cancellationToken) =>
            ValueTask.FromResult(new DurableWorkflowStartGrant(JobStartAccess.Allowed, Probe.Json(Probe.Deadline), scope));
    }

    private static DurableWorkflowRuns ReminderClient(IServiceProvider services, bool method, string schema,
        Func<bool> allowed, string tenant = Probe.Tenant)
    {
        var coordinator = services.GetRequiredService<DurableCoordinator>();
        var principal = new RemoteJobPrincipal { TenantId = tenant, ActorId = Probe.Actor };
        var activations = services.GetRequiredService<WorkflowActivationCatalog>();
        var access = new WorkflowRunAccess(services.GetRequiredService<Marten.IDocumentStore>(),
            services.GetRequiredService<WorkflowTransactions>(), activations, principal,
            (_, _, _, _) => ValueTask.FromResult(allowed()));
        var catalog = new WorkflowSignalCatalog(InvoiceGraph(method), activations.Current);
        catalog.Add(method ? Method.Billing.Payment : Billing.Payment, JsonSerializerOptions.Web);
        catalog.Validate();
        var signals = new DurableWorkflowSignalAdapter(coordinator, principal, new Dictionary<string, WorkflowSignalCatalog>
        {
            [activations.Current.Manifest.Identity] = catalog,
        });
        return new(new DurableWorkflowClient(coordinator, new InvoicePolicy(schema), principal, JsonSerializerOptions.Web),
            access, coordinator, JsonSerializerOptions.Web, services.GetRequiredService<IRunObservation>(), signals);
    }

    private static WorkflowRunIdentity Identity(WorkflowStartReceipt receipt) =>
        new(receipt.Tenant, receipt.Scope, receipt.Generation, new(receipt.Workflow, receipt.Version), receipt.GraphDigest)
        {
            ActivationId = receipt.ActivationId,
        };

    private static async Task<DispatchIntent> WakeReminderAsync(Fixture host, WorkflowRunIdentity run)
    {
        var sleeping = (await host.ReadRunAsync(run))!;
        var ticket = (await ReadSleepAsync(host, sleeping.CursorId!.Value))!;
        await Assert.That(ticket.Duration).IsEqualTo(TimeSpan.FromDays(3));
        await Assert.That(sleeping.State.GetProperty("receipt").ValueKind).IsEqualTo(JsonValueKind.Null);
        await StoreDocumentAsync(host, ticket with { WakeAt = ticket.OpenedAt.AddMinutes(-1) });
        var wake = new DurableSleepWake(run, ticket.Id, ticket.WakeToken);
        var intent = (await host.Coordinator.CompleteSleepAsync(wake)).NextIntent!;
        await Assert.That(intent.AdmissionDeadline).IsEqualTo(Probe.Deadline);
        await Assert.That(intent.Node).IsEqualTo("send");
        return intent;
    }

    private static async Task CompleteReminderAsync(Fixture host, DispatchIntent intent, Guid work, bool injectFault)
    {
        var lease = (await host.ClaimAsync(intent.Run.Tenant, work))!;
        var claim = new WorkflowEffectClaim(intent.Address, work, lease.LeaseId);
        var request = new WorkflowEffectIntent(new(intent.InvocationId, "apply"), EffectDestination,
            Digest(Encoding.UTF8.GetString(intent.InputBytes.AsSpan())), TimeSpan.FromMinutes(1));
        var authorization = await host.Effects.AuthorizeExternalAsync(claim, request);
        await Assert.That(authorization.Disposition).IsEqualTo(WorkflowEffectDisposition.SendAuthorized);
        var effect = authorization.Case!;
        var observed = await host.Effects.ObserveAsync(claim, effect.Id, effect.Revision, Applied(effect));
        await Assert.That(observed.Disposition).IsEqualTo(WorkflowEffectDisposition.Recorded);

        Task<OutcomeResult> Complete() => host.Writer.CompleteAsync(intent.Address, work, lease.LeaseId,
            new(AllocationOutcomeKind.Succeeded), new(intent.ResultSchema, Probe.Json(Probe.Sent)));
        if (injectFault)
        {
            host.Fault.Cut(ExecutionTransaction.Outcome);
            await Assert.ThrowsAsync<FixtureFault>(Complete);
            await Assert.That(await host.FindOutcomeAsync(intent.Run.Tenant, work, 1)).IsNull();
            var repeated = await host.Effects.AuthorizeExternalAsync(claim, request);
            await Assert.That(repeated.Disposition).IsEqualTo(WorkflowEffectDisposition.Existing);
            await Assert.That(repeated.Case!.Id).IsEqualTo(effect.Id);
        }

        var committed = await Complete();
        await Assert.That(committed.Status).IsEqualTo(OutcomeStatus.Applied);
        var notice = new OutcomeNotification(intent.Address, work, committed.Receipt!.Revision);
        if (injectFault)
        {
            host.Fault.Cut(ExecutionTransaction.Resume);
            await Assert.ThrowsAsync<FixtureFault>(() => host.Coordinator.ResumeAsync(notice));
            await Assert.That((await host.ReadRunAsync(intent.Run))!.State.GetProperty("receipt").ValueKind).IsEqualTo(JsonValueKind.Null);
        }

        await Assert.That((await host.Coordinator.ResumeAsync(notice)).Disposition).IsEqualTo(ContinuationDisposition.Selected);
        await Assert.That((await host.Coordinator.ResumeAsync(notice)).Disposition).IsEqualTo(ContinuationDisposition.Ignored);
    }

    private static async Task VerifyReminderResultAsync(Fixture host, WorkflowRunIdentity run, bool journal = true)
    {
        var document = (await host.ReadRunAsync(run))!;
        var visit = (await host.ReadVisitAsync(document.FirstInvocation!.Value))!.Visit;
        using var session = host.Documents.QuerySession();
        var stored = (await session.LoadAsync<WorkflowResultDocument>(WorkflowResultDocument.Key(visit.WorkId!.Value, 1)))!;
        await Assert.That(stored.Address).IsEqualTo(visit.Intent.Address);
        await Assert.That(stored.ActivationId).IsEqualTo(run.ActivationId);
        await Assert.That(stored.Schema).IsEqualTo("reminder.receipt.v1");
        await Assert.That(JsonElement.DeepEquals(stored.ReadValue(), Probe.Json(Probe.Sent))).IsTrue();
        await Assert.That(await host.CountIntentsAsync(run)).IsEqualTo(1L);
        if (journal)
        {
            var effect = (await host.Effects.ListVisitAsync(visit.Intent.Address)).Single();
            await Assert.That(effect.Observation is WorkflowEffectObservation.Applied).IsTrue();
        }
    }

    /// <remarks>Reopen the same delivery in three successive child processes. A fresh process
    /// can recover only what PostgreSQL committed before the preceding process died.</remarks>
    [Test]
    public async Task ImperativeInvoiceSurvivesThreeProcessDeaths()
    {
        if (Environment.GetEnvironmentVariable(CrashInvoice) is { } child)
        {
            var parts = child.Split(':');
            if (parts.Length != 3 || parts[2] is not ("grace" or "dispatch" or "payment") ||
                !parts[1].StartsWith('p') || !Guid.TryParseExact(parts[1].AsSpan(1), "N", out _) ||
                !Console.IsErrorRedirected || !Environment.GetCommandLineArgs().Contains(CrashInvoiceFilter) ||
                new NpgsqlConnectionStringBuilder(Environment.GetEnvironmentVariable(ConnectionVariable)!).Database?
                    .StartsWith("bifrost_tx_", StringComparison.Ordinal) != true)
            {
                throw new InvalidOperationException("Invalid child process fixture.");
            }

            var method = bool.Parse(parts[0]);
            string schema = parts[1], cut = parts[2];
            await using var host = await OpenReminderAsync(method, schema);
            await using var scope = host.OpenEffectScope();
            var client = ReminderClient(scope.ServiceProvider, method, schema, static () => true);
            var accepted = (WorkflowStartResult<Invoice>.Accepted)await client.StartAsync(Billing.Workflows.ReminderV1, Probe.Issued, schema);
            var run = Identity(accepted.Receipt);
            await Assert.That(accepted.Replayed).IsEqualTo(cut != "grace");
            await Assert.That((await accepted.Run.GetSnapshotAsync()).State).IsEqualTo(Probe.Issued);
            if (cut == "dispatch")
            {
                var intent = await WakeReminderAsync(host, run);
                var admission = await host.Dispatcher.AdmitAsync(new(intent.Address));
                await Assert.That(admission.Receipt).IsNotNull();
            }
            else if (cut == "payment")
            {
                var pending = (await host.ReadRunAsync(run))!;
                var visit = (await host.ReadVisitAsync(pending.CurrentInvocation!.Value))!.Visit;
                await Assert.That(pending.State.GetProperty("receipt").ValueKind).IsEqualTo(JsonValueKind.Null);
                await CompleteReminderAsync(host, visit.Intent, visit.WorkId!.Value, injectFault: true);
                await VerifyReminderResultAsync(host, run);
            }

            var saved = (await host.ReadRunAsync(run))!;
            await Assert.That(saved.NextNode).IsEqualTo(cut == "dispatch" ? "send" : cut);
            using var diagnostics = Console.OpenStandardError();
            diagnostics.Write(Encoding.UTF8.GetBytes($"\nINVOICE {schema} {cut} {accepted.Run.Id.Value}\n"));
            diagnostics.Flush();
            await Task.Delay(TestTiming.Deadline(TimeSpan.FromSeconds(90)));
            throw new InvalidOperationException("The child survived the crash point.");
        }

        foreach (bool method in new[] { false, true })
        {
            await using var database = await WorkflowTransactionTests.OwnedDatabase.CreateAsync(CancellationToken.None);
            string schema = "p" + Guid.NewGuid().ToString("N");
            string? id = null;
            foreach (string cut in new[] { "grace", "dispatch", "payment" })
            {
                var saved = await CrashReminderAsync(method, schema, cut, database.ConnectionString);
                id ??= saved;
                await Assert.That(saved).IsEqualTo(id);
            }

            await using var restarted = await OpenReminderAsync(method, schema, database.ConnectionString);
            await using var scope = restarted.OpenEffectScope();
            var client = ReminderClient(scope.ServiceProvider, method, schema, static () => true);
            var accepted = (WorkflowStartResult<Invoice>.Accepted)await client.StartAsync(Billing.Workflows.ReminderV1, Probe.Issued, schema);
            await Assert.That(accepted.Replayed).IsTrue();
            await Assert.That(accepted.Run.Id.Value).IsEqualTo(id);
            var run = Identity(accepted.Receipt);
            var handle = (await client.GetRunAsync(Billing.Workflows.ReminderV1, new WorkflowRunId(id!)))!;
            var waiting = (await restarted.ReadRunAsync(run))!;
            await Assert.That(waiting.State.GetProperty("receipt").Deserialize(Probe.Metadata<Receipt>())).IsEqualTo(Probe.Sent);
            await Assert.That((await handle.GetSnapshotAsync()).State.Receipt).IsEqualTo(Probe.Sent);
            var payment = (await ReadSignalCursorAsync(restarted, waiting.CursorId!.Value))!;
            await Assert.That(payment.Deadline - payment.OpenedAt).IsEqualTo(TimeSpan.FromDays(7));
            await StoreDocumentAsync(restarted, payment with { Deadline = payment.OpenedAt.AddMinutes(-1) });
            await restarted.Coordinator.ExpireSignalAsync(new(run, payment.Id, payment.WakeToken!.Value));
            var final = await handle.GetSnapshotAsync();
            await Assert.That(final.State).IsEqualTo(Probe.Issued with { Status = "overdue", CollectionId = Probe.Sent.MessageId });
            await Assert.That(final.Completion is WorkflowCompletion<Invoice>.Succeeded).IsTrue();
            await VerifyReminderResultAsync(restarted, run);
            var updates = await CollectUpdatesAsync(handle.ReadHistoryAsync());
            await Assert.That(updates.Select(update => update.Kind).SequenceEqual(
                ["WorkflowStarted", "SleepScheduled", "SleepCompleted", "SignalWaiting", "SignalTimedOut"])).IsTrue();
            await Assert.That(updates.Select(update => update.Cursor.Sequence).SequenceEqual([1L, 2L, 3L, 4L, 5L])).IsTrue();
        }
    }

    private static async Task<string> CrashReminderAsync(bool method, string schema, string cut, string connection)
    {
        var start = new ProcessStartInfo("dotnet") { RedirectStandardOutput = true, RedirectStandardError = true, UseShellExecute = false };
        start.ArgumentList.Add(typeof(WorkflowCoordinatorTests).Assembly.Location);
        start.ArgumentList.Add("--treenode-filter");
        start.ArgumentList.Add(CrashInvoiceFilter);
        start.Environment[CrashInvoice] = $"{method}:{schema}:{cut}";
        start.Environment[ConnectionVariable] = connection;
        using var child = Process.Start(start)!;
        var output = child.StandardOutput.ReadToEndAsync();
        var errors = new StringBuilder();
        var marker = $"INVOICE {schema} {cut} ";
        using var timeout = new CancellationTokenSource(TestTiming.Deadline(TimeSpan.FromSeconds(90)));
        try
        {
            while (await child.StandardError.ReadLineAsync(timeout.Token) is { } line)
            {
                if (line.StartsWith(marker, StringComparison.Ordinal) && line.Length == marker.Length + 96)
                {
                    child.Kill();
                    await child.WaitForExitAsync(timeout.Token);
                    await output;
                    await Assert.That(child.ExitCode).IsNotEqualTo(0);
                    return line[marker.Length..];
                }

                errors.AppendLine(line);
            }

            throw new InvalidOperationException($"Missing {marker} in child output: {errors} {await output}");
        }
        finally
        {
            if (!child.HasExited)
            {
                child.Kill(entireProcessTree: true);
                await child.WaitForExitAsync();
            }
        }
    }

    /// <remarks>Run cancellation bypasses the payment reducers in both forms.</remarks>
    [Test]
    [Arguments(false, "early")]
    [Arguments(true, "early")]
    [Arguments(false, "active")]
    [Arguments(true, "active")]
    [Arguments(false, "deadline-payment")]
    [Arguments(true, "deadline-payment")]
    [Arguments(false, "deadline-timeout")]
    [Arguments(true, "deadline-timeout")]
    [Arguments(false, "cancel")]
    [Arguments(true, "cancel")]
    public async Task ImperativeInvoiceArbitration(bool method, string scenario)
    {
        var schema = "p" + Guid.NewGuid().ToString("N");
        var barrier = scenario.StartsWith("deadline-", StringComparison.Ordinal)
            ? new PaymentBarrier(scenario == "deadline-payment" ? "signal-delivery" : "signal-timeout")
            : null;
        await using var host = await OpenReminderAsync(method, schema, observer: barrier);
        await using var scope = host.OpenEffectScope();
        bool allowed = true;
        var client = ReminderClient(scope.ServiceProvider, method, schema, () => allowed);
        var accepted = (WorkflowStartResult<Invoice>.Accepted)await client.StartAsync(Billing.Workflows.ReminderV1, Probe.Issued, schema);
        var run = accepted.Run;
        var identity = Identity(accepted.Receipt);
        Task<WorkflowSignalDisposition> Pay(int amount = Probe.Amount) =>
            run.SignalAsync(Billing.Payment, amount, Probe.Signal.DeliveryKey).AsTask();
        if (scenario == "early")
        {
            await Assert.That(await Pay()).IsEqualTo(WorkflowSignalDisposition.Buffered);
            await Assert.That(await Pay()).IsEqualTo(WorkflowSignalDisposition.Duplicate);
            await Assert.That(await Pay(99)).IsEqualTo(WorkflowSignalDisposition.Conflict);
            await Assert.That((await run.GetSnapshotAsync()).State).IsEqualTo(Probe.Issued);
        }

        var intent = await WakeReminderAsync(host, identity);
        var work = (await host.Dispatcher.AdmitAsync(new(intent.Address))).Receipt!.WorkId;
        await CompleteReminderAsync(host, intent, work, injectFault: false);
        var waiting = (await host.ReadRunAsync(identity))!;
        if (scenario != "early")
        {
            await Assert.That((await run.GetSnapshotAsync()).State).IsEqualTo(Probe.Issued with { Status = "reminded", Receipt = Probe.Sent });
            var outsider = ReminderClient(scope.ServiceProvider, method, schema, static () => true, "foreign");
            await Assert.That(await outsider.GetRunAsync(Billing.Workflows.ReminderV1, run.Id)).IsNull();
            allowed = false;
            await Assert.That(await client.GetRunAsync(Billing.Workflows.ReminderV1, run.Id)).IsNull();
            await Assert.ThrowsAsync<UnauthorizedAccessException>(() => run.GetSnapshotAsync().AsTask());
            await Assert.ThrowsAsync<UnauthorizedAccessException>(() => CollectUpdatesAsync(run.ReadHistoryAsync()));
            await Assert.ThrowsAsync<UnauthorizedAccessException>(() => run.RequestCancellationAsync().AsTask());
            await Assert.ThrowsAsync<UnauthorizedAccessException>(() => Pay());
            await Assert.That((await host.ReadRunAsync(identity))!.Revision).IsEqualTo(waiting.Revision);
            allowed = true;
            var ticket = (await ReadSignalCursorAsync(host, waiting.CursorId!.Value))!;
            if (barrier != null)
            {
                await ContestPaymentAsync(host, ticket, () => Pay(), barrier, scenario == "deadline-payment");
            }
            else if (scenario == "cancel")
            {
                await Assert.That(await run.RequestCancellationAsync() is WorkflowCancellationResult<Invoice>.Completed).IsTrue();
                await Assert.That(await Pay()).IsEqualTo(WorkflowSignalDisposition.Ignored);
            }
            else
            {
                host.Fault.Cut(ExecutionTransaction.Resume, "signal-delivery");
                await Assert.ThrowsAsync<FixtureFault>(() => Pay());
                await Assert.That((await ReadSignalCursorAsync(host, ticket.Id))!.Outcome).IsNull();
                await Assert.That((await host.ReadRunAsync(identity))!.Revision).IsEqualTo(waiting.Revision);
                await Assert.That(await Pay()).IsEqualTo(WorkflowSignalDisposition.Consumed);
            }
        }

        var terminal = (await host.ReadRunAsync(identity))!;
        var snapshot = await run.GetSnapshotAsync();
        if (scenario == "cancel")
        {
            await Assert.That(snapshot.Completion is WorkflowCompletion<Invoice>.Cancelled).IsTrue();
            await Assert.That(snapshot.State).IsEqualTo(Probe.Issued with { Status = "reminded", Receipt = Probe.Sent });
        }
        else
        {
            if (scenario != "deadline-timeout")
            {
                await Assert.That(await Pay()).IsEqualTo(WorkflowSignalDisposition.Duplicate);
                await Assert.That(await Pay(99)).IsEqualTo(WorkflowSignalDisposition.Conflict);
            }

            await Assert.That(snapshot.Completion is WorkflowCompletion<Invoice>.Succeeded).IsTrue();
            await Assert.That(snapshot.State).IsEqualTo(await LocalReminderAsync(method, scenario));
            await Assert.That(snapshot.State.Receipt).IsNull();
        }

        await Assert.That(JsonElement.DeepEquals(Probe.Json(snapshot.State), terminal.State)).IsTrue();
        await Assert.That((await host.ReadRunAsync(identity))!.Revision).IsEqualTo(terminal.Revision);
        await VerifyReminderResultAsync(host, identity);
        var events = (await CollectUpdatesAsync(run.ReadHistoryAsync())).Select(update => update.Kind).ToArray();
        var outcomes = events.Where(kind => kind is "SignalConsumed" or "SignalTimedOut" or "CancellationRequested");
        await Assert.That(outcomes.Single()).IsEqualTo(scenario switch
        {
            "cancel" => "CancellationRequested",
            "deadline-timeout" => "SignalTimedOut",
            _ => "SignalConsumed",
        });
        TraceComparison.Save($"invoice-{method}-{scenario}", JsonSerializer.Serialize(new { terminal.State, terminal.Revision, events }));
    }

    private static async Task<Invoice> LocalReminderAsync(bool method, string scenario)
    {
        var clock = new ProbeClock();
        var graph = InvoiceGraph(method);
        var job = new TypedJob<int, Receipt>(new("send", 1), new(Schema), new("reminder.receipt.v1"));
        var invocations = 0;
        var worker = new WorkerBindings(graph.Worker, graph.Digest).Bind(job, "billing.send", (_, input, _) =>
        {
            invocations++;
            return input == Probe.Amount ? ValueTask.FromResult(Probe.Sent) : throw new InvalidOperationException("Unexpected reminder.");
        }).Build();
        await using var dispatcher = new LocalDispatcher(graph.Dispatcher, worker, graph.Digest,
            new Dictionary<string, LocalPoolLimits> { ["billing"] = new() { Pending = 4, PendingPerTenant = 4, Concurrency = 1 } }, clock);
        var runner = new LocalWorkflowRunner(graph, ReminderBindings(method), dispatcher,
            new LocalWorkflowJobs().Bind(job, Probe.Metadata<int>(), Probe.Metadata<Receipt>()), clock);
        var scope = new LocalWorkflowScope { Tenant = Probe.Tenant, Scope = scenario };
        using var timeout = new CancellationTokenSource(TestTiming.Deadline(TimeSpan.FromSeconds(30)));
        var ct = timeout.Token;
        var run = runner.RunAsync(new("reminder", 1), scope, Probe.Issued, Probe.Metadata<Invoice>(), ct);
        await clock.Grace.Task.WaitAsync(ct);
        if (scenario == "early") await runner.DeliverSignalAsync(scope, Probe.Signal, Probe.Amount, Probe.Metadata<int>(), ct);
        clock.Time.Advance(TimeSpan.FromDays(3));
        if (scenario != "early")
        {
            await clock.Payment.Task.WaitAsync(ct);
            if (scenario == "deadline-timeout") clock.Time.Advance(TimeSpan.FromDays(7));
            else await runner.DeliverSignalAsync(scope, Probe.Signal, Probe.Amount, Probe.Metadata<int>(), ct);
        }

        var local = await run;
        await Assert.That(local.Outcome).IsEqualTo(EdgeKind.Success);
        await Assert.That(invocations).IsEqualTo(1);
        return local.State;
    }

    private sealed class PaymentBarrier(string write) : ITransactionObserver
    {
        internal TaskCompletionSource Staged { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);
        internal TaskCompletionSource Contender { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);
        internal TaskCompletionSource Release { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public async ValueTask ReachAsync(TransactionCheckpoint checkpoint, CancellationToken cancellationToken = default)
        {
            if (checkpoint.Transaction != ExecutionTransaction.Resume) return;
            if (checkpoint.Moment == TransactionMoment.BeforeBegin && Staged.Task.IsCompleted) Contender.TrySetResult();
            if (checkpoint.Moment == TransactionMoment.AfterWrite && checkpoint.Write == write)
            {
                Staged.TrySetResult();
                await Release.Task.WaitAsync(TestTiming.Deadline(TimeSpan.FromSeconds(30)), cancellationToken);
            }
        }
    }

    /// <remarks>Stage the winner under the generation lock. Start the opposing transaction
    /// once the database reaches the deadline and before the winner can commit.</remarks>
    private static async Task ContestPaymentAsync(Fixture host, WorkflowSignalCursorDocument ticket,
        Func<Task<WorkflowSignalDisposition>> pay, PaymentBarrier barrier, bool paymentFirst)
    {
        var now = (DateTime)(await host.ExecuteEffectFixtureSqlAsync("select clock_timestamp()"))!;
        var due = new DateTimeOffset(now).AddSeconds(paymentFirst ? 2 : -1);
        await StoreDocumentAsync(host, ticket with { Deadline = due });
        var wake = new DurableSignalTimeout(ticket.Run, ticket.Id, ticket.WakeToken!.Value);
        Task<DurableSignalTimeoutResult> Expire() => host.Coordinator.ExpireSignalAsync(wake);
        var delivery = paymentFirst ? pay() : null;
        var expiry = paymentFirst ? null : Expire();
        using var stop = new CancellationTokenSource(TestTiming.Deadline(TimeSpan.FromSeconds(20)));
        try
        {
            await barrier.Staged.Task.WaitAsync(stop.Token);
            if (paymentFirst)
            {
                await host.ExecuteEffectFixtureSqlAsync("SELECT pg_sleep(greatest(0, extract(epoch from ($1 - clock_timestamp()))))", due);
            }

            delivery ??= pay();
            expiry ??= Expire();
            await barrier.Contender.Task.WaitAsync(stop.Token);
            await Assert.That(delivery.IsCompleted || expiry.IsCompleted).IsFalse();
        }
        finally
        {
            barrier.Release.TrySetResult();
        }

        await Assert.That(await delivery).IsEqualTo(paymentFirst ? WorkflowSignalDisposition.Consumed : WorkflowSignalDisposition.Ignored);
        var expected = paymentFirst ? DurableSignalOutcome.Signaled : DurableSignalOutcome.TimedOut;
        await Assert.That((await expiry).Receipt!.Outcome).IsEqualTo(expected);
        await Assert.That((await Expire()).Receipt!.Outcome).IsEqualTo(expected);
        var saved = (await ReadSignalCursorAsync(host, ticket.Id))!;
        await Assert.That(saved.Outcome).IsEqualTo(expected);
        await Assert.That(saved.ResolvedAt!.Value < due).IsEqualTo(paymentFirst);
    }

    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task ImperativeInvoiceRetriesWithOneStableEffect(bool method)
    {
        var runner = new SupervisorRunner { LoseResponse = false, EffectDecision = WorkerEffectDecision.SafeToRetry };
        var schema = "p" + Guid.NewGuid().ToString("N");
        await using var host = await OpenReminderAsync(method, schema, runner: runner);
        runner.VerifyAuthority = host.Supervisor.VerifyLaunchAuthorityAsync;
        var run = host.NewRun(Probe.Tenant) with { Workflow = new("reminder", 1) };
        await host.Coordinator.StartAsync(run, Probe.Json(Probe.Issued),
            WorkflowActivationInputs.Capture(Probe.Start, Probe.Json(Probe.Deadline)));
        var active = (await host.ReadRunAsync(run))!.Run;
        var intent = await WakeReminderAsync(host, active);
        var work = await host.WaitForAsync("reminder admission", async () => (await host.ReadVisitAsync(intent.InvocationId))?.Visit.WorkId);
        var claim = (await host.Supervisor.ClaimAsync(intent.Address, work))!;
        var first = (await host.Supervisor.AdvanceAsync(claim)).LaunchId!.Value;
        runner.Fail(first);
        await Assert.That((await host.Supervisor.AdvanceAsync(claim)).Disposition).IsEqualTo(SupervisorDisposition.Waiting);
        await Assert.That(await host.FindOutcomeAsync(Probe.Tenant, work, 1)).IsNull();
        var second = (await host.Supervisor.AdvanceAsync(claim)).LaunchId!.Value;
        await Assert.That(first).IsNotEqualTo(second);
        await Assert.That(runner.EffectIdFor(first)).IsEqualTo(runner.EffectIdFor(second));
        runner.SucceedReminder(second);
        await Assert.That((await host.Supervisor.AdvanceAsync(claim)).Disposition).IsEqualTo(SupervisorDisposition.Committed);
        await host.WaitForAsync("payment cursor", async () =>
        {
            var saved = (await host.ReadRunAsync(active))!;
            return saved.NextNode == "payment" ? saved.CursorId : null;
        });
        await Assert.That(runner.StartCount).IsEqualTo(2);
        await Assert.That((await host.ReadRunAsync(active))!.State.GetProperty("receipt")
            .Deserialize(Probe.Metadata<Receipt>())).IsEqualTo(Probe.Sent);
        await VerifyReminderResultAsync(host, active, journal: false);
    }

    private sealed partial class SupervisorRunner
    {
        public void SucceedReminder(Guid launch)
        {
            var request = this.Assignment(launch);
            var json = Probe.Json(Probe.Sent);
            var bytes = Encoding.UTF8.GetBytes(json.GetRawText());
            var artifact = new WorkerResultArtifact(new ArtifactRefV1(1, $"immutable/{launch:N}", Digest(json.GetRawText()),
                "application/json", bytes.Length), "receipt-v1");
            this.inference[launch] = (artifact, bytes);
            this.Observe(launch, new IsolatedWorkerObservation(IsolatedWorkerState.Succeeded, 1, artifact, json,
                request.ActivationId, request.Executable.ArtifactDigest) { RecoveryEpoch = request.RecoveryEpoch });
        }
    }
}
