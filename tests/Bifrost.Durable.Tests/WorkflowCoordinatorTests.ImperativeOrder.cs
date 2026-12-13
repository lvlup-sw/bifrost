extern alias orderprobe;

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
using Method = orderprobe::Bifrost.ImperativeProbe;
using Probe = Bifrost.ImperativeProbe.ExecutionFixtures;

namespace Bifrost.Durable.Tests;

public sealed partial class WorkflowCoordinatorTests
{
    private static CompiledService ChargeGraph(bool method) =>
        method ? Method.OrderCatalog.CompiledService : OrderCatalog.CompiledService;

    private static IContinuationBindings ChargeBindings(bool method) => method
        ? new Method.OrderCatalogContinuationBindings(JsonSerializerOptions.Web)
        : new OrderCatalogContinuationBindings(JsonSerializerOptions.Web);

    private sealed class ChargeReader(bool method) : IDurableResultReader
    {
        public bool Accepts(string schema, string readerDigest, JsonElement result) =>
            schema == "payment.decision.v1" && readerDigest == Digest(Schema) &&
            (method ? result.Deserialize(Probe.Metadata<Method.Payment>()).Value : result.Deserialize(Probe.Metadata<Payment>()).Value) != null;
    }

    private static Task<Fixture> OpenOrdersAsync(bool method, string schema, SupervisorRunner? runner = null)
    {
        var bindings = ChargeBindings(method);
        return Fixture.StartAsync(service: ChargeGraph(method), effects: true, providerSchema: schema,
            coordinatorArtifact: Digest(method ? "method-order" : "plan-order"),
            customBindings: (binding, args, _) => bindings.Invoke(binding, args),
            configureProducer: services => services.AddWorkflowHistory(),
            configureHost: options => options.Services.AddSingleton<IDurableResultReader>(new ChargeReader(method)),
            operatorParity: true, remoteAccess: new FixturePoolSearchAccess { PhysicalPool = "billing-" + schema, Discovery = true },
            physicalPool: "billing-" + schema, supervisedRunner: runner, supervisedLimits: runner == null ? null : NewSupervisorLimits());
    }

    private static Task<DispatchIntent?> BeginChargeAsync(Fixture host, WorkflowRunIdentity run, int order = 42) =>
        host.Coordinator.StartAsync(run, Probe.Json(Probe.Open with { Id = order }),
            WorkflowActivationInputs.Capture(Probe.Start, Probe.Json(Probe.Deadline)));

    [Test]
    [Arguments(false, "authorized")]
    [Arguments(true, "authorized")]
    [Arguments(false, "retained")]
    [Arguments(true, "retained")]
    [Arguments(false, "declined")]
    [Arguments(true, "declined")]
    [Arguments(false, "approved")]
    [Arguments(true, "approved")]
    [Arguments(false, "rejected")]
    [Arguments(true, "rejected")]
    [Arguments(false, "timed-out")]
    [Arguments(true, "timed-out")]
    public async Task ImperativeOrderRestartsAtChargeAndApproval(bool method, string scenario)
    {
        using var corpus = JsonDocument.Parse(File.ReadAllText(Path.Combine(AppContext.BaseDirectory, "payment-union.json")));
        var valid = corpus.RootElement.GetProperty("valid");
        var payload = scenario switch
        {
            "authorized" => valid[0],
            "retained" => corpus.RootElement.GetProperty("retained").GetProperty("decision"),
            "declined" => valid[1],
            _ => valid[2],
        };
        var charge = payload.Deserialize(Probe.Metadata<Payment>());
        var native = payload.Deserialize(Probe.Metadata<Method.Payment>());
        await Assert.That(JsonElement.DeepEquals(payload, Probe.Json(charge))).IsTrue();
        await Assert.That(JsonElement.DeepEquals(payload, Probe.Json(native))).IsTrue();
        var expected = Probe.Open with
        {
            Decision = charge,
            Status = scenario switch
            {
                "declined" => "declined",
                "rejected" or "timed-out" => "rejected",
                _ => "approved",
            },
        };
        var local = await RunChargeLocallyAsync(method, scenario, charge);
        if (scenario != "timed-out")
        {
            await Assert.That(local).IsEqualTo(expected);
        }

        string schema = "p" + Guid.NewGuid().ToString("N");
        DispatchIntent intent;
        Guid work;
        await using (var first = await OpenOrdersAsync(method, schema))
        {
            var identity = first.NewRun(Probe.Tenant) with { Workflow = new("pay", 1) };
            intent = (await BeginChargeAsync(first, identity))!;
            work = (await first.Dispatcher.AdmitAsync(new(intent.Address))).Receipt!.WorkId;
            await Assert.That(intent.AdmissionDeadline).IsEqualTo(Probe.Deadline);
            await Assert.That(JsonSerializer.Deserialize(intent.InputBytes.AsSpan(), Probe.Metadata<int>())).IsEqualTo(Probe.Open.Id);
        }

        var run = intent.Run;
        OutcomeNotification notice;
        await using (var worker = await OpenOrdersAsync(method, schema))
        {
            var pending = (await worker.ReadRunAsync(run))!;
            await Assert.That(pending.CurrentInvocation).IsEqualTo(intent.InvocationId);
            await Assert.That(pending.State.Deserialize(Probe.Metadata<Order>())).IsEqualTo(Probe.Open);
            var lease = (await worker.ClaimAsync(run.Tenant, work))!;
            var claim = new WorkflowEffectClaim(intent.Address, work, lease.LeaseId);
            if (scenario == "authorized")
            {
                await RejectInvalidChargesAsync(worker, pending, claim, corpus.RootElement.GetProperty("invalid"));
            }

            var request = new WorkflowEffectIntent(new(intent.InvocationId, "charge"), EffectDestination,
                Digest(Encoding.UTF8.GetString(intent.InputBytes.AsSpan())), TimeSpan.FromMinutes(1));
            var permission = await worker.Effects.AuthorizeExternalAsync(claim, request);
            await Assert.That(permission.Disposition).IsEqualTo(WorkflowEffectDisposition.SendAuthorized);
            var effect = permission.Case!;
            var applied = await worker.Effects.ObserveAsync(claim, effect.Id, effect.Revision, Applied(effect));
            await Assert.That(applied.Disposition).IsEqualTo(WorkflowEffectDisposition.Recorded);
            var duplicate = await worker.Effects.AuthorizeExternalAsync(claim, request);
            await Assert.That(duplicate.Disposition).IsEqualTo(WorkflowEffectDisposition.Existing);
            await Assert.That(duplicate.Case!.Id).IsEqualTo(effect.Id);
            var result = await worker.Writer.CompleteAsync(intent.Address, work, lease.LeaseId,
                new(AllocationOutcomeKind.Succeeded), new(intent.ResultSchema, payload));
            notice = new(intent.Address, work, result.Receipt!.Revision);
            await Assert.That((await worker.ReadRunAsync(run))!.Revision).IsEqualTo(pending.Revision);
        }

        var review = charge.Value is Review;
        Guid? cursor;
        await using (var resumed = await OpenOrdersAsync(method, schema))
        {
            await Assert.That((await resumed.Coordinator.ResumeAsync(notice)).Disposition).IsEqualTo(ContinuationDisposition.Selected);
            var saved = (await resumed.ReadRunAsync(run))!;
            cursor = saved.CursorId;
            await Assert.That(saved.State.Deserialize(Probe.Metadata<Order>())).IsEqualTo(review ? expected with { Status = "manual" } : expected);
            await Assert.That(saved.NextNode).IsEqualTo(review ? "review" : null);
            await Assert.That((await resumed.Coordinator.ResumeAsync(notice)).Disposition).IsEqualTo(ContinuationDisposition.Ignored);
            await Assert.That((await resumed.ReadRunAsync(run))!.Revision).IsEqualTo(saved.Revision);
        }

        await using var final = await OpenOrdersAsync(method, schema);
        if (review)
        {
            await ResolveReviewAsync(final, run, cursor!.Value, expected with { Status = "manual" }, scenario);
        }

        var terminal = (await final.ReadRunAsync(run))!;
        var snapshot = new RunPosition(terminal, false).Snapshot<Order>(JsonSerializerOptions.Web);
        await Assert.That(snapshot.State).IsEqualTo(expected);
        await Assert.That(snapshot.Completion is WorkflowCompletion<Order>.Succeeded).IsTrue();
        await Assert.That(terminal.NextNode).IsNull();
        await Assert.That(terminal.CurrentInvocation).IsNull();
        await Assert.That(await final.CountIntentsAsync(run)).IsEqualTo(1L);
        var effects = await final.Effects.ListVisitAsync(intent.Address);
        await Assert.That(effects.Single().Observation is WorkflowEffectObservation.Applied).IsTrue();
        var history = (await new WorkflowHistoryReader(final.Documents).ReadAsync(run.Tenant, run.Scope, terminal.Id))!;
        var events = history.Entries.Select(e => new { e.Sequence, e.Kind, e.Node, e.Detail }).ToArray();
        await Assert.That(events.Count(e => e.Kind == "ApprovalOpened")).IsEqualTo(review ? 1 : 0);
        await Assert.That(events.Count(e => e.Kind == "ApprovalDecided")).IsEqualTo(review ? 1 : 0);
        if (review)
        {
            await Assert.That(events.Select(e => e.Kind).SequenceEqual(["ApprovalOpened", "ApprovalDecided"])).IsTrue();
            await Assert.That(events.Last().Detail).IsEqualTo(scenario switch
            {
                "approved" => "Approved",
                "rejected" => "Rejected",
                _ => "TimedOut",
            });
        }

        TraceComparison.Save($"order-{method}-{scenario}", JsonSerializer.Serialize(new
        {
            local, terminal.State, terminal.Revision, events, effects = effects.Count,
        }));
    }

    private static async Task RejectInvalidChargesAsync(Fixture host, WorkflowRunDocument pending, WorkflowEffectClaim claim, JsonElement invalid)
    {
        var before = (await host.ReadVisitAsync(claim.Address.InvocationId))!.Visit;
        foreach (var item in invalid.EnumerateArray())
        {
            await Assert.That(() => item.Deserialize(Probe.Metadata<Payment>())).Throws<JsonException>();
            await Assert.That(() => item.Deserialize(Probe.Metadata<Method.Payment>())).Throws<JsonException>();
            await Assert.ThrowsAsync<JsonException>(() => host.Writer.CompleteAsync(claim.Address, claim.WorkId, claim.LeaseId,
                new(AllocationOutcomeKind.Succeeded), new(before.Intent.ResultSchema, item)));
            var after = (await host.ReadRunAsync(pending.Run))!;
            await Assert.That(after.Revision).IsEqualTo(pending.Revision);
            await Assert.That(JsonElement.DeepEquals(after.State, pending.State)).IsTrue();
            await Assert.That(after.CurrentInvocation).IsEqualTo(pending.CurrentInvocation);
            await Assert.That((await host.ReadVisitAsync(claim.Address.InvocationId))!.Visit.Phase).IsEqualTo(before.Phase);
            await Assert.That(await host.FindOutcomeAsync(pending.Run.Tenant, claim.WorkId, 1)).IsNull();
            await Assert.That(await host.Effects.ListVisitAsync(claim.Address)).IsEmpty();
        }
    }

    private static async Task ResolveReviewAsync(Fixture host, WorkflowRunIdentity run, Guid cursor, Order manual, string scenario)
    {
        var waiting = (await host.ReadRunAsync(run))!;
        var ticket = (await ReadApprovalAsync(host, cursor))!;
        await Assert.That(waiting.State.Deserialize(Probe.Metadata<Order>())).IsEqualTo(manual);
        await Assert.That(ticket.Node).IsEqualTo("review");
        await Assert.That(ticket.Deadline - ticket.OpenedAt).IsEqualTo(TimeSpan.FromDays(1));
        var request = new WorkflowApprovalDecision(Guid.NewGuid(), Probe.Actor, scenario == "approved", new HashSet<string> { Probe.Grant });
        var denied = request with { Grants = new HashSet<string>(StringComparer.OrdinalIgnoreCase) { "BILLING.REVIEW" } };
        await Assert.ThrowsAsync<UnauthorizedAccessException>(() => host.Coordinator.DecideApprovalAsync(run, cursor, denied));
        await Assert.That((await ReadApprovalAsync(host, cursor))!.Outcome).IsNull();
        await Assert.That((await host.ReadRunAsync(run))!.Revision).IsEqualTo(waiting.Revision);
        var wake = new DurableApprovalTimeout(run, cursor, ticket.WakeToken!.Value);
        if (scenario == "timed-out")
        {
            await StoreDocumentAsync(host, ticket with { Deadline = ticket.OpenedAt.AddMinutes(-1) });
            var expired = await host.Coordinator.ExpireApprovalAsync(wake);
            await Assert.That(expired.Receipt!.Outcome).IsEqualTo(DurableApprovalOutcome.TimedOut);
            await Assert.That(expired.Receipt.DecisionId).IsEqualTo(ticket.WakeToken);
            await Assert.That(expired.Receipt.Actor).IsNull();
        }
        else
        {
            host.Fault.Cut(ExecutionTransaction.Resume);
            await Assert.ThrowsAsync<FixtureFault>(() => host.Coordinator.DecideApprovalAsync(run, cursor, request));
            await Assert.That((await ReadApprovalAsync(host, cursor))!.Outcome).IsNull();
            await Assert.That((await host.ReadRunAsync(run))!.Revision).IsEqualTo(waiting.Revision);
            var result = await host.Coordinator.DecideApprovalAsync(run, cursor, request);
            await Assert.That(result.Receipt!.DecisionId).IsEqualTo(request.Id);
            await Assert.That(result.Receipt.Actor).IsEqualTo(Probe.Actor);
            await Assert.That(result.Receipt.Outcome).IsEqualTo(request.Approved ? DurableApprovalOutcome.Approved : DurableApprovalOutcome.Rejected);
            await Assert.ThrowsAsync<InvalidOperationException>(() =>
                host.Coordinator.DecideApprovalAsync(run, cursor, request with { Approved = !request.Approved }));
        }

        var saved = (await ReadApprovalAsync(host, cursor))!;
        await Assert.That((await host.Coordinator.DecideApprovalAsync(run, cursor, request)).Receipt).IsEqualTo(saved);
        await Assert.That((await host.Coordinator.ExpireApprovalAsync(wake)).Receipt).IsEqualTo(saved);
        await Assert.That((await host.ReadRunAsync(run))!.Revision).IsEqualTo(waiting.Revision + 1);
    }

    /// <remarks>The existing two-edge approval has no Failure edge for a local timeout.</remarks>
    private static async Task<Order?> RunChargeLocallyAsync(bool method, string scenario, Payment charge)
    {
        var graph = ChargeGraph(method);
        var job = new TypedJob<int, Payment>(new("charge", 1), new(Schema), new("payment.decision.v1"));
        var attempts = 0;
        var effects = 0;
        var worker = new WorkerBindings(graph.Worker, graph.Digest).Bind(job, "billing.charge", async (context, input, token) =>
        {
            attempts++;
            if (scenario == "failed")
            {
                throw new InvalidOperationException("Charge unavailable.");
            }

            ValueTask<Payment> Apply(CancellationToken _)
            {
                effects++;
                return input == Probe.Open.Id ? ValueTask.FromResult(charge) : throw new InvalidOperationException("Wrong order.");
            }

            await context.RunAsync("charge", Probe.Metadata<Payment>(), Apply, cancellationToken: token);
            return await context.RunAsync("charge", Probe.Metadata<Payment>(), Apply, cancellationToken: token);
        }).Build();
        var clock = new ProbeClock();
        await using var dispatcher = new LocalDispatcher(graph.Dispatcher, worker, graph.Digest,
            new Dictionary<string, LocalPoolLimits> { ["billing"] = new() { Pending = 4, PendingPerTenant = 4, Concurrency = 1 } }, clock);
        var decision = scenario switch
        {
            "approved" => LocalApprovalDecision.Approved,
            "rejected" => LocalApprovalDecision.Rejected,
            _ => LocalApprovalDecision.TimedOut,
        };
        var desk = new Method.ReviewDesk(new HashSet<string> { Probe.Grant }, decision);
        var runner = new LocalWorkflowRunner(graph, ChargeBindings(method), dispatcher,
            new LocalWorkflowJobs().Bind(job, Probe.Metadata<int>(), Probe.Metadata<Payment>()), clock, desk.DecideAsync);
        using var stop = new CancellationTokenSource(TestTiming.Deadline(TimeSpan.FromSeconds(30)));
        Order? terminal = null;
        try
        {
            var scope = new LocalWorkflowScope { Tenant = Probe.Tenant, Scope = scenario };
            var result = await runner.RunAsync(new("pay", 1), scope, Probe.Open, Probe.Metadata<Order>(), stop.Token);
            await Assert.That(result.Outcome).IsEqualTo(scenario == "failed" ? EdgeKind.Failure : EdgeKind.Success);
            terminal = result.State;
        }
        catch (InvalidOperationException error) when (scenario == "timed-out" && error.Message == "Approval node 'review' has no 'Failure' edge.")
        {
        }

        await Assert.That(terminal is null).IsEqualTo(scenario == "timed-out");
        await Assert.That(attempts).IsEqualTo(scenario == "failed" ? 3 : 1);
        await Assert.That(effects).IsEqualTo(scenario == "failed" ? 0 : 1);
        await Assert.That(desk.Prompt is not null).IsEqualTo(scenario is "approved" or "rejected" or "timed-out");
        if (desk.Prompt is { } prompt)
        {
            await Assert.That(prompt.Node).IsEqualTo("review");
            await Assert.That(prompt.Grant).IsEqualTo(Probe.Grant);
            await Assert.That(prompt.Timeout).IsEqualTo(TimeSpan.FromDays(1));
            await Assert.That(prompt.State.Deserialize(Probe.Metadata<Order>())).IsEqualTo(Probe.Open with { Decision = charge, Status = "manual" });
            var denied = new Method.ReviewDesk(new HashSet<string>(), decision);
            await Assert.ThrowsAsync<UnauthorizedAccessException>(() => denied.DecideAsync(prompt, stop.Token).AsTask());
            await Assert.That(denied.Prompt).IsNull();
        }

        return terminal;
    }

    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task ImperativeOrderExhaustsThreeAttemptsWithoutACharge(bool method)
    {
        var expected = await RunChargeLocallyAsync(method, "failed", default);
        await Assert.That(expected).IsEqualTo(Probe.Open with { Status = "failed" });
        var runner = new SupervisorRunner { LoseResponse = false, EffectDecision = WorkerEffectDecision.SafeToRetry };
        await using var host = await OpenOrdersAsync(method, "p" + Guid.NewGuid().ToString("N"), runner);
        runner.VerifyAuthority = host.Supervisor.VerifyLaunchAuthorityAsync;
        var run = host.NewRun(Probe.Tenant) with { Workflow = new("pay", 1) };
        var intent = (await BeginChargeAsync(host, run))!;
        var work = await host.WaitForAsync("charge admission", async () => (await host.ReadVisitAsync(intent.InvocationId))?.Visit.WorkId);
        var claim = (await host.Supervisor.ClaimAsync(intent.Address, work))!;
        var launches = new HashSet<Guid>();
        Guid? effectId = null;
        for (int attempt = 1; attempt <= 3; attempt++)
        {
            var launch = (await host.Supervisor.AdvanceAsync(claim)).LaunchId!.Value;
            await Assert.That(launches.Add(launch)).IsTrue();
            effectId ??= runner.EffectIdFor(launch);
            await Assert.That(runner.EffectIdFor(launch)).IsEqualTo(effectId.Value);
            await Assert.That(await host.FindOutcomeAsync(run.Tenant, work, 1)).IsNull();
            runner.Fail(launch);
            var completed = await host.Supervisor.AdvanceAsync(claim);
            await Assert.That(completed.Disposition).IsEqualTo(attempt == 3 ? SupervisorDisposition.Committed : SupervisorDisposition.Waiting);
        }

        await host.WaitForAsync("charge failure", async () => (await host.ReadRunAsync(run))!.TerminalOutcome != null ? work : null);
        var terminal = (await host.ReadRunAsync(run))!;
        await Assert.That(terminal.State.Deserialize(Probe.Metadata<Order>())).IsEqualTo(expected);
        await Assert.That(terminal.TerminalOutcome).IsEqualTo(EdgeKind.Failure);
        await Assert.That(runner.StartCount).IsEqualTo(3);
        await Assert.That(await host.CountIntentsAsync(run)).IsEqualTo(1L);
        await Assert.That(await host.Effects.ListVisitAsync(intent.Address)).IsEmpty();
    }

    /// <remarks>Replay administrative facts through the planner because the local worker cannot issue them.</remarks>
    [Test]
    [Arguments(false, EdgeKind.Cancelled)]
    [Arguments(true, EdgeKind.Cancelled)]
    [Arguments(false, EdgeKind.Superseded)]
    [Arguments(true, EdgeKind.Superseded)]
    [Arguments(false, EdgeKind.ReviewRequired)]
    [Arguments(true, EdgeKind.ReviewRequired)]
    public async Task ImperativeOrderOperatorOutcomesBypassBusinessApproval(bool method, EdgeKind kind)
    {
        string schema = "p" + Guid.NewGuid().ToString("N");
        ActivationManifest activation;
        DispatchIntent intent;
        Guid work;
        await using (var first = await OpenOrdersAsync(method, schema))
        {
            await using var scope = first.OpenEffectScope();
            activation = scope.ServiceProvider.GetRequiredService<WorkflowActivationCatalog>().Current.Manifest;
            var run = first.NewRun(Probe.Tenant) with { Workflow = new("pay", 1) };
            intent = (await BeginChargeAsync(first, run))!;
            work = (await first.Dispatcher.AdmitAsync(new(intent.Address))).Receipt!.WorkId;
            if (kind == EdgeKind.Cancelled)
            {
                var actor = new RemoteJobPrincipal { TenantId = run.Tenant, ActorId = "producer" };
                await first.WorkStop!.RequestStopAsync(actor, new("orders", "charge", 1), work, Guid.NewGuid(), "withdraw");
            }
            else if (kind == EdgeKind.Superseded)
            {
                var replacement = (await BeginChargeAsync(first, run with { Generation = 2 }, 43))!;
                await Assert.That(replacement.InvocationId).IsNotEqualTo(intent.InvocationId);
            }
            else
            {
                var lease = (await first.ClaimAsync(run.Tenant, work))!;
                var saved = await first.Writer.CompleteAsync(intent.Address, work, lease.LeaseId,
                    new(AllocationOutcomeKind.ReviewRequired, Reason: "verify settlement"));
                await Assert.That(saved.Receipt!.Revision).IsEqualTo(1L);
            }
        }

        var graph = ChargeGraph(method);
        var planner = new ContinuationPlanner(graph.Transitions.Single(), graph.Coordinator, ChargeBindings(method), activation, null);
        var initial = Probe.Json(Probe.Open);
        var local = planner.Prepare(intent.Run, "charge", intent.CursorId, initial);
        var localNotice = new OutcomeNotification(local.Address, work, 1);
        var planned = planner.Plan(localNotice, new(1, kind == EdgeKind.Superseded ? 2 : 1,
            new(local, DispatchPhase.AwaitingOutcome, work), initial, 1, new(localNotice, kind)));
        var notice = new OutcomeNotification(intent.Address, work, 1);
        await using (var host = await OpenOrdersAsync(method, schema))
        {
            var result = await host.Coordinator.ResumeAsync(notice);
            await Assert.That(result.Disposition).IsEqualTo(planned.Disposition);
            using var session = host.Documents.QuerySession();
            var saved = (await session.LoadAsync<WorkflowRunDocument>(WorkflowRunDocument.Key(intent.Run)))!;
            await Assert.That(await host.Effects.ListVisitAsync(intent.Address)).IsEmpty();
            var history = (await new WorkflowHistoryReader(host.Documents).ReadAsync(intent.Run.Tenant, intent.Run.Scope, saved.Id))!;
            await Assert.That(history.Entries.Any(e => e.Kind == "ApprovalOpened")).IsFalse();
            if (kind == EdgeKind.Superseded)
            {
                await Assert.That(result.Disposition).IsEqualTo(ContinuationDisposition.Superseded);
                await Assert.That(result.Mutation).IsNull();
                await Assert.That(saved.State.Deserialize(Probe.Metadata<Order>())).IsEqualTo(Probe.Open);
                await Assert.That((await host.ReadVisitAsync(intent.InvocationId))!.Visit.Phase).IsEqualTo(DispatchPhase.Superseded);
                return;
            }

            await Assert.That(JsonElement.DeepEquals(saved.State, planned.Mutation!.State)).IsTrue();
            await Assert.That((await host.Coordinator.ResumeAsync(notice)).Disposition).IsEqualTo(ContinuationDisposition.Ignored);
            if (kind == EdgeKind.Cancelled)
            {
                await Assert.That(saved.State.Deserialize(Probe.Metadata<Order>())).IsEqualTo(Probe.Open with { Status = "cancelled" });
                await Assert.That(saved.TerminalOutcome).IsEqualTo(EdgeKind.Cancelled);
                return;
            }

            await Assert.That(result.Mutation!.After.Phase).IsEqualTo(DispatchPhase.AwaitingReview);
            await Assert.That(saved.TerminalOutcome).IsNull();
        }

        await using var reopened = await OpenOrdersAsync(method, schema);
        var held = (await reopened.ReadRunAsync(intent.Run))!;
        await Assert.That(held.State.Deserialize(Probe.Metadata<Order>())).IsEqualTo(Probe.Open with { Status = "operator-review" });
        var paid = new Payment(new Authorization("reconciled"));
        var resolved = await reopened.Writer.DecideAsync(intent.Address, work,
            new(Guid.NewGuid(), notice.Revision, "operator", "verified", new(AllocationOutcomeKind.Succeeded)),
            new(intent.ResultSchema, Probe.Json(paid)));
        var corrected = notice with { Revision = resolved.Receipt!.Revision };
        await Assert.That((await reopened.Coordinator.ResumeAsync(corrected)).Disposition).IsEqualTo(ContinuationDisposition.Selected);
        await Assert.That((await reopened.Coordinator.ResumeAsync(notice)).Disposition).IsEqualTo(ContinuationDisposition.Ignored);
        var final = (await reopened.ReadRunAsync(intent.Run))!;
        await Assert.That(final.TerminalOutcome).IsEqualTo(EdgeKind.Success);
        await Assert.That(final.State.Deserialize(Probe.Metadata<Order>())).IsEqualTo(Probe.Open with { Decision = paid, Status = "approved" });
        await Assert.That(await reopened.CountIntentsAsync(intent.Run)).IsEqualTo(1L);
    }
}
