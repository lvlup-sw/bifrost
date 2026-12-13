using System.Text.Json;
using Bifrost.Contracts;
using Bifrost.Durable.Allocation;
using Bifrost.Durable.Workflow;
using Bifrost.Durable.Workflow.Effects;
using Bifrost.Execution;
using Bifrost.Execution.Continuation;
using Bifrost.ImperativeProbe;
using Bifrost.Services;
using Bifrost.Services.Compilation;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Time.Testing;
using Probe = Bifrost.ImperativeProbe.ExecutionFixtures;

namespace Bifrost.Durable.Tests;

public sealed partial class WorkflowCoordinatorTests
{
    [Test]
    [Arguments("paid")]
    [Arguments("overdue")]
    public async Task ImperativeControlInvoice(string scenario)
    {
        var expected = scenario == "paid"
            ? Probe.Issued with { Balance = 0, Status = "paid" }
            : Probe.Issued with { Status = "overdue", CollectionId = Probe.Sent.MessageId };
        await CompareControlAsync(Billing.CompiledService, "reminder", scenario, Probe.Issued, expected,
            new TypedJob<int, Receipt>(new("send", 1), new(Schema), new("reminder.receipt.v1")),
            static () => new BillingContinuationBindings(JsonSerializerOptions.Web),
            static _ => Probe.Sent, 1);
    }

    [Test]
    [Arguments("authorized")]
    [Arguments("declined")]
    [Arguments("approved")]
    [Arguments("rejected")]
    [Arguments("timed-out")]
    public async Task ImperativeControlOrder(string scenario)
    {
        Payment decision = scenario switch
        {
            "authorized" => new(new Authorization("auth-42")),
            "declined" => new(new Decline("insufficient-funds")),
            _ => new(new Review("review-1")),
        };
        var status = scenario switch
        {
            "authorized" => "approved",
            "timed-out" => "rejected",
            _ => scenario,
        };
        await CompareControlAsync(OrderCatalog.CompiledService, "pay", scenario, Probe.Open,
            Probe.Open with { Decision = decision, Status = status },
            new TypedJob<int, Payment>(new("charge", 1), new(Schema), new("payment.decision.v1")),
            static () => new OrderCatalogContinuationBindings(JsonSerializerOptions.Web),
            _ => decision, 1);
    }

    [Test]
    [Arguments("twice", 2)]
    [Arguments("direct", 3)]
    public async Task ImperativeControlSequential(string workflow, int count) =>
        await CompareControlAsync(SequentialCatalog.CompiledService, workflow, workflow,
            new Counter(0, Probe.Deadline), new Counter(count, Probe.Deadline),
            new TypedJob<int, int>(new("increment", 1), new(Schema), new(Schema)),
            static () => new SequentialCatalogContinuationBindings(JsonSerializerOptions.Web),
            static input => input + 1, count);

    /// <remarks>
    /// Characterize the known defect separately. No local terminal state exists here.
    /// A root approval ending directly at Finish has a null stored outcome.
    /// The public snapshot contract treats the exhausted cursor as success.
    /// Durable active delivery first validates its payload against the reducer.
    /// Unlike the local runner, durable timeout advances through rejection.
    /// The two independent hosts mint distinct invocation GUIDs. Match them by
    /// dispatch occurrence after checking uniqueness and ordered input values.
    /// </remarks>
    private static async Task CompareControlAsync<TState, TResult>(
        CompiledService graph, string workflow, string scenario, TState initial, TState expected,
        TypedJob<int, TResult> job, Func<IContinuationBindings> bindings,
        Func<int, TResult> execute, int count)
    {
        using var stop = new CancellationTokenSource(TestTiming.Deadline(TimeSpan.FromSeconds(60)));
        var ct = stop.Token;
        var durable = new ObservedBindings(bindings());
        await using var fixture = await Fixture.StartAsync(service: graph, effects: true,
            configureProducer: services => services.AddWorkflowHistory(),
            customBindings: (binding, args, _) => durable.Invoke(binding, args),
            configureHost: options => options.Services.AddSingleton<IDurableResultReader>(new ProbeReader()));
        var run = fixture.NewRun(Probe.Tenant) with { Workflow = new(workflow, 1) };
        var scope = new LocalWorkflowScope { Tenant = run.Tenant, Scope = run.Scope };
        var local = new ObservedBindings(bindings());
        var clock = new ProbeClock();
        var localInvocations = new List<Guid>();
        var localEffects = new List<int>();
        var worker = new WorkerBindings(graph.Worker, graph.Digest)
            .Bind(job, graph.Worker.Jobs.Single().Handler.Id, async (context, input, token) =>
            {
                localInvocations.Add(context.InvocationId);
                ValueTask<TResult> Apply(CancellationToken _)
                {
                    localEffects.Add(input);
                    return ValueTask.FromResult(execute(input));
                }

                await context.RunAsync("apply", Probe.Metadata<TResult>(), Apply, cancellationToken: token);
                return await context.RunAsync("apply", Probe.Metadata<TResult>(), Apply, cancellationToken: token);
            }).Build();
        await using var dispatcher = new LocalDispatcher(graph.Dispatcher, worker, graph.Digest,
            new Dictionary<string, LocalPoolLimits> { ["billing"] = new() { Pending = 4, PendingPerTenant = 4, Concurrency = 1 } }, clock);
        var runner = new LocalWorkflowRunner(graph, local, dispatcher,
            new LocalWorkflowJobs().Bind(job, Probe.Metadata<int>(), Probe.Metadata<TResult>()), clock,
            (prompt, _) => prompt.Grant == Probe.Grant && prompt.Timeout == TimeSpan.FromDays(1)
                ? ValueTask.FromResult(scenario switch
                {
                    "approved" => LocalApprovalDecision.Approved,
                    "rejected" => LocalApprovalDecision.Rejected,
                    "timed-out" => LocalApprovalDecision.TimedOut,
                    _ => throw new InvalidOperationException("Unexpected business review."),
                })
                : throw new UnauthorizedAccessException());
        var running = runner.RunAsync(run.Workflow, scope, initial, Probe.Metadata<TState>(), ct);
        if (workflow == "reminder")
        {
            await clock.Grace.Task.WaitAsync(ct);
            clock.Time.Advance(TimeSpan.FromDays(3));
            await clock.Payment.Task.WaitAsync(ct);
            if (scenario == "paid")
            {
                var signal = await runner.DeliverSignalAsync(scope, Probe.Signal, Probe.Amount, Probe.Metadata<int>(), ct);
                await Assert.That(signal.Disposition).IsEqualTo(LocalSignalDeliveryDisposition.Consumed);
            }
            else
            {
                clock.Time.Advance(TimeSpan.FromDays(7));
            }
        }

        const string mismatch = "Approval node 'review' has no 'Failure' edge.";
        JsonElement? localTerminal = null;
        try
        {
            var completed = await running;
            localTerminal = Probe.Json(completed.State);
            await Assert.That(completed.State).IsEqualTo(expected);
            await Assert.That(completed.Outcome).IsEqualTo(EdgeKind.Success);
        }
        catch (InvalidOperationException error) when (scenario == "timed-out" && error.Message == mismatch)
        {
        }

        await Assert.That(localTerminal is null).IsEqualTo(scenario == "timed-out");

        var start = WorkflowActivationInputs.Capture(Probe.Start, Probe.Json(Probe.Deadline));
        var intent = await fixture.Coordinator.StartAsync(run, Probe.Json(initial), start, ct);
        var durableInvocations = new List<Guid>();
        var durableEffects = new List<int>();
        if (workflow == "reminder")
        {
            await Assert.That(intent).IsNull();
            var sleeping = (await fixture.ReadRunAsync(run))!;
            await Assert.That(sleeping.State.Deserialize<Invoice>(Probe.Metadata<Invoice>())).IsEqualTo(Probe.Issued);
            var ticket = (await ReadSleepAsync(fixture, sleeping.CursorId!.Value))!;
            await Assert.That(ticket.Duration).IsEqualTo(TimeSpan.FromDays(3));
            await StoreDocumentAsync(fixture, ticket with { WakeAt = ticket.OpenedAt.AddMinutes(-1) });
            intent = (await fixture.Coordinator.CompleteSleepAsync(new(sleeping.Run, ticket.Id, ticket.WakeToken))).NextIntent;
        }

        while (intent is not null)
        {
            await Assert.That(intent.AdmissionDeadline).IsEqualTo(Probe.Deadline);
            await Assert.That(durableInvocations.Count).IsLessThan(count);
            durableInvocations.Add(intent.InvocationId);
            var work = (await fixture.Dispatcher.AdmitAsync(new(intent.Address))).Receipt!.WorkId;
            var lease = (await fixture.ClaimAsync(run.Tenant, work))!;
            var claim = new WorkflowEffectClaim(intent.Address, work, lease.LeaseId);
            var request = new WorkflowEffectIntent(new(intent.InvocationId, "apply"), EffectDestination,
                Digest(System.Text.Encoding.UTF8.GetString(intent.InputBytes.AsSpan())), TimeSpan.FromMinutes(1));
            var authorization = await fixture.Effects.AuthorizeExternalAsync(claim, request);
            await Assert.That(authorization.Disposition).IsEqualTo(WorkflowEffectDisposition.SendAuthorized);
            var input = JsonSerializer.Deserialize(intent.InputBytes.AsSpan(), Probe.Metadata<int>());
            durableEffects.Add(input);
            var result = Probe.Json(execute(input));
            var effect = authorization.Case!;
            var recorded = await fixture.Effects.ObserveAsync(claim, effect.Id, effect.Revision, Applied(effect));
            await Assert.That(recorded.Disposition).IsEqualTo(WorkflowEffectDisposition.Recorded);
            var duplicate = await fixture.Effects.AuthorizeExternalAsync(claim, request);
            await Assert.That(duplicate.Disposition).IsEqualTo(WorkflowEffectDisposition.Existing);
            var saved = await fixture.Writer.CompleteAsync(intent.Address, work, lease.LeaseId,
                new(AllocationOutcomeKind.Succeeded), new(intent.ResultSchema, result));
            var resumed = await fixture.Coordinator.ResumeAsync(new(intent.Address, work, saved.Receipt!.Revision));
            await Assert.That(resumed.Disposition).IsEqualTo(ContinuationDisposition.Selected);
            intent = resumed.Mutation!.NextIntent;
        }

        if (workflow == "reminder")
        {
            var waiting = (await fixture.ReadRunAsync(run))!;
            await Assert.That(waiting.State.Deserialize<Invoice>(Probe.Metadata<Invoice>()))
                .IsEqualTo(Probe.Issued with { Status = "reminded", Receipt = Probe.Sent });
            var payment = (await ReadSignalCursorAsync(fixture, waiting.CursorId!.Value))!;
            await Assert.That(payment.Deadline - payment.OpenedAt).IsEqualTo(TimeSpan.FromDays(7));
            if (scenario == "paid")
            {
                var signal = await fixture.Coordinator.DeliverSignalAsync(waiting.Run, Probe.Signal, Json(Probe.Amount), "gateway");
                await Assert.That(signal.Status).IsEqualTo(DurableSignalDeliveryStatus.Consumed);
            }
            else
            {
                await StoreDocumentAsync(fixture, payment with { Deadline = payment.OpenedAt.AddMinutes(-1) });
                var expired = await fixture.Coordinator.ExpireSignalAsync(new(waiting.Run, payment.Id, payment.WakeToken!.Value));
                await Assert.That(expired.Receipt!.Outcome).IsEqualTo(DurableSignalOutcome.TimedOut);
            }
        }
        else if (scenario is "approved" or "rejected" or "timed-out")
        {
            var waiting = (await fixture.ReadRunAsync(run))!;
            await Assert.That(waiting.State.Deserialize<Order>(Probe.Metadata<Order>())!.Status).IsEqualTo("manual");
            var ticket = (await ReadApprovalAsync(fixture, waiting.CursorId!.Value))!;
            await Assert.That(ticket.Deadline - ticket.OpenedAt).IsEqualTo(TimeSpan.FromDays(1));
            if (scenario == "timed-out")
            {
                await StoreDocumentAsync(fixture, ticket with { Deadline = ticket.OpenedAt.AddMinutes(-1) });
                var expired = await fixture.Coordinator.ExpireApprovalAsync(new(waiting.Run, ticket.Id, ticket.WakeToken!.Value));
                await Assert.That(expired.Receipt!.Outcome).IsEqualTo(DurableApprovalOutcome.TimedOut);
            }
            else
            {
                var decision = new WorkflowApprovalDecision(Guid.NewGuid(), Probe.Actor, scenario == "approved",
                    new HashSet<string> { Probe.Grant });
                var decided = await fixture.Coordinator.DecideApprovalAsync(waiting.Run, ticket.Id, decision);
                await Assert.That(decided.Receipt!.DecisionId).IsEqualTo(decision.Id);
            }
        }

        var terminal = (await fixture.ReadRunAsync(run))!;
        await Assert.That(terminal.State.Deserialize(Probe.Metadata<TState>())).IsEqualTo(expected);
        var snapshot = new RunPosition(terminal, false).Snapshot<TState>(JsonSerializerOptions.Web);
        await Assert.That(snapshot.Completion is WorkflowCompletion<TState>.Succeeded).IsTrue();
        await Assert.That(terminal.NextNode).IsNull();
        await Assert.That(terminal.CurrentInvocation).IsNull();
        var history = (await new WorkflowHistoryReader(fixture.Documents)
            .ReadAsync(run.Tenant, run.Scope, terminal.Id, cancellationToken: ct))!;
        await Assert.That(history.HasMore).IsFalse();
        await Assert.That(history.Entries.Select(e => e.Sequence)
            .SequenceEqual(Enumerable.Range(1, history.Entries.Count).Select(i => (long)i))).IsTrue();
        var expectedCalls = local.Calls.Select(c => c.Id).ToList();
        if (scenario == "paid") expectedCalls.Add("invoice.paid");
        if (scenario == "timed-out") expectedCalls.Add("order.rejected");
        await Assert.That(durable.Calls.Select(c => c.Id).SequenceEqual(expectedCalls)).IsTrue();
        await Assert.That(await fixture.CountIntentsAsync(run)).IsEqualTo((long)count);
        await Assert.That(localInvocations.Distinct().Count()).IsEqualTo(count);
        await Assert.That(durableInvocations.Distinct().Count()).IsEqualTo(count);
        await Assert.That(localEffects.Count).IsEqualTo(count);
        await Assert.That(durableEffects.SequenceEqual(localEffects)).IsTrue();
        var raw = JsonSerializer.Serialize(new
        {
            scenario,
            initial,
            start,
            Local = new
            {
                local.Calls,
                localInvocations,
                localEffects,
                State = localTerminal,
                KnownDefect = scenario == "timed-out" ? mismatch : null,
            },
            Postgres = new
            {
                durable.Calls,
                durableInvocations,
                durableEffects,
                terminal.State,
                terminal.TerminalOutcome,
                History = history.Entries.Select(e => new { e.Sequence, e.Kind, e.Node, e.Attempt, e.Detail }),
            },
        });
        var normalized = raw;
        for (var i = 0; i < count; i++)
        {
            normalized = normalized.Replace(localInvocations[i].ToString(), $"dispatch-{i}", StringComparison.Ordinal)
                .Replace(durableInvocations[i].ToString(), $"dispatch-{i}", StringComparison.Ordinal);
        }

        TraceComparison.Save(scenario, raw, normalized);
    }

    private sealed class ProbeReader : IDurableResultReader
    {
        public bool Accepts(string schema, string readerDigest, JsonElement result) =>
            readerDigest == Digest(Schema) && schema switch
            {
                "reminder.receipt.v1" => InvoiceBindings.Validate(result.Deserialize(Probe.Metadata<Receipt>())) is not null,
                "payment.decision.v1" => result.Deserialize(Probe.Metadata<Payment>()).Value is not null,
                Schema => result.TryGetInt32(out _),
                _ => false,
            };
    }

    private sealed class ProbeClock : TimeProvider
    {
        internal FakeTimeProvider Time { get; } = new(Probe.Start);
        internal TaskCompletionSource Grace { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);
        internal TaskCompletionSource Payment { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public override DateTimeOffset GetUtcNow() => Time.GetUtcNow();

        public override ITimer CreateTimer(TimerCallback callback, object? state, TimeSpan dueTime, TimeSpan period)
        {
            var timer = Time.CreateTimer(callback, state, dueTime, period);
            if (dueTime == TimeSpan.FromDays(3)) Grace.TrySetResult();
            if (dueTime == TimeSpan.FromDays(7)) Payment.TrySetResult();
            return timer;
        }
    }
}
