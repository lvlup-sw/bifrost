using System.Collections.Immutable;
using System.Text.Json;
using System.Text.Json.Serialization;

using Bifrost.Contracts;
using Bifrost.Durable.Allocation;
using Bifrost.Durable.Workflow;
using Bifrost.Durable.Workflow.Effects;
using Bifrost.Execution;
using Bifrost.Execution.Continuation;
using Bifrost.Services;
using Bifrost.Services.Compilation;
using Bifrost.Services.Routes;

using Microsoft.Extensions.DependencyInjection;

namespace Bifrost.Durable.Tests;

public sealed record ParityAuthorization(string AuthorizationId);
public sealed record ParityDecline(string Reason);
public sealed record ParityReview(string ReviewId);

[JsonConverter(typeof(ParityPaymentConverter))]
#if NET11_0_OR_GREATER
public union ParityPayment(ParityAuthorization, ParityDecline, ParityReview);
#else
public readonly record struct ParityPayment(object Value);
#endif

public sealed class ParityPaymentConverter() : WorkflowUnionConverter<ParityPayment>(
    static payment => payment.Value,
    Define("authorized", "payment.authorized.v1", ParityJson.Default.ParityAuthorization,
        static value => new ParityPayment(value), static value => !string.IsNullOrWhiteSpace(value.AuthorizationId)),
    Define("declined", "payment.declined.v1", ParityJson.Default.ParityDecline,
        static value => new ParityPayment(value), static value => !string.IsNullOrWhiteSpace(value.Reason)),
    Define("requires-review", "payment.requires-review.v1", ParityJson.Default.ParityReview,
        static value => new ParityPayment(value), static value => !string.IsNullOrWhiteSpace(value.ReviewId)));

[JsonSourceGenerationOptions(PropertyNamingPolicy = JsonKnownNamingPolicy.CamelCase,
    UnmappedMemberHandling = JsonUnmappedMemberHandling.Disallow, RespectRequiredConstructorParameters = true,
    RespectNullableAnnotations = true)]
[JsonSerializable(typeof(ParityAuthorization))]
[JsonSerializable(typeof(ParityDecline))]
[JsonSerializable(typeof(ParityReview))]
[JsonSerializable(typeof(ParityPayment))]
[JsonSerializable(typeof(ParityOrder))]
[JsonSerializable(typeof(int))]
internal sealed partial class ParityJson : JsonSerializerContext;

public sealed record ParityOrder(int Id, DateTimeOffset Deadline, ParityPayment Decision, string Status);

[Service("parity")]
[IncludesWorkflow<ParityPay>]
[IncludesWorkflow<ParityInvoice>]
public static partial class ParityBilling
{
    public static Pool Billing { get; } = new("billing");
    public static Job<int, ParityPayment> Charge { get; } = new("charge", 1)
    {
        InputSchema = "durable.value",
        ResultSchema = "payment.decision.v1",
        Pool = Billing,
        HandlerKey = "charge",
    };
}

[Workflow("pay", 1, "order.v1")]
public sealed class ParityPay : Workflow<ParityOrder>
{
    public enum Destination
    {
        Accept,
        Decline,
        Review,
    }

    public override WorkflowPlan<ParityOrder> Flow =>
    [
        Dispatch(ParityBilling.Charge, static s => s.Id, static s => s.Deadline,
            static (s, payment) => s with { Decision = payment },
            onFailure: static (s, _) => s with { Status = "failed" },
            onCancelled: static (s, _) => s with { Status = "cancelled" },
            onSuperseded: static (s, _) => s with { Status = "superseded" },
            onReviewRequired: static (s, _) => s with { Status = "review" }),
        Branch("decision", Choose,
        [
            When(Destination.Accept, "authorized", [Step("approve", static s => s with { Status = "approved" }), Finish("paid")]),
            When(Destination.Decline, "declined", [Step("refuse", static s => s with { Status = "declined" }), Finish("refused")]),
            When(Destination.Review, "requires-review", [Step("refer", static s => s with { Status = "manual" }), Finish("manual")]),
        ]),
    ];

    private static Destination Choose(ParityOrder order) =>
#if NET11_0_OR_GREATER
        order.Decision switch
#else
        order.Decision.Value switch
#endif
    {
        ParityAuthorization => Destination.Accept,
        ParityDecline => Destination.Decline,
        ParityReview => Destination.Review,
        _ => (Destination)(-1),
    };
}

[Workflow("invoice", 1, "order.v1")]
public sealed class ParityInvoice : Workflow<ParityOrder>
{
    public override WorkflowPlan<ParityOrder> Flow =>
    [
        Dispatch(ParityBilling.Charge, static s => s.Id, static s => s.Deadline,
            static (s, payment) => s with { Decision = payment },
            onReviewRequired: static (s, _) => s with { Status = "review" }),
        AwaitSignal<int>("capture", "payment.captured", "durable.value",
            static (s, amount) => s with { Status = amount == 50 ? "paid" : "disputed" },
            timeout: TimeSpan.FromMilliseconds(100), onTimedOut: static s => s with { Status = "overdue" }),
        Finish("settled"),
    ];
}

public sealed partial class WorkflowCoordinatorTests
{
    private sealed class ParityBindings : IContinuationBindings, IDurableResultReader
    {
        private readonly ParityBillingContinuationBindings generated = new(JsonSerializerOptions.Web);

        public List<string> Calls { get; } = [];

        public JsonElement Invoke(BindingReference binding, ImmutableArray<JsonElement> args)
        {
            Calls.Add(binding.Id);
            return generated.Invoke(binding, args);
        }

        public bool Accepts(string schema, string readerDigest, JsonElement result) =>
            readerDigest == Digest(Schema) && schema switch
            {
                "payment.decision.v1" => result.Deserialize(ParityJson.Default.ParityPayment).Value is not null,
                Schema => result.TryGetInt32(out _),
                _ => false,
            };
    }

    private static Task<Fixture> StartParityAsync(ParityBindings bindings, string? schema = null,
        string artifact = "original", WorkflowActivation? retained = null)
    {
        var pool = "billing-" + (schema ?? Guid.NewGuid().ToString("N"));
        return Fixture.StartAsync(service: ParityBilling.CompiledService, physicalPool: pool,
            providerSchema: schema, coordinatorArtifact: Digest(artifact), retained: retained,
            customBindings: (binding, args, _) => bindings.Invoke(binding, args),
            configureHost: options => options.Services.AddSingleton<IDurableResultReader>(bindings),
            effects: true, operatorParity: true, remoteAccess: new FixturePoolSearchAccess { PhysicalPool = pool, Discovery = true });
    }

    private static ParityOrder NewOrder() =>
        new(42, DateTimeOffset.UtcNow.AddMinutes(5), new(new ParityReview("pending")), "open");

    private static async Task<DispatchIntent> StartOrderAsync(Fixture fixture, WorkflowRunIdentity run, ParityOrder initial) =>
        (await fixture.Coordinator.StartAsync(run, JsonSerializer.SerializeToElement(initial, ParityJson.Default.ParityOrder),
            Inputs(initial.Deadline)))!;

    private static async Task<OutcomeNotification> ChargeAsync(Fixture fixture, DispatchIntent intent, ParityPayment? result,
        bool review = false, string? invalidResultProbeSchema = null)
    {
        var work = (await fixture.Dispatcher.AdmitAsync(new(intent.Address))).Receipt!.WorkId;
        var lease = (await fixture.ClaimAsync(intent.Run.Tenant, work))!;
        if (result is not null)
        {
            var claim = new WorkflowEffectClaim(intent.Address, work, lease.LeaseId);
            var request = new WorkflowEffectIntent(new(intent.InvocationId, "charge"), EffectDestination,
                Digest(System.Text.Encoding.UTF8.GetString(intent.InputBytes.AsSpan())),
                TimeSpan.FromMinutes(1));
            var authorized = await fixture.Effects.AuthorizeExternalAsync(claim, request);
            await Assert.That(authorized.Disposition).IsEqualTo(WorkflowEffectDisposition.SendAuthorized);
            var effect = authorized.Case!;
            var recorded = await fixture.Effects.ObserveAsync(claim, effect.Id, effect.Revision, Applied(effect));
            await Assert.That(recorded.Disposition).IsEqualTo(WorkflowEffectDisposition.Recorded);
            var repeated = await fixture.Effects.AuthorizeExternalAsync(claim, request);
            await Assert.That(repeated.Disposition).IsEqualTo(WorkflowEffectDisposition.Existing);
            await Assert.That(repeated.Case!.Id).IsEqualTo(effect.Id);
        }

        if (invalidResultProbeSchema is { } schema)
        {
            var before = (await fixture.ReadRunAsync(intent.Run))!;
            var outboxSql = $"SELECT count(*) FROM {schema}msg.wolverine_outgoing_envelopes";
            var outbox = (long)(await fixture.ExecuteEffectFixtureSqlAsync(outboxSql))!;
            var effects = await fixture.Effects.ListVisitAsync(intent.Address);
            await Assert.That(effects.Count).IsEqualTo(1);
            using var corpus = JsonDocument.Parse(File.ReadAllText(Path.Combine(AppContext.BaseDirectory, "payment-union.json")));
            foreach (var invalid in corpus.RootElement.GetProperty("invalid").EnumerateArray())
            {
                await Assert.That(() => invalid.Deserialize(ParityJson.Default.ParityPayment)).Throws<JsonException>();
                await Assert.ThrowsAsync<JsonException>(() => fixture.Writer.CompleteAsync(intent.Address, work, lease.LeaseId,
                    new(AllocationOutcomeKind.Succeeded), new(intent.ResultSchema, invalid)));
            }

            var unchanged = (await fixture.ReadRunAsync(intent.Run))!;
            await Assert.That(unchanged.Revision).IsEqualTo(before.Revision);
            await Assert.That(JsonElement.DeepEquals(unchanged.State, before.State)).IsTrue();
            await Assert.That(unchanged.TerminalOutcome).IsNull();
            var after = await fixture.Effects.ListVisitAsync(intent.Address);
            await Assert.That(after.Count).IsEqualTo(effects.Count);
            await Assert.That(after.Single().Id).IsEqualTo(effects.Single().Id);
            await Assert.That(after.Single().Revision).IsEqualTo(effects.Single().Revision);
            await Assert.That((long)(await fixture.ExecuteEffectFixtureSqlAsync(outboxSql))!).IsEqualTo(outbox);
        }

        var outcome = await fixture.Writer.CompleteAsync(intent.Address, work, lease.LeaseId,
            review ? new(AllocationOutcomeKind.ReviewRequired, Reason: "verify charge") :
            result is null ? new(AllocationOutcomeKind.Failed, Reason: "unavailable") : new(AllocationOutcomeKind.Succeeded),
            result is null ? null : new(intent.ResultSchema, JsonSerializer.SerializeToElement(result.Value, ParityJson.Default.ParityPayment)));
        return new(intent.Address, work, outcome.Receipt!.Revision);
    }

    /// <summary>PostgreSQL also verifies the signal payload with the reducer before buffering.</summary>
    [Test]
    [Arguments("pay", "approved")]
    [Arguments("pay", "declined")]
    [Arguments("pay", "manual")]
    [Arguments("pay", "failed")]
    [Arguments("invoice", "paid")]
    [Arguments("invoice", "overdue")]
    public async Task AuthoringBusinessOutcomesMatchLocalRunner(string workflow, string expected)
    {
        var bindings = new ParityBindings();
        await using var fixture = await StartParityAsync(bindings);
        var run = fixture.NewRun() with { Workflow = new(workflow, 1) };
        var initial = NewOrder();
        ParityPayment? payment = expected switch
        {
            "declined" => new(new ParityDecline("insufficient funds")),
            "manual" => new(new ParityReview("check-1")),
            "failed" => null,
            _ => new(new ParityAuthorization("auth-42")),
        };
        var graph = ParityBilling.CompiledService;
        var job = new TypedJob<int, ParityPayment>(new VersionedKey("charge", 1), new(Schema), new("payment.decision.v1"));
        var charges = new List<int>();
        var worker = new WorkerBindings(graph.Worker, graph.Digest).Bind(job, "charge", async (context, input, token) =>
        {
            var decision = payment ?? throw new InvalidOperationException("unavailable");
            ValueTask<ParityPayment> Charge(CancellationToken _)
            {
                charges.Add(input);
                return ValueTask.FromResult(decision);
            }

            ValueTask<ParityPayment> MemoizedChargeAsync() =>
                context.RunAsync("charge", ParityJson.Default.ParityPayment, Charge, cancellationToken: token);

            await MemoizedChargeAsync();
            return await MemoizedChargeAsync();
        }).Build();
        await using var dispatcher = new LocalDispatcher(graph.Dispatcher, worker, graph.Digest,
            new Dictionary<string, LocalPoolLimits> { ["billing"] = new() { Pending = 4, PendingPerTenant = 4, Concurrency = 1 } });
        var localBindings = new ParityBindings();
        var runner = new LocalWorkflowRunner(graph, localBindings, dispatcher,
            new LocalWorkflowJobs().Bind(job, ParityJson.Default.Int32, ParityJson.Default.ParityPayment));
        var scope = new LocalWorkflowScope { Tenant = run.Tenant, Scope = run.Scope };
        var intent = await StartOrderAsync(fixture, run, initial);
        if (expected == "paid")
        {
            var signal = new WorkflowSignal { Name = "payment.captured", DeliveryKey = "capture-1", PayloadSchema = Schema };
            await runner.DeliverSignalAsync(scope, signal, 50, ParityJson.Default.Int32);
            await fixture.Coordinator.DeliverSignalAsync(intent.Run, signal, Json(50), "gateway");
            var replay = await fixture.Coordinator.DeliverSignalAsync(intent.Run, signal, Json(50), "gateway");
            await Assert.That(replay.Status).IsEqualTo(DurableSignalDeliveryStatus.Duplicate);
        }

        var local = await runner.RunAsync(run.Workflow, scope, initial, ParityJson.Default.ParityOrder);
        await Assert.That(local.State.Status).IsEqualTo(expected);
        await Assert.That(charges.Count).IsEqualTo(payment is null ? 0 : 1);
        if (payment is not null)
        {
            await Assert.That(charges.Single()).IsEqualTo(JsonSerializer.Deserialize(intent.InputBytes.AsSpan(), ParityJson.Default.Int32));
        }

        var notice = await ChargeAsync(fixture, intent, payment);
        var resumed = await fixture.Coordinator.ResumeAsync(notice);
        await Assert.That(resumed.Disposition).IsEqualTo(ContinuationDisposition.Selected);
        if (expected == "overdue")
        {
            var waiting = (await fixture.ReadRunAsync(run))!;
            var cursor = waiting.CursorId!.Value;
            var ticket = (await ReadSignalCursorAsync(fixture, cursor))!;
            await StoreDocumentAsync(fixture, ticket with { Deadline = ticket.OpenedAt - TimeSpan.FromMinutes(1) });
            var expired = await fixture.Coordinator.ExpireSignalAsync(new DurableSignalTimeout(waiting.Run, cursor, ticket.WakeToken!.Value));
            await Assert.That(expired.Receipt!.Outcome).IsEqualTo(DurableSignalOutcome.TimedOut);
        }

        var terminal = (await fixture.ReadRunAsync(run))!;
        await Assert.That(terminal.State.Deserialize(ParityJson.Default.ParityOrder)).IsEqualTo(local.State);
        await Assert.That(terminal.TerminalOutcome).IsEqualTo(local.Outcome);
        var expectedCalls = localBindings.Calls.ToList();
        if (expected == "paid")
        {
            expectedCalls.Insert(2, expectedCalls.Last());
        }

        await Assert.That(bindings.Calls.SequenceEqual(expectedCalls)).IsTrue();
        await Assert.That(await fixture.CountIntentsAsync(run)).IsEqualTo(1L);
    }

    // These are operator decisions, so replay the same recorded facts through the public
    // in-memory continuation planner without manufacturing a local handler exception.
    [Test]
    [Arguments(EdgeKind.ReviewRequired)]
    [Arguments(EdgeKind.Cancelled)]
    [Arguments(EdgeKind.Superseded)]
    public async Task AuthoringOperatorDecisionsMatchLocalPlanner(EdgeKind kind)
    {
        await using var fixture = await StartParityAsync(new());
        var run = fixture.NewRun() with { Workflow = new("pay", 1) };
        var initial = NewOrder();
        var intent = await StartOrderAsync(fixture, run, initial);
        OutcomeNotification notice;
        if (kind == EdgeKind.ReviewRequired)
        {
            notice = await ChargeAsync(fixture, intent, null, review: true);
        }
        else
        {
            var work = (await fixture.Dispatcher.AdmitAsync(new(intent.Address))).Receipt!.WorkId;
            if (kind == EdgeKind.Cancelled)
            {
                var actor = new RemoteJobPrincipal { TenantId = run.Tenant, ActorId = "producer" };
                await fixture.WorkStop!.RequestStopAsync(actor, new("parity", "charge", 1), work, Guid.NewGuid(), "withdraw");
            }
            else
            {
                var replacement = await StartOrderAsync(fixture, run with { Generation = 2 }, initial with { Id = 43 });
                await Assert.That(replacement.InvocationId).IsNotEqualTo(intent.InvocationId);
            }

            notice = new(intent.Address, work, 1);
        }

        var graph = ParityBilling.CompiledService;
        var planner = new ContinuationPlanner(graph.Transitions.Single(table => table.Key == run.Workflow),
            graph.Coordinator, new ParityBindings());
        var state = JsonSerializer.SerializeToElement(initial, ParityJson.Default.ParityOrder);
        var localIntent = planner.Prepare(run, "charge", intent.CursorId, state);
        var localNotice = notice with { Address = localIntent.Address };
        var planned = planner.Plan(localNotice, new(1, kind == EdgeKind.Superseded ? 2 : 1,
            new(localIntent, DispatchPhase.AwaitingOutcome, notice.WorkId), state, notice.Revision, new(localNotice, kind)));
        var actual = await fixture.Coordinator.ResumeAsync(notice);
        await Assert.That(actual.Disposition).IsEqualTo(planned.Disposition);
        using var documents = fixture.Documents.QuerySession();
        var persisted = (await documents.LoadAsync<WorkflowRunDocument>(WorkflowRunDocument.Key(intent.Run)))!;
        await Assert.That(await fixture.CountIntentsAsync(run)).IsEqualTo(kind == EdgeKind.Superseded ? 2L : 1L);
        if (kind == EdgeKind.Superseded)
        {
            await Assert.That(planned.Disposition).IsEqualTo(ContinuationDisposition.Superseded);
            await Assert.That(actual.Mutation).IsNull();
            await Assert.That(persisted.State.Deserialize(ParityJson.Default.ParityOrder)).IsEqualTo(initial);
            await Assert.That((await fixture.ReadVisitAsync(intent.InvocationId))!.Visit.Phase).IsEqualTo(DispatchPhase.Superseded);
            return;
        }

        await Assert.That(actual.Mutation!.After.Phase).IsEqualTo(planned.Mutation!.After.Phase);
        await Assert.That(JsonElement.DeepEquals(planned.Mutation.State, persisted.State)).IsTrue();
        if (kind == EdgeKind.Cancelled)
        {
            await Assert.That(persisted.TerminalOutcome).IsEqualTo(EdgeKind.Cancelled);
            await Assert.That(persisted.State.Deserialize(ParityJson.Default.ParityOrder)!.Status).IsEqualTo("cancelled");
            return;
        }

        await Assert.That(actual.Mutation.After.Phase).IsEqualTo(DispatchPhase.AwaitingReview);
        await Assert.That(persisted.TerminalOutcome).IsNull();
        var approved = await fixture.Writer.DecideAsync(intent.Address, notice.WorkId,
            new(Guid.NewGuid(), notice.Revision, "operator", "verified", new(AllocationOutcomeKind.Succeeded)),
            new(intent.ResultSchema, JsonSerializer.SerializeToElement(new ParityPayment(new ParityAuthorization("approved")),
                ParityJson.Default.ParityPayment)));
        await fixture.Coordinator.ResumeAsync(notice with { Revision = approved.Receipt!.Revision });
        var terminal = (await fixture.ReadRunAsync(run))!;
        await Assert.That(terminal.TerminalOutcome).IsEqualTo(EdgeKind.Success);
        await Assert.That(terminal.State.Deserialize(ParityJson.Default.ParityOrder)!.Status).IsEqualTo("approved");
        await Assert.That(await fixture.CountIntentsAsync(run)).IsEqualTo(1L);
    }

    [Test]
    public async Task AuthoringRetainedPaymentResumesOnceAfterChangingCoordinatorArtifact()
    {
        var schema = "p" + Guid.NewGuid().ToString("N");
        var originalBindings = new ParityBindings();
        var nextBindings = new ParityBindings();
        var initial = NewOrder();
        var payment = new ParityPayment(new ParityAuthorization("auth-42"));
        WorkflowActivation retained;
        WorkflowRunIdentity run;
        OutcomeNotification notice;
        try
        {
            await using (var original = await StartParityAsync(originalBindings, schema))
            {
                using var scope = original.OpenEffectScope();
                retained = scope.ServiceProvider.GetRequiredService<WorkflowActivationCatalog>().Current;
                run = original.NewRun() with { Workflow = new("pay", 1) };
                var intent = await StartOrderAsync(original, run, initial);
                notice = await ChargeAsync(original, intent, payment, invalidResultProbeSchema: schema);
            }

            var before = originalBindings.Calls.Count;
            await using var upgraded = await StartParityAsync(nextBindings, schema, "replacement", retained);
            using var upgradedScope = upgraded.OpenEffectScope();
            var active = upgradedScope.ServiceProvider.GetRequiredService<WorkflowActivationCatalog>().Current;
            await Assert.That(active.Manifest.Identity).IsNotEqualTo(retained.Manifest.Identity);
            var resumed = await upgraded.Coordinator.ResumeAsync(notice);
            await Assert.That(resumed.Disposition).IsEqualTo(ContinuationDisposition.Selected);
            var saved = (await upgraded.ReadRunAsync(run))!;
            await Assert.That(saved.Run.ActivationId).IsEqualTo(retained.Manifest.Identity);
            await Assert.That(saved.State.Deserialize(ParityJson.Default.ParityOrder))
                .IsEqualTo(initial with { Decision = payment, Status = "approved" });
            await Assert.That(originalBindings.Calls.Count).IsGreaterThan(before);
            var after = originalBindings.Calls.Count;
            var replay = await upgraded.Coordinator.ResumeAsync(notice);
            await Assert.That(replay.Disposition).IsEqualTo(ContinuationDisposition.Ignored);
            await Assert.That(originalBindings.Calls.Count).IsEqualTo(after);
            await Assert.That(nextBindings.Calls.Count).IsEqualTo(0);
            await Assert.That((await upgraded.ReadRunAsync(run))!.Revision).IsEqualTo(saved.Revision);
            await Assert.That(await upgraded.CountIntentsAsync(run)).IsEqualTo(1L);
        }
        finally
        {
            await DropCarrierSchemasAsync(schema);
        }
    }
}
