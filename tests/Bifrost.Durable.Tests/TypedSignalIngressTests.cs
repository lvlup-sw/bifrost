using System.Text.Json;
using System.Text.Json.Serialization;
using System.Text.Json.Serialization.Metadata;

using Bifrost.Builders;
using Bifrost.Contracts;
using Bifrost.Schema;
using Bifrost.Services;
using Bifrost.Durable.Workflow;
using Bifrost.Execution;
using Bifrost.Execution.Continuation;
using Bifrost.Services.Compilation;

using Microsoft.Extensions.DependencyInjection;

namespace Bifrost.Durable.Tests;

public sealed partial class WorkflowCoordinatorTests
{
    private static readonly WorkflowSignal<int> CapturedPayment = new("payment.captured", new(Schema, 1));

    private static DurableWorkflowRuns SignalClient(IServiceProvider services, CompiledService service, string tenant,
        AuthorizeRun? authorize = null)
    {
        var coordinator = services.GetRequiredService<DurableCoordinator>();
        var principal = new RemoteJobPrincipal { TenantId = tenant, ActorId = "payment-gateway" };
        var activations = services.GetRequiredService<WorkflowActivationCatalog>();
        var access = new WorkflowRunAccess(services.GetRequiredService<Marten.IDocumentStore>(),
            services.GetRequiredService<WorkflowTransactions>(), activations, principal,
            authorize ?? (static (actor, _, _, _) => ValueTask.FromResult(actor.ActorId == "payment-gateway")));
        var catalog = new WorkflowSignalCatalog(service, activations.Current);
        catalog.Add(CapturedPayment, JsonSerializerOptions.Web);
        catalog.Validate();
        var adapter = new DurableWorkflowSignalAdapter(coordinator, principal, new Dictionary<string, WorkflowSignalCatalog>
        {
            [activations.Current.Manifest.Identity] = catalog,
        });
        return new(new DurableWorkflowClient(coordinator, new ProducerPolicy(), principal, JsonSerializerOptions.Web),
            access, coordinator, JsonSerializerOptions.Web, signals: adapter);
    }

    [Test]
    public async Task TypedSignalRegistrationOrderIsStableAndOpaqueReadersFailPreflight()
    {
        var builder = Service.Create("two-signals");
        var pool = builder.Pool("logical");
        var schema = new Schema<int>(Schema);
        var job = builder.Job("settle", 1, schema, schema).In(pool).Handler("worker.settle");
        builder.Workflow("flow", 1, schema)
            .Signal("first", CapturedPayment.Name, schema, "ss.on-signal", ApplySleepSignalDelta, signaled: "second")
            .Signal("second", "payment.settled", schema, "ss.on-signal", ApplySleepSignalDelta, signaled: "done")
            .Dispatch("done", job, static d => d.Request("ss.req", ProjectSleepSignalRequest)
                .Deadline("ss.dl", SelectSleepSignalDeadline).OnSuccess("ss.add", ApplySleepSignalDelta));
        var service = ServiceCompiler.Compile(builder.Build()).Service!;
        var settled = new WorkflowSignal<int>("payment.settled", new(Schema, 1));
        var a = Deployment(service).AddSignal(CapturedPayment).AddSignal(settled);
        var b = Deployment(service).AddSignal(settled).AddSignal(CapturedPayment);
        var original = a.Compile(service, JsonSerializerOptions.Web).Activation.Manifest;
        await Assert.That(b.Compile(service, JsonSerializerOptions.Web).Activation.Manifest.Identity).IsEqualTo(original.Identity);
        await Assert.That(b.Compile(service, JsonSerializerOptions.Default).Activation.Manifest.Identity).IsNotEqualTo(original.Identity);
        var custom = new JsonSerializerOptions(JsonSerializerOptions.Web);
        custom.Converters.Add(new OpaqueSignalReader());
        await Assert.ThrowsAsync<InvalidOperationException>(() => Task.FromResult(a.Compile(service, custom)));
    }

    private sealed class OpaqueSignalReader : System.Text.Json.Serialization.JsonConverter<int>
    {
        public override int Read(ref Utf8JsonReader reader, Type typeToConvert, JsonSerializerOptions options) => reader.GetInt32() + 1;

        public override void Write(Utf8JsonWriter writer, int value, JsonSerializerOptions options) => writer.WriteNumberValue(value);
    }

    [Test]
    public async Task TypedSignalRetainedWaitUsesOnlyItsOriginalReaderAfterReplacement()
    {
        var service = CompileDurableSleepAndSignalWorkflow(true);
        var deployment = Deployment(service);
        var original = new WorkflowDeployment
        {
            Bindings = new FixtureBindings(service.Coordinator, customInvoke: InvokeSleepAndSignalBindings),
            Workers = deployment.Workers,
            Settings = deployment.Settings,
            Capabilities = [],
        }.AddSignal(CapturedPayment).Compile(service, JsonSerializerOptions.Web);
        var next = new WorkflowSignal<int>(CapturedPayment.Name, new(Schema, 2));
        var changed = Deployment(service).AddSignal(next).Compile(service, JsonSerializerOptions.Web);
        var schema = "p" + Guid.NewGuid().ToString("N");
        string tenant = Guid.NewGuid().ToString("N");
        WorkflowRunIdentity identity;
        try
        {
            await using (var old = await Fixture.StartAsync(service: service, providerSchema: schema,
                workerInference: original.Activation.Manifest.EffectiveSettings, customBindings: InvokeSleepAndSignalBindings))
            {
                await using var scope = old.OpenEffectScope();
                var admitted = (WorkflowStartResult<int>.Accepted)await RunClient(scope.ServiceProvider, tenant)
                    .StartAsync(RunHandle(service), 10, "start");
                var prepare = (await old.ReadVisitAsync(admitted.Receipt.FirstInvocation!.Value))!.Visit.Intent;
                identity = prepare.Run;
                await Assert.That(identity.ActivationId).IsEqualTo(original.Activation.Manifest.Identity);
                await old.Coordinator.ResumeAsync(await CompleteDispatchAsync(old, prepare, true, 1));
                await Assert.That((await old.ReadRunAsync(identity))!.NextNode).IsEqualTo("await-capture");
            }

            await using var fresh = await Fixture.StartAsync(service: service, providerSchema: schema,
                workerInference: changed.Activation.Manifest.EffectiveSettings, retained: original.Activation,
                customBindings: InvokeSleepAndSignalBindings);
            var principal = new RemoteJobPrincipal { TenantId = tenant, ActorId = "webhook" };
            var map = new Dictionary<string, WorkflowSignalCatalog> { [identity.ActivationId!] = changed.Signals };
            var swapped = new DurableWorkflowSignalAdapter(fresh.Coordinator, principal, map);
            map[identity.ActivationId!] = original.Signals;
            await Assert.ThrowsAsync<NotSupportedException>(() =>
                swapped.SendAsync(identity, next, 4, "payment", default).AsTask());
            var adapter = new DurableWorkflowSignalAdapter(fresh.Coordinator, principal, map);
            await Assert.That(await adapter.SendAsync(identity, next, 4, "payment", default)).IsEqualTo(WorkflowSignalDisposition.Conflict);
            var delivery = WorkflowBufferedSignalDocument.Key(identity, next.Name, "payment");
            await Assert.That(await LoadDocumentAsync<WorkflowBufferedSignalDocument>(fresh, delivery)).IsNull();
            await Assert.That(await adapter.SendAsync(identity, CapturedPayment, 4, "payment", default))
                .IsEqualTo(WorkflowSignalDisposition.Consumed);
            await Assert.That((await fresh.ReadRunAsync(identity))!.State.GetInt32()).IsEqualTo(15);
        }
        finally
        {
            await DropCarrierSchemasAsync(schema);
        }
    }

    [Test]
    public async Task TypedSignalRetainedLegacyManifestRequiresIndependentReaderEvidence()
    {
        var service = CompileDurableSleepAndSignalWorkflow(true);
        var deployment = Deployment(service);
        var legacy = ActivationManifest.Create(service.Coordinator, service.Worker, deployment.Bindings.ArtifactDigest,
            deployment.Bindings.Bindings, deployment.Bindings.Readers, deployment.Workers, deployment.Settings);
        var proof = deployment.AddSignal(CapturedPayment).Compile(service, JsonSerializerOptions.Web).Activation.Manifest.Identity;
        WorkflowDeployment Retained(int version) => new WorkflowDeployment
        {
            Bindings = deployment.Bindings,
            Workers = deployment.Workers,
            Settings = deployment.Settings,
            Capabilities = [],
            RetainedSignalProof = proof,
        }.AddSignal(new WorkflowSignal<int>(CapturedPayment.Name, new(Schema, version)));
        await Assert.ThrowsAsync<InvalidOperationException>(() =>
            Task.FromResult(Retained(1).Compile(service, JsonSerializerOptions.Web)));
        await Assert.ThrowsAsync<InvalidOperationException>(() =>
            Task.FromResult(Retained(2).Compile(service, JsonSerializerOptions.Web, retained: true)));
        var verified = Retained(1).Compile(service, JsonSerializerOptions.Web, retained: true);
        await Assert.That(verified.Activation.Manifest.Identity).IsEqualTo(legacy.Identity);
    }

    private sealed record SignalEnvelope<T>(T Value, SignalEnvelope<T>? Next);

    private sealed record RenamedSignalEnvelope<T>(RenamedSignalEnvelope<T>? Next, T Value);

    [Test]
    public Task TypedSignalRetainedProofRejectsScalarSubstitution() =>
        AssertSignalSubstitutionRejectedAsync<int, string>(JsonSerializerOptions.Web, JsonSerializerOptions.Web);

    [Test]
    public Task TypedSignalRetainedProofRejectsNestedSubstitution() =>
        AssertSignalSubstitutionRejectedAsync<SignalEnvelope<Dictionary<string, int[]>>, SignalEnvelope<Dictionary<string, long[]>>>(
            JsonSerializerOptions.Web, JsonSerializerOptions.Web);

    private sealed record DefaultOne(int Value = 1);

    private sealed record DefaultTwo(int Value = 2);

    [Test]
    public async Task TypedSignalRetainedProofRejectsChangedConstructorDefault()
    {
        var options = JsonSerializerOptions.Web;
        await Assert.That(JsonSerializer.Deserialize<DefaultOne>("{}", options)!.Value).IsEqualTo(1);
        await Assert.That(JsonSerializer.Deserialize<DefaultTwo>("{}", options)!.Value).IsEqualTo(2);
        await AssertSignalSubstitutionRejectedAsync<DefaultOne, DefaultTwo>(options, options);
    }

    [Test]
    public async Task TypedSignalRetainedProofBindsDuplicateAndOrderingSemantics()
    {
        var options = JsonSerializerOptions.Web;
        const string payload = "[2,2,1]";
        await Assert.That(JsonSerializer.Deserialize<int[]>(payload, options)!.Length).IsEqualTo(3);
        await Assert.That(JsonSerializer.Deserialize<HashSet<int>>(payload, options)!.Count).IsEqualTo(2);
        await Assert.That(JsonSerializer.Deserialize<Stack<int>>(payload, options)!.Peek()).IsEqualTo(1);
        await AssertSignalSubstitutionRejectedAsync<int[], HashSet<int>>(options, options);
        await AssertSignalSubstitutionRejectedAsync<int[], Stack<int>>(options, options);
        await AssertSignalSubstitutionRejectedAsync<SignalEnvelope<HashSet<int>>, SignalEnvelope<SortedSet<int>>>(options, options);
        var service = CompileDurableSleepAndSignalWorkflow(true);
        var sequence = CompileSignalManifest<int[]>(service, options);
        await Assert.That(CompileSignalManifest<List<int>>(service, options).Identity).IsEqualTo(sequence.Identity);
    }

    [Test]
    public async Task TypedSignalRefusesUnknownCollectionSemantics()
    {
        var service = CompileDurableSleepAndSignalWorkflow(true);
        await Assert.That(() => CompileSignalManifest<System.Collections.Concurrent.ConcurrentBag<int>>(service, JsonSerializerOptions.Web))
            .Throws<InvalidOperationException>();
    }

    [Test]
    public async Task TypedSignalRecursiveShapeIgnoresClrNamesAndDeclarationOrder()
    {
        var service = CompileDurableSleepAndSignalWorkflow(true);
        var first = CompileSignalManifest<SignalEnvelope<int>>(service, JsonSerializerOptions.Web);
        var renamed = CompileSignalManifest<RenamedSignalEnvelope<int>>(service, JsonSerializerOptions.Web);
        var fresh = CompileSignalManifest<SignalEnvelope<int>>(service, new JsonSerializerOptions(JsonSerializerOptions.Web));
        await Assert.That(renamed.Identity).IsEqualTo(first.Identity);
        await Assert.That(fresh.Identity).IsEqualTo(first.Identity);
        await Assert.That(first.CanonicalJson.Contains(nameof(SignalEnvelope<int>), StringComparison.Ordinal)).IsFalse();
    }

    [Test]
    public async Task TypedSignalRetainedProofBindsUnionCasesAndTheirOptions()
    {
        var original = DecisionReader();
        await AssertSignalSubstitutionRejectedAsync<ParityPayment, ParityPayment>(original, DecisionReader(tag: "other"));
        await AssertSignalSubstitutionRejectedAsync<ParityPayment, ParityPayment>(original, DecisionReader(schema: "other.v1"));
        await AssertSignalSubstitutionRejectedAsync<ParityPayment, ParityPayment>(original, DecisionReader(requireParameters: true));
        var service = CompileDurableSleepAndSignalWorkflow(true);
        await AssertSignalSubstitutionRejectedAsync<SignalEnvelope<ParityPayment>, SignalEnvelope<ParityPayment>>(
            original, DecisionReader(schema: "other.v1"));
        var first = CompileSignalManifest<ParityPayment>(service, original);
        var reordered = CompileSignalManifest<ParityPayment>(service, DecisionReader(reverse: true));
        await Assert.That(reordered.Identity).IsEqualTo(first.Identity);
    }

    private static JsonSerializerOptions DecisionReader(string tag = "approved", string schema = "approved.v1",
        bool requireParameters = false, bool reverse = false)
    {
        var cases = new JsonSerializerOptions(JsonSerializerOptions.Default)
        {
            UnmappedMemberHandling = JsonUnmappedMemberHandling.Disallow,
            RespectRequiredConstructorParameters = requireParameters,
        };
        cases.MakeReadOnly();
        var options = new JsonSerializerOptions(JsonSerializerOptions.Web);
        options.Converters.Add(new SignalDecisionConverter(tag, schema, cases, reverse));
        options.MakeReadOnly();
        return options;
    }

    private sealed class SignalDecisionConverter : WorkflowUnionConverter<ParityPayment>
    {
        internal SignalDecisionConverter(string tag, string schema, JsonSerializerOptions options, bool reverse)
            : base(static payment => payment.Value, Cases(tag, schema, options, reverse)) { }

        private static Case[] Cases(string tag, string schema, JsonSerializerOptions options, bool reverse)
        {
            var approved = Define(tag, schema, (JsonTypeInfo<ParityAuthorization>)options.GetTypeInfo(typeof(ParityAuthorization)),
                static value => new ParityPayment(value), static _ => true);
            var declined = Define("declined", "declined.v1", ParityJson.Default.ParityDecline,
                static value => new ParityPayment(value), static _ => true);
            return reverse ? [declined, approved] : [approved, declined];
        }
    }

    private static async Task AssertSignalSubstitutionRejectedAsync<TOriginal, TReplacement>(
        JsonSerializerOptions original, JsonSerializerOptions replacement)
    {
        var service = CompileDurableSleepAndSignalWorkflow(true);
        var proof = CompileSignalManifest<TOriginal>(service, original).Identity;
        var changed = CompileSignalManifest<TReplacement>(service, replacement);
        await Assert.That(changed.Identity).IsNotEqualTo(proof);
        await Assert.That(() => CompileSignalManifest<TReplacement>(service, replacement, proof))
            .Throws<InvalidOperationException>();
    }

    private static ActivationManifest CompileSignalManifest<T>(CompiledService service, JsonSerializerOptions options,
        string? proof = null)
    {
        var deployment = Deployment(service);
        return new WorkflowDeployment
        {
            Bindings = deployment.Bindings,
            Workers = deployment.Workers,
            Settings = deployment.Settings,
            Capabilities = [],
            RetainedSignalProof = proof,
        }.AddSignal(new WorkflowSignal<T>(CapturedPayment.Name, new(Schema, 1)))
            .Compile(service, options, retained: proof is not null).Activation.Manifest;
    }

    [Test]
    public async Task TypedSignalVersionChangesTheActivationBeforeAdmission()
    {
        var service = CompileDurableSleepAndSignalWorkflow(includeSignal: true);
        var original = Deployment(service).AddSignal(CapturedPayment).Compile(service, JsonSerializerOptions.Web);
        var changed = Deployment(service).AddSignal(new WorkflowSignal<int>(CapturedPayment.Name, new(Schema, 2)))
            .Compile(service, JsonSerializerOptions.Web);
        await Assert.That(changed.Activation.Manifest.GraphDigest).IsEqualTo(original.Activation.Manifest.GraphDigest);
        await Assert.That(changed.Activation.Manifest.Identity).IsNotEqualTo(original.Activation.Manifest.Identity);
        await Assert.That(() => original.Signals.Add(new WorkflowSignal<int>("late", new(Schema, 1)), JsonSerializerOptions.Web))
            .Throws<InvalidOperationException>();
    }

    [Test]
    public async Task TypedSignalIngressBuffersOneAuthorizedDeliveryAndRejectsChangedMetadata()
    {
        var service = CompileDurableSleepAndSignalWorkflow(includeSignal: true);
        await using var fixture = await Fixture.StartAsync(service: service, customBindings: InvokeSleepAndSignalBindings);
        await using var scope = fixture.OpenEffectScope();
        string tenant = Guid.NewGuid().ToString("N");
        bool allowed = false;
        var client = SignalClient(scope.ServiceProvider, service, tenant,
            (_, _, action, _) => ValueTask.FromResult(action != RunOperation.Signal || allowed));
        var handle = RunHandle(service);
        var accepted = (WorkflowStartResult<int>.Accepted)await client.StartAsync(handle, 10, "key");
        var run = accepted.Run;
        var intent = (await fixture.ReadVisitAsync(accepted.Receipt.FirstInvocation!.Value))!.Visit.Intent;
        var delivery = WorkflowBufferedSignalDocument.Key(intent.Run, CapturedPayment.Name, "payment-1");
        await Assert.ThrowsAsync<UnauthorizedAccessException>(() => run.SignalAsync(CapturedPayment, 25, "payment-1").AsTask());
        await Assert.That(await SignalClient(scope.ServiceProvider, service, "outside").GetRunAsync(handle, run.Id)).IsNull();
        allowed = true;
        await Assert.That(await run.SignalAsync(new WorkflowSignal<int>(CapturedPayment.Name, new(Schema, 2)), 25, "payment-1"))
            .IsEqualTo(WorkflowSignalDisposition.Conflict);
        await Assert.That(await run.SignalAsync(new WorkflowSignal<int>(CapturedPayment.Name, new("other", 1)), 25, "payment-1"))
            .IsEqualTo(WorkflowSignalDisposition.Conflict);
        await Assert.That(await run.SignalAsync(new WorkflowSignal<string>(CapturedPayment.Name, new(Schema, 1)), "25", "payment-1"))
            .IsEqualTo(WorkflowSignalDisposition.Conflict);
        await Assert.That(await LoadDocumentAsync<WorkflowBufferedSignalDocument>(fixture, delivery)).IsNull();

        await Assert.That(await run.SignalAsync(CapturedPayment, 25, "payment-1")).IsEqualTo(WorkflowSignalDisposition.Buffered);
        var entry = await LoadDocumentAsync<WorkflowBufferedSignalDocument>(fixture, delivery);
        await Assert.That(entry!.Actor).IsEqualTo("payment-gateway");
        allowed = false;
        await Assert.ThrowsAsync<UnauthorizedAccessException>(() => run.SignalAsync(CapturedPayment, 25, "payment-1").AsTask());
        allowed = true;
        await Assert.That(await run.SignalAsync(CapturedPayment, 25, "payment-1")).IsEqualTo(WorkflowSignalDisposition.Duplicate);
        await Assert.That(await run.SignalAsync(CapturedPayment, 26, "payment-1")).IsEqualTo(WorkflowSignalDisposition.Conflict);

        var resumed = await fixture.Coordinator.ResumeAsync(await CompleteDispatchAsync(fixture, intent, true, 5));
        await Assert.That(resumed.Mutation!.NextIntent!.Node).IsEqualTo("settle");
        await Assert.That((await run.GetSnapshotAsync()).State).IsEqualTo(40);
        var reconnected = await client.GetRunAsync(handle, run.Id);
        await Assert.That(await reconnected!.SignalAsync(CapturedPayment, 25, "payment-1")).IsEqualTo(WorkflowSignalDisposition.Duplicate);
        await Assert.That((await reconnected.GetSnapshotAsync()).State).IsEqualTo(40);
    }

    [Test]
    [Arguments(true)]
    [Arguments(false)]
    public async Task TypedSignalIngressPreservesTheWinnerWhenDeliveryRacesExpiry(bool signalFirst)
    {
        var service = CompileDurableSleepAndSignalWorkflow(includeSignal: true);
        await using var fixture = await Fixture.StartAsync(service: service, customBindings: InvokeSleepAndSignalBindings);
        await using var scope = fixture.OpenEffectScope();
        var client = SignalClient(scope.ServiceProvider, service, Guid.NewGuid().ToString("N"));
        var accepted = (WorkflowStartResult<int>.Accepted)await client.StartAsync(RunHandle(service), 4, "key");
        var run = accepted.Run;
        var intent = (await fixture.ReadVisitAsync(accepted.Receipt.FirstInvocation!.Value))!.Visit.Intent;
        await fixture.Coordinator.ResumeAsync(await CompleteDispatchAsync(fixture, intent, true, 6));
        var waiting = (await fixture.ReadRunAsync(intent.Run))!;
        var ticket = (await ReadSignalCursorAsync(fixture, waiting.CursorId!.Value))!;
        var wake = new DurableSignalTimeout(waiting.Run, ticket.Id, ticket.WakeToken!.Value);
        if (signalFirst)
        {
            fixture.Fault.Cut(ExecutionTransaction.Resume, "signal-delivery");
            await Assert.ThrowsAsync<FixtureFault>(() => run.SignalAsync(CapturedPayment, 50, "live").AsTask());
            await Assert.That((await ReadSignalCursorAsync(fixture, ticket.Id))!.Outcome).IsNull();
            await Assert.That(await run.SignalAsync(CapturedPayment, 50, "live")).IsEqualTo(WorkflowSignalDisposition.Consumed);
            var replay = await fixture.Coordinator.ExpireSignalAsync(wake);
            await Assert.That(replay.Receipt!.Outcome).IsEqualTo(DurableSignalOutcome.Signaled);
            await Assert.That(replay.Receipt.Actor).IsEqualTo("payment-gateway");
            await Assert.That(await run.SignalAsync(CapturedPayment, 50, "live")).IsEqualTo(WorkflowSignalDisposition.Duplicate);
            await Assert.That((await run.GetSnapshotAsync()).State).IsEqualTo(60);
        }
        else
        {
            await StoreDocumentAsync(fixture, ticket with { Deadline = ticket.OpenedAt - TimeSpan.FromMinutes(1) });
            var expired = await fixture.Coordinator.ExpireSignalAsync(wake);
            await Assert.That(expired.Receipt!.Outcome).IsEqualTo(DurableSignalOutcome.TimedOut);
            await Assert.That(await run.SignalAsync(CapturedPayment, 50, "live")).IsEqualTo(WorkflowSignalDisposition.Ignored);
            await Assert.That((await run.GetSnapshotAsync()).State).IsEqualTo(-10);
            var delivery = WorkflowBufferedSignalDocument.Key(intent.Run, CapturedPayment.Name, "live");
            await Assert.That(await LoadDocumentAsync<WorkflowBufferedSignalDocument>(fixture, delivery)).IsNull();
        }
    }

    [Test]
    public async Task TypedSignalIngressRequiresThePinnedCatalogAndMatchingTenant()
    {
        var service = CompileDurableSleepAndSignalWorkflow(includeSignal: true);
        await using var fixture = await Fixture.StartAsync(service: service, customBindings: InvokeSleepAndSignalBindings);
        await using var scope = fixture.OpenEffectScope();
        string tenant = Guid.NewGuid().ToString("N");
        var principal = new RemoteJobPrincipal { TenantId = tenant, ActorId = "payment-gateway" };
        var client = SignalClient(scope.ServiceProvider, service, tenant);
        var accepted = (WorkflowStartResult<int>.Accepted)await client.StartAsync(RunHandle(service), 1, "key");
        var intent = (await fixture.ReadVisitAsync(accepted.Receipt.FirstInvocation!.Value))!.Visit.Intent;
        var identity = intent.Run;
        var catalog = new WorkflowSignalCatalog(service, new object());
        catalog.Add(CapturedPayment, JsonSerializerOptions.Web);
        var readers = new Dictionary<string, WorkflowSignalCatalog> { [identity.ActivationId!] = catalog };
        var adapter = new DurableWorkflowSignalAdapter(fixture.Coordinator, principal, readers);
        var outsider = new DurableWorkflowSignalAdapter(fixture.Coordinator, principal with { TenantId = "other" }, readers);
        await Assert.ThrowsAsync<UnauthorizedAccessException>(() =>
            outsider.SendAsync(identity, CapturedPayment, 1, "payment", default).AsTask());
        await Assert.ThrowsAsync<NotSupportedException>(() =>
            adapter.SendAsync(identity with { ActivationId = "unregistered" }, CapturedPayment, 1, "payment", default).AsTask());
        await Assert.ThrowsAsync<NotSupportedException>(() =>
            adapter.SendAsync(identity with { GraphDigest = "mismatch" }, CapturedPayment, 1, "payment", default).AsTask());
        var delivery = WorkflowBufferedSignalDocument.Key(identity, CapturedPayment.Name, "payment");
        await Assert.That(await LoadDocumentAsync<WorkflowBufferedSignalDocument>(fixture, delivery)).IsNull();
    }

    [Test]
    public async Task TypedSignalIngressDoesNotRetargetSupersededRuns()
    {
        var service = CompileDurableSleepAndSignalWorkflow(includeSignal: true);
        await using var fixture = await Fixture.StartAsync(service: service, customBindings: InvokeSleepAndSignalBindings);
        await using var scope = fixture.OpenEffectScope();
        string tenant = Guid.NewGuid().ToString("N");
        var client = SignalClient(scope.ServiceProvider, service, tenant);
        var handle = RunHandle(service);
        var original = (WorkflowStartResult<int>.Accepted)await client.StartAsync(handle, 1, "head-a");
        var successor = (WorkflowStartResult<int>.Accepted)await client.StartAsync(handle, 2, "head-b");
        var stale = await client.GetRunAsync(handle, original.Run.Id);
        await Assert.That(await stale!.SignalAsync(CapturedPayment, 50, "live")).IsEqualTo(WorkflowSignalDisposition.Ignored);
        var intent = (await fixture.ReadVisitAsync(original.Receipt.FirstInvocation!.Value))!.Visit.Intent;
        var delivery = WorkflowBufferedSignalDocument.Key(intent.Run, CapturedPayment.Name, "live");
        await Assert.That(await LoadDocumentAsync<WorkflowBufferedSignalDocument>(fixture, delivery)).IsNull();
        await Assert.That(await successor.Run.SignalAsync(CapturedPayment, 50, "live")).IsEqualTo(WorkflowSignalDisposition.Buffered);
        await Assert.That((await successor.Run.GetSnapshotAsync()).State).IsEqualTo(2);
    }
}
