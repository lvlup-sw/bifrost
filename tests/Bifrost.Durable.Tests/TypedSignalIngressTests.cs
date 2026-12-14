using System.Text.Json;

using Bifrost.Contracts;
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
