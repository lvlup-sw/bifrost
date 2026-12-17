using System.Security.Cryptography;
using Bifrost.Client;
using Bifrost.Contracts.Generated;
using Bifrost.Durable.Workflow.Supervisor;
using Bifrost.Server;
using Marten;

namespace Bifrost.Durable.Tests;

public sealed partial class WorkflowCoordinatorTests
{
    [Test]
    [Property("Consumer", "250")]
    public async Task ThrottlingIsTenantScoped()
    {
        var token = CancellationToken.None;
        await using var fixture = await StartMeteredAsync(new() { MaximumConcurrent = 2, Burst = 1, StartsPerSecond = 0.001m });
        var first = await ReserveLaunchAsync(fixture, token);
        var grants = fixture.Supervisor.Operations;
        await grants.AcquireAsync(first, token);
        var waiting = await grants.AcquireAsync(first with { Step = "next" }, token);
        await Assert.That(waiting.Wait).IsNotNull();
        var store = new OperationsStore(fixture.Database, fixture.Documents.Options.DatabaseSchemaName, RandomNumberGenerator.GetBytes(32));
        await using var own = await OperationsHostAsync(store, first.Claim.Address.Tenant);
        await using var foreign = await OperationsHostAsync(store, "other");
        using var local = new HttpClient { BaseAddress = new Uri(own.Urls.Single()) };
        using var remote = new HttpClient { BaseAddress = new Uri(foreign.Urls.Single()) };
        var query = new OperationsQueryV1 { View = "Provider", Key = "provider" };
        var rate = await new BifrostClient(local).ObserveAsync(query);
        await Assert.That(rate.Reason).IsEqualTo("Rate");
        await Assert.That(rate.Pending).IsEqualTo(1);
        var refill = DateTimeOffset.Parse(rate.EligibleAt!, System.Globalization.CultureInfo.InvariantCulture);
        await Assert.That((refill - waiting.Wait!.At).Duration()).IsLessThan(TimeSpan.FromMilliseconds(1));
        var other = new BifrostClient(remote);
        var unknown = await other.ObserveAsync(query with { Key = "missing" });
        var hidden = await other.ObserveAsync(query);
        await Assert.That(hidden with { ObservedAt = unknown.ObservedAt }).IsEqualTo(unknown);
        await Assert.That(hidden.Status).IsEqualTo("Unknown");
    }

    [Test]
    [Property("Consumer", "269")]
    public async Task ProviderReasonsAreDistinct()
    {
        var token = CancellationToken.None;
        var service = Compile(terminalFirst: true, supervisedRetry: true, operations: ["supplier"]);
        await using var fixture = await Fixture.StartAsync(service: service, effects: true, effectPlan: new EffectFreeReentryPlan(),
            supervisedLimits: NewSupervisorLimits() with { CpuSlots = 2, ProviderPermits = 2, SpendLimit = 16 },
            allocationLimits: new() { Pool = 2, PerTenant = 2 },
            configureRoute: route => MeteredRoute(service, route, new() { MaximumConcurrent = 1, Burst = 2, StartsPerSecond = 0.001m },
                input => input == 3 ? "other" : "stripe", "stripe"),
            operationPolicy: EffectFreeReentryPlan.Policy, inProcessWorker: (input, _, _) => ValueTask.FromResult(input));
        var stripe = await ReserveLaunchAsync(fixture, token);
        var intent = (await fixture.Coordinator.StartAsync(fixture.NewRun(), Json(3), Inputs(DateTimeOffset.UtcNow.AddMinutes(5))))!;
        var work = await fixture.WaitForAsync("second supplier", async () => (await fixture.ReadVisitAsync(intent.InvocationId))?.Visit.WorkId);
        var claim = (await fixture.Supervisor.ClaimAsync(intent.Address, work, token))!;
        var operations = fixture.Supervisor.Operations;
        var gpt = new OperationCall(claim, (await operations.BeginAsync(claim, token)).Launch!.Request, "supplier", "prompt", Schema);
        await operations.AcquireAsync(stripe, token);
        await operations.AcquireAsync(stripe with { Step = "payment" }, token);
        for (int i = 0; i < 2; i++)
        {
            var send = gpt with { Step = $"prompt-{i}" };
            var granted = await operations.AcquireAsync(send, token);
            await operations.DispatchAsync(send, granted.Grant, token);
            await operations.CompleteAsync(send, granted.Grant, Json(42), token);
        }

        await operations.AcquireAsync(gpt, token);
        var store = new OperationsStore(fixture.Database, fixture.Documents.Options.DatabaseSchemaName, RandomNumberGenerator.GetBytes(32));
        await using var api = await OperationsHostAsync(store, claim.Address.Tenant);
        using var http = new HttpClient { BaseAddress = new Uri(api.Urls.Single()) };
        var reader = new BifrostClient(http);
        var capped = await reader.ObserveAsync(new() { View = "Provider", Key = "stripe" });
        var limited = await reader.ObserveAsync(new() { View = "Provider", Key = "other" });
        await Assert.That(capped.Active).IsEqualTo(1);
        await Assert.That(capped.Blocked).IsEqualTo(1);
        await Assert.That(capped.Reason).IsEqualTo("Concurrency");
        await Assert.That(capped.EligibleAt).IsNull();
        await Assert.That(limited.Active).IsEqualTo(0);
        await Assert.That(limited.Pending).IsEqualTo(1);
        await Assert.That(limited.Reason).IsEqualTo("Rate");
        await Assert.That(limited.EligibleAt).IsNotNull();
    }

    [Test]
    [Property("Consumer", "270")]
    public async Task EndpointsShareOneBudget()
    {
        var token = CancellationToken.None;
        await using var fixture = await StartMeteredAsync(new() { MaximumConcurrent = 3, Burst = 3, StartsPerSecond = 0.001m });
        var launch = await ReserveLaunchAsync(fixture, token);
        var operations = fixture.Supervisor.Operations;
        var destinations = EventRoute.Match("invoice.created", [
            new("billing", "invoice.created"), new("audit", "invoice.created"),
            new("report", "invoice.*"), new("audit", "invoice.*"), new("other", "receipt.*")]);
        await Assert.That(destinations.Count).IsEqualTo(3);
        foreach (var target in destinations)
        {
            var call = launch with { Step = target };
            var grant = await operations.AcquireAsync(call, token);
            await Assert.That(grant.Grant).IsNotEqualTo(Guid.Empty);
            await Assert.That((await operations.AcquireAsync(call, token)).Grant).IsEqualTo(grant.Grant);
        }

        var refused = await operations.AcquireAsync(launch with { Step = "fourth" }, token);
        await Assert.That(refused.Wait!.Reason).IsEqualTo("operation-rate");
        var store = new OperationsStore(fixture.Database, fixture.Documents.Options.DatabaseSchemaName, RandomNumberGenerator.GetBytes(32));
        await using var api = await OperationsHostAsync(store, launch.Claim.Address.Tenant);
        using var http = new HttpClient { BaseAddress = new Uri(api.Urls.Single()) };
        var state = await new BifrostClient(http).ObserveAsync(new() { View = "Provider", Key = "provider" });
        await Assert.That(state.Active).IsEqualTo(3);
        await Assert.That(state.Targets!.Sum(x => x.Count)).IsEqualTo(3);
        await Assert.That(state.Targets!.Where(x => x.Count == 1).Select(x => x.Target).ToArray()).IsEquivalentTo(destinations.ToArray());
        await using var documents = fixture.Documents.QuerySession();
        var bucket = await documents.LoadAsync<WorkflowDependencyBucket>("provider");
        await Assert.That(bucket!.Tokens).IsLessThan(1m);
        await Assert.That(await documents.Query<WorkflowOperation>().CountAsync(x => x.Holding)).IsEqualTo(3);
    }
}
