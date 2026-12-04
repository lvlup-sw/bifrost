using Bifrost.Testing;

using Strategos.Durable.Allocation;
using Strategos.Durable.Workflow;
using Strategos.Execution;
using Strategos.Execution.Continuation;

namespace Strategos.Durable.Tests;

public sealed partial class WorkflowCoordinatorTests
{
    [Test]
    public async Task DurableOperatorRoutesCarryTheSharedProviderProtocol()
    {
        string pool = "parity-" + Guid.NewGuid().ToString("N");
        var compiled = Compile();
        var access = new FixturePoolSearchAccess { PhysicalPool = pool, Discovery = true };
        await using var fixture = await Fixture.StartAsync(service: compiled, physicalPool: pool, remoteAccess: access,
            poolSearchAccess: access, countAccess: new FixtureCountAccess(pool), allocationLimits: new AllocationLimits(4, 4),
            operatorParity: true);
        var start = DateTimeOffset.UtcNow.AddSeconds(-1);
        var window = Inputs(start.AddMinutes(5));
        var first = (await fixture.Coordinator.StartAsync(fixture.NewRun(), Json(1), window))!;
        var firstId = (await fixture.Dispatcher.AdmitAsync(new(first.Address))).Receipt!.WorkId;
        var last = (await fixture.Coordinator.StartAsync(fixture.NewRun(), Json(2), window))!;
        var lastId = (await fixture.Dispatcher.AdmitAsync(new(last.Address))).Receipt!.WorkId;
        await using var app = await StartProducerAdmissionAsync(compiled, fixture, CancellationToken.None);
        using var authorized = Connect("producer-fixture");
        using var denied = Connect("other-actor-fixture");
        await BifrostOperatorParity.CheckAsync(authorized, denied, ToWire(first).Job, first.Run.Tenant, pool, start, firstId,
            lastId, Guid.NewGuid(), 0);

        HttpClient Connect(string token) => new()
        {
            BaseAddress = new(app.Urls.Single()),
            DefaultRequestHeaders = { Authorization = new("Bearer", token) },
        };
    }

    private sealed class ParityAuthority : IRemoteWorkflowWorkStopAccess, IRemoteWorkflowActionAuditAccess
    {
        public ValueTask<bool> AllowsAsync(RemoteJobPrincipal principal, DispatchIntent intent, Guid decisionId, CancellationToken cancellationToken) =>
            ValueTask.FromResult(principal.TenantId == intent.Run.Tenant && principal.ActorId == "producer");

        public ValueTask<bool> AllowsAsync(RemoteJobPrincipal principal, DispatchIntent intent, Guid decisionId, string reason, CancellationToken ct) =>
            this.AllowsAsync(principal, intent, decisionId, ct);
    }
}
