using Bifrost.Contracts;

using Bifrost.Durable.Allocation;
using Bifrost.Durable.Workflow;
using Bifrost.Execution;
using Bifrost.Execution.Continuation;

namespace Bifrost.Durable.Tests;

public sealed partial class WorkflowCoordinatorTests
{
    [Test]
    public async Task PoolWorkSearchRequiresItsOwnGrantAndCurrentVisibleRetainedVisits()
    {
        var access = new FixturePoolSearchAccess();
        await using var fixture = await Fixture.StartAsync(remoteAccess: access, poolSearchAccess: access,
            allocationLimits: new AllocationLimits { Pool = 12, PerTenant = 12, ReceiptRetention = TimeSpan.FromMicroseconds(1) });
        var firstRun = fixture.NewRun();
        var principal = new RemoteJobPrincipal { TenantId = firstRun.Tenant, ActorId = "producer" };
        var from = DateTimeOffset.UtcNow.AddMinutes(-1);
        var first = await AdmitAsync(firstRun);
        var hidden = await AdmitAsync(fixture.NewRun());
        var recent = await AdmitAsync(fixture.NewRun());
        var foreign = await AdmitAsync(fixture.NewRun("foreign-tenant"));
        var job = ToWire(recent.Intent).Job;
        var pool = ((await fixture.ReadVisitAsync(recent.Intent.InvocationId)) ?? throw new InvalidOperationException("Expected non-null value.")).Route.Pool;
        access.PhysicalPool = pool;
        access.Hidden = hidden.Intent.InvocationId;
        var query = new WorkflowPoolWorkSearchQuery(job, pool, from, DateTimeOffset.UtcNow.AddMinutes(1), Limit: 1);
        var search = fixture.RemotePoolWorkSearch ?? throw new InvalidOperationException("Expected non-null value.");
        await Assert.That(fixture.RemoteWorkSearch).IsNull();
        await Assert.That(await fixture.RemoteStatusByWorkId.FindStatusByWorkIdAsync(principal, job, recent.Receipt.WorkId)).IsNotNull();
        await Assert.That(await search.SearchAsync(principal, query)).IsNull();

        access.Discovery = true;
        var claim = (await fixture.ClaimAsync(firstRun.Tenant, recent.Receipt.WorkId)) ?? throw new InvalidOperationException("Expected non-null value.");
        var settled = await fixture.Writer.CompleteAsync(recent.Intent.Address, recent.Receipt.WorkId, claim.LeaseId,
            new(AllocationOutcomeKind.Succeeded), new(Schema, Json(7)));
        await Assert.That(settled.Status).IsEqualTo(OutcomeStatus.Applied);

        await Assert.That(((await search.SearchAsync(principal, query with { WorkClass = WorkflowWorkClass.Batch })) ?? throw new InvalidOperationException("Expected non-null value.")).Items).IsEmpty();
        var firstPage = TestValue.Required(await search.SearchAsync(principal, query));
        await Assert.That(firstPage.Items.Single().Receipt.WorkId).IsEqualTo(recent.Receipt.WorkId.ToString("N"));
        await Assert.That(firstPage.Items.Single().State).IsEqualTo(JobStateV1.Succeeded);
        await Assert.That(firstPage.Next).IsNotNull();
        var next = query with { Cursor = firstPage.Next };
        var secondPage = (await search.SearchAsync(principal, next)) ?? throw new InvalidOperationException("Expected non-null value.");
        await Assert.That(secondPage.Items.Single().Receipt.WorkId).IsEqualTo(first.Receipt.WorkId.ToString("N"));
        await Assert.That(secondPage.Next).IsNull();
        var preciseWindow = (await search.SearchAsync(principal, query with
        {
            AdmittedFrom = first.Receipt.AdmittedAt,
            AdmittedBefore = first.Receipt.AdmittedAt.AddTicks(1),
        })) ?? throw new InvalidOperationException("Expected non-null value.");
        await Assert.That(preciseWindow.Items.Single().Receipt.WorkId).IsEqualTo(first.Receipt.WorkId.ToString("N"));
        var month = (await search.SearchAsync(principal, query with { AdmittedFrom = from.AddDays(-30), Limit = 2 })) ?? throw new InvalidOperationException("Expected non-null value.");
        await Assert.That(month.Items.Select(item => item.Receipt.WorkId)).IsEquivalentTo(
            [recent.Receipt.WorkId.ToString("N"), first.Receipt.WorkId.ToString("N")]);
        await Assert.That(async () => await search.SearchAsync(principal, query with { AdmittedFrom = from.AddDays(-31) }))
            .Throws<ArgumentException>();
        var foreignPage = (await search.SearchAsync(principal with { TenantId = "foreign-tenant" }, query)) ?? throw new InvalidOperationException("Expected non-null value.");
        await Assert.That(foreignPage.Items.Single().Receipt.WorkId).IsEqualTo(foreign.Receipt.WorkId.ToString("N"));
        await Assert.That(foreignPage.Next).IsNull();
        await Assert.That(((await search.SearchAsync(principal, query with { State = JobStateV1.Succeeded })) ?? throw new InvalidOperationException("Expected non-null value.")).Next).IsNull();

        await Assert.That(await search.SearchAsync(principal with { ActorId = "different-actor" }, next)).IsNull();
        await Assert.That(await search.SearchAsync(principal with { TenantId = "foreign-tenant" }, next)).IsNull();
        await Assert.That(await search.SearchAsync(principal, next with { Limit = 2 })).IsNull();
        await Assert.That(await search.SearchAsync(principal, next with { State = JobStateV1.Succeeded })).IsNull();
        await Assert.That(await search.SearchAsync(principal, next with { AdmittedFrom = from.AddSeconds(1) })).IsNull();
        await Assert.That(await search.SearchAsync(principal, next with { PhysicalPool = "another-pool" })).IsNull();
        await Assert.That(((await search.SearchAsync(principal, query with { Job = job with { Version = job.Version + 1 } })) ?? throw new InvalidOperationException("Expected non-null value.")).Items).IsEmpty();
        await Assert.That(((await search.SearchAsync(principal, query with { Job = job with { Job = "other-job" } })) ?? throw new InvalidOperationException("Expected non-null value.")).Items).IsEmpty();

        access.PhysicalPool = "another-pool";
        await Assert.That(((await search.SearchAsync(principal, query with { PhysicalPool = access.PhysicalPool })) ?? throw new InvalidOperationException("Expected non-null value.")).Items).IsEmpty();
        await Assert.That(await search.SearchAsync(principal, query)).IsNull();
        access.PhysicalPool = pool;
        access.Hidden = recent.Intent.InvocationId;
        await Assert.That(await search.SearchAsync(principal, next)).IsNull();
        access.Hidden = hidden.Intent.InvocationId;
        access.Discovery = false;
        await Assert.That(await search.SearchAsync(principal, next)).IsNull();
        access.Discovery = true;
        await Assert.That(await fixture.PruneReceiptAsync(firstRun.Tenant, recent.Receipt.WorkId)).IsTrue();
        await Assert.That(await search.SearchAsync(principal, next)).IsNull();
        await Assert.That(TestValue.Required(await search.SearchAsync(principal, query)).Items.Single().Receipt.WorkId)
            .IsEqualTo(first.Receipt.WorkId.ToString("N"));

        var seeded = await SeedUnlinkedPoolSearchReceiptsAsync(fixture, firstRun, pool, from.AddSeconds(1));
        await Assert.That(seeded).IsEqualTo(513L);
        var bounded = TestValue.Required(await search.SearchAsync(principal, query));
        await Assert.That(bounded.WindowTooBroad).IsTrue();
        await Assert.That(bounded.Items).IsEmpty();
        await Assert.That(bounded.Next).IsNull();
        var narrower = (await search.SearchAsync(principal, query with { AdmittedFrom = first.Receipt.AdmittedAt.AddSeconds(-1) })) ?? throw new InvalidOperationException("Expected non-null value.");
        await Assert.That(narrower.WindowTooBroad).IsFalse();
        await Assert.That(narrower.Items.Single().Receipt.WorkId).IsEqualTo(first.Receipt.WorkId.ToString("N"));

        async Task<(DispatchIntent Intent, AllocationReceipt Receipt)> AdmitAsync(WorkflowRunIdentity run)
        {
            var intent = (await fixture.StageDispatchAsync(run, Json(0), Inputs(DateTimeOffset.UtcNow.AddMinutes(5)))) ?? throw new InvalidOperationException("Expected non-null value.");
            var admission = await fixture.Dispatcher.AdmitAsync(new(intent.Address));
            await Assert.That(admission.Status).IsEqualTo(AdmissionStatus.Accepted);
            return (intent, TestValue.Required(admission.Receipt));
        }
    }

    private static Task<object?> SeedUnlinkedPoolSearchReceiptsAsync(
        Fixture fixture, WorkflowRunIdentity run, string pool, DateTimeOffset at) =>
        fixture.ExecuteEffectFixtureSqlAsync("""
            WITH retained AS (
                INSERT INTO bifrost_allocation.intent (tenant, invocation_id, scope, generation, pool, operation_key,
                    request_fingerprint, payload, deadline, work_id, admitted_at)
                SELECT $1, gen_random_uuid(), $2, $3, $4, 'pool-search-fixture-' || index,
                    decode(repeat('00', 32), 'hex'), '0', $5 + interval '10 minutes', gen_random_uuid(), $5
                FROM generate_series(1, 513) AS index
                RETURNING work_id
            )
            SELECT count(*) FROM retained
            """, run.Tenant, run.Scope, run.Generation, pool, at);

    private sealed class FixturePoolSearchAccess : IRemoteWorkflowVisitAccess, IRemoteWorkflowPoolSearchAccess
    {
        public string PhysicalPool { get; set; } = string.Empty;

        public Guid? Hidden { get; set; }

        public bool Discovery { get; set; }

        public ValueTask<bool> AllowsAsync(RemoteJobPrincipal principal, JobKeyV1 job, string physicalPool, CancellationToken cancellationToken) =>
            ValueTask.FromResult(this.Discovery && physicalPool == this.PhysicalPool &&
                (principal.TenantId is "tenant-test" or "foreign-tenant") && AllowedActor(principal.ActorId));

        public ValueTask<bool> AllowsAsync(RemoteJobPrincipal principal, DispatchIntent intent, bool submit, CancellationToken cancellationToken) =>
            ValueTask.FromResult(intent.Run.Tenant == principal.TenantId && AllowedActor(principal.ActorId) &&
                (submit || intent.InvocationId != this.Hidden));

        private static bool AllowedActor(string actor) => actor is "producer" or "different-actor";
    }
}
