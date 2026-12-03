using Bifrost.Contracts;

using Marten;

using Strategos.Durable.Allocation;
using Strategos.Durable.Workflow;
using Strategos.Execution;
using Strategos.Execution.Continuation;

namespace Strategos.Durable.Tests;

public sealed partial class WorkflowCoordinatorTests
{
    [Test]
    public async Task AuthorizedWorkSearchPagesOnlyCurrentVisibleRetainedVisits()
    {
        var access = new FixtureWorkAccess();
        await using var fixture = await Fixture.StartAsync(fork: true, remoteAccess: access, searchAccess: access,
            allocationLimits: new AllocationLimits(12, 12) { ReceiptRetention = TimeSpan.FromMicroseconds(1) });
        var run = fixture.NewRun();
        var other = fixture.NewRun();
        var principal = new RemoteJobPrincipal(run.Tenant, "producer");
        var inputs = Inputs(DateTimeOffset.UtcNow.AddMinutes(5));
        var from = DateTimeOffset.UtcNow.AddMinutes(-1);
        await fixture.Coordinator.StartAsync(run, Json(0), inputs);
        WorkflowForkDocument frame;
        using (var documents = fixture.Documents.QuerySession())
        {
            frame = await documents.Query<WorkflowForkDocument>().SingleAsync();
        }

        var receipts = new List<AllocationReceipt>();
        foreach (var arm in frame.Arms)
        {
            var intent = (await fixture.ReadVisitAsync(arm.Invocation!.Value))!.Visit.Intent;
            var receipt = (await fixture.Dispatcher.AdmitAsync(new(intent.Address))).Receipt!;
            receipts.Add(receipt);
            var lease = (await fixture.ClaimAsync(run.Tenant, receipt.WorkId))!;
            var settled = await fixture.Writer.CompleteAsync(intent.Address, receipt.WorkId, lease.LeaseId,
                new(AllocationOutcomeKind.Succeeded), new(Schema, Json(3)));
            var resumed = await fixture.Coordinator.ResumeAsync(new(intent.Address, receipt.WorkId, settled.Receipt!.Revision));
            if (resumed.Mutation?.NextIntent is { } next)
            {
                receipts.Add((await fixture.Dispatcher.AdmitAsync(new(next.Address))).Receipt!);
            }
        }

        await fixture.Coordinator.StartAsync(other, Json(0), inputs);
        WorkflowForkDocument otherFrame;
        using (var documents = fixture.Documents.QuerySession())
        {
            otherFrame = (await documents.Query<WorkflowForkDocument>().ToListAsync()).Single(candidate => candidate.Id != frame.Id);
        }

        var otherIntent = (await fixture.ReadVisitAsync(otherFrame.Arms[0].Invocation!.Value))!.Visit.Intent;
        var otherReceipt = (await fixture.Dispatcher.AdmitAsync(new(otherIntent.Address))).Receipt!;
        await Assert.That(receipts.Count).IsEqualTo(3);
        access.AllowedScope = run.Scope;
        access.HiddenInvocation = receipts[1].InvocationId;

        var query = new WorkflowWorkSearchQuery(ToWire(otherIntent).Job, run.Scope, run.Generation, from,
            DateTimeOffset.UtcNow.AddMinutes(1), Limit: 1);
        var search = fixture.RemoteWorkSearch!;
        var first = (await search.SearchAsync(principal, query))!;
        await Assert.That(first.Items.Single().Receipt.WorkId).IsEqualTo(receipts[0].WorkId.ToString("N"));
        await Assert.That(first.Items.Single().State).IsEqualTo(JobStateV1.Succeeded);
        await Assert.That(first.NextAfterWorkId).IsEqualTo(receipts[0].WorkId);
        var second = (await search.SearchAsync(principal, query with { AfterWorkId = first.NextAfterWorkId }))!;
        await Assert.That(second.Items.Single().Receipt.WorkId).IsEqualTo(receipts[2].WorkId.ToString("N"));
        await Assert.That(second.Items.Single().State).IsEqualTo(JobStateV1.Pending);
        await Assert.That(second.NextAfterWorkId).IsNull();
        await Assert.That((await search.SearchAsync(principal, query with { AfterWorkId = receipts[2].WorkId }))!.Items).IsEmpty();

        await Assert.That(await search.SearchAsync(principal, query with { AfterWorkId = receipts[1].WorkId })).IsNull();
        await Assert.That(await search.SearchAsync(principal, query with { AfterWorkId = otherReceipt.WorkId })).IsNull();
        await Assert.That(await search.SearchAsync(principal, query with { AfterWorkId = Guid.NewGuid() })).IsNull();
        await Assert.That(await search.SearchAsync(principal, query with { Scope = other.Scope })).IsNull();
        await Assert.That(await search.SearchAsync(principal, query with { Generation = run.Generation + 1 })).IsNull();
        await Assert.That(await search.SearchAsync(principal, query with { Job = query.Job with { Version = 2 } })).IsNull();
        await Assert.That(await search.SearchAsync(principal with { TenantId = "foreign" }, query)).IsNull();
        await Assert.That(await search.SearchAsync(principal with { ActorId = "unknown" }, query)).IsNull();

        access.HiddenInvocation = receipts[0].InvocationId;
        await Assert.That(await search.SearchAsync(principal, query with { AfterWorkId = first.NextAfterWorkId })).IsNull();
        access.HiddenInvocation = receipts[1].InvocationId;
        await Assert.That(await fixture.PruneReceiptAsync(run.Tenant, receipts[0].WorkId)).IsTrue();
        await Assert.That(await search.SearchAsync(principal, query with { AfterWorkId = first.NextAfterWorkId })).IsNull();
        await Assert.That((await search.SearchAsync(principal, query))!.Items.Single().Receipt.WorkId)
            .IsEqualTo(receipts[2].WorkId.ToString("N"));
        await Assert.That(await fixture.CountIntentsAsync(run)).IsEqualTo(3L);
    }

    [Test]
    public async Task WorkDiscoveryRequiresApplicationRegistration()
    {
        await using var fixture = await Fixture.StartAsync();
        await Assert.That(fixture.RemoteWorkSearch).IsNull();
    }

    private sealed class FixtureWorkAccess : IRemoteWorkflowVisitAccess, IRemoteWorkflowSearchAccess
    {
        public string? AllowedScope { get; set; }

        public Guid? HiddenInvocation { get; set; }

        public ValueTask<bool> AllowsAsync(RemoteJobPrincipal principal, DispatchIntent intent, bool submit, CancellationToken cancellationToken) =>
            ValueTask.FromResult(principal.TenantId == intent.Run.Tenant && principal.ActorId == "producer" &&
                (submit || intent.InvocationId != this.HiddenInvocation));

        public ValueTask<bool> AllowsAsync(
            RemoteJobPrincipal principal, JobKeyV1 job, string scope, long generation, CancellationToken cancellationToken) =>
            ValueTask.FromResult(principal.TenantId == "tenant-test" && principal.ActorId == "producer" &&
                scope == this.AllowedScope && generation == 1 && job == new JobKeyV1("durable-proof", "execute", 1));
    }
}
