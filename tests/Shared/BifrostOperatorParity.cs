using System.Net;

using Bifrost.Client;
using Bifrost.Contracts;
using Strategos.Execution;

namespace Bifrost.Testing;

/// <summary>Identical operator assertions against each provider's authenticated public HTTP surface.</summary>
internal static class BifrostOperatorParity
{
    internal static async Task CheckAsync(HttpClient authorized, HttpClient denied, JobKeyV1 job, string tenant, string pool,
        DateTimeOffset start, Guid first, Guid last, Guid cancelId, long reservedPending)
    {
        var client = new BifrostClient(authorized);
        var scope = new JobPoolSearchV1(1, job, tenant, pool, start, start.AddMinutes(1), 1, JobStateV1.Pending);
        var page = (await client.SearchPoolAsync(scope))!;
        await Assert.That(page.Items.Single().Receipt.WorkId).IsEqualTo(last.ToString("N"));
        await Assert.That(page.Cursor).IsNotNull();
        var next = (await client.SearchPoolAsync(scope with { Cursor = page.Cursor }))!;
        await Assert.That(next.Items.Single().Receipt.WorkId).IsEqualTo(first.ToString("N"));
        await Assert.That(next.Cursor).IsNull();
        var status = (await client.FindStatusByWorkIdAsync(job, first))!;
        await Assert.That(status.Receipt.TenantId).IsEqualTo(tenant);
        await Assert.That(status.State).IsEqualTo(JobStateV1.Pending);
        await Assert.That(status.Revision).IsEqualTo(0L);
        var before = (await client.ReadTenantCountsAsync(job, tenant, pool))!;
        await Assert.That(before.AdmittedPending).IsEqualTo(2L);
        await Assert.That(before.ReservedPending).IsEqualTo(reservedPending);
        var forbidden = await Assert.ThrowsAsync<HttpRequestException>(() => new BifrostClient(denied).ReadTenantCountsAsync(job, tenant, pool));
        await Assert.That(forbidden!.StatusCode).IsEqualTo(HttpStatusCode.Forbidden);

        var stop = new BifrostWorkStopClient(authorized);
        var result = await stop.RequestStopAsync(job, first, cancelId, "queued cancellation");
        await Assert.That(result.Status).IsEqualTo(RemoteJobWorkStopStatus.Recorded);
        await Assert.That(await stop.RequestStopAsync(job, first, cancelId, "queued cancellation")).IsEqualTo(result);
        await Assert.That((await stop.RequestStopAsync(job, first, cancelId, "changed")).Status).IsEqualTo(RemoteJobWorkStopStatus.Conflict);
        var audit = await new BifrostWorkActionAuditClient(authorized).GetActionAuditAsync(job, first, cancelId);
        await Assert.That(audit).IsEqualTo(result.Audit);
        await Assert.That(audit!.DecisionReason).IsEqualTo("queued cancellation");
        var history = await client.FindOutcomeHistoryByWorkIdAsync(job, first);
        await Assert.That(history!.Entries.Single().Outcome).IsEqualTo(OutcomeKindV1.Cancelled);
        var after = (await client.ReadTenantCountsAsync(job, tenant, pool))!;
        await Assert.That(after.Cancelled).IsEqualTo(1L);
        await Assert.That(after.AdmittedPending).IsEqualTo(1L);
        var cancelled = (await client.SearchPoolAsync(scope with { State = JobStateV1.Cancelled }))!;
        await Assert.That(cancelled.Items.Single().Receipt).IsEqualTo(status.Receipt);
    }
}
