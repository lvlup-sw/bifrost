using System.Net;

using Bifrost.Client;
using Bifrost.Contracts;
using Bifrost.Execution;

namespace Bifrost.Testing;

/// <summary>Identical operator assertions against each provider's authenticated public HTTP surface.</summary>
internal static class BifrostOperatorParity
{
    internal static async Task CheckAsync(HttpClient authorized, HttpClient denied, JobKeyV1 job, string tenant, string pool,
        DateTimeOffset start, Guid first, Guid last, Guid cancelId, long reservedPending)
    {
        var client = new BifrostClient(authorized);
        var scope = new JobPoolSearchV1(1, job, tenant, pool, start, start.AddMinutes(1), 1, JobStateV1.Pending);
        var page = (await client.Inspection.SearchPoolAsync(scope))!;
        await Assert.That(page.Items.Single().Receipt.WorkId).IsEqualTo(last.ToString("N"));
        await Assert.That(page.Cursor).IsNotNull();
        var next = (await client.Inspection.SearchPoolAsync(scope with { Cursor = page.Cursor }))!;
        await Assert.That(next.Items.Single().Receipt.WorkId).IsEqualTo(first.ToString("N"));
        await Assert.That(next.Cursor).IsNull();
        var status = (await client.Inspection.FindStatusByWorkIdAsync(job, first))!;
        await Assert.That(status.Receipt.TenantId).IsEqualTo(tenant);
        await Assert.That(status.State).IsEqualTo(JobStateV1.Pending);
        await Assert.That(status.Revision).IsEqualTo(0L);
        var before = (await client.Inspection.ReadTenantCountsAsync(job, tenant, pool))!;
        await Assert.That(before.AdmittedPending).IsEqualTo(2L);
        await Assert.That(before.ReservedPending).IsEqualTo(reservedPending);
        var forbidden = await Assert.ThrowsAsync<HttpRequestException>(() => new BifrostClient(denied).Inspection.ReadTenantCountsAsync(job, tenant, pool));
        await Assert.That(forbidden!.StatusCode).IsEqualTo(HttpStatusCode.Forbidden);

        var stop = client.Operations.Stops;
        var target = new WorkDecisionTarget { Job = job, WorkId = first, DecisionId = cancelId };
        await Assert.That((await stop.RequestStopAsync(target, 4, "queued cancellation")).Status).IsEqualTo(RemoteJobWorkStopStatus.Conflict);
        var result = await stop.RequestStopAsync(target, status.Revision, "queued cancellation");
        await Assert.That(result.Status).IsEqualTo(RemoteJobWorkStopStatus.Recorded);
        await Assert.That(result.Audit!.ExpectedRevision).IsEqualTo(status.Revision);
        await Assert.That(await stop.RequestStopAsync(target, status.Revision, "queued cancellation")).IsEqualTo(result);
        await Assert.That((await stop.RequestStopAsync(target, status.Revision + 1, "queued cancellation")).Status).IsEqualTo(RemoteJobWorkStopStatus.Conflict);
        await Assert.That(await stop.RequestStopAsync(target, "queued cancellation")).IsEqualTo(result);
        await Assert.That((await stop.RequestStopAsync(target, "changed")).Status).IsEqualTo(RemoteJobWorkStopStatus.Conflict);
        var audit = await client.Inspection.ActionAudit.GetActionAuditAsync(target);
        await Assert.That(audit).IsEqualTo(result.Audit);
        await Assert.That(audit!.DecisionReason).IsEqualTo("queued cancellation");
        var history = await client.Inspection.FindOutcomeHistoryByWorkIdAsync(job, first);
        await Assert.That(history!.Entries.Single().Outcome).IsEqualTo(OutcomeKindV1.Cancelled);
        var after = (await client.Inspection.ReadTenantCountsAsync(job, tenant, pool))!;
        await Assert.That(after.Cancelled).IsEqualTo(1L);
        await Assert.That(after.AdmittedPending).IsEqualTo(1L);
        var cancelled = (await client.Inspection.SearchPoolAsync(scope with { State = JobStateV1.Cancelled }))!;
        await Assert.That(cancelled.Items.Single().Receipt).IsEqualTo(status.Receipt);
    }

    internal static async Task<Guid> ReplaceUnstartedAsync(HttpClient http, JobKeyV1 job, Guid workId)
    {
        var issuer = new BifrostEffectFreeRerunClient(http);
        var action = Guid.NewGuid();
        var request = new JobEffectFreeRerunRequestV1(1, "never started");
        var result = await issuer.IssueAsync(new EffectFreeRerunTarget { Job = job, WorkId = workId, DecisionId = action }, request);
        await Assert.That(result.Status).IsEqualTo(RemoteJobEffectFreeRerunStatus.Recorded);
        await Assert.That(await issuer.IssueAsync(new EffectFreeRerunTarget { Job = job, WorkId = workId, DecisionId = action }, request)).IsEqualTo(result);
        await Assert.That((await issuer.IssueAsync(new EffectFreeRerunTarget { Job = job, WorkId = workId, DecisionId = Guid.NewGuid() }, request)).Status).IsEqualTo(RemoteJobEffectFreeRerunStatus.Conflict);
        var audit = (await new BifrostWorkActionAuditClient(http).GetActionAuditAsync(new WorkDecisionTarget { Job = job, WorkId = workId, DecisionId = action }))!;
        await Assert.That(audit.DecisionReason).IsEqualTo(request.Reason);
        await Assert.That(audit.CommittedRevision).IsEqualTo(2L);
        var child = result.Receipt!.ChildWorkId;
        await Assert.That(child).IsNotEqualTo(workId);
        return child;
    }
}
