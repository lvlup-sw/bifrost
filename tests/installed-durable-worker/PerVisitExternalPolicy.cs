using Bifrost.Contracts;
using Bifrost.Core;
using Bifrost.Postgres;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Npgsql;
using Bifrost.Durable.Workflow;

internal static class PerVisitExternalPolicy
{
    internal static async Task VerifyAsync(string database, string physicalPool, string graph, JobHandle<int, int> job,
        Func<DurableExternalWorkBinding, bool, IHost> build, Func<int, Task> started, Func<int, bool> hasStarted,
        Action<int> release, CancellationToken ct)
    {
        int projections = 0;
        var original = DurableExternalWorkBinding.Create(graph, job, WorkerJson.Default.Int32, input =>
        {
            Interlocked.Increment(ref projections);
            return new DispatchExternalWorkOptions(input switch { 5002 => TimeSpan.FromSeconds(90), 5003 => TimeSpan.FromTicks(19), 5004 => TimeSpan.MaxValue, _ => TimeSpan.FromSeconds(24) },
                retainDependencyPermit: input == 5000);
        });
        var changed = DurableExternalWorkBinding.Create(graph, job, WorkerJson.Default.Int32, _ =>
            throw new InvalidOperationException("An issued visit reevaluated a deployed policy."));
        using var producer = build(original, false);
        await producer.Services.MigrateBifrostWorkflowStorageAsync(ct);
        await producer.StartAsync(ct);
        await using var actor = producer.Services.CreateAsyncScope();
        var client = actor.ServiceProvider.GetRequiredService<IJobClient>();
        var history = actor.ServiceProvider.GetRequiredService<Bifrost.Execution.IRemoteJobDependencyHistory>();
        var principal = actor.ServiceProvider.GetRequiredService<Bifrost.Execution.RemoteJobPrincipal>();
        async Task<JobDependencyHistoryV1> Page(Guid id, long after = 0, int take = 200) =>
            await history.FindDependencyHistoryAsync(principal, job.Key, id, after, take, ct) ?? throw new InvalidOperationException("Missing work history.");
        async Task<Guid> Submit(int value) =>
            Guid.Parse(((JobStartResult<int>.Accepted)await client.StartJobAsync(job, value, "policy-" + value, ct)).Receipt.WorkId);
        await using var readScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(database, ct);
        var read = readScope.Connection;
        async Task Parked(Guid work, bool held)
        {
            await using var state = new NpgsqlCommand("""
                SELECT EXISTS(SELECT FROM bifrost_allocation.supervisor_launch
                    WHERE service_schema=$3 AND work_id=$1 AND phase=1 AND dependency_held=$2)
                """, read);
            PgParamBuilder.For(state.Parameters)
                .Uuid(work)
                .Bool(held)
                .Text(physicalPool + "doc");
            while (await state.ExecuteScalarAsync(ct) is not true) await Task.Delay(25, ct);
        }

        if (await client.StartJobAsync(job, 5004, "policy-overflow", ct) is not JobStartResult<int>.Rejected { Reason: JobStartFailure.InvalidRequest })
            throw new InvalidOperationException("Unrepresentable lifetime issued work or escaped as a server error.");
        var retained = await Submit(5000);
        using (var first = build(changed, true))
        {
            await first.StartAsync(ct);
            await started(5000);
            await Parked(retained, true);
            var active = await Page(retained);
            if (!active.PermitHeld || !active.RecordedFromFirstLaunch || !active.Entries.Any(e => e.State == JobWorkerLaunchStateV1.ExternalWait && e.PermitHeld))
                throw new InvalidOperationException("The parked retained permit was missing from its committed revision.");
            if (await history.FindDependencyHistoryAsync(new() { TenantId = "foreign", ActorId = principal.ActorId }, job.Key, retained, 0, 1, ct) is not null ||
                await history.FindDependencyHistoryAsync(new() { TenantId = principal.TenantId, ActorId = "denied" }, job.Key, retained, 0, 1, ct) is not null)
                throw new InvalidOperationException("A foreign or forbidden reader received permit history.");
            await first.StopAsync(ct);
        }
        var claimed = await Submit(5001);
        var expired = await Submit(5003);
        using var recovered = build(changed, true);
        await recovered.StartAsync(ct);
        await using (var replay = recovered.Services.CreateAsyncScope())
        {
            var replayClient = replay.ServiceProvider.GetRequiredService<IJobClient>();
            var old = (JobStartResult<int>.Accepted)await replayClient.StartJobAsync(job, 5000, "policy-5000", ct);
            if (!old.Replayed || Guid.Parse(old.Receipt.WorkId) != retained) throw new InvalidOperationException("Lost retained-work identity.");
        }

        async Task Until(Guid id, JobStateV1 state)
        {
            while ((await client.GetStatusAsync(job.Ticket(id), ct))?.State != state) await Task.Delay(40, ct);
        }

        await Until(expired, JobStateV1.Failed);
        if (hasStarted(5003) || hasStarted(5001)) throw new InvalidOperationException("Expired or permit-blocked work reached the provider.");
        release(5000);
        await started(5001);
        await Parked(claimed, false);
        var claimPage = await Page(claimed);
        if (claimPage.PermitHeld || claimPage.Entries.Any(e => e.PermitHeld)) throw new InvalidOperationException("Claim-only ownership appeared as a retained permit.");
        var follower = await Submit(5002);
        await started(5002);
        release(5001);
        foreach (var work in new[] { retained, claimed, follower }) await Until(work, JobStateV1.Succeeded);
        var timeline = actor.ServiceProvider.GetRequiredService<Bifrost.Execution.IRemoteJobWorkHistory>();
        var all = (await timeline.FindWorkHistoryAsync(principal, job.Key, retained, 0, 200, ct))!;
        if (!all.RecordedFromAdmission || all.Entries[0].Kind != "admitted" ||
            !all.Entries.Any(e => e is { Kind: "external-wait", WaitCount: > 0, DependencyPermitHeld: true, ExternalDeadline: not null }) ||
            all.Entries[^1] is not { State: "succeeded", DependencyPermitHeld: false } ||
            !all.Entries.Select(e => e.Revision).SequenceEqual(Enumerable.Range(1, all.Entries.Length).Select(i => (long)i)))
            throw new InvalidOperationException("The durable work timeline lost a wait, an original permit, or a revision.");
        var firstPage = await Page(retained, 0, 1);
        var finalPage = await Page(retained, firstPage.NextAfter ?? throw new InvalidOperationException("Missing history cursor."));
        if (finalPage.PermitHeld || finalPage.Entries[^1] is not { State: JobWorkerLaunchStateV1.Closed, PermitHeld: false } ||
            !finalPage.Entries.Any(e => e.State == JobWorkerLaunchStateV1.ExternalWait && e.PermitHeld))
            throw new InvalidOperationException("Closure rewrote a prior held permit snapshot.");
        if (projections != 5) throw new InvalidOperationException("A trusted per-work choice was evaluated again on replay or takeover.");

        await using var dates = new NpgsqlCommand("""
            SELECT count(*)=4 AND bool_and((doc.payload->>'ExternalDeadline')::timestamptz =
                i.admitted_at + CASE WHEN i.work_id=$2 THEN interval '1 microsecond' WHEN i.work_id=$3 THEN interval '90 seconds' ELSE interval '24 seconds' END)
                AND count(l.launch_id)=3 AND bool_and(l.launch_id IS NULL OR (l.payload->'Request'->'DurableProgress'->>'ExternalDeadline')::timestamptz =
                    (doc.payload->>'ExternalDeadline')::timestamptz)
            FROM bifrost_allocation.intent i JOIN bifrost_allocation.visit_record v ON v.service_schema=$4 AND v.invocation_id=i.invocation_id
            CROSS JOIN LATERAL (SELECT convert_from(v.payload, 'UTF8')::jsonb AS payload OFFSET 0) AS doc
            LEFT JOIN bifrost_allocation.supervisor_launch l ON l.service_schema=$4 AND l.work_id=i.work_id
            WHERE i.pool=$1
            """, read);
        PgParamBuilder.For(dates.Parameters)
            .Text(physicalPool)
            .Uuid(expired)
            .Uuid(follower)
            .Text(physicalPool + "doc");
        if (await dates.ExecuteScalarAsync(ct) is not true) throw new InvalidOperationException("The original acceptance did not pin the external deadline.");
        await recovered.StopAsync(ct);
        await producer.StopAsync(ct);
        Console.WriteLine("PASS retained-permit status and paged immutable transition history across restart and closure, foreign/read denial, claim-only exclusion, and typed handler counters with separate longer external horizon.");
        Console.WriteLine("PASS same-job per-visit retained and claim-only choices, immutable DB acceptance deadlines, replay and restart, and expired pre-launch work with zero provider reservations.");
    }
}
