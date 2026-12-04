using Bifrost.Contracts;
using Bifrost.Core;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Npgsql;
using Strategos.Durable.Workflow;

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
            return new DispatchExternalWorkOptions(input switch { 5003 => TimeSpan.FromTicks(19), 5004 => TimeSpan.MaxValue, _ => TimeSpan.FromSeconds(24) },
                retainDependencyPermit: input == 5000);
        });
        var changed = DurableExternalWorkBinding.Create(graph, job, WorkerJson.Default.Int32, _ =>
            throw new InvalidOperationException("An issued visit reevaluated a deployed policy."));
        using var producer = build(original, false);
        await producer.Services.MigrateStrategosWorkflowStorageAsync(ct);
        await producer.StartAsync(ct);
        await using var actor = producer.Services.CreateAsyncScope();
        var client = actor.ServiceProvider.GetRequiredService<IJobClient>();
        async Task<Guid> Submit(int value) =>
            Guid.Parse(((JobStartResult.Accepted)await client.StartJobAsync(job, value, "policy-" + value, ct)).Receipt.WorkId);
        await using var read = new NpgsqlConnection(database);
        await read.OpenAsync(ct);
        async Task Parked(Guid work, bool held)
        {
            await using var state = new NpgsqlCommand($"""
                SELECT EXISTS(SELECT FROM {physicalPool}doc.mt_doc_workflowsupervisorlaunch
                    WHERE (data->>'WorkId')::uuid=$1 AND (data->>'Phase')::int=1 AND (data->>'DependencyHeld')::boolean=$2)
                """, read);
            state.Parameters.AddWithValue(work);
            state.Parameters.AddWithValue(held);
            while (await state.ExecuteScalarAsync(ct) is not true) await Task.Delay(25, ct);
        }

        if (await client.StartJobAsync(job, 5004, "policy-overflow", ct) is not JobStartResult.Rejected { Reason: JobStartFailure.InvalidRequest })
            throw new InvalidOperationException("Unrepresentable lifetime issued work or escaped as a server error.");
        var retained = await Submit(5000);
        using (var first = build(changed, true))
        {
            await first.StartAsync(ct);
            await started(5000);
            await Parked(retained, true);
            await first.StopAsync(ct);
        }
        var claimed = await Submit(5001);
        var expired = await Submit(5003);
        using var recovered = build(changed, true);
        await recovered.StartAsync(ct);
        await using (var replay = recovered.Services.CreateAsyncScope())
        {
            var replayClient = replay.ServiceProvider.GetRequiredService<IJobClient>();
            var old = (JobStartResult.Accepted)await replayClient.StartJobAsync(job, 5000, "policy-5000", ct);
            if (!old.Replayed || Guid.Parse(old.Receipt.WorkId) != retained) throw new InvalidOperationException("Lost retained-work identity.");
        }

        async Task Until(Guid id, JobStateV1 state)
        {
            while ((await client.GetStatusAsync(job, id, ct))?.State != state) await Task.Delay(40, ct);
        }

        await Until(expired, JobStateV1.Failed);
        if (hasStarted(5003) || hasStarted(5001)) throw new InvalidOperationException("Expired or permit-blocked work reached the provider.");
        release(5000);
        await started(5001);
        await Parked(claimed, false);
        var follower = await Submit(5002);
        await started(5002);
        release(5001);
        foreach (var work in new[] { retained, claimed, follower }) await Until(work, JobStateV1.Succeeded);
        if (projections != 5) throw new InvalidOperationException("A trusted per-work choice was evaluated again on replay or takeover.");

        await using var dates = new NpgsqlCommand($"""
            SELECT count(*)=4 AND bool_and((v.data->>'ExternalDeadline')::timestamptz =
                i.admitted_at + CASE WHEN i.work_id=$2 THEN interval '1 microsecond' ELSE interval '24 seconds' END)
                AND count(l.id)=3 AND bool_and(l.id IS NULL OR (l.data->'Request'->>'ExecutionDeadline')::timestamptz =
                    (v.data->>'ExternalDeadline')::timestamptz)
            FROM strategos_allocation.intent i JOIN {physicalPool}doc.mt_doc_workflowvisitdocument v ON v.id=i.invocation_id
            LEFT JOIN {physicalPool}doc.mt_doc_workflowsupervisorlaunch l ON (l.data->>'WorkId')::uuid=i.work_id
            WHERE i.pool=$1
            """, read);
        dates.Parameters.AddWithValue(physicalPool);
        dates.Parameters.AddWithValue(expired);
        if (await dates.ExecuteScalarAsync(ct) is not true) throw new InvalidOperationException("The original acceptance did not pin the external deadline.");
        await recovered.StopAsync(ct);
        await producer.StopAsync(ct);
        Console.WriteLine("PASS same-job per-visit retained and claim-only choices, immutable DB acceptance deadlines, replay and restart, and expired pre-launch work with zero provider reservations.");
    }
}
