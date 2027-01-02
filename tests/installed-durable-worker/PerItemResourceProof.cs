using Bifrost.Contracts;
using Bifrost.Postgres;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Npgsql;
using Bifrost.Durable.Workflow;
using Bifrost.Durable.Workflow.Supervisor;

internal static class PerItemResourceProof
{
    internal static async Task VerifyAsync(string database, string pool, string graph, JobHandle<int, int> job,
        Func<DurableDependencyBinding, bool, IHost> build, Func<int, Task> started, Func<int, bool> hasStarted,
        Action release, CancellationToken ct)
    {
        const string first = "image/客é", second = "image/客e\u0301";
        var quota = new DurableDependencyQuota { MaximumConcurrent = 1, Burst = 32, StartsPerSecond = 32 };
        var resources = new Dictionary<string, DurableDependencyQuota>(StringComparer.Ordinal) { [first] = quota, [second] = quota };
        DurableDependencyBinding Bind(Func<int, string?> select) =>
            DurableDependencyBinding.Create(graph, job, WorkerJson.Default.Int32, resources, select, allowUnkeyed: true);
        var original = Bind(input => input switch { 6000 or 6001 => first, 6002 => second, 6004 => null, _ => "unregistered" });
        var changed = Bind(_ => second);
        using var producer = build(original, false);
        await producer.Services.MigrateBifrostWorkflowStorageAsync(ct);
        await producer.StartAsync(ct);
        await using var actor = producer.Services.CreateAsyncScope();
        var client = actor.ServiceProvider.GetRequiredService<IJobClient>();
        async Task<Guid> Submit(IJobClient destination, int value) =>
            Guid.Parse(((JobStartResult<int>.Accepted)await destination.StartJobAsync(job, value, "resource-" + value, ct)).Receipt.WorkId);
        async Task Succeeded(Guid id)
        {
            while ((await client.GetStatusAsync(job.Ticket(id), ct))?.State != JobStateV1.Succeeded) await Task.Delay(40, ct);
        }

        await producer.Services.ChangeBifrostDependencyQuotaAsync(first, quota, quota, ct);
        if (await client.StartJobAsync(job, 6003, "resource-6003", ct) is not JobStartResult<int>.Rejected { Reason: JobStartFailure.InvalidRequest })
            throw new InvalidOperationException("An unenrolled per-item key obtained an admission.");
        var held = await Submit(client, 6000);
        using (var before = build(changed, true))
        {
            await before.StartAsync(ct);
            await started(6000);
            await before.StopAsync(ct);
        }

        var waiting = await Submit(client, 6001);
        var independent = await Submit(client, 6002);
        var unkeyed = await Submit(client, 6004);
        using var after = build(changed, true);
        await after.StartAsync(ct);
        await using var again = after.Services.CreateAsyncScope();
        var replayClient = again.ServiceProvider.GetRequiredService<IJobClient>();
        var replay = (JobStartResult<int>.Accepted)await replayClient.StartJobAsync(job, 6000, "resource-6000", ct);
        if (!replay.Replayed || Guid.Parse(replay.Receipt.WorkId) != held) throw new InvalidOperationException("Physical resource replay lost identity.");
        await Succeeded(independent);
        await Succeeded(unkeyed);
        if (hasStarted(6001)) throw new InvalidOperationException("A held resource launched a second item.");
        release();
        await Succeeded(held);
        await Succeeded(waiting);
        await using var readScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(database, ct);
        var read = readScope.Connection;
        await using var check = new NpgsqlCommand($"""
            SELECT (SELECT count(*)=2 AND count(DISTINCT encode(convert_to(dependency_key,'UTF8'),'hex'))=2
                FROM bifrost_allocation.dependency_bucket WHERE service_schema=$7 AND dependency_key IN ($1,$2))
            AND (SELECT count(*)=4 AND bool_and(doc.payload->'Route'->>'LogicalDependency'='renderer')
                AND bool_and(convert_to(doc.payload->'Route'->>'Dependency','UTF8') IS NOT DISTINCT FROM
                    convert_to(CASE i.work_id WHEN $3 THEN $1 WHEN $4 THEN $1 WHEN $5 THEN $2 END,'UTF8'))
                AND bool_and(l.dependency_key IS NOT DISTINCT FROM (doc.payload->'Route'->>'Dependency'))
                FROM bifrost_allocation.intent i JOIN bifrost_allocation.visit_record v ON v.service_schema=$7 AND v.invocation_id=i.invocation_id
                CROSS JOIN LATERAL (SELECT convert_from(v.payload, 'UTF8')::jsonb AS payload OFFSET 0) AS doc
                JOIN bifrost_allocation.supervisor_launch l ON l.service_schema=$7 AND l.work_id=i.work_id WHERE i.pool=$6)
            """, read);
        PgParamBuilder.For(check.Parameters)
            .Text(first).Text(second).Uuid(held).Uuid(waiting).Uuid(independent).Text(pool).Text(pool + "doc");
        if (await check.ExecuteScalarAsync(ct) is not true) throw new InvalidOperationException("Stored resource bytes, launch or logical declaration changed.");
        await after.StopAsync(ct);
        await producer.StopAsync(ct);
        Console.WriteLine("PASS same-job enrolled opaque per-item resources, ordinally different Unicode keys, operator quota, independent capacity, optional unkeyed work, unknown-key rejection, restart and pinned replay.");
    }
}
