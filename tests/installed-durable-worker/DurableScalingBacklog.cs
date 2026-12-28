using Bifrost.Contracts;
using Bifrost.Durable;
using Bifrost.Postgres;
using Microsoft.Extensions.DependencyInjection;
using Npgsql;
using Bifrost.Durable.Workflow.Supervisor;
using Bifrost.Execution;
using Bifrost.Execution.Continuation;
using Bifrost.Services;

internal static class DurableScalingBacklog
{
    internal static async Task VerifyAsync(IServiceProvider services, string database, string pool,
        JobHandle<int, int> job, Action<string> authenticateTenant, CancellationToken ct)
    {
        async Task<Guid> SubmitAsync(string tenant, int value)
        {
            authenticateTenant(tenant);
            await using var actor = services.CreateAsyncScope();
            var client = actor.ServiceProvider.GetRequiredService<IJobClient>();
            var accepted = (JobStartResult<int>.Accepted)await client.StartJobAsync(job, value, "backlog-" + value, ct);
            return Guid.Parse(accepted.Receipt.WorkId);
        }

        var claims = new List<Guid>();
        for (int i = 0; i < 4; i++) claims.Add(await SubmitAsync("alice", i));
        await Parallel.ForEachAsync(Enumerable.Range(4, 1000),
            new ParallelOptions { MaxDegreeOfParallelism = 8, CancellationToken = ct },
            async (i, _) => { await SubmitAsync("alice", i); });

        await using var connectionScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(database, ct);
        var connection = connectionScope.Connection;
        await using var scope = services.CreateAsyncScope();
        var supervisor = scope.ServiceProvider.GetRequiredService<AttemptSupervisor>();
        foreach (var id in claims)
        {
            await using var lookup = new NpgsqlCommand("SELECT tenant,scope,generation,invocation_id FROM bifrost_allocation.intent WHERE work_id=$1", connection);
            PgParamBuilder.For(lookup.Parameters).Uuid(id);
            DispatchAddress address;
            await using (var row = await lookup.ExecuteReaderAsync(ct))
            {
                if (!await row.ReadAsync(ct)) throw new InvalidOperationException("Issued work address was lost.");
                address = new(row.GetString(0), row.GetString(1), row.GetInt64(2), row.GetGuid(3));
            }
            if (await supervisor.ClaimAsync(address, id, ct) is null) throw new InvalidOperationException("Issued work could not be claimed.");
        }
        var demand = services.GetRequiredService<IWorkerDemandSource>();
        if (await demand.GetDemandAsync(pool, 4, ct) != new WorkerDemand(4, 0, 1000))
            throw new InvalidOperationException("A thousand due items for the full tenant contributed phantom demand.");
        await SubmitAsync("ben", 1004);
        await SubmitAsync("carla", 1005);
        var capFour = new DurableWorkerScaling(pool, demand, 4, new WorkerScalingPolicy { MinWorkers = 0, MaxWorkers = 8, ResourceCapacity = 4, Step = 8, ScaleUpAfter = TimeSpan.Zero, IdleAfter = TimeSpan.Zero, Cooldown = TimeSpan.Zero });
        var capSix = new DurableWorkerScaling(pool, demand, 4, new WorkerScalingPolicy { MinWorkers = 0, MaxWorkers = 8, ResourceCapacity = 6, Step = 8, ScaleUpAfter = TimeSpan.Zero, IdleAfter = TimeSpan.Zero, Cooldown = TimeSpan.Zero });
        if (await demand.GetDemandAsync(pool, 4, ct) != new WorkerDemand(4, 2, 1000) ||
            await capFour.GetTargetAsync(pool, ct) != 4 || await capSix.GetTargetAsync(pool, ct) != 6)
            throw new InvalidOperationException("Quiet tenants failed to add two runnable jobs within their caps.");
        Console.WriteLine("PASS four live claims and 1000 accepted blocked jobs, two runnable quiet tenants, targets capped at four and six.");
    }
}
