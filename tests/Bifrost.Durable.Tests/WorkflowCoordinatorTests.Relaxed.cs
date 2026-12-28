using Bifrost.Postgres;
using Npgsql;

using Bifrost.Durable.Allocation;
using Bifrost.Execution.Continuation;

namespace Bifrost.Durable.Tests;

public sealed partial class WorkflowCoordinatorTests
{
    [Test]
    public async Task RelaxedPoolPersistsTopologyAndRotatesOnlyAmongEligibleTenants()
    {
        var limits = new AllocationLimits { Pool = 3, PerTenant = 1, RelaxedPriority = new(3, 8) };
        await using var fixture = await Fixture.StartAsync(allocationLimits: limits);
        var input = Inputs(DateTimeOffset.UtcNow.AddMinutes(5));
        var active = await Start("tenant-a", 1);
        var accepted = await fixture.Dispatcher.AdmitAsync(new(active.Address));
        await Assert.That(accepted.Status).IsEqualTo(AdmissionStatus.Accepted);

        var blocked = await Start("tenant-a", 2);
        var eligible = await Start("tenant-b", 3);
        var eligibleLater = await Start("tenant-c", 4);
        await Assert.That((await fixture.Dispatcher.AdmitAsync(new(blocked.Address))).Status).IsEqualTo(AdmissionStatus.Full);
        await Assert.That((await fixture.Dispatcher.AdmitAsync(new(eligibleLater.Address))).Status).IsEqualTo(AdmissionStatus.Full);
        var second = await fixture.Dispatcher.AdmitAsync(new(eligible.Address));
        await Assert.That(second.Status).IsEqualTo(AdmissionStatus.Accepted);
        await Assert.That((await fixture.Dispatcher.AdmitAsync(new(eligible.Address))).Receipt).IsEqualTo(second.Receipt);

        var visit = (await fixture.ReadVisitAsync(eligible.InvocationId)) ?? throw new InvalidOperationException("Expected non-null value.");
        await Assert.That(visit.Route.Limits.RelaxedPriority).IsEqualTo(limits.RelaxedPriority);
        await using var source = BifrostNpgsqlDataSourceDefaults.CreatePooled(Environment.GetEnvironmentVariable(ConnectionVariable) ?? throw new InvalidOperationException("Expected non-null value."));
        await using var connectionScope = await WorkflowConnectionScope.OpenAsync(source);
        var connection = connectionScope.Connection;
        await using var read = new NpgsqlCommand("""
            SELECT relaxed_version, relaxed_sizing_input, relaxed_explicit, relaxed_stripes,
                last_workflow_tenant, last_workflow_position
            FROM bifrost_allocation.pool WHERE pool = $1
            """, connection);
        PgParamBuilder.For(read.Parameters).Text(visit.Route.Pool);
        await using (var row = await read.ExecuteReaderAsync())
        {
            await Assert.That(await row.ReadAsync()).IsTrue();
            await Assert.That(row.GetInt32(0)).IsEqualTo(1);
            await Assert.That(row.GetInt32(1)).IsEqualTo(3);
            await Assert.That(row.GetBoolean(2)).IsTrue();
            await Assert.That(row.GetInt32(3)).IsEqualTo(8);
            await Assert.That(row.GetString(4)).IsEqualTo("tenant-b");
            await Assert.That(row.GetInt64(5) > 0).IsTrue();
        }

        var allocator = new PostgresAllocator();
        var direct = new AllocationRequest("tenant-d", Guid.NewGuid().ToString("N"), 1, Guid.NewGuid(),
            visit.Route.Pool, "direct-op", "0", DateTimeOffset.UtcNow.AddMinutes(1));
        await using var tx = await connection.BeginTransactionAsync();
        await allocator.SetGenerationAsync(tx, direct.Tenant, direct.Scope, direct.Generation);
        await Assert.That(await allocator.RecordIntentAsync(tx, direct)).IsEqualTo(IntentStatus.Recorded);
        var mismatch = await Assert.ThrowsAsync<InvalidOperationException>(() =>
            allocator.AdmitAsync(tx, direct, new AllocationLimits { Pool = 3, PerTenant = 1 }));
        await Assert.That(mismatch!.Message).Contains("different priority topology");

        async Task<DispatchIntent> Start(string tenant, int value) =>
            (await fixture.StageDispatchAsync(fixture.NewRun(tenant), Json(value), input)) ?? throw new InvalidOperationException("Expected non-null value.");
    }
}
