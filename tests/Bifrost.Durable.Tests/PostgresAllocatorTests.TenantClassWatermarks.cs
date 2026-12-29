using Bifrost.Durable.Allocation;
using Bifrost.Execution;

using Bifrost.Postgres;
using TUnit.Core;

namespace Bifrost.Durable.Tests;

public sealed partial class PostgresAllocatorTests
{
    [Test]
    [Arguments(10, null, 0.5, PoolWorkClass.Batch, 5)]
    [Arguments(10, null, 0.5, PoolWorkClass.Interactive, 10)]
    [Arguments(10, null, 0.5, PoolWorkClass.Default, 9)]
    [Arguments(10, 4, 0.5, PoolWorkClass.Batch, 4)]
    [Arguments(10, 4, 0.5, PoolWorkClass.Interactive, 4)]
    [Arguments(1, null, 0.1, PoolWorkClass.Batch, 1)]
    [Arguments(3, null, 0.1, PoolWorkClass.Batch, 1)]
    public async Task TenantCeiling_WithTenantWatermarks_StaysWithinOneAndTheRouteCeiling(
        int perTenant, int? routePerTenant, double batch, PoolWorkClass workClass, int expected)
    {
        var limits = new WorkflowPendingLimits
        {
            Pool = 64,
            PerTenant = perTenant,
            RoutePerTenant = routePerTenant,
            TenantClassWatermarks = new() { Batch = batch, Default = 0.95, Interactive = 1.0 },
        };

        await Assert.That(limits.TenantCeiling(workClass)).IsEqualTo(expected);
    }

    [Test]
    [Arguments(null, PoolWorkClass.Batch, 10)]
    [Arguments(4, PoolWorkClass.Batch, 4)]
    public async Task TenantCeiling_WithoutTenantWatermarks_IsTheRouteCeiling(int? routePerTenant, PoolWorkClass workClass, int expected)
    {
        var limits = new WorkflowPendingLimits { Pool = 64, PerTenant = 10, RoutePerTenant = routePerTenant };

        await Assert.That(limits.TenantCeiling(workClass)).IsEqualTo(expected);
    }

    [Test]
    public async Task RecordWorkflowIntent_TenantBatchWatermark_RejectsBatchAndAdmitsInteractiveAtTheSameDepth()
    {
        await using var database = await this.StartAsync();
        await using var connectionScope = await WorkflowConnectionScope.OpenAsync(database);
        var connection = connectionScope.Connection;
        var pending = new WorkflowPendingLimits
        {
            Pool = 64,
            PerTenant = 10,
            TenantClassWatermarks = new() { Batch = 0.5, Default = 0.95, Interactive = 1.0 },
        };
        var limits = new AllocationLimits { Pool = 10, PerTenant = 10 };
        var seed = NewRequest() with { WorkClass = PoolWorkClass.Batch };
        for (int index = 0; index < 5; index++)
        {
            var request = NewRequest() with { Tenant = seed.Tenant, Pool = seed.Pool, Scope = $"scope-{index}", WorkClass = PoolWorkClass.Batch };
            await Assert.That(await this.RecordWithPendingAsync(connection, request, pending, limits)).IsEqualTo(IntentStatus.Recorded);
        }

        var sixthBatch = NewRequest() with { Tenant = seed.Tenant, Pool = seed.Pool, Scope = "scope-batch", WorkClass = PoolWorkClass.Batch };
        var sixthInteractive = NewRequest() with { Tenant = seed.Tenant, Pool = seed.Pool, Scope = "scope-interactive", WorkClass = PoolWorkClass.Interactive };
        var otherTenant = NewRequest() with { Pool = seed.Pool, WorkClass = PoolWorkClass.Batch };

        await Assert.That(await this.RecordWithPendingAsync(connection, sixthBatch, pending, limits)).IsEqualTo(IntentStatus.PendingOverloaded);
        await Assert.That(await this.RecordWithPendingAsync(connection, sixthInteractive, pending, limits)).IsEqualTo(IntentStatus.Recorded);
        await Assert.That(await this.RecordWithPendingAsync(connection, otherTenant, pending, limits)).IsEqualTo(IntentStatus.Recorded);
    }

    [Test]
    public async Task RecordWorkflowIntent_InvalidTenantWatermarks_Throws()
    {
        await using var database = await this.StartAsync();
        await using var connectionScope = await WorkflowConnectionScope.OpenAsync(database);
        var connection = connectionScope.Connection;
        var pending = new WorkflowPendingLimits
        {
            Pool = 64,
            PerTenant = 10,
            TenantClassWatermarks = new() { Batch = 0.9, Default = 0.5 },
        };

        await Assert.That(async () => await this.RecordWithPendingAsync(connection, NewRequest(), pending, Limits))
            .Throws<ArgumentException>();
    }

    private async Task<IntentStatus> RecordWithPendingAsync(
        Npgsql.NpgsqlConnection connection, AllocationRequest request, WorkflowPendingLimits pending, AllocationLimits limits) =>
        await InTransactionAsync(connection, async tx =>
        {
            await this.allocator.SetGenerationAsync(tx, request.Tenant, request.Scope, request.Generation);
            return await this.allocator.RecordWorkflowIntentAsync(tx, request, pending, 0, limits, default);
        });
}
