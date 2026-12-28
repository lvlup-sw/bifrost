using Bifrost.Builders;
using Bifrost.Durable.Allocation;
using Bifrost.Durable.Workflow;
using Bifrost.Execution;
using Bifrost.Postgres;
using Bifrost.Services;
using Bifrost.Services.Compilation;

using Npgsql;

using TUnit.Core;

namespace Bifrost.Durable.Tests;

public sealed partial class PostgresAllocatorTests
{
    private static readonly DurableVirtualPriority OldOrdering = new(TimeSpan.FromMinutes(1), TimeSpan.FromMinutes(1));
    private static readonly DurableVirtualPriority NewOrdering = new(TimeSpan.FromMinutes(5), TimeSpan.FromMinutes(2));

    [Test]
    public async Task ChangePoolOrdering_VirtualPool_AdmitsTheReplacementAndRefusesTheOldOffsets()
    {
        await using var database = await this.StartAsync();
        await using var connectionScope = await WorkflowConnectionScope.OpenAsync(database);
        var connection = connectionScope.Connection;
        var first = NewRequest() with { WorkClass = PoolWorkClass.Batch };
        await Assert.That(await this.RecordPendingAsync(connection, first, Ordered(OldOrdering))).IsEqualTo(IntentStatus.Recorded);
        long before = await VirtualTimeAsync(connection, first);

        var changed = await InTransactionAsync(connection, tx => PostgresAllocator.ChangePoolOrderingAsync(tx, first.Pool, NewOrdering, default));
        var repeated = await InTransactionAsync(connection, tx => PostgresAllocator.ChangePoolOrderingAsync(tx, first.Pool, NewOrdering, default));

        await Assert.That(changed).IsEqualTo(PoolOrderingChange.Changed);
        await Assert.That(repeated).IsEqualTo(PoolOrderingChange.Unchanged);
        await Assert.That(await VirtualTimeAsync(connection, first)).IsEqualTo(before);
        var old = NewRequest() with { Pool = first.Pool };
        await Assert.That(async () => await this.RecordPendingAsync(connection, old, Ordered(OldOrdering))).Throws<InvalidOperationException>();
        var next = NewRequest() with { Tenant = first.Tenant, Scope = "after-change", Pool = first.Pool, WorkClass = PoolWorkClass.Batch };
        await Assert.That(await this.RecordPendingAsync(connection, next, Ordered(NewOrdering))).IsEqualTo(IntentStatus.Recorded);
        var admitted = await InTransactionAsync(connection, tx => this.allocator.AdmitWorkflowAsync(tx, first, Ordered(NewOrdering), default));
        await Assert.That(admitted.Status).IsEqualTo(AdmissionStatus.Accepted);
    }

    [Test]
    [Arguments("fifo")]
    [Arguments("absolute")]
    [Arguments("pool-wide")]
    [Arguments("unprovisioned")]
    public async Task ChangePoolOrdering_IneligiblePool_RefusesAndKeepsTheStoredPolicy(string kind)
    {
        await using var database = await this.StartAsync();
        await using var connectionScope = await WorkflowConnectionScope.OpenAsync(database);
        var connection = connectionScope.Connection;
        var request = NewRequest();
        var limits = kind switch
        {
            "fifo" => new AllocationLimits { Pool = 10, PerTenant = 10, FirstInFirstOut = true },
            "absolute" => new AllocationLimits { Pool = 10, PerTenant = 10 },
            _ => Ordered(OldOrdering),
        };
        if (kind != "unprovisioned")
        {
            await this.RecordPendingAsync(connection, request, limits);
        }

        string? stored = await StoredPolicyAsync(connection, request.Pool);
        var replacement = kind == "pool-wide" ? NewOrdering with { PoolWide = true } : NewOrdering;
        var result = await InTransactionAsync(connection, tx => PostgresAllocator.ChangePoolOrderingAsync(tx, request.Pool, replacement, default));

        var expected = kind switch
        {
            "pool-wide" => PoolOrderingChange.ScopeChanged,
            "unprovisioned" => PoolOrderingChange.NotConfigured,
            _ => PoolOrderingChange.NotVirtual,
        };
        await Assert.That(result).IsEqualTo(expected);
        await Assert.That(await StoredPolicyAsync(connection, request.Pool)).IsEqualTo(stored);
    }

    [Test]
    public async Task ChangeBifrostPoolOrdering_HostWithoutTheReplacement_ThrowsBeforeWriting()
    {
        await using var database = await this.StartAsync();
        await using var connectionScope = await WorkflowConnectionScope.OpenAsync(database);
        var connection = connectionScope.Connection;
        var service = CompileOrderedService();
        var job = service.Dispatcher.Jobs.Single().Key;
        var request = NewRequest();
        await this.RecordPendingAsync(connection, request, Ordered(OldOrdering));
        var oldHost = new DurableDispatchRoutes([service.Dispatcher],
            [new DurableJobRoute(service.Digest, job, request.Pool, Ordered(OldOrdering)) { WorkClass = WorkflowWorkClass.Default }]);
        var otherPool = new DurableDispatchRoutes([service.Dispatcher],
            [new DurableJobRoute(service.Digest, job, "another-pool", Ordered(NewOrdering)) { WorkClass = WorkflowWorkClass.Default }]);
        var newHost = new DurableDispatchRoutes([service.Dispatcher],
            [new DurableJobRoute(service.Digest, job, request.Pool, Ordered(NewOrdering)) { WorkClass = WorkflowWorkClass.Default }]);

        await Assert.That(() => DurablePoolAdministration.ChangeAsync(oldHost, database, request.Pool, NewOrdering, default))
            .Throws<InvalidOperationException>();
        await Assert.That(() => DurablePoolAdministration.ChangeAsync(otherPool, database, request.Pool, NewOrdering, default))
            .Throws<InvalidOperationException>();
        await Assert.That(await StoredPolicyAsync(connection, request.Pool)).IsEqualTo(OldOrderingIdentity);

        await DurablePoolAdministration.ChangeAsync(newHost, database, request.Pool, NewOrdering, default);

        await Assert.That(await StoredPolicyAsync(connection, request.Pool)).IsNotEqualTo(OldOrderingIdentity);
    }

    private static string OldOrderingIdentity => new AllocationLimits { Pool = 1, PerTenant = 1, VirtualPriority = OldOrdering }.OrderingIdentity;

    private static AllocationLimits Ordered(DurableVirtualPriority ordering) => new() { Pool = 10, PerTenant = 10, VirtualPriority = ordering };

    private async Task<IntentStatus> RecordPendingAsync(NpgsqlConnection connection, AllocationRequest request, AllocationLimits limits) =>
        await InTransactionAsync(connection, async tx =>
        {
            await this.allocator.SetGenerationAsync(tx, request.Tenant, request.Scope, request.Generation);
            return await this.allocator.RecordWorkflowIntentAsync(tx, request, new() { Pool = 32, PerTenant = 16 }, 0, limits, default);
        });

    private static async Task<long> VirtualTimeAsync(NpgsqlConnection connection, AllocationRequest request) =>
        (long)((await ExecuteAsync(connection, null,
            "SELECT virtual_time FROM bifrost_allocation.workflow_pending WHERE tenant = $1 AND invocation_id = $2",
            request.Tenant, request.InvocationId)) ?? throw new InvalidOperationException("Expected non-null value."));

    private static async Task<string?> StoredPolicyAsync(NpgsqlConnection connection, string pool) =>
        await ExecuteAsync(connection, null, "SELECT virtual_policy FROM bifrost_allocation.pool WHERE pool = $1", pool) as string;

    private static CompiledService CompileOrderedService()
    {
        var service = Service.Create("ordering-change-test");
        var payload = new Schema<string>("ordering.payload");
        var pool = service.Pool("reports");
        service.Job("report", 1, payload, payload).In(pool).Handler("report.worker");
        return ServiceCompiler.Compile(service.Build()).Service ?? throw new InvalidOperationException("Expected non-null value.");
    }
}
