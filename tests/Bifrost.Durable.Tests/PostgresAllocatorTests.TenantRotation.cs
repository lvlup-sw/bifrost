using Bifrost.Durable.Allocation;
using Bifrost.Execution;
using Bifrost.Postgres;
using TUnit.Core;

namespace Bifrost.Durable.Tests;

public sealed partial class PostgresAllocatorTests
{
    // Check the offset produced by real admission before moving its wall clock to the fixture time.
    [Test]
    public async Task SixOriginalAdmissionsPreserveTenantRotationClassCreditAndTies()
    {
        await using var database = await this.StartAsync();
        await using var connectionScope = await WorkflowConnectionScope.OpenAsync(database);
        var connection = connectionScope.Connection;
        var pool = Guid.NewGuid().ToString("N");
        var limits = new AllocationLimits { Pool = 1, PerTenant = 1, VirtualPriority = new(TimeSpan.FromSeconds(10), TimeSpan.Zero) };
        (string Tenant, string Key, int Seconds, PoolWorkClass Class)[] vector =
        [
            ("a", "a-batch", 0, PoolWorkClass.Batch),
            ("a", "a-interactive", 5, PoolWorkClass.Interactive),
            ("b", "b-batch", 6, PoolWorkClass.Batch),
            ("a", "a-tied-interactive", 10, PoolWorkClass.Interactive),
            ("a", "a-later-interactive", 15, PoolWorkClass.Interactive),
            ("c", "c-batch", 15, PoolWorkClass.Batch),
        ];
        var pending = new List<AllocationRequest>();
        foreach (var entry in vector)
        {
            var request = NewRequest() with { Tenant = entry.Tenant, Scope = pool, Pool = pool, OperationKey = entry.Key, WorkClass = entry.Class };
            await InTransactionAsync(connection, async tx =>
            {
                await this.allocator.SetGenerationAsync(tx, request.Tenant, request.Scope, request.Generation);
                var before = (long)(await ExecuteAsync(connection, tx, "SELECT (EXTRACT(EPOCH FROM clock_timestamp()) * 1000000)::bigint"))!;
                var status = await this.allocator.RecordWorkflowIntentAsync(tx, request, new() { Pool = 12, PerTenant = 12 }, 0, limits, default);
                await Assert.That(status).IsEqualTo(IntentStatus.Recorded);

                long offset = entry.Class == PoolWorkClass.Interactive ? -10_000_000L : 0;
                var changed = await ExecuteAsync(connection, tx, """
                    UPDATE bifrost_allocation.workflow_pending SET virtual_time = $1
                    WHERE tenant = $2 AND invocation_id = $3 AND virtual_time BETWEEN $4 + $5
                        AND (EXTRACT(EPOCH FROM clock_timestamp()) * 1000000)::bigint + $5
                    RETURNING position
                    """, entry.Seconds * 1_000_000L + offset, entry.Tenant, request.InvocationId, before, offset);
                await Assert.That(changed).IsNotNull();
                return status;
            });
            pending.Add(request);
        }

        var selected = new List<string>();
        while (pending.Count > 0)
        {
            await HandleInTransactionAsync(connection, limits, pending, selected);
        }

        await Assert.That(string.Join(",", selected)).IsEqualTo("a-interactive,b-batch,c-batch,a-batch,a-tied-interactive,a-later-interactive");

        async ValueTask HandleInTransactionAsync(
            Npgsql.NpgsqlConnection connection,
            AllocationLimits limits,
            List<AllocationRequest> pending,
            List<string> selected)
        {
            AllocationRequest? next = null;
            foreach (var request in pending)
            {
                var result = await InTransactionAsync(connection, tx => this.allocator.AdmitWorkflowAsync(tx, request, limits, default));
                if (result.Status == AdmissionStatus.Full)
                {
                    continue;
                }

                await Assert.That(result.Status).IsEqualTo(AdmissionStatus.Accepted);
                var work = result.Receipt!.WorkId;
                var claim = await InTransactionAsync(connection, tx => this.allocator.ClaimAsync(tx, request.Tenant, work, TimeSpan.FromMinutes(1)));
                var outcome = await InTransactionAsync(connection, tx => this.allocator.CompleteAsync(tx, request.Tenant, work, claim!.LeaseId, Success));
                await Assert.That(outcome.Status).IsEqualTo(OutcomeStatus.Applied);
                next = request;
                break;
            }

            await Assert.That(next).IsNotNull();
            selected.Add(next!.OperationKey);
            pending.Remove(next);
        }
    }
}
