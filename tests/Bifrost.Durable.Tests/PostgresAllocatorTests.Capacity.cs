using Bifrost.Durable.Allocation;
using Bifrost.Execution;
using Bifrost.Postgres;

namespace Bifrost.Durable.Tests;

public sealed partial class PostgresAllocatorTests
{
    [Test]
    [Arguments(CapacityMode.Protected, 10)]
    [Arguments(CapacityMode.Elastic, 10)]
    [Arguments(CapacityMode.Elastic, 550)]
    public async Task CapacityReservationsRotateReturningTenantsAcrossCompetingGrantsAndHandoff(CapacityMode mode, int slots)
    {
        await using var database = await this.StartAsync();
        await using var leftScope = await WorkflowConnectionScope.OpenAsync(database);
        var left = leftScope.Connection;
        await using var rightScope = await WorkflowConnectionScope.OpenAsync(database);
        var right = rightScope.Connection;
        var pool = "floor-" + Guid.NewGuid().ToString("N");
        var policy = new TenantCapacityPolicy(1, mode, 1, [new("A", 2, slots), new("B", 2, slots)]);
        var limits = new AllocationLimits { Pool = slots, PerTenant = slots, Capacity = policy };
        var pending = new WorkflowPendingLimits { Pool = 1200, PerTenant = 1200 };
        var lease = TimeSpan.FromMinutes(3);
        var due = DateTimeOffset.UtcNow.AddHours(1);

        Task Enqueue(string tenant, int count) => InTransactionAsync(left, async tx =>
        {
            await this.allocator.SetGenerationAsync(tx, tenant, pool, 1);
            for (int i = 0; i < count; ++i)
            {
                var id = Guid.NewGuid();
                var request = new AllocationRequest(tenant, pool, 1, id, pool, id.ToString("N"), "{}", due);
                var status = await this.allocator.RecordWorkflowIntentAsync(tx, request, pending, 7, limits);
                if (status != IntentStatus.Recorded) throw new InvalidOperationException(status.ToString());
            }

            return true;
        });

        await Enqueue("A", slots + (slots == 550 ? 401 : 4));
        await using (var held = await left.BeginTransactionAsync())
        {
            await using var hold = left.CreateCommand();
            hold.Transaction = held;
            hold.CommandText = "SELECT pool FROM bifrost_allocation.pool WHERE pool = $1 FOR UPDATE";
            PgParamBuilder.For(hold.Parameters).Text(pool);
            await Assert.That((string?)await hold.ExecuteScalarAsync()).IsEqualTo(pool);
            using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(5));
            await Assert.That(await this.allocator.GrantBatchAsync(right, pool, slots, limits, lease, deadline.Token)).IsEmpty();
            await held.RollbackAsync();
        }

        var batches = await Task.WhenAll(this.allocator.GrantBatchAsync(left, pool, slots, limits, lease),
            this.allocator.GrantBatchAsync(right, pool, slots, limits, lease));
        var frames = new List<int[]>();
        async Task ObserveAsync()
        {
            if (RuntimeObservations.Directory is null || slots != 10) return;
            await using var tx = await left.BeginTransactionAsync();
            var a = await PostgresAllocator.ReadCapacityAsync(tx, pool, "A");
            var b = await PostgresAllocator.ReadCapacityAsync(tx, pool, "B");
            var c = await PostgresAllocator.ReadCapacityAsync(tx, pool, "C");
            frames.Add([(int)(a ?? throw new InvalidOperationException("Expected non-null value.")).Allocated, (int)(b ?? throw new InvalidOperationException("Expected non-null value.")).Allocated, (int)(c ?? throw new InvalidOperationException("Expected non-null value.")).Allocated]);
            await FencedCommit.CommitOnceAsync(tx);
        }

        var hot = batches.SelectMany(batch => batch).ToArray();
        await ObserveAsync();
        await Assert.That(hot.Length).IsEqualTo(mode == CapacityMode.Protected ? slots - 2 : slots);
        await Assert.That(hot.All(grant => grant.Rank == -7)).IsTrue();
        await Assert.That(hot.Select(item => item.WorkId).Distinct().Count()).IsEqualTo(hot.Length);
        await Enqueue("C", 3);
        await Enqueue("B", 2);

        static AllocationCompletionItem Done(AllocatedWorkGrant work) =>
            new(work.Tenant, work.WorkId, (work.Lease ?? throw new InvalidOperationException("Expected non-null value.")).LeaseId, new(AllocationOutcomeKind.Succeeded, "proof"));

        var immediate = await this.allocator.GrantBatchAsync(right, pool, 3, limits, lease);
        await Assert.That(immediate.Count).IsEqualTo(mode == CapacityMode.Protected ? 2 : 0);
        await ObserveAsync();
        var first = await this.allocator.HandoffBatchAsync(left, [Done(hot[0]), Done(hot[1])], pool, 2, limits, lease);
        await Assert.That(first.Completed.Count).IsEqualTo(2);
        await Assert.That(first.Granted.Count).IsEqualTo(2);
        await ObserveAsync();
        var owners = mode == CapacityMode.Protected ? immediate : first.Granted;
        await Assert.That(owners.All(entry => entry.Tenant == "B")).IsTrue();
        var excess = mode == CapacityMode.Protected ? first.Granted :
            (await this.allocator.HandoffBatchAsync(right, [Done(hot[2]), Done(hot[3])], pool, 2, limits, lease)).Granted;
        await Assert.That(excess.Count(entry => entry.Tenant == "C")).IsEqualTo(1);
        await ObserveAsync();
        var stale = await this.allocator.HandoffBatchAsync(left, [Done(hot[0])], pool, 1, limits, lease);
        await Assert.That(stale.Granted.Count).IsZero();
        await ObserveAsync();
        if (!(frames.Count > 0))
        {
            return;
        }

        RuntimeObservations.Save(mode.ToString(), frames);
        if (mode == CapacityMode.Elastic) await this.CaptureResizeAsync(left);
    }

    [Test]
    public async Task CapacityClaimsPreferOutstandingOwnersAndRetireARevisionOnlyAfterDrain()
    {
        await using var database = await this.StartAsync();
        await using var connectionScope = await WorkflowConnectionScope.OpenAsync(database);
        var connection = connectionScope.Connection;
        var pool = "roster-" + Guid.NewGuid().ToString("N");
        var lease = TimeSpan.FromMinutes(1);
        var policy = new TenantCapacityPolicy(1, CapacityMode.Elastic, 2,
            [new("A", 1, 4), new("A", 1, 2, "hot"), new("B", 1, 2)]);
        var limits = new AllocationLimits
        {
            Pool = 4, PerTenant = 4, Capacity = policy, FairnessKey = new() { Concurrency = 3, Pending = 16 },
        };
        var next = limits with
        {
            Capacity = policy with { Revision = 2, Mode = CapacityMode.Protected },
            FairnessKey = new() { Concurrency = 2, Pending = 12 },
        };
        var pending = new WorkflowPendingLimits { Pool = 32, PerTenant = 16 };
        await InTransactionAsync(connection, async tx =>
        {
            foreach (var tenant in new[] { "A", "B" })
            {
                await this.allocator.SetGenerationAsync(tx, tenant, pool, 1);
                for (int index = 0; index < (tenant == "A" ? 3 : 1); ++index)
                {
                    var id = Guid.NewGuid();
                    var req = new AllocationRequest(tenant, pool, 1, id, pool, id.ToString("N"), "{}", DateTimeOffset.UtcNow.AddHours(1))
                    {
                        FairnessKey = "hot",
                    };
                    await this.allocator.RecordWorkflowIntentAsync(tx, req, pending, 0, limits);
                }
            }

            var grants = await this.allocator.GrantBatchAsync(tx, pool, 4, limits);
            await Assert.That(grants.Count).IsEqualTo(3);
            var a = grants.Where(row => row.Tenant == "A").ToArray();
            var b = grants.Single(row => row.Tenant == "B");
            var first = TestValue.Required(await this.allocator.ClaimAsync(tx, "A", a[0].WorkId, lease));
            await Assert.That(await this.allocator.ClaimAsync(tx, "A", a[1].WorkId, lease)).IsNull();
            var before = await PostgresAllocator.ReadCapacityAsync(tx, pool, "A", "hot");
            await Assert.That(before).IsNotNull();
            await Assert.That((before!.Floor, before.Ceiling, before.Allocated, before.Running, before.Borrowed, before.Waiting))
                .IsEqualTo((1, 2, 2L, 1L, 1L, 2L));
            await Assert.That(before.OldestWait).IsNotNull();
            await Assert.That(await PostgresAllocator.TryChangeCapacityAsync(tx, pool, 1, next)).IsFalse();
            var borrower = Guid.NewGuid();
            await this.allocator.SetGenerationAsync(tx, "C", pool, 1);
            var request = new AllocationRequest("C", pool, 1, borrower, pool, borrower.ToString("N"), "{}", DateTimeOffset.UtcNow.AddHours(1))
            {
                FairnessKey = "cold",
            };
            await this.allocator.RecordWorkflowIntentAsync(tx, request, pending, 0, limits);
            await Assert.That(await this.allocator.GrantBatchAsync(tx, pool, 1, limits, lease)).IsEmpty();
            var waiting = await PostgresAllocator.ReadCapacityAsync(tx, pool, "C");
            await Assert.That(((waiting ?? throw new InvalidOperationException("Expected non-null value.")).Allocated, waiting.Waiting)).IsEqualTo((0L, 1L));
            var owner = TestValue.Required(await this.allocator.ClaimAsync(tx, "B", b.WorkId, lease));
            var second = TestValue.Required(await this.allocator.ClaimAsync(tx, "A", a[1].WorkId, lease));
            var resumed = (await this.allocator.GrantBatchAsync(tx, pool, 1, limits, lease)).Single();
            await Assert.That(resumed.Tenant).IsEqualTo("C");
            await this.allocator.CompleteAsync(tx, "C", resumed.WorkId, (resumed.Lease ?? throw new InvalidOperationException("Expected non-null value.")).LeaseId, new(AllocationOutcomeKind.Succeeded, "ok"));
            foreach (var (grant, held) in new[] { (a[0], first), (a[1], second), (b, owner) })
                await this.allocator.CompleteAsync(tx, grant.Tenant, grant.WorkId, held.LeaseId, new(AllocationOutcomeKind.Succeeded, "ok"));
            var last = (await this.allocator.GrantBatchAsync(tx, pool, 1, limits, lease)).Single();
            await this.allocator.CompleteAsync(tx, "A", last.WorkId, (last.Lease ?? throw new InvalidOperationException("Expected non-null value.")).LeaseId, new(AllocationOutcomeKind.Succeeded, "ok"));
            await Assert.That(await PostgresAllocator.TryChangeCapacityAsync(tx, pool, 1, next)).IsTrue();
            await Assert.ThrowsAsync<InvalidOperationException>(() => PostgresAllocator.TryChangeCapacityAsync(tx, pool, 1, next));
            var after = await PostgresAllocator.ReadCapacityAsync(tx, pool, "A");
            await Assert.That((after ?? throw new InvalidOperationException("Expected non-null value.")).Revision).IsEqualTo(2);
            await Assert.That(after.Running).IsZero();
            await Assert.That(after.Waiting).IsZero();
            var fresh = request with { InvocationId = Guid.NewGuid(), OperationKey = "after-change" };
            await Assert.That(await this.allocator.RecordWorkflowIntentAsync(tx, fresh, pending, 0, next)).IsEqualTo(IntentStatus.Recorded);
            return true;
        });
    }
}
