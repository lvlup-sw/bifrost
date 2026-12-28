using Bifrost.Postgres;
using Npgsql;

using Bifrost.Durable.Allocation;

namespace Bifrost.Durable.Tests;

public sealed partial class PostgresAllocatorTests
{
    private static ValueTask<DateTimeOffset?> AuthorizeNative(Bifrost.Execution.Continuation.DispatchAddress address,
        CancellationToken cancellationToken) => ValueTask.FromResult<DateTimeOffset?>(DateTimeOffset.MaxValue);

    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task IndexedTurnsRecoverFromExpiredKeyAndStripeHeads(bool relaxed)
    {
        await using var database = await this.StartAsync();
        await using var connectionScope = await WorkflowConnectionScope.OpenAsync(database);
        var connection = connectionScope.Connection;
        var limits = new AllocationLimits { Pool = 4, PerTenant = 4, FairnessKey = new() { Pending = 4, Concurrency = 1 }, RelaxedPriority = relaxed ? new(4, 1) : null };
        var template = NewRequest();
        var stale = template with { FairnessKey = "a", Deadline = DateTimeOffset.UtcNow.AddMinutes(-1) };
        var cold = template with { FairnessKey = "b", InvocationId = Guid.NewGuid(), OperationKey = "cold" };
        var fresh = template with { FairnessKey = "a", InvocationId = Guid.NewGuid(), OperationKey = "fresh" };
        await InTransactionAsync(connection, async tx =>
        {
            await this.allocator.SetGenerationAsync(tx, template.Tenant, template.Scope, 1);
            foreach (var req in new[] { stale, cold, fresh })
                await Assert.That(await this.allocator.RecordWorkflowIntentAsync(tx, req, new() { Pool = 4, PerTenant = 4 }, 0, limits, default)).IsEqualTo(IntentStatus.Recorded);
            foreach (var req in new[] { cold, fresh })
            {
                var next = await this.allocator.GrantNextWorkflowAsync(tx, template.Pool, limits, AuthorizeNative, default);
                await Assert.That((next.Result.Receipt ?? throw new InvalidOperationException("Expected non-null value.")).InvocationId).IsEqualTo(req.InvocationId);
            }

            return true;
        });
    }

    // Roll back a selection to learn the winning hot request with either ranking algorithm.
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task GrantNextHonorsTenantAndKeyTurnsBusyFencesAndCapacity(bool relaxed)
    {
        await using var database = await this.StartAsync();
        await using var connectionScope = await WorkflowConnectionScope.OpenAsync(database);
        var connection = connectionScope.Connection;
        await using var blockerScope = await WorkflowConnectionScope.OpenAsync(database);
        var blocker = blockerScope.Connection;
        var pool = Guid.NewGuid().ToString("N");
        var limits = new AllocationLimits { Pool = 3, PerTenant = 2, FairnessKey = new() { Pending = 8, Concurrency = 1 }, RelaxedPriority = relaxed ? new(2, 2) : null };
        var requests = new[] { ("a", "hot"), ("a", "hot"), ("a", "cold"), ("b", "hot"), ("b", "hot"), ("b", "cold") }
            .Select(item => NewRequest() with { Tenant = item.Item1, Scope = Guid.NewGuid().ToString("N"), Pool = pool, FairnessKey = item.Item2 }).ToArray();
        await InTransactionAsync(connection, async tx =>
        {
            foreach (var request in requests)
            {
                await this.allocator.SetGenerationAsync(tx, request.Tenant, request.Scope, request.Generation);
                await Assert.That(await this.allocator.RecordWorkflowIntentAsync(tx, request, new() { Pool = 8, PerTenant = 8 }, 0, limits, default))
                    .IsEqualTo(IntentStatus.Recorded);
            }

            return true;
        });

        AllocationRequest first;
        await using (var probe = await connection.BeginTransactionAsync())
        {
            first = Granted(await Next(probe));
            await probe.RollbackAsync();
        }

        await using (var held = await blocker.BeginTransactionAsync())
        {
            await PostgresAllocator.LockGenerationAsync(held, first.Tenant, first.Scope, default);
            using var timeout = new CancellationTokenSource(TestTiming.Deadline(TimeSpan.FromSeconds(3)));
            var busy = await InTransactionAsync(connection, tx => this.allocator.GrantNextWorkflowAsync(tx, pool, limits,
                RejectUnexpectedAuthorization, timeout.Token));
            await Assert.That(busy.Result.Status).IsEqualTo(AdmissionStatus.Full);
            await held.RollbackAsync();
        }

        var grants = new List<AdmissionResult>();
        foreach (var (tenant, key) in new[] { ("a", "hot"), ("b", "hot"), ("a", "cold") })
        {
            var result = await InTransactionAsync(connection, Next);
            var winner = Granted(result);
            await Assert.That((winner.Tenant, winner.FairnessKey)).IsEqualTo((tenant, key));
            grants.Add(result);
        }

        await Assert.That((await InTransactionAsync(connection, Next)).Status).IsEqualTo(AdmissionStatus.Full);
        await InTransactionAsync(connection, async tx =>
        {
            var work = grants[1].Receipt!.WorkId;
            var lease = await this.allocator.ClaimAsync(tx, "b", work, TimeSpan.FromMinutes(1));
            return await this.allocator.CompleteAsync(tx, "b", work, lease!.LeaseId, Success);
        });
        var fourth = Granted(await InTransactionAsync(connection, Next));
        await Assert.That((fourth.Tenant, fourth.FairnessKey)).IsEqualTo(("b", "cold"));

        if (!relaxed && RuntimeObservations.Directory is not null)
        {
            await this.CaptureTurnsAsync(connection);
        }

        static ValueTask<DateTimeOffset?> RejectUnexpectedAuthorization(
            Bifrost.Execution.Continuation.DispatchAddress address,
            CancellationToken cancellationToken) =>
            throw new InvalidOperationException("A busy winning fence must defer the whole turn.");

        async Task<AdmissionResult> Next(NpgsqlTransaction tx) =>
            (await this.allocator.GrantNextWorkflowAsync(tx, pool, limits, AuthorizeNative, default)).Result;
        AllocationRequest Granted(AdmissionResult result) => requests.Single(r => r.InvocationId == result.Receipt!.InvocationId);
    }

    // The setup connection stays open while eight attempts hold one connection each, so the pool needs nine.
    [Test]
    [Arguments(2, 8, 8, 2)]
    [Arguments(8, 2, 8, 2)]
    [Arguments(8, 8, 1, 1)]
    public async Task ConcurrentNextGrantsRespectEachActiveCap(int poolCap, int tenantCap, int keyCap, int expected)
    {
        await using var database = await this.StartAsync(minimumPoolSize: 9);
        await using var setupScope = await WorkflowConnectionScope.OpenAsync(database);
        var setup = setupScope.Connection;
        var template = NewRequest() with { FairnessKey = "hot" };
        var limits = new AllocationLimits { Pool = poolCap, PerTenant = tenantCap, FairnessKey = new() { Pending = 8, Concurrency = keyCap }, RelaxedPriority = new(2, 2) };
        await InTransactionAsync(setup, async tx =>
        {
            await this.allocator.SetGenerationAsync(tx, template.Tenant, template.Scope, template.Generation);
            for (int i = 0; i < 8; i++)
            {
                var request = template with { InvocationId = Guid.NewGuid(), OperationKey = $"op-{i}" };
                await Assert.That(await this.allocator.RecordWorkflowIntentAsync(tx, request, new() { Pool = 8, PerTenant = 8 }, 0, limits, default))
                    .IsEqualTo(IntentStatus.Recorded);
            }

            return true;
        });

        using var timeout = new CancellationTokenSource(TestTiming.Deadline(TimeSpan.FromSeconds(15)));
        int connected = 0;
        var gate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var attempts = Enumerable.Range(0, 8).Select(_ => Attempt()).ToArray();
        var receipts = (await Task.WhenAll(attempts)).Where(r => r.Status == AdmissionStatus.Accepted)
            .Select(r => r.Receipt!.WorkId).ToArray();
        await Assert.That(receipts.Length).IsEqualTo(expected);
        await Assert.That(receipts.Distinct().Count()).IsEqualTo(expected);

        async Task<AdmissionResult> Attempt()
        {
            await using var connectionScope = await WorkflowConnectionScope.OpenAsync(database);
            var connection = connectionScope.Connection;
            if (Interlocked.Increment(ref connected) == 8) gate.SetResult();
            await gate.Task.WaitAsync(timeout.Token);
            return (await InTransactionAsync(connection, tx =>
                this.allocator.GrantNextWorkflowAsync(tx, template.Pool, limits, AuthorizeNative, default))).Result;
        }
    }

    [Test]
    public async Task DeferredOwnerAndExpiredExternalCutoffDoNotMintAReceipt()
    {
        await using var database = await this.StartAsync();
        await using var connectionScope = await WorkflowConnectionScope.OpenAsync(database);
        var connection = connectionScope.Connection;
        var request = NewRequest();
        await InTransactionAsync(connection, async tx =>
        {
            await this.allocator.SetGenerationAsync(tx, request.Tenant, request.Scope, request.Generation);
            return await this.allocator.RecordWorkflowIntentAsync(tx, request, new() { Pool = 1, PerTenant = 1 }, 0, Limits, default);
        });
        var deferred = await InTransactionAsync(connection, tx => this.allocator.GrantNextWorkflowAsync(tx, request.Pool,
            Limits, (_, _) => ValueTask.FromResult<DateTimeOffset?>(null), default));
        await Assert.That(deferred.Result.Status).IsEqualTo(AdmissionStatus.Full);
        var expired = await InTransactionAsync(connection, tx => this.allocator.GrantNextWorkflowAsync(tx, request.Pool,
            Limits, (_, _) => ValueTask.FromResult<DateTimeOffset?>(DateTimeOffset.UnixEpoch), default));
        await Assert.That(expired.Result.Status).IsEqualTo(AdmissionStatus.InvalidPolicy);
        var empty = await InTransactionAsync(connection, tx => this.allocator.GrantNextWorkflowAsync(tx, request.Pool,
            Limits, AuthorizeNative, default));
        await Assert.That(empty.Address).IsNull();
        await Assert.That(await InTransactionAsync(connection, tx =>
            this.allocator.FindReceiptAsync(tx, request.Tenant, request.Scope, request.Pool, request.OperationKey))).IsNull();
    }
}
