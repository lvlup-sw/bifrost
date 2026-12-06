using Npgsql;

using Strategos.Durable.Allocation;

namespace Strategos.Durable.Tests;

public sealed partial class PostgresAllocatorTests
{
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task KeyMarkerAndReceiptRecoverTogetherAfterConnectionDeath(bool committed)
    {
        await using var database = await this.StartAsync();
        await using var inspector = await database.OpenConnectionAsync();
        var first = NewRequest() with { FairnessKey = "one" };
        var sibling = first with { InvocationId = Guid.NewGuid(), Scope = "sibling", OperationKey = "sibling" };
        var second = first with { InvocationId = Guid.NewGuid(), Scope = "next", OperationKey = "next", FairnessKey = "two" };
        var limits = new AllocationLimits(2, 2) { FairnessKey = new(4, 1) };
        await this.ReserveTurnsAsync(inspector, limits, first, sibling, second);

        await using var worker = await database.OpenConnectionAsync();
        await using var interrupted = await worker.BeginTransactionAsync();
        var original = await this.allocator.AdmitWorkflowAsync(interrupted, first, limits, default);
        await Assert.That(original.Status).IsEqualTo(AdmissionStatus.Accepted);
        if (committed)
        {
            await interrupted.CommitAsync();
        }

        await Assert.That(await ExecuteAsync(inspector, null, "SELECT pg_terminate_backend($1)", worker.ProcessID)).IsEqualTo(true);
        await Assert.ThrowsAsync<NpgsqlException>(() => ExecuteAsync(worker, committed ? null : interrupted, "SELECT 1"));
        var marked = await ExecuteAsync(inspector, null, """
            SELECT last_turn IS NOT NULL FROM strategos_allocation.workflow_key_turn
            WHERE pool = $1 AND tenant = $2 AND fairness_key = $3
            """, first.Pool, first.Tenant, first.FairnessKey!);
        await Assert.That(marked).IsEqualTo(committed);
        var pending = await ExecuteAsync(inspector, null,
            "SELECT count(*) FROM strategos_allocation.workflow_pending WHERE pool = $1", first.Pool);
        await Assert.That(pending).IsEqualTo(committed ? 2L : 3L);

        var retry = await InTransactionAsync(inspector, tx => this.allocator.AdmitWorkflowAsync(tx, first, limits, default));
        await Assert.That(retry.Status).IsEqualTo(committed ? AdmissionStatus.Duplicate : AdmissionStatus.Accepted);
        await Assert.That(retry.Receipt!.WorkId == original.Receipt!.WorkId).IsEqualTo(committed);
        await Assert.That((await InTransactionAsync(inspector, tx => this.allocator.AdmitWorkflowAsync(tx, first, limits, default))).Receipt)
            .IsEqualTo(retry.Receipt);
        await Assert.That((await InTransactionAsync(inspector, tx => this.allocator.AdmitWorkflowAsync(tx, sibling, limits, default))).Status)
            .IsEqualTo(AdmissionStatus.Full);
        await Assert.That((await InTransactionAsync(inspector, tx => this.allocator.AdmitWorkflowAsync(tx, second, limits, default))).Status)
            .IsEqualTo(AdmissionStatus.Accepted);
        await Assert.That(await ExecuteAsync(inspector, null,
            "SELECT count(*) FROM strategos_allocation.workflow_key_turn WHERE pool = $1", first.Pool)).IsEqualTo(1L);

        // Generation cleanup has no grant to rotate. It must reclaim the last key marker as well.
        await InTransactionAsync(inspector, tx => this.allocator.SetGenerationAsync(tx, sibling.Tenant, sibling.Scope, 2));
        await Assert.That(await ExecuteAsync(inspector, null,
            "SELECT count(*) FROM strategos_allocation.workflow_key_turn WHERE pool = $1", first.Pool)).IsEqualTo(0L);
    }

    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task IndependentScopesRespectKeyRotationAndPoolCapacityDuringConcurrentGrants(bool relaxed)
    {
        await using var database = await this.StartAsync();
        await using var firstConnection = await database.OpenConnectionAsync();
        await using var secondConnection = await database.OpenConnectionAsync();
        await using var reader = await database.OpenConnectionAsync();
        var first = NewRequest() with { FairnessKey = "hot" };
        var sibling = first with { InvocationId = Guid.NewGuid(), Scope = "sibling", OperationKey = "sibling" };
        var cold = first with { InvocationId = Guid.NewGuid(), Scope = "cold", FairnessKey = "cold", OperationKey = "cold" };
        var limits = new AllocationLimits(1, 1) { FairnessKey = new(4, 1), RelaxedPriority = relaxed ? new(1, 1) : null };
        await this.ReserveTurnsAsync(reader, limits, first, sibling);
        await using var grant = await firstConnection.BeginTransactionAsync();
        var accepted = await this.allocator.AdmitWorkflowAsync(grant, first, limits, default);
        await Assert.That(accepted.Status).IsEqualTo(AdmissionStatus.Accepted);
        // Cold arrival waits on the physical pool. Its position follows the just-granted hot turn.
        var arrival = this.ReserveTurnsAsync(secondConnection, limits, cold);
        await WaitUntilBlockedAsync(reader, secondConnection.ProcessID);
        await grant.CommitAsync();
        await arrival;
        var full = await InTransactionAsync(secondConnection, tx => this.allocator.AdmitWorkflowAsync(tx, cold, limits, default));
        await Assert.That(full.Status).IsEqualTo(AdmissionStatus.Full);
        await Assert.That(await ExecuteAsync(reader, null, """
            SELECT count(*) FROM strategos_allocation.intent WHERE pool = $1 AND work_id IS NOT NULL AND outcome_kind IS NULL
            """, first.Pool)).IsEqualTo(1L);

        await InTransactionAsync(firstConnection, async tx =>
        {
            var lease = await this.allocator.ClaimAsync(tx, first.Tenant, accepted.Receipt!.WorkId, TimeSpan.FromMinutes(1));
            return await this.allocator.CompleteAsync(tx, first.Tenant, accepted.Receipt.WorkId, lease!.LeaseId, Success);
        });
        // A later arrival follows the hot key's existing turn; a grant moves hot behind cold.
        var losingPoll = await InTransactionAsync(secondConnection, tx => this.allocator.AdmitWorkflowAsync(tx, cold, limits, default));
        await Assert.That(losingPoll.Status).IsEqualTo(AdmissionStatus.Full);
        var next = await InTransactionAsync(firstConnection, tx => this.allocator.AdmitWorkflowAsync(tx, sibling, limits, default));
        await Assert.That(next.Status).IsEqualTo(AdmissionStatus.Accepted);
        await InTransactionAsync(firstConnection, async tx =>
        {
            var lease = await this.allocator.ClaimAsync(tx, first.Tenant, next.Receipt!.WorkId, TimeSpan.FromMinutes(1));
            return await this.allocator.CompleteAsync(tx, first.Tenant, next.Receipt.WorkId, lease!.LeaseId, Success);
        });
        var last = await InTransactionAsync(secondConnection, tx => this.allocator.AdmitWorkflowAsync(tx, cold, limits, default));
        await Assert.That(last.Status).IsEqualTo(AdmissionStatus.Accepted);
        await Assert.That(await ExecuteAsync(reader, null,
            "SELECT count(*) FROM strategos_allocation.workflow_key_turn WHERE pool = $1", first.Pool)).IsEqualTo(0L);
    }

    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task CleanupAndReserveTakePoolBeforeSharedMarker(bool scheduled)
    {
        await using var database = await this.StartAsync();
        await using var reserver = await database.OpenConnectionAsync();
        await using var closer = await database.OpenConnectionAsync();
        await using var observer = await database.OpenConnectionAsync();
        var prior = NewRequest() with { FairnessKey = "shared" };
        var next = prior with { InvocationId = Guid.NewGuid(), OperationKey = "replacement", Generation = scheduled ? 1 : 2 };
        var competing = prior with { InvocationId = Guid.NewGuid(), Scope = "other", OperationKey = "other" };
        var limits = new AllocationLimits(2, 2) { FairnessKey = new(8, 2) };
        await this.ReserveTurnsAsync(observer, limits, prior);
        await using var writer = await reserver.BeginTransactionAsync();
        await this.allocator.SetGenerationAsync(writer, competing.Tenant, competing.Scope, competing.Generation);
        await ExecuteAsync(reserver, writer, "SELECT pool FROM strategos_allocation.pool WHERE pool=$1 FOR UPDATE", prior.Pool);
        var replace = ReplaceAsync();
        await WaitUntilBlockedAsync(observer, closer.ProcessID);
        var reservation = await this.allocator.RecordWorkflowIntentAsync(writer, competing, new(8, 8), 0, limits, default);
        await Assert.That(reservation).IsEqualTo(IntentStatus.Recorded);
        await writer.CommitAsync();
        await replace;
        await Assert.That(await ExecuteAsync(observer, null, """
            SELECT pending_count FROM strategos_allocation.workflow_key_turn WHERE pool = $1 AND tenant = $2 AND fairness_key = $3
            """, prior.Pool, prior.Tenant, prior.FairnessKey!)).IsEqualTo(2L);

        async Task ReplaceAsync()
        {
            await using var tx = await closer.BeginTransactionAsync();
            if (scheduled)
            {
                await PostgresAllocator.CloseScheduledPendingAsync(tx,
                    [new(prior.Tenant, prior.Scope, prior.Generation, prior.InvocationId, prior.OperationKey)], default);
            }
            else
            {
                await this.allocator.SetGenerationAsync(tx, next.Tenant, next.Scope, next.Generation);
            }

            var recorded = await this.allocator.RecordWorkflowIntentAsync(tx, next, new(8, 8), 0, limits, default);
            await Assert.That(recorded).IsEqualTo(IntentStatus.Recorded);
            await tx.CommitAsync();
        }
    }

    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task EachTenantOwnsItsKeyTurnWhenKeyNamesMatch(bool relaxed)
    {
        await using var database = await this.StartAsync();
        await using var connection = await database.OpenConnectionAsync();
        var baseRequest = NewRequest();
        var limits = new AllocationLimits(1, 1) { FairnessKey = new(4, 1), RelaxedPriority = relaxed ? new(1, 1) : null };
        var pending = new List<AllocationRequest>();
        foreach (string tenant in new[] { "left", "right" })
        {
            foreach (string key in new[] { "hot", "hot", "cold" })
            {
                var id = Guid.NewGuid();
                pending.Add(baseRequest with { Tenant = tenant, Scope = id.ToString("N"), InvocationId = id,
                    OperationKey = id.ToString("N"), FairnessKey = key });
            }
        }

        await this.ReserveTurnsAsync(connection, limits, pending.ToArray());
        var grants = new List<string>();
        while (pending.Count > 0)
        {
            // Reverse polling order so the client does not impose the expected rotation.
            AllocationRequest? winner = null;
            foreach (var request in pending.AsEnumerable().Reverse())
            {
                var grant = await InTransactionAsync(connection, tx => this.allocator.AdmitWorkflowAsync(tx, request, limits, default));
                if (grant.Status == AdmissionStatus.Full)
                {
                    continue;
                }

                await Assert.That(grant.Status).IsEqualTo(AdmissionStatus.Accepted);
                var work = grant.Receipt!.WorkId;
                await InTransactionAsync(connection, async tx =>
                {
                    var lease = await this.allocator.ClaimAsync(tx, request.Tenant, work, TimeSpan.FromMinutes(1));
                    return await this.allocator.CompleteAsync(tx, request.Tenant, work, lease!.LeaseId, Success);
                });
                winner = request;
                break;
            }

            await Assert.That(winner).IsNotNull();
            grants.Add(winner!.Tenant + "/" + winner.FairnessKey);
            pending.Remove(winner);
        }

        await Assert.That(string.Join(",", grants)).IsEqualTo("left/hot,right/hot,left/cold,right/cold,left/hot,right/hot");
    }

    private async Task ReserveTurnsAsync(NpgsqlConnection connection, AllocationLimits limits, params AllocationRequest[] requests)
    {
        await using var tx = await connection.BeginTransactionAsync();
        foreach (var request in requests)
        {
            await this.allocator.SetGenerationAsync(tx, request.Tenant, request.Scope, request.Generation);
            var reserved = await this.allocator.RecordWorkflowIntentAsync(tx, request, new(8, 8), 0, limits, default);
            await Assert.That(reserved).IsEqualTo(IntentStatus.Recorded);
        }

        await tx.CommitAsync();
    }
}
