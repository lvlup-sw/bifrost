using System.Collections.Concurrent;
using System.Diagnostics;
using Bifrost.Durable.Allocation;
using Bifrost.Postgres;
using Npgsql;
using NpgsqlTypes;

namespace Bifrost.Durable.Tests;

public sealed partial class GrantDepthExperiment
{
    internal sealed record Slot(Guid Invocation, Guid Work, Guid Lease, string? Payload = null, DateTime? ExpiresAt = null);

    private static async Task DrainSlotsAsync(NpgsqlDataSource source, NpgsqlConnection coordinator, PostgresAllocator allocator,
        AllocationLimits limits, int jobs, Dictionary<Guid, int> keys, string path, CancellationToken ct)
    {
        var arm = Environment.GetEnvironmentVariable("BENCH_MODE")!;
        bool indexedFront = arm is "front" or "fronthandoff";
        var mode = arm switch { "front" => "sql", "fronthandoff" => "handoff", _ => arm };
        if (mode is "sql" or "handoff") await InstallBatchAsync(coordinator, ct);
        var commits = new ConcurrentQueue<(long At, int Delta)>();
        var pending = new List<Task<int>>();
        var settled = new HashSet<Guid>();
        var counters = new int[2];
        int granted = 0, grantCommits = 0, retries = 0;
        long start = Stopwatch.GetTimestamp();
        int open = limits.Pool;
        if (mode == "handoff")
        {
            (granted, grantCommits, counters[1]) = await RunHandoffLoopAsync(coordinator, limits.Pool, indexedFront, keys, settled, commits, ct);
        }

        while (mode != "handoff" && (granted < jobs || pending.Count != 0))
        {
            if (open > 0 && granted < jobs)
            {
                int wanted = Math.Min(open, jobs - granted);
                var (group, addedGrantCommits) = await AcquireGrantGroupAsync(coordinator, allocator, limits, mode, indexedFront, wanted, commits, ct);
                grantCommits += addedGrantCommits;
                granted = EnqueueGroupWork(source, allocator, mode, group, keys, settled, granted, commits, pending, counters, ct);
                open -= group.Count;
                retries += group.Count < wanted ? 1 : 0;
                if (open > 0 && granted < jobs && group.Count == wanted) continue;
            }

            if (pending.Count == 0)
            {
                throw new InvalidOperationException("No running worker or eligible grant with backlog remaining");
            }

            if (mode == "wave") await Task.WhenAll(pending);
            else await Task.WhenAny(pending);
            open += await HarvestCompletedTasksAsync(pending);
        }

        long end = Stopwatch.GetTimestamp();
        var (active, issued, idle, maxSlotSeconds) = SummarizeCommitTimeline(commits, start, jobs, limits.Pool);
        await VerifyAndWriteRefillCsvAsync(coordinator, path, arm, jobs, start, end, active, issued, idle, maxSlotSeconds, grantCommits, counters[0], counters[1], retries, ct);
    }

    private static async Task<(int Granted, int GrantCommits, int FinishCommits)> RunHandoffLoopAsync(
        NpgsqlConnection coordinator,
        int poolLimit,
        bool indexedFront,
        Dictionary<Guid, int> keys,
        HashSet<Guid> settled,
        ConcurrentQueue<(long At, int Delta)> commits,
        CancellationToken ct)
    {
        var live = await GrantBatchAsync(coordinator, null, poolLimit, ct, indexedFront: indexedFront);
        commits.Enqueue((Stopwatch.GetTimestamp(), live.Count));
        int granted = 0, grantCommits = 1, finishCommits = 0;
        while (live.Count > 0)
        {
            granted = AssertHandoffRotation(live, keys, settled, granted);
            var (released, successors) = await HandoffAsync(coordinator, null, live, "tenant", "pool", ct, indexedFront);
            AssertAllReleased(released, live);
            long commit = Stopwatch.GetTimestamp();
            commits.Enqueue((commit, -released.Count));
            if (successors.Count > 0) commits.Enqueue((commit, successors.Count));
            finishCommits++;
            live = successors;
        }

        return (granted, grantCommits, finishCommits);
    }

    private static int AssertHandoffRotation(List<Slot> live, Dictionary<Guid, int> keys, HashSet<Guid> settled, int granted)
    {
        foreach (var ticket in live)
        {
            if (keys[ticket.Invocation] != granted++ % 8 || !settled.Add(ticket.Invocation))
                throw new InvalidOperationException("Handoff lost strict rotation");
        }

        return granted;
    }

    private static void AssertAllReleased(HashSet<Guid> released, List<Slot> live)
    {
        if (!released.SetEquals(live.Select(item => item.Work)))
            throw new InvalidOperationException("Handoff lost a completion");
    }

    private static async Task<(List<Slot> Group, int GrantCommits)> AcquireGrantGroupAsync(
        NpgsqlConnection coordinator,
        PostgresAllocator allocator,
        AllocationLimits limits,
        string mode,
        bool indexedFront,
        int wanted,
        ConcurrentQueue<(long At, int Delta)> commits,
        CancellationToken ct)
    {
        if (mode == "sql")
        {
            var sqlGroup = await GrantBatchAsync(coordinator, null, wanted, ct, indexedFront: indexedFront);
            return (sqlGroup, sqlGroup.Count != 0 ? 1 : 0);
        }

        var group = new List<Slot>();
        int grantCommits = 0;
        for (int i = 0; i < wanted; i++)
        {
            var slot = await TryGrantSingleSlotAsync(coordinator, allocator, limits, mode, ct);
            if (slot is null)
            {
                break;
            }

            group.Add(slot);
            commits.Enqueue((Stopwatch.GetTimestamp(), 1));
            grantCommits++;
        }

        return (group, grantCommits);
    }

    private static async Task<Slot?> TryGrantSingleSlotAsync(
        NpgsqlConnection coordinator,
        PostgresAllocator allocator,
        AllocationLimits limits,
        string mode,
        CancellationToken ct)
    {
        await using var tx = await coordinator.BeginTransactionAsync(ct);
        var next = await allocator.GrantNextWorkflowAsync(tx, "pool", limits,
            static (_, _) => ValueTask.FromResult<DateTimeOffset?>(DateTimeOffset.MaxValue), ct);
        if (next.Result.Receipt is not { } grant)
        {
            await tx.RollbackAsync(ct);
            return null;
        }

        var lease = mode == "fused"
            ? await allocator.ClaimAsync(tx, "tenant", grant.WorkId, TimeSpan.FromMinutes(5), ct) ?? throw new InvalidOperationException("Missing combined lease")
            : null;
        await FencedCommit.CommitOnceAsync(tx, ct);
        return new Slot(grant.InvocationId, grant.WorkId, lease?.LeaseId ?? Guid.Empty, lease?.Payload, lease?.ExpiresAt.UtcDateTime);
    }

    private static int EnqueueGroupWork(
        NpgsqlDataSource source,
        PostgresAllocator allocator,
        string mode,
        List<Slot> group,
        Dictionary<Guid, int> keys,
        HashSet<Guid> settled,
        int granted,
        ConcurrentQueue<(long At, int Delta)> commits,
        List<Task<int>> pending,
        int[] counters,
        CancellationToken ct)
    {
        if (mode == "sql" && group.Count > 0)
        {
            commits.Enqueue((Stopwatch.GetTimestamp(), group.Count));
            pending.Add(FinishBatchAsync(source, allocator, mode, group, commits, counters, ct));
        }

        foreach (var item in group)
        {
            if (mode != "sql")
            {
                pending.Add(FinishBatchAsync(source, allocator, mode, [item], commits, counters, ct));
            }

            if (keys[item.Invocation] != granted++ % 8 || !settled.Add(item.Invocation))
                throw new InvalidOperationException("Incorrect fair winner or duplicate grant");
        }

        return granted;
    }

    private static async Task<int> HarvestCompletedTasksAsync(List<Task<int>> pending)
    {
        int released = 0;
        for (int i = pending.Count - 1; i >= 0; i--)
        {
            if (!pending[i].IsCompleted) continue;
#pragma warning disable VSTHRD003
            released += await pending[i];
#pragma warning restore VSTHRD003
            pending.RemoveAt(i);
        }

        return released;
    }

    private static (int Active, int Issued, double Idle, double MaxSlotSeconds) SummarizeCommitTimeline(
        ConcurrentQueue<(long At, int Delta)> commits,
        long start,
        int jobs,
        int poolCap)
    {
        long previous = start;
        int active = 0, issued = 0;
        double idle = 0, maxSlotSeconds = 0;
        foreach (var item in commits.OrderBy(e => e.At))
        {
            if (issued < jobs)
            {
                double seconds = Stopwatch.GetElapsedTime(previous, item.At).TotalSeconds;
                idle += (poolCap - active) * seconds;
                maxSlotSeconds += poolCap * seconds;
            }

            if (item.Delta > 0) issued += item.Delta;
            active += item.Delta;
            if (active < 0 || active > poolCap) throw new InvalidOperationException("Active allocation count out of range");
            previous = item.At;
        }

        return (active, issued, idle, maxSlotSeconds);
    }

    private static async Task VerifyAndWriteRefillCsvAsync(
        NpgsqlConnection coordinator,
        string path,
        string arm,
        int jobs,
        long start,
        long end,
        int active,
        int issued,
        double idle,
        double maxSlotSeconds,
        int grantCommits,
        int leaseCommits,
        int finishCommits,
        int retries,
        CancellationToken ct)
    {
        await using var verify = new NpgsqlCommand("""
            SELECT count(*),count(DISTINCT i.work_id),count(*) FILTER (WHERE i.outcome_kind=1 AND i.ever_leased),
              (SELECT count(*) FROM bifrost_allocation.workflow_pending),
              (SELECT count(*) FROM bifrost_allocation.attempt_event WHERE kind=1),
              (SELECT count(*) FROM bifrost_allocation.attempt_event WHERE kind=3),
              extract(epoch FROM max(o.recorded_at)-min(o.recorded_at))::float8
            FROM bifrost_allocation.intent i JOIN bifrost_allocation.outcome o USING(tenant,work_id)
            """, coordinator);
        await using var reader = await verify.ExecuteReaderAsync(ct);
        await reader.ReadAsync(ct);
        if (active != 0 || issued != jobs || Enumerable.Range(0, 6).Any(i => reader.GetInt64(i) != (i == 3 ? 0 : jobs)))
            throw new InvalidOperationException("Incomplete durable drain or journal");
        double wall = Stopwatch.GetElapsedTime(start, end).TotalSeconds;
        await File.WriteAllTextAsync(path, FormattableString.Invariant(
            $"{jobs},{arm},{wall:F6},{jobs / wall:F3},{jobs / reader.GetDouble(6):F3},{idle:F6},{100 * idle / maxSlotSeconds:F2},{grantCommits},{leaseCommits},{finishCommits},{retries}\n"), ct);
    }

    private static async Task<int> FinishBatchAsync(
        NpgsqlDataSource source,
        PostgresAllocator allocator,
        string mode,
        List<Slot> batch,
        ConcurrentQueue<(long At, int Delta)> commits,
        int[] counters,
        CancellationToken ct)
    {
        await using var workerScope = await WorkflowConnectionScope.OpenAsync(source, ct);
        var worker = workerScope.Connection;
        if (mode == "sql")
        {
            var accepted = await CompleteBatchAsync(worker, null, batch, ct);
            if (accepted != batch.Count) throw new InvalidOperationException("SQL completion lost a lease");
        }
        else
        {
            await ClaimAndCompleteSingleSlotAsync(worker, allocator, batch.Single(), counters, ct);
        }

        commits.Enqueue((Stopwatch.GetTimestamp(), -batch.Count));
        Interlocked.Increment(ref counters[1]);
        return batch.Count;
    }

    private static async Task ClaimAndCompleteSingleSlotAsync(
        NpgsqlConnection worker,
        PostgresAllocator allocator,
        Slot item,
        int[] counters,
        CancellationToken ct)
    {
        var id = item.Lease;
        if (id == Guid.Empty)
        {
            await using var claim = await worker.BeginTransactionAsync(ct);
            var lease = await allocator.ClaimAsync(claim, "tenant", item.Work, TimeSpan.FromMinutes(5), ct);
            await FencedCommit.CommitOnceAsync(claim, ct);
            id = lease?.LeaseId ?? throw new InvalidOperationException("Missing lease");
            Interlocked.Increment(ref counters[0]);
        }

        await using var finish = await worker.BeginTransactionAsync(ct);
        var outcome = await allocator.CompleteAsync(finish, "tenant", item.Work, id, new(AllocationOutcomeKind.Succeeded, "done"), ct);
        if (outcome.Status != OutcomeStatus.Applied) throw new InvalidOperationException("Missing outcome");
        await FencedCommit.CommitOnceAsync(finish, ct);
    }

    internal static async Task InstallBatchAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        var sql = Path.Combine(Path.GetDirectoryName(Environment.GetEnvironmentVariable("BENCH_SCHEMA"))!, "batches.sql");
        await using var command = new NpgsqlCommand(await File.ReadAllTextAsync(sql, ct), connection);
        await command.ExecuteNonQueryAsync(ct);
        await using var positions = new NpgsqlCommand("""
            SELECT s.position,d.a,d.b,d.origin FROM (
                SELECT position FROM bifrost_allocation.workflow_pending UNION SELECT last_workflow_position FROM bifrost_allocation.pool
                UNION VALUES (0),(1),(161803398)) s LEFT JOIN LATERAL bifrost_allocation.bench_draw(s.position) d ON true
            """, connection);
        await using var rows = await positions.ExecuteReaderAsync(ct);
        while (await rows.ReadAsync(ct))
        {
            long seed = rows.GetInt64(0);
            var draw = new Random(unchecked((int)(seed ^ (seed >> 32))));
            for (int i = 1; i <= 3; i++)
                if (rows.GetInt32(i) != draw.Next(4)) throw new InvalidOperationException($"Unsupported SQL ranking cursor {seed}");
        }
    }

    internal static async Task<List<Slot>> GrantBatchAsync(NpgsqlConnection connection, NpgsqlTransaction? tx, int count, CancellationToken ct,
        string pool = "pool", int poolCap = 4, int tenantCap = 4, bool indexedFront = false)
    {
        await using var command = new NpgsqlCommand("SELECT * FROM bifrost_allocation.bench_grant($1,$2,$3,$4,$5)", connection, tx);
        PgParamBuilder.For(command.Parameters)
            .Text(pool)
            .Int(count)
            .Int(poolCap)
            .Int(tenantCap)
            .Bool(indexedFront);
        var slots = new List<Slot>();
        await using var rows = await command.ExecuteReaderAsync(ct);
        while (await rows.ReadAsync(ct)) slots.Add(new(rows.GetGuid(0), rows.GetGuid(1), rows.GetGuid(2), rows.GetString(3), rows.GetDateTime(4)));
        return slots;
    }

    internal static async Task<(HashSet<Guid> Released, List<Slot> Successors)> HandoffAsync(NpgsqlConnection connection,
        NpgsqlTransaction? tx, List<Slot> batch, string tenant, string pool, CancellationToken ct, bool indexedFront = false)
    {
        await using var command = new NpgsqlCommand("SELECT * FROM bifrost_allocation.bench_handoff($1,$2,$3,$4,4,4,$5)", connection, tx);
        using var works = PooledUnnestColumn<Guid>.Rent(batch.Count);
        using var leases = PooledUnnestColumn<Guid>.Rent(batch.Count);
        for (int i = 0; i < batch.Count; i++)
        {
            works[i] = batch[i].Work;
            leases[i] = batch[i].Lease;
        }

        PgParamBuilder.For(command.Parameters)
            .Text(tenant)
            .Text(pool)
            .Array(NpgsqlDbType.Uuid, works)
            .Array(NpgsqlDbType.Uuid, leases)
            .Bool(indexedFront);
        var released = new HashSet<Guid>();
        var successors = new List<Slot>();
        await using var rows = await command.ExecuteReaderAsync(ct);
        while (await rows.ReadAsync(ct))
        {
            if (rows.GetBoolean(0)) released.Add(rows.GetGuid(2));
            else successors.Add(new(rows.GetGuid(1), rows.GetGuid(2), rows.GetGuid(3), rows.GetString(4), rows.GetDateTime(5)));
        }

        return (released, successors);
    }

    internal static async Task<int> CompleteBatchAsync(NpgsqlConnection connection, NpgsqlTransaction? tx, List<Slot> batch, CancellationToken ct, string tenant = "tenant")
    {
        await using var command = new NpgsqlCommand("SELECT count(*) FROM bifrost_allocation.bench_complete($1,$2,$3)", connection, tx);
        using var works = PooledUnnestColumn<Guid>.Rent(batch.Count);
        using var leases = PooledUnnestColumn<Guid>.Rent(batch.Count);
        for (int i = 0; i < batch.Count; i++)
        {
            works[i] = batch[i].Work;
            leases[i] = batch[i].Lease;
        }

        PgParamBuilder.For(command.Parameters)
            .Text(tenant)
            .Array(NpgsqlDbType.Uuid, works)
            .Array(NpgsqlDbType.Uuid, leases);
        return checked((int)(long)(await command.ExecuteScalarAsync(ct))!);
    }
}
