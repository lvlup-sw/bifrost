using System.Collections.Concurrent;
using System.Diagnostics;
using Npgsql;
using Strategos.Durable.Allocation;

namespace Strategos.Durable.Tests;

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
        int granted = 0, grantCommits = 0, leaseCommits = 0, finishCommits = 0, retries = 0;
        long start = Stopwatch.GetTimestamp();
        int open = limits.Pool;
        if (mode == "handoff")
        {
            var live = await GrantBatchAsync(coordinator, null, limits.Pool, ct, indexedFront: indexedFront);
            commits.Enqueue((Stopwatch.GetTimestamp(), live.Count));
            grantCommits++;
            while (live.Count > 0)
            {
                foreach (var ticket in live)
                {
                    if (keys[ticket.Invocation] != granted++ % 8 || !settled.Add(ticket.Invocation))
                        throw new InvalidOperationException("Handoff lost strict rotation");
                }

                var (released, successors) = await HandoffAsync(coordinator, null, live, "tenant", "pool", ct, indexedFront);
                if (!released.SetEquals(live.Select(item => item.Work))) throw new InvalidOperationException("Handoff lost a completion");
                long commit = Stopwatch.GetTimestamp();
                commits.Enqueue((commit, -released.Count));
                if (successors.Count > 0) commits.Enqueue((commit, successors.Count));
                finishCommits++;
                live = successors;
            }
        }

        while (mode != "handoff" && (granted < jobs || pending.Count != 0))
        {
            if (open > 0 && granted < jobs)
            {
                int wanted = Math.Min(open, jobs - granted);
                var group = new List<Slot>();
                if (mode == "sql")
                {
                    group = await GrantBatchAsync(coordinator, null, wanted, ct, indexedFront: indexedFront);
                    if (group.Count != 0) grantCommits++;
                }
                else
                {
                    for (int i = 0; i < wanted; i++)
                    {
                        await using var tx = await coordinator.BeginTransactionAsync(ct);
                        var next = await allocator.GrantNextWorkflowAsync(tx, "pool", limits,
                            static (_, _) => ValueTask.FromResult<DateTimeOffset?>(DateTimeOffset.MaxValue), ct);
                        if (next.Result.Receipt is not { } grant)
                        {
                            await tx.RollbackAsync(ct);
                            break;
                        }

                        var lease = mode == "fused" ? await allocator.ClaimAsync(tx, "tenant", grant.WorkId, TimeSpan.FromMinutes(5), ct)
                            ?? throw new InvalidOperationException("Missing combined lease") : null;
                        await tx.CommitAsync(ct);
                        var slot = new Slot(grant.InvocationId, grant.WorkId, lease?.LeaseId ?? Guid.Empty, lease?.Payload, lease?.ExpiresAt.UtcDateTime);
                        group.Add(slot);
                        commits.Enqueue((Stopwatch.GetTimestamp(), 1));
                        grantCommits++;
                    }
                }

                if (mode == "sql" && group.Count > 0)
                {
                    commits.Enqueue((Stopwatch.GetTimestamp(), group.Count));
                    pending.Add(FinishAsync(group));
                }

                foreach (var item in group)
                {
                    if (mode != "sql") pending.Add(FinishAsync([item]));
                    if (keys[item.Invocation] != granted++ % 8 || !settled.Add(item.Invocation))
                        throw new InvalidOperationException("Incorrect fair winner or duplicate grant");
                }

                open -= group.Count;
                if (group.Count < wanted) retries++;
                if (open > 0 && granted < jobs && group.Count == wanted) continue;
            }

            if (pending.Count == 0)
            {
                throw new InvalidOperationException("No running worker or eligible grant with backlog remaining");
            }

            if (mode == "wave") await Task.WhenAll(pending);
            else await Task.WhenAny(pending);
            for (int i = pending.Count - 1; i >= 0; i--)
            {
                if (!pending[i].IsCompleted) continue;
#pragma warning disable VSTHRD003
                open += await pending[i];
#pragma warning restore VSTHRD003
                pending.RemoveAt(i);
            }
        }

        long end = Stopwatch.GetTimestamp(), previous = start;
        int active = 0, issued = 0;
        double idle = 0, maxSlotSeconds = 0;
        foreach (var item in commits.OrderBy(e => e.At))
        {
            if (issued < jobs)
            {
                double seconds = Stopwatch.GetElapsedTime(previous, item.At).TotalSeconds;
                idle += (limits.Pool - active) * seconds;
                maxSlotSeconds += limits.Pool * seconds;
            }

            if (item.Delta > 0) issued += item.Delta;
            active += item.Delta;
            if (active < 0 || active > limits.Pool) throw new InvalidOperationException("Active allocation count out of range");
            previous = item.At;
        }

        await using var verify = new NpgsqlCommand("""
            SELECT count(*),count(DISTINCT i.work_id),count(*) FILTER (WHERE i.outcome_kind=1 AND i.ever_leased),
              (SELECT count(*) FROM strategos_allocation.workflow_pending),
              (SELECT count(*) FROM strategos_allocation.attempt_event WHERE kind=1),
              (SELECT count(*) FROM strategos_allocation.attempt_event WHERE kind=3),
              extract(epoch FROM max(o.recorded_at)-min(o.recorded_at))::float8
            FROM strategos_allocation.intent i JOIN strategos_allocation.outcome o USING(tenant,work_id)
            """, coordinator);
        await using var reader = await verify.ExecuteReaderAsync(ct);
        await reader.ReadAsync(ct);
        if (active != 0 || issued != jobs || Enumerable.Range(0, 6).Any(i => reader.GetInt64(i) != (i == 3 ? 0 : jobs)))
            throw new InvalidOperationException("Incomplete durable drain or journal");
        double wall = Stopwatch.GetElapsedTime(start, end).TotalSeconds;
        await File.WriteAllTextAsync(path, FormattableString.Invariant(
            $"{jobs},{arm},{wall:F6},{jobs / wall:F3},{jobs / reader.GetDouble(6):F3},{idle:F6},{100 * idle / maxSlotSeconds:F2},{grantCommits},{leaseCommits},{finishCommits},{retries}\n"), ct);

        async Task<int> FinishAsync(List<Slot> batch)
        {
            await using var worker = await source.OpenConnectionAsync(ct);
            if (mode == "sql")
            {
                var accepted = await CompleteBatchAsync(worker, null, batch, ct);
                if (accepted != batch.Count) throw new InvalidOperationException("SQL completion lost a lease");
            }
            else
            {
                var item = batch.Single();
                var id = item.Lease;
                if (id == Guid.Empty)
                {
                    await using var claim = await worker.BeginTransactionAsync(ct);
                    var lease = await allocator.ClaimAsync(claim, "tenant", item.Work, TimeSpan.FromMinutes(5), ct);
                    await claim.CommitAsync(ct);
                    id = lease?.LeaseId ?? throw new InvalidOperationException("Missing lease");
                    Interlocked.Increment(ref leaseCommits);
                }

                await using var finish = await worker.BeginTransactionAsync(ct);
                var outcome = await allocator.CompleteAsync(finish, "tenant", item.Work, id, new(AllocationOutcomeKind.Succeeded, "done"), ct);
                if (outcome.Status != OutcomeStatus.Applied) throw new InvalidOperationException("Missing outcome");
                await finish.CommitAsync(ct);
            }

            commits.Enqueue((Stopwatch.GetTimestamp(), -batch.Count));
            Interlocked.Increment(ref finishCommits);
            return batch.Count;
        }
    }

    internal static async Task InstallBatchAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        var sql = Path.Combine(Path.GetDirectoryName(Environment.GetEnvironmentVariable("BENCH_SCHEMA"))!, "batches.sql");
        await using var command = new NpgsqlCommand(await File.ReadAllTextAsync(sql, ct), connection);
        await command.ExecuteNonQueryAsync(ct);
        await using var positions = new NpgsqlCommand("""
            SELECT s.position,d.a,d.b,d.origin FROM (
                SELECT position FROM strategos_allocation.workflow_pending UNION SELECT last_workflow_position FROM strategos_allocation.pool
                UNION VALUES (0),(1),(161803398)) s LEFT JOIN LATERAL strategos_allocation.bench_draw(s.position) d ON true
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
        await using var command = new NpgsqlCommand("SELECT * FROM strategos_allocation.bench_grant($1,$2,$3,$4,$5)", connection, tx);
        command.Parameters.AddWithValue(pool);
        command.Parameters.AddWithValue(count);
        command.Parameters.AddWithValue(poolCap);
        command.Parameters.AddWithValue(tenantCap);
        command.Parameters.AddWithValue(indexedFront);
        var slots = new List<Slot>();
        await using var rows = await command.ExecuteReaderAsync(ct);
        while (await rows.ReadAsync(ct)) slots.Add(new(rows.GetGuid(0), rows.GetGuid(1), rows.GetGuid(2), rows.GetString(3), rows.GetDateTime(4)));
        return slots;
    }

    internal static async Task<(HashSet<Guid> Released, List<Slot> Successors)> HandoffAsync(NpgsqlConnection connection,
        NpgsqlTransaction? tx, List<Slot> batch, string tenant, string pool, CancellationToken ct, bool indexedFront = false)
    {
        await using var command = new NpgsqlCommand("SELECT * FROM strategos_allocation.bench_handoff($1,$2,$3,$4,4,4,$5)", connection, tx);
        command.Parameters.AddWithValue(tenant);
        command.Parameters.AddWithValue(pool);
        command.Parameters.AddWithValue(batch.Select(x => x.Work).ToArray());
        command.Parameters.AddWithValue(batch.Select(x => x.Lease).ToArray());
        command.Parameters.AddWithValue(indexedFront);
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
        await using var command = new NpgsqlCommand("SELECT count(*) FROM strategos_allocation.bench_complete($1,$2,$3)", connection, tx);
        command.Parameters.AddWithValue(tenant);
        command.Parameters.AddWithValue(batch.Select(x => x.Work).ToArray());
        command.Parameters.AddWithValue(batch.Select(x => x.Lease).ToArray());
        return checked((int)(long)(await command.ExecuteScalarAsync(ct))!);
    }
}
