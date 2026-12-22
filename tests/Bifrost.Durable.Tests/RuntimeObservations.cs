using System.Text.Json;
using Bifrost.Durable.Allocation;
using Npgsql;

namespace Bifrost.Durable.Tests;

/// <summary>Optional observations for the local revision 14 replay. The runner supplies an empty temporary directory.</summary>
internal static class RuntimeObservations
{
    internal static readonly string? Directory = Environment.GetEnvironmentVariable("BIFROST_MODEL_CAPTURE");

    internal static void Save(string name, List<int[]> frames) =>
        File.WriteAllText(Path.Combine(Directory!, name + ".json"), JsonSerializer.Serialize(frames));

    internal static async Task CaptureBarrierAsync(
        NpgsqlDataSource source, string tenant, TaskCompletionSource<bool>[] releases, CancellationToken token)
    {
        await using var connection = await source.OpenConnectionAsync(token);
        await using var layout = new NpgsqlCommand(
            "SELECT to_regclass('bifrost_server.workflow_arm_outcome') IS NOT NULL", connection);
        bool separateOutcomes = (bool)(await layout.ExecuteScalarAsync(token))!;
        await using var read = new NpgsqlCommand(
            separateOutcomes
            ? """
            SELECT remaining_arms, joined::int,
                   ARRAY(SELECT arm_index::int FROM bifrost_server.workflow_arm_outcome AS a
                         WHERE a.barrier_id = b.barrier_id ORDER BY 1)
            FROM bifrost_server.workflow_join_barrier AS b WHERE tenant = $1
            """
            : """
            SELECT remaining_arms, joined::int,
                   ARRAY(SELECT (arm->>'i')::int FROM jsonb_array_elements(arm_states) arm
                         WHERE arm->>'t' IS NOT NULL ORDER BY 1)
            FROM bifrost_server.workflow_join_barrier WHERE tenant = $1
            """, connection);
        read.Parameters.AddWithValue(tenant);
        var frames = new List<int[]>();
        int[] order = [2, 0, 3, 1];
        while (true)
        {
            int[] frame;
            await using (var reader = await read.ExecuteReaderAsync(token))
            {
                await reader.ReadAsync(token);
                frame = [reader.GetInt32(0), reader.GetInt32(1), .. reader.GetFieldValue<int[]>(2)];
            }

            if (frames.Count > 0 && frame.AsSpan().SequenceEqual(frames[^1]))
            {
                await Task.Delay(10, token);
                continue;
            }

            if (frames.Count == order.Length && frame[0] == 0 && frame[1] == 0)
            {
                await Task.Delay(10, token);
                continue;
            }

            frames.Add(frame);
            if (frames.Count > order.Length) break;
            releases[order[frames.Count - 1]].SetResult(true);
        }

        Save("barrier", frames);
    }
}

public sealed partial class PostgresAllocatorTests
{
    private static async Task<int> OccupiedAsync(NpgsqlConnection connection, string pool) =>
        await ReadPoolActiveCountAsync(connection, pool) + checked((int)await CountOpenWorkRowsForPoolAsync(connection, pool));

    private static async Task ObserveLeaseAsync(
        List<int[]> frames, NpgsqlConnection connection, AllocationRequest request, Guid work, Guid original)
    {
        if (RuntimeObservations.Directory is null) return;
        await using var read = new NpgsqlCommand(
            """
            SELECT CASE WHEN lease_id IS NULL THEN 0 WHEN lease_id = $3 THEN 1 ELSE 2 END,
                   coalesce(lease_expires_at > clock_timestamp(), false)::int, revision::int,
                   (SELECT count(*)::int FROM bifrost_allocation.outcome WHERE tenant = $1 AND work_id = $2)
            FROM bifrost_allocation.intent WHERE tenant = $1 AND work_id = $2
            """, connection);
        read.Parameters.AddWithValue(request.Tenant);
        read.Parameters.AddWithValue(work);
        read.Parameters.AddWithValue(original);
        int[] frame;
        await using (var reader = await read.ExecuteReaderAsync())
        {
            await reader.ReadAsync();
            frame = [reader.GetInt32(0), reader.GetInt32(1), reader.GetInt32(2), reader.GetInt32(3)];
        }

        frames.Add([.. frame, await OccupiedAsync(connection, request.Pool)]);
    }

    private async Task CaptureTurnsAsync(NpgsqlConnection connection)
    {
        string[] tenants = ["a", "b", "c"];
        var pool = Guid.NewGuid().ToString("N");
        var limits = new AllocationLimits { Pool = 1, PerTenant = 1 };
        await InTransactionAsync(connection, async tx =>
        {
            for (int i = 0; i < 12; i++)
            {
                var request = NewRequest() with { Tenant = tenants[i / 4], Scope = Guid.NewGuid().ToString("N"), Pool = pool };
                await this.allocator.SetGenerationAsync(tx, request.Tenant, request.Scope, request.Generation);
                var status = await this.allocator.RecordWorkflowIntentAsync(tx, request, new() { Pool = 12, PerTenant = 4 }, 0, limits, default);
                await Assert.That(status).IsEqualTo(IntentStatus.Recorded);
            }

            return true;
        });

        var turns = new List<int[]>();
        for (int i = 0; i < 9; i++)
        {
            var grant = await InTransactionAsync(connection, tx => this.allocator.GrantNextWorkflowAsync(tx, pool, limits, AuthorizeNative, default));
            var receipt = grant.Result.Receipt!;
            string tenant = grant.Address!.Tenant;
            int active = await OccupiedAsync(connection, pool);
            await InTransactionAsync(connection, async tx =>
            {
                var lease = await this.allocator.ClaimAsync(tx, tenant, receipt.WorkId, TimeSpan.FromMinutes(1));
                return await this.allocator.CompleteAsync(tx, tenant, receipt.WorkId, lease!.LeaseId, Success);
            });
            turns.Add([Array.IndexOf(tenants, tenant), active, await OccupiedAsync(connection, pool)]);
        }

        RuntimeObservations.Save("turns", turns);
    }
}
