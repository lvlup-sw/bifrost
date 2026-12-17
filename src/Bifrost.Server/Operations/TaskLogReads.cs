using System.Globalization;
using System.Text.Json;

using Bifrost.Contracts.Generated;

namespace Bifrost.Server;

public sealed partial class OperationsStore
{
    internal async Task<TaskLogPageV1?> ReadTaskLogAsync(string tenant, string actor, TaskLogQueryV1 query, CancellationToken token)
    {
        if (!Guid.TryParseExact(query.LaunchId, "D", out var launch) || query.Cursor?.Length > 4096)
            throw new ArgumentException("Invalid task log query.", nameof(query));
        var binding = JsonSerializer.SerializeToUtf8Bytes(new[] { "logs", this.schema, tenant, actor, query.LaunchId });
        var cursor = query.Cursor is null ? null : this.OpenCursor(query.Cursor, binding);
        var snapshot = cursor?.Snapshot.Split('/');
        var offset = snapshot is null ? 0 : int.Parse(snapshot[0], CultureInfo.InvariantCulture);
        int? end = snapshot is null ? null : int.Parse(snapshot[1], CultureInfo.InvariantCulture);
        await using var command = this.source.CreateCommand("""
            SELECT t.run_id,t.task_id,t.branch,t.step,t.attempt,t.worker,t.expected,t.complete,t.truncated,
                   s.sequence,s.bytes,s.digest,statement_timestamp()
            FROM bifrost_diagnostics.task_log t LEFT JOIN bifrost_diagnostics.segment s
              ON t.deployment=s.deployment AND t.tenant=s.tenant AND t.launch_id=s.launch_id
              AND s.sequence >= $4 AND ($5::int IS NULL OR s.sequence < $5)
            WHERE t.deployment=$1 AND t.tenant=$2 AND t.launch_id=$3 ORDER BY s.sequence LIMIT 16
            """);
        command.Parameters.AddWithValue(this.schema.Trim('"'));
        command.Parameters.AddWithValue(tenant);
        command.Parameters.AddWithValue(launch);
        command.Parameters.AddWithValue(offset);
        command.Parameters.AddWithValue(NpgsqlTypes.NpgsqlDbType.Integer, (object?)end ?? DBNull.Value);
        await using var row = await command.ExecuteReaderAsync(token);
        if (!await row.ReadAsync(token)) return null;
        var now = await row.GetFieldValueAsync<DateTimeOffset>(12, token);
        if (cursor?.At.AddMinutes(5) < now) throw new ArgumentException("Expired log cursor.", nameof(query));
        var segments = new List<TaskSegmentV1>();
        var expected = end ?? row.GetInt32(6);
        var complete = row.GetBoolean(7) && !row.GetBoolean(8) && (snapshot is null || snapshot[2] == "1");
        if (cursor?.Id != null && cursor.Id != row.GetGuid(1)) throw new ArgumentException("Log changed.", nameof(query));
        var page = new TaskLogPageV1
        {
            RunId = row.GetGuid(0).ToString("D"),
            TaskId = row.GetGuid(1).ToString("D"),
            Branch = row.GetString(2),
            Step = row.GetString(3),
            Attempt = row.GetInt32(4),
            Worker = row.GetString(5),
            LaunchId = query.LaunchId,
            Expected = expected,
            Segments = segments,
        };
        do
        {
            if (offset >= expected || await row.IsDBNullAsync(9, token)) break;
            if (row.GetInt32(9) != offset) complete = false;
            offset = row.GetInt32(9);
            segments.Add(new()
            {
                Sequence = offset++,
                Bytes = Convert.ToBase64String(await row.GetFieldValueAsync<byte[]>(10, token)),
                Sha256 = Convert.ToHexString(await row.GetFieldValueAsync<byte[]>(11, token)),
            });
        }
        while (await row.ReadAsync(token));
        if (offset == expected) return page with { Complete = complete };
        if (segments.Count != 16) return page;
        var next = new SearchPosition(cursor?.At ?? now, string.Create(CultureInfo.InvariantCulture,
            $"{offset}/{expected}/{(complete ? 1 : 0)}"), Guid.Parse(page.TaskId), null);
        return page with { Cursor = this.SealCursor(next, binding) };
    }
}
