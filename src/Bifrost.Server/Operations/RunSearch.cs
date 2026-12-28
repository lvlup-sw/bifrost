using System.Globalization;
using System.Security.Cryptography;
using System.Text;
using System.Text.Json;
using System.Text.Json.Serialization;
using Bifrost.Contracts.Generated;
using Bifrost.Postgres;
using Microsoft.AspNetCore.WebUtilities;
using Npgsql;

namespace Bifrost.Server;

public sealed partial class OperationsStore
{
    private static void Validate(RunSearchV1 request)
    {
        if (request.Limit is < 1 or > 100 || request.Sort is not (null or "Started" or "Completed") ||
            request.Cursor is { Length: > 4096 } || request.Tags?.Count > 16 || request.Exclude?.Count > 32 ||
            request.Tags?.Any(x => !ValidText(x, 256)) == true || request.Exclude?.Any(x => !ValidText(x, 256)) == true ||
            request.Definition is { } definition && !ValidText(definition, 256) ||
            request.Source is { } sourceName && !ValidText(sourceName, 256) ||
            request.Status is { } status && !ValidText(status, 32) ||
            request.Origin is not (null or "Manual" or "Automation" or "Schedule" or "Unknown"))
        {
            throw new ArgumentException("Invalid run search.", nameof(request));
        }
    }

    // The first page uses one statement snapshot. Later pages filter retained rows using that same snapshot.
    internal async Task<RunSearchPageV1> SearchAsync(string tenant, string actor, RunSearchV1 request, CancellationToken token, bool jobs = false)
    {
        Validate(request);
        var context = JsonSerializer.SerializeToUtf8Bytes(new SearchBinding(jobs ? this.schema.Sql + "/jobs" : this.schema.Sql, tenant, actor, request with { Cursor = null }),
            OperationsHttpJson.Default.SearchBinding);
        var cursor = request.Cursor is null ? null : this.OpenCursor(request.Cursor, context);
        bool descending = request.Descending == true;
        string column = request.Sort == "Completed" ? "completed_at" : "started_at";
        string nullOrder = request.Sort == "Completed" ? " NULLS LAST" : string.Empty;
        string direction = descending ? "DESC" : "ASC";
        string op = descending ? "<" : ">";
        await using var command = this.source.CreateCommand();
        PgParamBuilder.For(command.Parameters).Text(tenant);
        var filters = new List<string> { "tenant=$1" };
        if (cursor is null)
        {
            filters.Add("retired IS NULL");
        }
        else
        {
            PgParamBuilder.For(command.Parameters).Text(cursor.Snapshot);
            filters.Add("pg_visible_in_snapshot(born,$2::pg_snapshot)");
            filters.Add("(retired IS NULL OR NOT pg_visible_in_snapshot(retired,$2::pg_snapshot))");
        }

        static string Bind(NpgsqlCommand command, object value)
        {
            PgParamBuilder.For(command.Parameters).Dynamic(value);
            return "$" + command.Parameters.Count.ToString(CultureInfo.InvariantCulture);
        }

        if (request.Definition is { } name) filters.Add("definition=" + Bind(command, name));
        if (request.Status is { } status) filters.Add("status=" + Bind(command, status));
        if (request.Origin is { } origin) filters.Add("origin=" + Bind(command, origin));
        if (request.Source is { } sourceName) filters.Add("source=" + Bind(command, sourceName));
        if (request.Tags is { Count: > 0 } tags) filters.Add("tags @> " + Bind(command, tags.ToArray()));
        if (request.Exclude is { Count: > 0 } excluded) filters.Add("definition <> ALL(" + Bind(command, excluded.ToArray()) + ")");
        var table = jobs
            ? $"""
                (SELECT tenant,run_id,definition,started_at,tags,born,NULL::xid8 retired,NULL::timestamptz completed_at,
                    'Admitted'::text status,'Unknown'::text origin,NULL::text source FROM {this.schema}.operations_job_v1) jobs
                """
            : $"(SELECT * FROM bifrost_allocation.operations_run WHERE service_schema={Bind(command, this.service)}) runs";
        var count = request.IncludeTotal == true && cursor is null ? "count(*) OVER()::integer" : "NULL::integer";
        int? total = cursor?.Total;
        if (cursor?.Id is { } id)
        {
            string last = Bind(command, id);
            if (cursor.Stamp is { } stamp)
            {
                string beyond = $"({column},run_id) {op} ({Bind(command, stamp)},{last})";
                filters.Add(request.Sort == "Completed" ? $"({beyond} OR {column} IS NULL)" : beyond);
            }
            else
            {
                filters.Add($"({column} IS NULL AND run_id {op} {last})");
            }
        }

        string limit = Bind(command, request.Limit + 1);
        var order = string.Concat(column, " ", direction, nullOrder, ",run_id ", direction);
        command.CommandText = new StringBuilder("""
            SELECT page.*,stamp.observed,stamp.snapshot
            FROM (SELECT statement_timestamp() observed,pg_current_snapshot()::text snapshot) stamp
            LEFT JOIN (
                SELECT run_id,definition,status,started_at,completed_at,origin,source,tags,
            """)
            .Append(count).Append(" AS filtered FROM ").Append(table)
            .Append(" WHERE ").AppendJoin(" AND ", filters)
            .Append(" ORDER BY ").Append(order).Append(" LIMIT ").Append(limit)
            .Append(") page ON true ORDER BY ").Append(order)
            .ToString();
        var runs = new List<RunObservationV1>(request.Limit);
        string? next = null;
        await using (var rows = await command.ExecuteReaderAsync(token))
        {
            await rows.ReadAsync(token);
            var now = await rows.GetFieldValueAsync<DateTimeOffset>(9, token);
            if (cursor is null && request.IncludeTotal == true)
                total = PgRowReader.Over(rows).IsNull(8) ? 0 : rows.GetInt32(8);
            cursor ??= new(now, rows.GetString(10), null, null, total);
            if (cursor.At.AddMinutes(5) < now) throw new ArgumentException("Expired search cursor.", nameof(request));
            do
            {
                if (PgRowReader.Over(rows).IsNull(0)) break;
                if (TrySealNextCursor(request, context, cursor, runs, ref next))
                {
                    break;
                }

                var runId = rows.GetGuid(0);
                var started = await rows.GetFieldValueAsync<DateTimeOffset>(3, token);
                var completed = PgRowReader.Over(rows).IsNull(4) ? null : (DateTimeOffset?)await rows.GetFieldValueAsync<DateTimeOffset>(4, token);
                runs.Add(new()
                {
                    RunId = runId.ToString("D"), Definition = rows.GetString(1), Status = rows.GetString(2),
                    StartedAt = FormatTime(started), CompletedAt = completed.HasValue ? FormatTime(completed.Value) : null,
                    Origin = rows.GetString(5), Source = PgRowReader.Over(rows).StringOrNull(6),
                    Tags = await rows.GetFieldValueAsync<string[]>(7, token),
                });
                cursor = cursor with { Id = runId, Stamp = request.Sort == "Completed" ? completed : started };
            }
            while (await rows.ReadAsync(token));
        }

        return new() { ObservedAt = FormatTime(cursor.At), Runs = runs, Cursor = next, Total = total };

        bool TrySealNextCursor(
            RunSearchV1 request,
            byte[] context,
            SearchPosition cursor,
            List<RunObservationV1> runs,
            ref string? next)
        {
            if (runs.Count != request.Limit)
            {
                return false;
            }

            next = this.SealCursor(cursor, context);
            return true;
        }
    }

    private static string FormatTime(DateTimeOffset time) => time.ToString("O", CultureInfo.InvariantCulture);

    private string SealCursor(SearchPosition position, byte[] context)
    {
        var bytes = JsonSerializer.SerializeToUtf8Bytes(position, OperationsHttpJson.Default.SearchPosition);
        var buffer = new byte[28 + bytes.Length];
        RandomNumberGenerator.Fill(buffer.AsSpan(0, 12));
        using var cipher = new AesGcm(this.key, 16);
        cipher.Encrypt(buffer.AsSpan(0, 12), bytes, buffer.AsSpan(28), buffer.AsSpan(12, 16), context);
        return WebEncoders.Base64UrlEncode(buffer);
    }

    private SearchPosition OpenCursor(string cursor, byte[] context)
    {
        try
        {
            var buffer = WebEncoders.Base64UrlDecode(cursor);
            if (buffer.Length <= 28 || WebEncoders.Base64UrlEncode(buffer) != cursor)
            {
                throw new FormatException();
            }

            var bytes = new byte[buffer.Length - 28];
            using var cipher = new AesGcm(this.key, 16);
            cipher.Decrypt(buffer.AsSpan(0, 12), buffer.AsSpan(28), buffer.AsSpan(12, 16), bytes, context);
            return JsonSerializer.Deserialize(bytes, OperationsHttpJson.Default.SearchPosition)
                ?? throw new FormatException("Search cursor payload was null.");
        }
        catch (Exception error) when (error is FormatException or CryptographicException)
        {
            throw new ArgumentException("Invalid search cursor.", nameof(cursor), error);
        }
    }
}

internal sealed record SearchPosition(DateTimeOffset At, string Snapshot, Guid? Id, DateTimeOffset? Stamp, int? Total = null);

internal sealed record SearchBinding(string Schema, string Tenant, string Actor, RunSearchV1 Query);

[JsonSerializable(typeof(SearchPosition))]
[JsonSerializable(typeof(SearchBinding))]
[JsonSerializable(typeof(TraceQueryV1))]
[JsonSerializable(typeof(RunTraceV1))]
[JsonSerializable(typeof(QueueCommandV1))]
[JsonSerializable(typeof(QueueResultV1))]
[JsonSerializable(typeof(RunSearchV1))]
[JsonSerializable(typeof(RunSearchPageV1))]
[JsonSerializable(typeof(TaskLogQueryV1))]
[JsonSerializable(typeof(TaskLogPageV1))]
[JsonSerializable(typeof(FailureQueryV1))]
[JsonSerializable(typeof(FailureDetailV1))]
[JsonSerializable(typeof(OperationsQueryV1))]
[JsonSerializable(typeof(OperationsObservationV1))]
[JsonSourceGenerationOptions(DefaultIgnoreCondition = JsonIgnoreCondition.WhenWritingNull, UnmappedMemberHandling = JsonUnmappedMemberHandling.Disallow)]
internal sealed partial class OperationsHttpJson : JsonSerializerContext;
