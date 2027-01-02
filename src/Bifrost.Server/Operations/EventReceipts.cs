using System.Security.Cryptography;
using System.Text.Json;
using Bifrost.Contracts.Generated;
using Bifrost.Postgres;
using Npgsql;
using NpgsqlTypes;

namespace Bifrost.Server;

/// <summary>One named consumer. A trailing asterisk matches all events with the given prefix.</summary>
public sealed record EventRoute(string Target, string Pattern)
{
    /// <summary>Returns distinct destinations in deterministic order, including exact and wildcard matches.</summary>
    public static IReadOnlyList<string> Match(string eventName, IReadOnlyList<EventRoute> routes)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(eventName);
        ArgumentNullException.ThrowIfNull(routes);
        var targets = new SortedSet<string>(StringComparer.Ordinal);
        foreach (var route in routes)
        {
            bool matches = route.Pattern.EndsWith('*')
                ? eventName.AsSpan().StartsWith(route.Pattern.AsSpan()[..^1], StringComparison.Ordinal)
                : eventName == route.Pattern;
            if (matches) targets.Add(route.Target);
        }

        return targets.ToArray();
    }
}

public sealed partial class OperationsStore
{
    /// <summary>Installs the event receipt ledger in an existing host-owned schema.</summary>
    public async Task InstallEventsAsync(CancellationToken cancellationToken = default)
    {
        await using var create = this.source.CreateCommand($"""
            CREATE TABLE IF NOT EXISTS {this.schema}.operations_event_v1 (
                tenant text COLLATE "C" NOT NULL, event_id text COLLATE "C" NOT NULL,
                fingerprint bytea NOT NULL, receipt jsonb NOT NULL, PRIMARY KEY(tenant,event_id));
            ALTER TABLE {this.schema}.operations_event_v1 ADD COLUMN IF NOT EXISTS current_receipt jsonb,
                ADD COLUMN IF NOT EXISTS retry_at timestamptz;
            UPDATE {this.schema}.operations_event_v1 SET retry_at=statement_timestamp()
                WHERE current_receipt IS NULL AND retry_at IS NULL AND receipt @> jsonb_build_object('targets',jsonb_build_array(jsonb_build_object('disposition','Deferred')));
            CREATE INDEX IF NOT EXISTS operations_event_due ON {this.schema}.operations_event_v1(tenant,retry_at,event_id)
                WHERE retry_at IS NOT NULL;
            """);
        await create.ExecuteNonQueryAsync(cancellationToken);
    }

    /// <summary>Runs each matching admission once and retains all target decisions in the same transaction.</summary>
    /// <remarks>The host supplies trusted tenant and routing data. Stage database work only in the callback. Call RetryDeferredAsync from a host worker for deferred admissions.</remarks>
    public async Task<OperationsObservationV1> SubmitEventAsync(string tenant, string eventId, string eventName,
        string payloadDigest, IReadOnlyList<EventRoute> routes,
        Func<string, NpgsqlTransaction, CancellationToken, Task<TargetObservationV1>> admit,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(routes);
        ArgumentNullException.ThrowIfNull(admit);
        if (!ValidText(tenant, 256) || !ValidText(eventId, 256) || !ValidText(eventName, 256) || !ValidText(payloadDigest, 256) ||
            routes.Count is < 1 or > 100 || routes.Any(r => !ValidText(r.Target, 128) || !ValidText(r.Pattern, 256) || r.Pattern[..^1].Contains('*')))
        {
            throw new ArgumentException("Invalid event identity or routing table.");
        }

        using var fingerprintWriter = Bifrost.Buffers.PooledJsonWriterScope.RentDefaultEscaping();
        JsonSerializer.Serialize(fingerprintWriter.Writer, new string[] { eventName, payloadDigest }, EventJson.Default.StringArray);
        var fingerprint = Bifrost.Buffers.Utf8Sha256.Digest(fingerprintWriter.WrittenSpan);
        await using var connectionScope = await WorkflowConnectionScope.OpenAsync(this.source, cancellationToken);
        var connection = connectionScope.Connection;
        await using var transaction = await connection.BeginTransactionAsync(cancellationToken);
        await using var gate = new NpgsqlCommand("SELECT pg_advisory_xact_lock(hashtextextended($1,581306))", connection, transaction);
        PgParamBuilder.For(gate.Parameters).Text(eventId);
        await gate.ExecuteNonQueryAsync(cancellationToken);
        var existing = await this.FindEventAsync(transaction, tenant, eventId, fingerprint, cancellationToken);
        if (existing is not null) return existing;
        var matched = EventRoute.Match(eventName, routes);
        var results = new List<TargetObservationV1>();
        foreach (var target in routes.Select(r => r.Target).Distinct(StringComparer.Ordinal).Order(StringComparer.Ordinal))
        {
            if (!matched.Contains(target, StringComparer.Ordinal))
            {
                results.Add(new() { Target = target, Disposition = "Unmatched" });
                continue;
            }

            var result = await admit(target, transaction, cancellationToken);
            if (result.Target != target || result.Disposition is not ("Admitted" or "Rejected" or "Deferred") ||
                result.Reason is { } reason && !ValidText(reason, 128) ||
                (result.Disposition != "Rejected" && !Guid.TryParse(result.OperationId, out _)))
            {
                throw new InvalidOperationException("Missing or invalid target decision.");
            }

            results.Add(result);
        }

        var receipt = new OperationsObservationV1 { Status = "Recorded", ObservedAt = FormatTime(DateTimeOffset.UtcNow), Targets = results };
        await using var insert = new NpgsqlCommand($"""
            INSERT INTO {this.schema}.operations_event_v1(tenant,event_id,fingerprint,receipt,retry_at) VALUES($1,$2,$3,$4,CASE WHEN $5 THEN statement_timestamp() END)
            """, connection, transaction);
        PgParamBuilder.For(insert.Parameters)
            .Text(tenant)
            .Text(eventId)
            .Bytea(fingerprint)
            .Jsonb(JsonSerializer.Serialize(receipt, OperationsHttpJson.Default.OperationsObservationV1))
            .Bool(results.Any(r => r.Disposition == "Deferred"));
        await insert.ExecuteNonQueryAsync(cancellationToken);
        await FencedCommit.CommitOnceAsync(transaction, cancellationToken);
        return receipt;
    }

    /// <summary>Retries the oldest due event for a trusted tenant. Concurrent workers skip locked events.</summary>
    /// <remarks>Rehydrate each operation by its original ID. Return Rejected for expired work.
    /// A callback failure rolls back its admissions and postpones the event by the retry delay. Returns false when none are due.</remarks>
    public async Task<bool> RetryDeferredAsync(string tenant, TimeSpan delay,
        Func<TargetObservationV1, NpgsqlTransaction, CancellationToken, Task<TargetObservationV1>> admit,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(admit);
        ArgumentOutOfRangeException.ThrowIfLessThan(delay, TimeSpan.FromMilliseconds(1));
        if (!ValidText(tenant, 256)) throw new ArgumentException("Invalid tenant.", nameof(tenant));
        await using var connectionScope = await WorkflowConnectionScope.OpenAsync(this.source, cancellationToken);
        var connection = connectionScope.Connection;
        await using var tx = await connection.BeginTransactionAsync(cancellationToken);
        await using var claim = new NpgsqlCommand($"""
            SELECT event_id,coalesce(current_receipt,receipt) FROM {this.schema}.operations_event_v1
            WHERE tenant=$1 AND retry_at <= statement_timestamp()
            ORDER BY retry_at,event_id LIMIT 1 FOR UPDATE SKIP LOCKED
            """, connection, tx);
        PgParamBuilder.For(claim.Parameters).Text(tenant);
        string id;
        OperationsObservationV1 current;
        await using (var row = await claim.ExecuteReaderAsync(cancellationToken))
        {
            if (!await row.ReadAsync(cancellationToken)) return false;
            id = row.GetString(0);
            current = JsonSerializer.Deserialize(row.GetString(1), OperationsHttpJson.Default.OperationsObservationV1)!;
        }

        var targets = current.Targets!.ToArray();
        await tx.SaveAsync("before_retry", cancellationToken);
        try
        {
            for (var i = 0; i < targets.Length; i++)
            {
                var previous = targets[i];
                if (previous.Disposition != "Deferred") continue;
                var result = await admit(previous, tx, cancellationToken);
                if (result.Target != previous.Target || result.OperationId != previous.OperationId ||
                    result.Disposition is not ("Deferred" or "Rejected" or "Admitted") ||
                    result.Reason is { } reason && !ValidText(reason, 128))
                {
                    throw new InvalidOperationException("Invalid retry decision or operation identity.");
                }

                targets[i] = result;
            }
        }
        catch (Exception) when (!cancellationToken.IsCancellationRequested && tx.Connection is not null)
        {
            await tx.RollbackAsync("before_retry", cancellationToken);
            await using var postpone = new NpgsqlCommand($"""
                UPDATE {this.schema}.operations_event_v1 SET retry_at=clock_timestamp()+$3
                WHERE tenant=$1 AND event_id=$2
                """, connection, tx);
            PgParamBuilder.For(postpone.Parameters)
                .Text(tenant)
                .Text(id)
                .Interval(delay);
            await postpone.ExecuteNonQueryAsync(cancellationToken);
            await FencedCommit.CommitOnceAsync(tx, cancellationToken);
            throw;
        }

        var updated = current with { Targets = targets, ObservedAt = FormatTime(DateTimeOffset.UtcNow) };
        await using var save = new NpgsqlCommand($"""
            UPDATE {this.schema}.operations_event_v1 SET current_receipt=$3,
                retry_at=CASE WHEN $4 THEN clock_timestamp()+$5 END WHERE tenant=$1 AND event_id=$2
            """, connection, tx);
        PgParamBuilder.For(save.Parameters)
            .Text(tenant)
            .Text(id)
            .Jsonb(JsonSerializer.Serialize(updated, OperationsHttpJson.Default.OperationsObservationV1))
            .Bool(targets.Any(t => t.Disposition == "Deferred"))
            .Interval(delay);
        await save.ExecuteNonQueryAsync(cancellationToken);
        await FencedCommit.CommitOnceAsync(tx, cancellationToken);
        return true;
    }

    private async Task<OperationsObservationV1> EventAsync(string tenant, string id, CancellationToken token)
    {
        await using var connectionScope = await WorkflowConnectionScope.OpenAsync(this.source, token);
        var connection = connectionScope.Connection;
        await using var tx = await connection.BeginTransactionAsync(token);
        return await this.FindEventAsync(tx, tenant, id, null, token) ??
            new() { Status = "Unknown", ObservedAt = FormatTime(DateTimeOffset.UtcNow) };
    }

    private async Task<OperationsObservationV1?> FindEventAsync(NpgsqlTransaction tx, string tenant, string id,
        byte[]? fingerprint, CancellationToken token)
    {
        var sql = fingerprint is null
            ? $"SELECT coalesce(current_receipt,receipt),fingerprint FROM {this.schema}.operations_event_v1 WHERE tenant=$1 AND event_id=$2"
            : $"SELECT receipt,fingerprint FROM {this.schema}.operations_event_v1 WHERE tenant=$1 AND event_id=$2";
        await using var find = new NpgsqlCommand(sql, tx.Connection, tx);
        PgParamBuilder.For(find.Parameters)
            .Text(tenant)
            .Text(id);
        await using var row = await find.ExecuteReaderAsync(token);
        if (!await row.ReadAsync(token)) return null;
        if (fingerprint is not null && !(await row.GetFieldValueAsync<byte[]>(1, token)).SequenceEqual(fingerprint))
        {
            throw new InvalidOperationException("The event ID already belongs to a different request.");
        }

        return JsonSerializer.Deserialize(row.GetString(0), OperationsHttpJson.Default.OperationsObservationV1);
    }
}

[System.Text.Json.Serialization.JsonSerializable(typeof(string[]))]
internal sealed partial class EventJson : System.Text.Json.Serialization.JsonSerializerContext;
