using System.Data;

using Npgsql;

using Strategos.Services.Scheduling;

namespace Strategos.Quartz;

/// <summary>Describes the scope of observations made together in one source snapshot.</summary>
public enum PortableScheduleSnapshotCoverage
{
    /// <summary>The exact live source or its retained delivery evidence could not be observed.</summary>
    Unknown,
    /// <summary>The source has more retained revisions or current-revision deliveries than the requested bound.</summary>
    Truncated,
    /// <summary>All currently retained revisions and current-revision deliveries fit in the same snapshot and bound.</summary>
    RetainedCurrentRevision,
}

/// <summary>An immutable source revision discovered in the same snapshot.</summary>
public sealed record PortableScheduleRevision(PortableScheduleSource Identity, string Pool, DateTimeOffset CreatedAt);

/// <summary>Provides one coherent retained source view for the exact live portable schedule revision.</summary>
/// <remarks>Older revision entries enumerate follow-up scope only. Their delivery evidence is outside this snapshot result.
/// This record does not attest quiescence, historical completeness, or authority to change ownership.</remarks>
public sealed record PortableScheduleHandoverSnapshot(PortableScheduleHandoverCheck Timing, PortableScheduleDeliveryPage? Deliveries,
    IReadOnlyList<PortableScheduleRevision> Revisions, PortableScheduleSnapshotCoverage Coverage);

/// <summary>Captures timing, the retained revision horizon, and a bounded current-revision delivery traversal under read-only repeatable read.</summary>
public sealed class PortableScheduleHandoverSnapshotReader(NpgsqlDataSource source)
{
    private readonly NpgsqlDataSource source = source ?? throw new ArgumentNullException(nameof(source));
    private readonly PortableScheduleHandoverReader timing = new(source);
    private readonly PortableScheduleDeliveryReader delivery = new(source);

    /// <summary>Starts the delivery traversal at its first row and reports truncation rather than certifying a partial traversal.</summary>
    public async Task<PortableScheduleHandoverSnapshot> CaptureAsync(PortableScheduleSource identity, PortableScheduleSourceSettings settings,
        WorkflowSchedule target, int limit = 100, CancellationToken cancellationToken = default)
    {
        PortableScheduleSourceIdentity.Validate(identity);
        ArgumentOutOfRangeException.ThrowIfLessThan(limit, 1);
        ArgumentOutOfRangeException.ThrowIfGreaterThan(limit, 200);
        await using var connection = await this.source.OpenConnectionAsync(cancellationToken).ConfigureAwait(false);
        await using var transaction = await connection.BeginTransactionAsync(IsolationLevel.RepeatableRead, cancellationToken).ConfigureAwait(false);
        await using (var readOnly = new NpgsqlCommand("SET TRANSACTION READ ONLY", connection, transaction))
        {
            await readOnly.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
        }

        var snapshot = await this.CaptureAsync(identity, settings, target, limit, transaction, cancellationToken).ConfigureAwait(false);
        await transaction.CommitAsync(cancellationToken).ConfigureAwait(false);
        return snapshot;
    }

    internal async Task<PortableScheduleHandoverSnapshot> CaptureAsync(PortableScheduleSource identity, PortableScheduleSourceSettings settings,
        WorkflowSchedule target, int limit, NpgsqlTransaction transaction, CancellationToken cancellationToken)
    {
        var check = await this.timing.CheckAsync(identity, settings, target, transaction, cancellationToken).ConfigureAwait(false);
        if (check.Source is null)
        {
            return new(check, null, [], PortableScheduleSnapshotCoverage.Unknown);
        }

        var deliveries = await this.delivery.ReadAsync(identity, null, limit, transaction, cancellationToken).ConfigureAwait(false);
        if (!deliveries.SourceKnown)
        {
            return new(check, deliveries, [], PortableScheduleSnapshotCoverage.Unknown);
        }

        var revisions = await ReadRevisionsAsync(transaction, identity, limit + 1, cancellationToken).ConfigureAwait(false);
        bool truncated = revisions.Count > limit || deliveries.Next is not null;
        if (revisions.Count > limit)
        {
            revisions.RemoveAt(limit);
        }

        return new(check, deliveries, revisions.AsReadOnly(),
            truncated ? PortableScheduleSnapshotCoverage.Truncated : PortableScheduleSnapshotCoverage.RetainedCurrentRevision);
    }

    private static async Task<List<PortableScheduleRevision>> ReadRevisionsAsync(NpgsqlTransaction transaction,
        PortableScheduleSource identity, int take, CancellationToken cancellationToken)
    {
        string schema = identity.RuntimeNamespace;
        await using var command = new NpgsqlCommand($"""
            SELECT generation, version, pool, created_at FROM "{schema}".schedule_revision
            WHERE tenant COLLATE pg_catalog."C" = $1 AND schedule_id COLLATE pg_catalog."C" = $2
            ORDER BY created_at, generation, version LIMIT $3
            """, transaction.Connection, transaction);
        command.Parameters.AddWithValue(identity.Tenant);
        command.Parameters.AddWithValue(identity.ScheduleId);
        command.Parameters.AddWithValue(take);
        await using var reader = await command.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
        var revisions = new List<PortableScheduleRevision>(take);
        while (await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
        {
            var revision = identity with { Generation = reader.GetGuid(0), Version = reader.GetInt64(1) };
            var createdAt = await reader.GetFieldValueAsync<DateTimeOffset>(3, cancellationToken).ConfigureAwait(false);
            revisions.Add(new(revision, reader.GetString(2), createdAt));
        }

        return revisions;
    }
}
