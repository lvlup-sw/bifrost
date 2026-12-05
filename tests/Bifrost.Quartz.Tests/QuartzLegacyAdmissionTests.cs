using Npgsql;
using NpgsqlTypes;

namespace Strategos.Quartz.Tests;

public sealed partial class QuartzWakeTests
{
    [Test]
    [QuartzPostgresRequired]
    public async Task LegacyAdmissionInventoryExposesRunningInboxOnlyWorkAndMatchesSurvivingRows()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        var ct = timeout.Token;
        string bridgeName = "legacy_bridge_" + Guid.NewGuid().ToString("N");
        string inboxName = "legacy_inbox_" + Guid.NewGuid().ToString("N");
        var settings = new NpgsqlConnectionStringBuilder(Environment.GetEnvironmentVariable(ConnectionVariable)!);
        await using var admin = NpgsqlDataSource.Create(settings.ConnectionString);
        await RunFixtureSqlAsync(admin, $"""CREATE DATABASE "{bridgeName}" """, ct);
        try
        {
            await RunFixtureSqlAsync(admin, $"""CREATE DATABASE "{inboxName}" """, ct);
            await VerifyAsync();
        }
        finally
        {
            await RunFixtureSqlAsync(admin, $"""DROP DATABASE IF EXISTS "{inboxName}" """, CancellationToken.None);
            await RunFixtureSqlAsync(admin, $"""DROP DATABASE IF EXISTS "{bridgeName}" """, CancellationToken.None);
        }

        async Task VerifyAsync()
        {
            await using var fixture = Connect(bridgeName, readOnly: false);
            await using var work = Connect(inboxName, readOnly: false);
            await using var bridgeReaderSource = Connect(bridgeName, readOnly: true);
            await using var inboxReaderSource = Connect(inboxName, readOnly: true);
            var reader = new LegacyQuartzAdmissionReader(inboxReaderSource, bridgeReaderSource);
            var scope = new LegacyQuartzAdmissionScope("legacy-cluster", "tenant-a", "report-pool", "reports:daily", Guid.NewGuid());
            var drained = scope with { SchedulerName = "apparently-drained", ScheduleId = "unbounded" };
            var at = new DateTimeOffset(2026, 11, 1, 5, 30, 0, TimeSpan.Zero);

            var unknown = await reader.ReadAsync(scope, cancellationToken: ct);
            await Assert.That(unknown.InboxKnown).IsFalse();
            await Assert.That(unknown.Admissions).IsEmpty();

            await RunFixtureSqlAsync(fixture, """
                CREATE SCHEMA bifrost_quartz;
                CREATE TABLE bifrost_quartz.migration (name text PRIMARY KEY);
                """, ct);
            await ApplyLegacyBridgeMigrationsAsync(fixture, ct);
            await using var resource = typeof(QuartzWakeTests).Assembly
                .GetManifestResourceStream("Strategos.Quartz.Tests.Fixtures.BifrostInboxRetention.sql")
                ?? throw new InvalidOperationException("The legacy inbox migration fixture is missing.");
            using var sql = new StreamReader(resource);
            await RunFixtureSqlAsync(work, await sql.ReadToEndAsync(ct), ct);
            await RunFixtureSqlAsync(work, """
                INSERT INTO bifrost_durable.pool (name) VALUES ('report-pool'), ('other-pool')
                """, ct);

            await InsertTombstoneAsync(fixture, drained, ct);
            var deliveryToken = Guid.NewGuid();
            var oldOutbox = await InsertMarkerAsync(fixture, drained, at, null, null, ct, deliveryToken);
            var inboxOnly = await InsertAdmissionAsync(work, drained, at, null, LegacyQuartzInboxWorkState.Running, ct);
            await using (var acknowledge = fixture.CreateCommand(
                "DELETE FROM bifrost_quartz.occurrence WHERE id = $1 AND delivery_token = $2"))
            {
                acknowledge.Parameters.AddWithValue(oldOutbox);
                acknowledge.Parameters.AddWithValue(deliveryToken);
                await Assert.That(await acknowledge.ExecuteNonQueryAsync(ct)).IsEqualTo(1);
            }

            var legacyDrain = await new LegacyQuartzBridgeReader(bridgeReaderSource).ReadAsync(drained.SchedulerName, cancellationToken: ct);
            await Assert.That(legacyDrain.DrainState).IsEqualTo(LegacyQuartzDrainState.NoOutstanding);
            var retained = await reader.ReadAsync(drained, cancellationToken: ct);
            await Assert.That(retained.InboxKnown).IsTrue();
            await Assert.That(retained.OutboxKnown).IsTrue();
            await Assert.That(retained.Admissions.Single()).IsEqualTo(new LegacyQuartzAdmissionEvidence(
                ReceiptId(drained, at), inboxOnly, at, null, LegacyQuartzInboxWorkState.Running, null,
                LegacyQuartzAdmissionLink.UnboundedInboxOnly));

            var matchesAt = at.AddMinutes(1);
            var acknowledgeAt = at.AddMinutes(2);
            var missingAt = at.AddMinutes(3);
            var conflictAt = at.AddMinutes(4);
            var foreignPoolAt = at.AddMinutes(5);
            var bounded = at.AddHours(1);
            var matched = await InsertAdmissionAsync(work, scope, matchesAt, bounded, LegacyQuartzInboxWorkState.Succeeded, ct);
            var matchingOutbox = await InsertMarkerAsync(fixture, scope, matchesAt, bounded, matched, ct);
            var unacknowledged = await InsertAdmissionAsync(work, scope, acknowledgeAt, bounded, LegacyQuartzInboxWorkState.Pending, ct);
            var pendingOutbox = await InsertMarkerAsync(fixture, scope, acknowledgeAt, bounded, null, ct);
            var missingWork = await InsertAdmissionAsync(work, scope, missingAt, bounded, LegacyQuartzInboxWorkState.RetryDue, ct);
            var conflicting = await InsertAdmissionAsync(work, scope, conflictAt, bounded, LegacyQuartzInboxWorkState.NeedsReview, ct);
            var conflictingOutbox = await InsertMarkerAsync(fixture, scope, conflictAt, bounded, Guid.NewGuid(), ct);
            var foreignWork = await InsertAdmissionAsync(work, scope, foreignPoolAt, null, LegacyQuartzInboxWorkState.Cancelled, ct);
            await InsertMarkerAsync(fixture, scope with { Pool = "other-pool" }, foreignPoolAt, null, foreignWork, ct);
            await InsertMarkerAsync(fixture, scope with { SchedulerName = "wrong-scheduler" }, missingAt, bounded, missingWork, ct);
            await InsertAdmissionAsync(work, scope with { Tenant = "other-tenant" }, matchesAt, bounded, LegacyQuartzInboxWorkState.Pending, ct);
            await InsertAdmissionAsync(work, scope with { Pool = "other-pool" }, matchesAt, bounded, LegacyQuartzInboxWorkState.Pending, ct);
            await InsertAdmissionAsync(work, scope with { Generation = Guid.NewGuid() }, matchesAt, bounded, LegacyQuartzInboxWorkState.Pending, ct);
            await InsertAdmissionAsync(work, scope, matchesAt, bounded, LegacyQuartzInboxWorkState.Pending, ct, source: 0);

            var first = await reader.ReadAsync(scope, limit: 2, cancellationToken: ct);
            await Assert.That(first.Admissions).IsEquivalentTo(
            [
                new LegacyQuartzAdmissionEvidence(ReceiptId(scope, matchesAt), matched, matchesAt, bounded,
                    LegacyQuartzInboxWorkState.Succeeded, matchingOutbox, LegacyQuartzAdmissionLink.MatchedDelivery),
                new LegacyQuartzAdmissionEvidence(ReceiptId(scope, acknowledgeAt), unacknowledged, acknowledgeAt, bounded,
                    LegacyQuartzInboxWorkState.Pending, pendingOutbox, LegacyQuartzAdmissionLink.OutboxPending),
            ]);
            await Assert.That(first.Next).IsEqualTo(new LegacyQuartzAdmissionCursor(scope, ReceiptId(scope, acknowledgeAt)));
            await Assert.ThrowsAsync<ArgumentException>(() => reader.ReadAsync(drained, first.Next, cancellationToken: ct));

            await RunFixtureSqlAsync(work, """
                CREATE COLLATION bifrost_durable.receipt_casefold (
                    provider = icu, locale = 'und-u-ks-level1', deterministic = false);
                ALTER TABLE bifrost_durable.receipt
                    ALTER COLUMN pool TYPE text COLLATE bifrost_durable.receipt_casefold,
                    ALTER COLUMN tenant TYPE text COLLATE bifrost_durable.receipt_casefold,
                    ALTER COLUMN request_id TYPE text COLLATE bifrost_durable.receipt_casefold;
                INSERT INTO bifrost_durable.pool (name) VALUES ('REPORT-POOL');
                """, ct);
            var another = at.AddMinutes(6);
            await InsertAdmissionAsync(work, scope, another, bounded, LegacyQuartzInboxWorkState.Pending, ct,
                requestId: ReceiptId(scope, another).ToUpperInvariant());
            await InsertAdmissionAsync(work, scope with { Tenant = "TENANT-A" }, another.AddMinutes(1),
                bounded, LegacyQuartzInboxWorkState.Pending, ct);
            await InsertAdmissionAsync(work, scope with { Pool = "REPORT-POOL" }, another.AddMinutes(2),
                bounded, LegacyQuartzInboxWorkState.Pending, ct);

            var second = await reader.ReadAsync(scope, first.Next, cancellationToken: ct);
            await Assert.That(second.Next).IsNull();
            await Assert.That(second.Admissions).IsEquivalentTo(
            [
                new LegacyQuartzAdmissionEvidence(ReceiptId(scope, missingAt), missingWork, missingAt, bounded,
                    LegacyQuartzInboxWorkState.RetryDue, null, LegacyQuartzAdmissionLink.BoundedOutboxMissing),
                new LegacyQuartzAdmissionEvidence(ReceiptId(scope, conflictAt), conflicting, conflictAt, bounded,
                    LegacyQuartzInboxWorkState.NeedsReview, conflictingOutbox, LegacyQuartzAdmissionLink.Conflict),
                new LegacyQuartzAdmissionEvidence(ReceiptId(scope, foreignPoolAt), foreignWork, foreignPoolAt, null,
                    LegacyQuartzInboxWorkState.Cancelled, null, LegacyQuartzAdmissionLink.Conflict),
            ]);

            var unknownOutbox = await reader.ReadAsync(scope with { SchedulerName = "not-established" }, cancellationToken: ct);
            await Assert.That(unknownOutbox.InboxKnown).IsTrue();
            await Assert.That(unknownOutbox.OutboxKnown).IsFalse();
            await Assert.That(unknownOutbox.Admissions.Select(admission => admission.Link).Distinct().Single())
                .IsEqualTo(LegacyQuartzAdmissionLink.Unknown);
        }

        NpgsqlDataSource Connect(string name, bool readOnly)
        {
            var connection = new NpgsqlConnectionStringBuilder(settings.ConnectionString) { Database = name };
            if (readOnly)
            {
                connection.Options = "-c default_transaction_read_only=on";
            }

            return NpgsqlDataSource.Create(connection.ConnectionString);
        }
    }

    private static string ReceiptId(LegacyQuartzAdmissionScope scope, DateTimeOffset at) =>
        FormattableString.Invariant($"{scope.ScheduleId}:{scope.Generation:N}:{at.UtcTicks}");

    private static async Task InsertTombstoneAsync(NpgsqlDataSource fixture, LegacyQuartzAdmissionScope scope, CancellationToken ct)
    {
        await using var command = fixture.CreateCommand("""
            INSERT INTO bifrost_quartz.schedule (scheduler_name, tenant, schedule_id, pool)
            VALUES ($1, $2, $3, $4)
            """);
        command.Parameters.AddWithValue(scope.SchedulerName);
        command.Parameters.AddWithValue(scope.Tenant);
        command.Parameters.AddWithValue(scope.ScheduleId);
        command.Parameters.AddWithValue(scope.Pool);
        await command.ExecuteNonQueryAsync(ct);
    }

    private static async Task<Guid> InsertAdmissionAsync(NpgsqlDataSource store, LegacyQuartzAdmissionScope scope, DateTimeOffset at,
        DateTimeOffset? lastAdmitAt, LegacyQuartzInboxWorkState state, CancellationToken ct, int source = 1, string? requestId = null)
    {
        await using var command = store.CreateCommand("""
            INSERT INTO bifrost_durable.work (work_id, pool, tenant, source, request_id, schema_version, work_class, payload,
                accepted_at, state, last_admit_at)
            VALUES ($1, $2, $3, $4, $5, 1, 0, '{}', $6, $7, $8)
            RETURNING work_id
            """);
        command.Parameters.AddWithValue(Guid.NewGuid());
        command.Parameters.AddWithValue(scope.Pool);
        command.Parameters.AddWithValue(scope.Tenant);
        command.Parameters.AddWithValue(source);
        command.Parameters.AddWithValue(requestId ?? ReceiptId(scope, at));
        command.Parameters.AddWithValue(at);
        command.Parameters.AddWithValue((int)state);
        command.Parameters.AddWithValue(NpgsqlDbType.TimestampTz, (object?)lastAdmitAt ?? DBNull.Value);
        return (Guid)(await command.ExecuteScalarAsync(ct))!;
    }

    private static async Task<long> InsertMarkerAsync(NpgsqlDataSource store, LegacyQuartzAdmissionScope scope, DateTimeOffset at,
        DateTimeOffset? lastAdmitAt, Guid? workId, CancellationToken ct, Guid? deliveryToken = null)
    {
        await using var command = store.CreateCommand("""
            INSERT INTO bifrost_quartz.occurrence (scheduler_name, tenant, schedule_id, generation, scheduled_at,
                pool, schema_version, work_class, payload, work_id, last_admit_at, delivery_token)
            VALUES ($1, $2, $3, $4, $5, $6, 1, 0, '{}', $7, $8, $9)
            RETURNING id
            """);
        command.Parameters.AddWithValue(scope.SchedulerName);
        command.Parameters.AddWithValue(scope.Tenant);
        command.Parameters.AddWithValue(scope.ScheduleId);
        command.Parameters.AddWithValue(scope.Generation);
        command.Parameters.AddWithValue(at);
        command.Parameters.AddWithValue(scope.Pool);
        command.Parameters.AddWithValue(NpgsqlDbType.Uuid, (object?)workId ?? DBNull.Value);
        command.Parameters.AddWithValue(NpgsqlDbType.TimestampTz, (object?)lastAdmitAt ?? DBNull.Value);
        command.Parameters.AddWithValue(NpgsqlDbType.Uuid, (object?)deliveryToken ?? DBNull.Value);
        return (long)(await command.ExecuteScalarAsync(ct))!;
    }
}
