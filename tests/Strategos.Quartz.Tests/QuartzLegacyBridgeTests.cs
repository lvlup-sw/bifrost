using Npgsql;

namespace Strategos.Quartz.Tests;

public sealed partial class QuartzWakeTests
{
    [Test]
    [QuartzPostgresRequired]
    public async Task LegacyBridgeReportsKnownDrainEvidenceAndPreservesOriginalDeliveryIdentities()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        var ct = timeout.Token;
        var database = "legacy_quartz_" + Guid.NewGuid().ToString("N");
        var settings = new NpgsqlConnectionStringBuilder(Environment.GetEnvironmentVariable(ConnectionVariable)!);
        await using var admin = NpgsqlDataSource.Create(settings.ConnectionString);
        await RunFixtureSqlAsync(admin, $"""CREATE DATABASE "{database}" """, ct);
        try
        {
            settings.Database = database;
            await using var fixture = NpgsqlDataSource.Create(settings.ConnectionString);
            settings.Options = "-c default_transaction_read_only=on";
            await using var readOnly = NpgsqlDataSource.Create(settings.ConnectionString);
            var bridge = new LegacyQuartzBridgeReader(readOnly);

            var missing = await bridge.ReadAsync("old-cluster", cancellationToken: ct);
            await Assert.That(missing.DrainState).IsEqualTo(LegacyQuartzDrainState.Unknown);
            await Assert.That(missing.Delivery).IsNull();

            await RunFixtureSqlAsync(fixture, """
                CREATE SCHEMA bifrost_quartz;
                CREATE TABLE bifrost_quartz.migration (name text PRIMARY KEY);
                """, ct);
            var unknownSchema = await bridge.ReadAsync("old-cluster", cancellationToken: ct);
            await Assert.That(unknownSchema.DrainState).IsEqualTo(LegacyQuartzDrainState.Unknown);
            await ApplyLegacyBridgeMigrationsAsync(fixture, ct);
            await RunFixtureSqlAsync(fixture, """
                INSERT INTO bifrost_quartz.schedule (scheduler_name, tenant, schedule_id, generation, definition, trigger_name)
                VALUES ('active-cluster', 'tenant-a', 'enabled', '455a32bd-9908-465e-aa6b-aa218841c201', '{}', 'enabled-trigger'),
                       ('empty-cluster', 'tenant-b', 'disabled', '455a32bd-9908-465e-aa6b-aa218841c202', NULL, NULL);

                INSERT INTO bifrost_quartz.occurrence
                    (id, scheduler_name, tenant, schedule_id, generation, scheduled_at, pool, schema_version, work_class, payload,
                     work_id, rejected, delivery_attempts, next_attempt_at, last_error, reviewed_at, reviewed_by, review_reason)
                OVERRIDING SYSTEM VALUE
                VALUES
                    (17, 'old-cluster', 'tenant-a', 'reports', '07757d07-53eb-4d02-8e42-b3c178bdfb54', '2026-11-01 05:30Z',
                     'report-pool', 1, 1, '{}', NULL, FALSE, 3, '2026-11-01 12:00Z', 'Pool unavailable', NULL, NULL, NULL),
                    (42, 'old-cluster', 'tenant-b', 'events', '2c438332-367d-48e4-b73b-25ef3cdd1f5f', '2026-11-01 06:30Z',
                     'event-pool', 1, 1, '{}', NULL, TRUE, 4, '2026-11-01 11:00Z', 'Conflicting identity', NULL, NULL, NULL),
                    (58, 'old-cluster', 'tenant-a', 'reports', '07757d07-53eb-4d02-8e42-b3c178bdfb54', '2026-11-01 07:30Z',
                     'report-pool', 1, 1, NULL, 'ae57b89c-a088-43cf-81a0-e0ed8d065106', FALSE, 1, '2026-11-01 11:00Z', NULL, NULL, NULL, NULL),
                    (83, 'old-cluster', 'tenant-a', 'reports', '07757d07-53eb-4d02-8e42-b3c178bdfb54', '2026-11-01 08:30Z',
                     'report-pool', 1, 1, NULL, NULL, TRUE, 3, '2026-11-01 11:00Z', 'Expired', '2026-11-01 12:30Z', 'legacy-operator', 'Closed after verifying the source'),
                    (22, 'settled-cluster', 'tenant-b', 'reports', '93fd34da-ce71-44cf-bf54-82c1fcf364a6', '2026-11-01 05:30Z',
                     'report-pool', 1, 1, NULL, '6919c4f3-3cf5-431d-a275-1728a01ba2d1', FALSE, 1, '2026-11-01 11:00Z', NULL, NULL, NULL, NULL),
                    (91, 'ambiguous-cluster', 'tenant-a', 'events', '0ff868e8-dae2-4ed9-b403-6682415bc758', '2026-11-01 05:30Z',
                     'event-pool', 1, 1, '{}', '12e554f9-5b83-4b88-b625-9f7ee608e137', TRUE, 1, '2026-11-01 11:00Z', NULL, NULL, NULL, NULL),
                    (99, 'unproven-review', 'tenant-a', 'events', '0ff868e8-dae2-4ed9-b403-6682415bc758', '2026-11-01 05:30Z',
                     'event-pool', 1, 1, '{}', NULL, TRUE, 1, '2026-11-01 11:00Z', 'Expired', '2026-11-01 12:30Z', NULL, NULL);
                """, ct);

            var first = await bridge.ReadAsync("old-cluster", limit: 2, cancellationToken: ct);
            var oldest = new DateTimeOffset(2026, 11, 1, 5, 30, 0, TimeSpan.Zero);
            await Assert.That(first.DrainState).IsEqualTo(LegacyQuartzDrainState.Outstanding);
            await Assert.That(first.Delivery).IsEqualTo(new LegacyQuartzDeliveryStatus(1, 1, 1, 1, 0, oldest, 0));
            await Assert.That(first.NextAfterId).IsEqualTo(42L);
            var pending = first.Occurrences[0];
            await Assert.That(pending).IsEqualTo(new LegacyQuartzOccurrence(17, "old-cluster", "tenant-a", "reports",
                Guid.Parse("07757d07-53eb-4d02-8e42-b3c178bdfb54"), oldest, "report-pool", LegacyQuartzOccurrenceState.Pending,
                null, 3, new DateTimeOffset(2026, 11, 1, 12, 0, 0, TimeSpan.Zero), "Pool unavailable", null));
            await Assert.That(pending.RequestId).IsEqualTo("reports:07757d0753eb4d028e42b3c178bdfb54:639291078000000000");
            await Assert.That(first.Occurrences[1].State).IsEqualTo(LegacyQuartzOccurrenceState.Rejected);

            var second = await bridge.ReadAsync("old-cluster", first.NextAfterId!.Value, limit: 2, cancellationToken: ct);
            await Assert.That(second.Delivery).IsEqualTo(first.Delivery);
            await Assert.That(second.NextAfterId).IsNull();
            await Assert.That(second.Occurrences[0].Id).IsEqualTo(58L);
            await Assert.That(second.Occurrences[0].State).IsEqualTo(LegacyQuartzOccurrenceState.Delivered);
            await Assert.That(second.Occurrences[0].WorkId).IsEqualTo(Guid.Parse("ae57b89c-a088-43cf-81a0-e0ed8d065106"));
            await Assert.That(second.Occurrences[1].State).IsEqualTo(LegacyQuartzOccurrenceState.Reviewed);

            var active = await bridge.ReadAsync("active-cluster", cancellationToken: ct);
            await Assert.That(active.Delivery?.ActiveSchedules).IsEqualTo(1L);
            await Assert.That(active.DrainState).IsEqualTo(LegacyQuartzDrainState.Outstanding);
            var settled = await bridge.ReadAsync("settled-cluster", cancellationToken: ct);
            await Assert.That(settled.DrainState).IsEqualTo(LegacyQuartzDrainState.NoOutstanding);
            await Assert.That(settled.Delivery?.Delivered).IsEqualTo(1L);
            var empty = await bridge.ReadAsync("empty-cluster", cancellationToken: ct);
            await Assert.That(empty.DrainState).IsEqualTo(LegacyQuartzDrainState.NoOutstanding);
            var unknown = await bridge.ReadAsync("unrecognized-cluster", cancellationToken: ct);
            await Assert.That(unknown.Delivery).IsNull();
            await Assert.That(unknown.DrainState).IsEqualTo(LegacyQuartzDrainState.Unknown);
            var ambiguous = await bridge.ReadAsync("ambiguous-cluster", cancellationToken: ct);
            await Assert.That(ambiguous.DrainState).IsEqualTo(LegacyQuartzDrainState.Unknown);
            await Assert.That(ambiguous.Delivery?.Unclassified).IsEqualTo(1L);
            await Assert.That(ambiguous.Occurrences[0].State).IsEqualTo(LegacyQuartzOccurrenceState.Unknown);
            var incompleteReview = await bridge.ReadAsync("unproven-review", cancellationToken: ct);
            await Assert.That(incompleteReview.DrainState).IsEqualTo(LegacyQuartzDrainState.Unknown);
            await Assert.That(incompleteReview.Delivery?.Reviewed).IsEqualTo(0L);
        }
        finally
        {
            await RunFixtureSqlAsync(admin, $"""DROP DATABASE "{database}" """, CancellationToken.None);
        }
    }

    private static async Task ApplyLegacyBridgeMigrationsAsync(NpgsqlDataSource fixture, CancellationToken ct)
    {
        await using var resource = typeof(QuartzWakeTests).Assembly
            .GetManifestResourceStream("Strategos.Quartz.Tests.Fixtures.BifrostQuartzBridge.sql")
            ?? throw new InvalidOperationException("The legacy Bifrost Quartz migration fixture is missing.");
        using var sql = new StreamReader(resource);
        await RunFixtureSqlAsync(fixture, await sql.ReadToEndAsync(ct), ct);
    }

    private static async Task RunFixtureSqlAsync(NpgsqlDataSource source, string sql, CancellationToken ct)
    {
        await using var command = source.CreateCommand(sql);
        await command.ExecuteNonQueryAsync(ct);
    }
}
