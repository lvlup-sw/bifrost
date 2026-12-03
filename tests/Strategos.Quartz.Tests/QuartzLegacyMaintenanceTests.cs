using Npgsql;

namespace Strategos.Quartz.Tests;

public sealed partial class QuartzWakeTests
{
    [Test]
    [QuartzPostgresRequired]
    public async Task LegacyScopedReviewAndCompactionKeepTheOriginalMarkersAndReceipts()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        var ct = timeout.Token;
        var database = "legacy_retention_" + Guid.NewGuid().ToString("N");
        var settings = new NpgsqlConnectionStringBuilder(Environment.GetEnvironmentVariable(ConnectionVariable)!);
        await using var admin = NpgsqlDataSource.Create(settings.ConnectionString);
        await RunFixtureSqlAsync(admin, $"""CREATE DATABASE "{database}" """, ct);
        try
        {
            settings.Database = database;
            await using var fixture = NpgsqlDataSource.Create(settings.ConnectionString);
            settings.Options = "-c default_transaction_read_only=on";
            await using var readonlySource = NpgsqlDataSource.Create(settings.ConnectionString);
            var writer = new LegacyQuartzBridgeMaintenance(fixture);
            var previewer = new LegacyQuartzBridgeMaintenance(readonlySource);
            var reader = new LegacyQuartzBridgeReader(readonlySource);
            var scope = new LegacyQuartzMaintenanceScope("old-cluster", "tenant-a", "report-pool");
            await Assert.That((await writer.CompactAsync(scope, dryRun: false, cancellationToken: ct)).ScopeKnown).IsFalse();
            await RunFixtureSqlAsync(fixture, """
                CREATE SCHEMA bifrost_quartz;
                CREATE TABLE bifrost_quartz.migration (name text PRIMARY KEY);
                """, ct);
            await ApplyLegacyBridgeMigrationsAsync(fixture, ct);
            await RunFixtureSqlAsync(fixture, """
                INSERT INTO bifrost_quartz.occurrence
                    (id, scheduler_name, tenant, schedule_id, generation, scheduled_at, pool, schema_version, work_class,
                     payload, payload_text, work_id, rejected, last_admit_at, reviewed_at)
                OVERRIDING SYSTEM VALUE
                SELECT id, scheduler, tenant, 'reports', '07757d07-53eb-4d02-8e42-b3c178bdfb54'::uuid,
                       '2026-01-01 00:00Z'::timestamptz + make_interval(secs => id), pool, 1, 1,
                       CASE WHEN id = 21 THEN NULL ELSE '{}'::jsonb END,
                       CASE WHEN id = 21 THEN NULL ELSE '{}' END,
                       CASE WHEN has_work THEN 'ae57b89c-a088-43cf-81a0-e0ed8d065106'::uuid ELSE NULL END,
                       rejected, deadline::timestamptz, review::timestamptz
                FROM (VALUES
                    (11, 'old-cluster', 'tenant-a', 'report-pool', FALSE, FALSE, '2000-01-01 00:00Z', NULL),
                    (12, 'old-cluster', 'tenant-a', 'report-pool', FALSE, TRUE,  '2000-01-01 00:00Z', NULL),
                    (13, 'old-cluster', 'tenant-a', 'report-pool', TRUE,  FALSE, '2000-01-01 00:00Z', NULL),
                    (14, 'old-cluster', 'tenant-a', 'report-pool', TRUE,  FALSE, '2099-01-01 00:00Z', NULL),
                    (15, 'old-cluster', 'tenant-a', 'report-pool', TRUE,  FALSE, NULL, NULL),
                    (16, 'old-cluster', 'tenant-a', 'report-pool', TRUE,  TRUE,  '2000-01-01 00:00Z', NULL),
                    (17, 'old-cluster', 'tenant-b', 'report-pool', TRUE,  FALSE, '2000-01-01 00:00Z', NULL),
                    (18, 'old-cluster', 'tenant-a', 'other-pool',  TRUE,  FALSE, '2000-01-01 00:00Z', NULL),
                    (19, 'new-cluster', 'tenant-a', 'report-pool', TRUE,  FALSE, '2000-01-01 00:00Z', NULL),
                    (20, 'old-cluster', 'tenant-a', 'report-pool', FALSE, TRUE,  '2000-01-01 00:00Z', '2000-01-01 00:00Z'),
                    (21, 'old-cluster', 'tenant-a', 'report-pool', TRUE,  FALSE, '2000-01-01 00:00Z', NULL)
                ) AS fixture(id, scheduler, tenant, pool, has_work, rejected, deadline, review);
                """, ct);

            var old = await reader.ReadAsync(scope.SchedulerName, cancellationToken: ct);
            var rejected = old.Occurrences.Single(item => item.Id == 12);
            var delivered = old.Occurrences.Single(item => item.Id == 13);
            var preview = await previewer.CompactAsync(scope, cancellationToken: ct);
            await Assert.That(preview.ScopeKnown && preview.Preview).IsTrue();
            await Assert.That(preview.Markers.Single().Id).IsEqualTo(delivered.Id);
            await Assert.That(preview.Markers.Single().WorkId).IsEqualTo(delivered.WorkId);
            await Assert.That((await RetainedPayloadIdsAsync()).Length).IsEqualTo(10);
            await Assert.That((await writer.CompactAsync(scope with { Tenant = "unknown" }, dryRun: false, cancellationToken: ct)).ScopeKnown).IsFalse();
            await Assert.That(await writer.CloseReviewAsync(scope with { Tenant = "tenant-b" }, rejected, "operator", "No resend", ct)).IsFalse();
            await Assert.That(await writer.CloseReviewAsync(scope, rejected with { Generation = Guid.NewGuid() }, "operator", "No resend", ct)).IsFalse();
            await Assert.That(await writer.CloseReviewAsync(scope, delivered, "operator", "No resend", ct)).IsFalse();

            await Assert.That(await writer.CloseReviewAsync(scope, rejected, "operator", "No resend", ct)).IsTrue();
            await Assert.That(await writer.CloseReviewAsync(scope, rejected, "operator", "No resend", ct)).IsTrue();
            await Assert.That(await writer.CloseReviewAsync(scope, rejected, "operator", "Changed evidence", ct)).IsFalse();
            var closed = (await reader.ReadAsync(scope.SchedulerName, cancellationToken: ct)).Occurrences.Single(item => item.Id == rejected.Id);
            await Assert.That(closed.State).IsEqualTo(LegacyQuartzOccurrenceState.Reviewed);
            await Assert.That(closed.WorkId).IsNull();

            var bounded = await previewer.CompactAsync(scope, limit: 1, cancellationToken: ct);
            await Assert.That(bounded.Markers.Single().Id).IsEqualTo(rejected.Id);
            var compactions = await Task.WhenAll(writer.CompactAsync(scope, limit: 1, dryRun: false, cancellationToken: ct),
                writer.CompactAsync(scope, limit: 1, dryRun: false, cancellationToken: ct));
            await Assert.That(compactions.All(result => !result.Preview && result.ScopeKnown && result.Markers.Count == 1)).IsTrue();
            await Assert.That(compactions.SelectMany(result => result.Markers).Select(marker => marker.Id))
                .IsEquivalentTo([rejected.Id, delivered.Id]);
            await Assert.That((await writer.CompactAsync(scope, dryRun: false, cancellationToken: ct)).Markers).IsEmpty();
            await Assert.That(await RetainedPayloadIdsAsync()).IsEquivalentTo([11L, 14L, 15L, 16L, 17L, 18L, 19L, 20L]);

            var after = await reader.ReadAsync(scope.SchedulerName, cancellationToken: ct);
            await Assert.That(after.Occurrences.Single(item => item.Id == delivered.Id)).IsEqualTo(delivered);
            await Assert.That(after.Occurrences.Single(item => item.Id == closed.Id)).IsEqualTo(closed);
            await Assert.That(after.Occurrences.Count).IsEqualTo(old.Occurrences.Count);

            await using var replay = fixture.CreateCommand("""
                INSERT INTO bifrost_quartz.occurrence
                    (scheduler_name, tenant, schedule_id, generation, scheduled_at, pool, schema_version, work_class, payload)
                SELECT scheduler_name, tenant, schedule_id, generation, scheduled_at, pool, schema_version, work_class, '{}'::jsonb
                FROM bifrost_quartz.occurrence WHERE id = $1
                ON CONFLICT (scheduler_name, tenant, schedule_id, generation, scheduled_at) DO NOTHING
                """);
            replay.Parameters.AddWithValue(delivered.Id);
            await Assert.That(await replay.ExecuteNonQueryAsync(ct)).IsEqualTo(0);

            async Task<long[]> RetainedPayloadIdsAsync()
            {
                await using var command = readonlySource.CreateCommand("""
                    SELECT array_agg(id ORDER BY id)
                    FROM bifrost_quartz.occurrence WHERE payload IS NOT NULL OR payload_text IS NOT NULL
                    """);
                return (long[])(await command.ExecuteScalarAsync(ct))!;
            }
        }
        finally
        {
            await RunFixtureSqlAsync(admin, $"""DROP DATABASE "{database}" """, CancellationToken.None);
        }
    }
}
