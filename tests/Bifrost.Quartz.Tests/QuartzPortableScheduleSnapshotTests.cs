using Bifrost.Postgres;
using Npgsql;

using Bifrost.Services;
using Bifrost.Services.Scheduling;

namespace Bifrost.Quartz.Tests;

[Bifrost.Conventions.LockWaitTimingControl]
public sealed partial class QuartzWakeTests
{
    [Test]
    [QuartzPostgresRequired]
    public async Task PortableSnapshotKeepsTimingAndDeliveriesTogetherAcrossSourceCommit()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(35));
        var ct = timeout.Token;
        var database = "portable_snapshot_" + Guid.NewGuid().ToString("N");
        var settings = new NpgsqlConnectionStringBuilder(Environment.GetEnvironmentVariable(ConnectionVariable) ?? throw new InvalidOperationException("Expected non-null value."));
        await using var admin = BifrostNpgsqlDataSourceDefaults.CreatePooled(settings.ConnectionString);
        await RunFixtureSqlAsync(admin, Bifrost.Tests.Shared.AsyncResourceStack.CreateDatabaseSql(database), ct);
        try
        {
            settings.Database = database;
            await using var writer = BifrostNpgsqlDataSourceDefaults.CreatePooled(settings.ConnectionString);
            await SeedPortableScheduleFixtureAsync(writer, ct);
            await SeedPortableDeliveryFixtureAsync(writer, ct);
            await RunFixtureSqlAsync(writer, """
                INSERT INTO bifrost_v3_handover_fixture.schedule_revision (tenant, schedule_id, generation, version, pool, definition, created_at)
                SELECT tenant, 'snapshot', generation, revisions.version, pool, jsonb_set(definition, '{Delivery}', '0'), revisions.created_at::timestamptz
                FROM bifrost_v3_handover_fixture.schedule_revision
                CROSS JOIN (VALUES (6, '2025-12-31 23:00:00Z'), (7, '2026-01-01 00:00:00Z')) AS revisions(version, created_at)
                WHERE schedule_id = 'plain' AND schedule_revision.version = 7;
                INSERT INTO bifrost_v3_handover_fixture.schedule
                    (tenant, schedule_id, generation, version, lifecycle, anchor_at, jitter_seed, wake_revision, nominal_at, due_at, ordinal)
                SELECT tenant, 'snapshot', generation, 7, 0, anchor_at, jitter_seed, wake_revision, nominal_at, due_at, ordinal
                FROM bifrost_v3_handover_fixture.schedule WHERE schedule_id = 'plain';
                """, ct);

            settings.ApplicationName = $"portable-snapshot-{Guid.NewGuid():N}";
            await using var source = BifrostNpgsqlDataSourceDefaults.CreatePooled(settings.ConnectionString);
            var reader = new PortableScheduleHandoverSnapshotReader(source);
            var identity = new PortableScheduleSource("bifrost_v3_handover_fixture",
                Guid.Parse("a499a276-fc1c-4358-a6f4-e0559275898b"), "tenant-a", "snapshot",
                Guid.Parse("6a3cad54-a4e9-48de-9620-4cd4012e0659"), 7);
            var sourceSettings = new PortableScheduleSourceSettings { MinimumCadence = TimeSpan.FromSeconds(10), LateThreshold = TimeSpan.FromMinutes(1), DefaultAdmissionWindow = TimeSpan.FromMinutes(5) };
            var anchor = new DateTimeOffset(2026, 1, 1, 0, 0, 0, TimeSpan.Zero);
            var target = new WorkflowSchedule(new("fixture", "tenant-a", "snapshot"),
                new("snapshot", 1, new("report", 1), CadenceDefinition.Every(TimeSpan.FromMinutes(1)),
                    "UTC", MissedOccurrencePolicy.Coalesce, null, new("report.request", [PlatformSchemas.Occurrence], "report.input")),
                new('a', 64), anchor, TimeSpan.FromMinutes(1) - TimeSpan.FromMicroseconds(1), TimeSpan.FromMinutes(5));

            await using var connectionScope = await WorkflowConnectionScope.OpenAsync(writer, ct);
            var connection = connectionScope.Connection;
            await using var transaction = await connection.BeginTransactionAsync(ct);
            await using (var tableLock = new NpgsqlCommand("""
                LOCK TABLE bifrost_v3_handover_fixture.occurrence IN ACCESS EXCLUSIVE MODE
                """, connection, transaction))
            {
                await tableLock.ExecuteNonQueryAsync(ct);
            }

            var capture = reader.CaptureAsync(identity, sourceSettings, target, cancellationToken: ct);
            await WaitForPortableSnapshotDeliveryAsync(writer, settings.ApplicationName, ct);
            await using (var advance = new NpgsqlCommand("""
                UPDATE bifrost_v3_handover_fixture.schedule SET ordinal = 4, nominal_at = '2026-01-01 00:04:00Z',
                    due_at = '2026-01-01 00:04:00Z', wake_revision = 'afb3874c-65f6-4c2e-bb6a-5c2f50d06551'
                WHERE schedule_id = 'snapshot';
                INSERT INTO bifrost_v3_handover_fixture.occurrence
                    (occurrence_id, tenant, schedule_id, generation, schedule_version, pool, nominal_at, due_at, recorded_at, admission_deadline, delivery)
                VALUES ('b386fa9bb63eb8276303dd9363ea39b18accb35c90f920c46ed66ecd04779a09', 'tenant-a', 'snapshot',
                    '6a3cad54-a4e9-48de-9620-4cd4012e0659', 7, 'legacy-pool', '2026-01-01 00:03:00Z', '2026-01-01 00:03:00Z',
                    '2026-01-01 00:03:00Z', '2026-01-01 00:08:00Z', 0);
                """, connection, transaction))
            {
                await advance.ExecuteNonQueryAsync(ct);
            }

            await FencedCommit.CommitOnceAsync(transaction, ct);
            var before = await capture;
            await Assert.That(before.Coverage).IsEqualTo(PortableScheduleSnapshotCoverage.RetainedCurrentRevision);
            await Assert.That(before.Timing.Compatibility).IsEqualTo(PortableScheduleCompatibility.EquivalentTiming);
            await Assert.That(((before.Timing.Source ?? throw new InvalidOperationException("Expected non-null value.")).Cursor ?? throw new InvalidOperationException("Expected non-null value.")).Ordinal).IsEqualTo(3L);
            await Assert.That((before.Deliveries ?? throw new InvalidOperationException("Expected non-null value.")).Deliveries).IsEmpty();
            await Assert.That(before.Revisions[0].Identity.Version).IsEqualTo(6L);
            await Assert.That(before.Revisions[1].Identity).IsEqualTo(identity);

            var after = await reader.CaptureAsync(identity, sourceSettings, target, cancellationToken: ct);
            await Assert.That(after.Coverage).IsEqualTo(PortableScheduleSnapshotCoverage.RetainedCurrentRevision);
            Assert.NotNull(after.Timing.Source);
            await Assert.That(after.Timing.Source.Cursor?.Ordinal).IsEqualTo(4L);
            await Assert.That(after.Timing.Source.WakeRevision).IsNotEqualTo(before.Timing.Source.WakeRevision);
            Assert.NotNull(after.Deliveries);
            var delivery = after.Deliveries.Deliveries.Single();
            await Assert.That(delivery.Link).IsEqualTo(PortableScheduleDeliveryLink.AwaitingAdmission);
            await Assert.That(delivery.NominalAt).IsEqualTo(anchor.AddMinutes(3));

            var bounded = await reader.CaptureAsync(identity, sourceSettings, target, 1, ct);
            await Assert.That(bounded.Coverage).IsEqualTo(PortableScheduleSnapshotCoverage.Truncated);
            Assert.NotNull(bounded.Deliveries);
            await Assert.That(bounded.Deliveries.Next).IsNull();
            await Assert.That(bounded.Revisions.Single().Identity.Version).IsEqualTo(6L);
            await RunFixtureSqlAsync(writer, """
                UPDATE bifrost_v3_handover_fixture.schedule SET ordinal = 5, nominal_at = '2026-01-01 00:05:00Z',
                    due_at = '2026-01-01 00:05:00Z', wake_revision = '958777c9-2003-4413-9168-bf34c50c0f24'
                WHERE schedule_id = 'snapshot';
                INSERT INTO bifrost_v3_handover_fixture.occurrence
                    (occurrence_id, tenant, schedule_id, generation, schedule_version, pool, nominal_at, due_at, recorded_at, admission_deadline, delivery)
                VALUES ('3e92b2d269eb5b6abbf348e035c2fd47709376575c2e852450b0a6174e36aee7', 'tenant-a', 'snapshot',
                    '6a3cad54-a4e9-48de-9620-4cd4012e0659', 7, 'legacy-pool', '2026-01-01 00:04:00Z', '2026-01-01 00:04:00Z',
                    '2026-01-01 00:04:00Z', '2026-01-01 00:09:00Z', 0);
                """, ct);
            var deliveryBound = await reader.CaptureAsync(identity, sourceSettings, target, 1, ct);
            await Assert.That(deliveryBound.Coverage).IsEqualTo(PortableScheduleSnapshotCoverage.Truncated);
            Assert.NotNull(deliveryBound.Deliveries);
            await Assert.That(deliveryBound.Deliveries.Next).IsNotNull();
            await Assert.That(deliveryBound.Deliveries.Deliveries.Single().NominalAt).IsEqualTo(anchor.AddMinutes(4));
            var stale = await reader.CaptureAsync(identity with { Version = 6 }, sourceSettings, target, cancellationToken: ct);
            await Assert.That(stale.Coverage).IsEqualTo(PortableScheduleSnapshotCoverage.Unknown);
        }
        finally
        {
            await RunFixtureSqlAsync(admin, $"""DROP DATABASE {PgIdentifier.Quote(database)} """, CancellationToken.None);
        }
    }

    private static async Task WaitForPortableSnapshotDeliveryAsync(NpgsqlDataSource writer, string applicationName, CancellationToken ct)
    {
        await using var command = writer.CreateCommand("""
            SELECT EXISTS (
                SELECT 1 FROM pg_stat_activity activity JOIN pg_locks locks USING (pid)
                WHERE activity.application_name = $1 AND locks.locktype = 'relation' AND NOT locks.granted
                    AND locks.relation = 'bifrost_v3_handover_fixture.occurrence'::regclass
            )
            """);
        PgParamBuilder.For(command.Parameters).Text(applicationName);
        while (await command.ExecuteScalarAsync(ct) is not true)
        {
            await Task.Delay(TimeSpan.FromMilliseconds(10), ct);
        }
    }
}
