using Bifrost.Postgres;
using Npgsql;

using Bifrost.Services;
using Bifrost.Services.Scheduling;

namespace Bifrost.Quartz.Tests;

public sealed partial class QuartzWakeTests
{
    [Test]
    [QuartzPostgresRequired]
    public async Task PortableHandoverChecksTheOriginalPersistedSeedCursorAndExactRevision()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        var ct = timeout.Token;
        var database = "portable_handover_" + Guid.NewGuid().ToString("N");
        var settings = new NpgsqlConnectionStringBuilder(Environment.GetEnvironmentVariable(ConnectionVariable) ?? throw new InvalidOperationException("Expected non-null value."));
        await using var admin = BifrostNpgsqlDataSourceDefaults.CreatePooled(settings.ConnectionString);
        await RunFixtureSqlAsync(admin, Bifrost.Tests.Shared.AsyncResourceStack.CreateDatabaseSql(database), ct);
        try
        {
            settings.Database = database;
            await using var fixture = BifrostNpgsqlDataSourceDefaults.CreatePooled(settings.ConnectionString);
            await SeedPortableScheduleFixtureAsync(fixture, ct);
            settings.Options = "-c default_transaction_read_only=on";
            await using var readOnly = BifrostNpgsqlDataSourceDefaults.CreatePooled(settings.ConnectionString);
            var reader = new PortableScheduleHandoverReader(readOnly);
            var anchor = new DateTimeOffset(2026, 1, 1, 0, 0, 0, TimeSpan.Zero);
            var first = anchor.AddMinutes(1);
            var source = new PortableScheduleSource("bifrost_v3_handover_fixture",
                Guid.Parse("a499a276-fc1c-4358-a6f4-e0559275898b"), "tenant-a", "report",
                Guid.Parse("6a3cad54-a4e9-48de-9620-4cd4012e0659"), 7);
            var seed = Guid.Parse("00112233-4455-6677-8899-aabbccddeeff");
            var wake = Guid.Parse("34f92af0-4c12-4515-9b40-859589fc295a");
            var originalSettings = new PortableScheduleSourceSettings { MinimumCadence = TimeSpan.FromSeconds(10), LateThreshold = TimeSpan.FromMinutes(1), DefaultAdmissionWindow = TimeSpan.FromMinutes(5) };
            var target = new WorkflowSchedule(new("fixture", "tenant-a", "report"),
                new("report", 1, new("report", 1), CadenceDefinition.Every(TimeSpan.FromMinutes(1), .25, TimeSpan.FromSeconds(10)),
                    "UTC", MissedOccurrencePolicy.Coalesce, null, new("report.request", [PlatformSchemas.Occurrence], "report.input")),
                new('a', 64), anchor, TimeSpan.FromMinutes(1) - TimeSpan.FromMicroseconds(1), TimeSpan.FromMinutes(5));

            var jitter = await reader.CheckAsync(source, originalSettings, target, ct);
            await Assert.That(jitter.Compatibility).IsEqualTo(PortableScheduleCompatibility.Incompatible);
            await Assert.That((jitter.Source ?? throw new InvalidOperationException("Expected non-null value.")).Identity).IsEqualTo(source);
            await Assert.That(jitter.Source.JitterSeed).IsEqualTo(seed);
            await Assert.That(jitter.Source.WakeRevision).IsEqualTo(wake);
            await Assert.That(jitter.Source.Cursor).IsEqualTo(new PortableScheduleCursor(first, first.AddMicroseconds(-909_976), 1));
            await Assert.That(jitter.SourceOccurrenceId).IsEqualTo("d8cf86d714987037f35c7e093c0688961d4c4b703dcf7c66c50bc4800cec4093");
            await Assert.That(jitter.Target).IsEqualTo(target);
            await Assert.That(jitter.TargetInitialDueAt).IsEqualTo(first.AddMicroseconds(10_483_899));
            await Assert.That(jitter.EquivalentNextDueAt).IsNull();
            var adopted = await reader.CheckAsync(source, originalSettings, target with { PortableIntervalSeed = seed }, ct);
            await Assert.That(adopted.Compatibility).IsEqualTo(PortableScheduleCompatibility.EquivalentTiming);
            await Assert.That(adopted.EquivalentNextDueAt).IsEqualTo(first.AddMicroseconds(-909_976));

            var corrupt = await reader.CheckAsync(source with { ScheduleId = "mismatched-seed" }, originalSettings, target, ct);
            await Assert.That(corrupt.Compatibility).IsEqualTo(PortableScheduleCompatibility.Unresolved);
            await Assert.That(corrupt.Source).IsNotNull();

            var changed = await reader.CheckAsync(source with { Version = 6 }, originalSettings, target, ct);
            await Assert.That(changed.Compatibility).IsEqualTo(PortableScheduleCompatibility.Unresolved);
            await Assert.That(changed.Source).IsNull();
            var otherRuntime = await reader.CheckAsync(source with { RuntimeGeneration = Guid.NewGuid() }, originalSettings, target, ct);
            await Assert.That(otherRuntime.Source).IsNull();
            var missing = await reader.CheckAsync(source with { RuntimeNamespace = "bifrost_v3_missing" }, originalSettings, target, ct);
            await Assert.That(missing.Compatibility).IsEqualTo(PortableScheduleCompatibility.Unresolved);

            var plainTarget = target with { Definition = target.Definition with { Cadence = CadenceDefinition.Every(TimeSpan.FromMinutes(1)) } };
            var plainSource = source with { ScheduleId = "plain" };
            var plain = await reader.CheckAsync(plainSource, originalSettings, plainTarget, ct);
            await Assert.That(plain.Compatibility).IsEqualTo(PortableScheduleCompatibility.EquivalentTiming);
            await Assert.That(plain.Source?.Lifecycle).IsEqualTo(PortableScheduleLifecycle.Paused);
            await Assert.That(plain.TargetInitialDueAt).IsEqualTo(first);
            await Assert.That(plain.EquivalentNextDueAt).IsEqualTo(first.AddMinutes(2));

            var boundary = await reader.CheckAsync(plainSource, originalSettings,
                plainTarget with { MissedAfter = originalSettings.LateThreshold }, ct);
            await Assert.That(boundary.Compatibility).IsEqualTo(PortableScheduleCompatibility.Incompatible);
            var late = await reader.CheckAsync(source with { ScheduleId = "late" }, originalSettings, plainTarget, ct);
            await Assert.That(late.Compatibility).IsEqualTo(PortableScheduleCompatibility.Unresolved);
            await Assert.That(late.Source?.LateRange).IsEqualTo(new PortableScheduleLateRange(first.AddMinutes(5), 2,
                new PortableScheduleCursor(first.AddMinutes(1), first.AddMinutes(1), 2)));
            await Assert.That(late.EquivalentNextDueAt).IsNull();
            await Assert.That(late.LateRangeEvidence).IsNull();

            var replayTarget = plainTarget with { Definition = plainTarget.Definition with { Missed = MissedOccurrencePolicy.Replay, ReplayLimit = 100 } };
            var replaySource = source with { ScheduleId = "late-replay" };
            var replay = await reader.CheckAsync(replaySource, originalSettings, replayTarget, ct);
            await Assert.That(replay.Compatibility).IsEqualTo(PortableScheduleCompatibility.Unresolved);
            await Assert.That(replay.EquivalentNextDueAt).IsNull();
            var evidence = replay.LateRangeEvidence ?? throw new InvalidOperationException("Expected replay evidence for the late range.");
            await Assert.That(evidence.FirstScannedOrdinal).IsEqualTo(7L);
            await Assert.That(evidence.SourceReplayOccurrenceIds.Count).IsEqualTo(100);
            await Assert.That(evidence.SourceReplayOccurrenceIds[0]).IsEqualTo("2449ca7b5a79249ee28c681d52bf2700503912a5ad3b0b8821cdeb94757c955a");
            await Assert.That(evidence.SourceReplayOccurrenceIds[^1]).IsEqualTo("ef52cf5e96d9a6b1f1c1058a9648cf7fcd803fbf4a4b900b9274bc47dbabdb6c");
            var cutoff = anchor.AddMinutes(519);
            await Assert.That(evidence.ProposedWindow).IsEqualTo(new ScheduleSweepWindow(cutoff.AddMinutes(1), cutoff.AddMicroseconds(1),
                512, anchor.AddMinutes(518)));
            var evaluated = ScheduleOccurrenceCalculator.Reconcile(new WorkflowScheduleState(replayTarget, cutoff, evidence.ProposedWindow),
                cutoff.AddMinutes(1));
            await Assert.That(evaluated.Occurrences.Single().NominalAt).IsEqualTo(cutoff.AddMinutes(1));
            await Assert.That(evaluated.State.NextAt).IsEqualTo(cutoff.AddMinutes(2));
            var mismatched = await reader.CheckAsync(replaySource, originalSettings,
                replayTarget with { Definition = replayTarget.Definition with { ReplayLimit = 99 } }, ct);
            await Assert.That(mismatched.Compatibility).IsEqualTo(PortableScheduleCompatibility.Incompatible);
            await Assert.That(mismatched.LateRangeEvidence).IsNull();

            var oneShotTarget = target with { Definition = target.Definition with { Cadence = CadenceDefinition.Once(first) } };
            var oneShot = await reader.CheckAsync(source with { ScheduleId = "one-shot" }, originalSettings, oneShotTarget, ct);
            await Assert.That(oneShot.Compatibility).IsEqualTo(PortableScheduleCompatibility.EquivalentTiming);
            await Assert.That(oneShot.EquivalentNextDueAt).IsEqualTo(first);

            var atAnchorTarget = target with { Definition = target.Definition with { Cadence = CadenceDefinition.Once(anchor) } };
            var atAnchor = await reader.CheckAsync(source with { ScheduleId = "at-anchor" }, originalSettings, atAnchorTarget, ct);
            await Assert.That(atAnchor.Compatibility).IsEqualTo(PortableScheduleCompatibility.Unresolved);
            await Assert.That(atAnchor.EquivalentNextDueAt).IsNull();

            var retired = await reader.CheckAsync(source with { ScheduleId = "retired" }, originalSettings, target, ct);
            await Assert.That(retired.Compatibility).IsEqualTo(PortableScheduleCompatibility.NoSourceWake);
            await Assert.That(retired.Source?.Lifecycle).IsEqualTo(PortableScheduleLifecycle.Removed);
            await Assert.That(retired.EquivalentNextDueAt).IsNull();
        }
        finally
        {
            await RunFixtureSqlAsync(admin, $"""DROP DATABASE {PgIdentifier.Quote(database)} """, CancellationToken.None);
        }
    }

    [Test]
    [QuartzPostgresRequired]
    public async Task PortableHandoverRequiresOrdinalRevisionKeysAndUniqueSourceBindings()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        var ct = timeout.Token;
        var database = "portable_collation_" + Guid.NewGuid().ToString("N");
        var settings = new NpgsqlConnectionStringBuilder(Environment.GetEnvironmentVariable(ConnectionVariable) ?? throw new InvalidOperationException("Expected non-null value."));
        await using var admin = BifrostNpgsqlDataSourceDefaults.CreatePooled(settings.ConnectionString);
        await RunFixtureSqlAsync(admin, Bifrost.Tests.Shared.AsyncResourceStack.CreateDatabaseSql(database), ct);
        try
        {
            settings.Database = database;
            await using var fixture = BifrostNpgsqlDataSourceDefaults.CreatePooled(settings.ConnectionString);
            await SeedPortableScheduleFixtureAsync(fixture, ct, caseInsensitive: true);
            await RunFixtureSqlAsync(fixture, """
                UPDATE bifrost_v3_handover_fixture.schedule_revision SET schedule_id = 'PLAIN', tenant = 'TENANT-A'
                WHERE schedule_id = 'plain' AND tenant = 'tenant-a';
                """, ct);

            settings.Options = "-c default_transaction_read_only=on";
            await using var readOnly = BifrostNpgsqlDataSourceDefaults.CreatePooled(settings.ConnectionString);
            var reader = new PortableScheduleHandoverReader(readOnly);
            var source = new PortableScheduleSource("bifrost_v3_handover_fixture",
                Guid.Parse("a499a276-fc1c-4358-a6f4-e0559275898b"), "tenant-a", "plain",
                Guid.Parse("6a3cad54-a4e9-48de-9620-4cd4012e0659"), 7);
            var originalSettings = new PortableScheduleSourceSettings { MinimumCadence = TimeSpan.FromSeconds(10), LateThreshold = TimeSpan.FromMinutes(1), DefaultAdmissionWindow = TimeSpan.FromMinutes(5) };
            var target = new WorkflowSchedule(new("fixture", "tenant-a", "report"),
                new("report", 1, new("report", 1), CadenceDefinition.Every(TimeSpan.FromMinutes(1)),
                    "UTC", MissedOccurrencePolicy.Coalesce, null, new("report.request", [PlatformSchemas.Occurrence], "report.input")),
                new('a', 64), new(2026, 1, 1, 0, 0, 0, TimeSpan.Zero),
                TimeSpan.FromMinutes(1) - TimeSpan.FromMicroseconds(1), TimeSpan.FromMinutes(5));

            var aliased = await reader.CheckAsync(source, originalSettings, target, ct);
            await Assert.That(aliased.Compatibility).IsEqualTo(PortableScheduleCompatibility.Unresolved);
            await Assert.That((aliased.Source ?? throw new InvalidOperationException("Expected non-null value.")).SourceDefinition).IsNull();
            await Assert.That(aliased.EquivalentNextDueAt).IsNull();
            var exact = await reader.CheckAsync(source with { ScheduleId = "late" }, originalSettings, target, ct);
            await Assert.That(exact.Source?.SourceDefinition).IsNotNull();

            await RunFixtureSqlAsync(fixture, """
                ALTER TABLE bifrost_v3_handover_fixture.schedule_namespace DROP CONSTRAINT schedule_namespace_pkey;
                INSERT INTO bifrost_v3_handover_fixture.schedule_namespace
                SELECT * FROM bifrost_v3_handover_fixture.schedule_namespace;
                """, ct);

            var duplicate = await reader.CheckAsync(source with { ScheduleId = "late" }, originalSettings, target, ct);
            await Assert.That(duplicate.Compatibility).IsEqualTo(PortableScheduleCompatibility.Unresolved);
            await Assert.That(duplicate.Source).IsNull();
        }
        finally
        {
            await RunFixtureSqlAsync(admin, $"""DROP DATABASE {PgIdentifier.Quote(database)} """, CancellationToken.None);
        }
    }

    [Test]
    [QuartzPostgresRequired]
    public async Task PortableHandoverVerifiesBoundedUtcCronWithoutAssumingZoneTransitions()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        var ct = timeout.Token;
        var database = "portable_cron_" + Guid.NewGuid().ToString("N");
        var settings = new NpgsqlConnectionStringBuilder(Environment.GetEnvironmentVariable(ConnectionVariable) ?? throw new InvalidOperationException("Expected non-null value."));
        await using var admin = BifrostNpgsqlDataSourceDefaults.CreatePooled(settings.ConnectionString);
        await RunFixtureSqlAsync(admin, Bifrost.Tests.Shared.AsyncResourceStack.CreateDatabaseSql(database), ct);
        try
        {
            settings.Database = database;
            await using var fixture = BifrostNpgsqlDataSourceDefaults.CreatePooled(settings.ConnectionString);
            await SeedPortableScheduleFixtureAsync(fixture, ct);
            await RunFixtureSqlAsync(fixture, """
                INSERT INTO bifrost_v3_handover_fixture.schedule_revision (tenant, schedule_id, generation, version, pool, definition)
                SELECT 'tenant-a', schedule_id, '6a3cad54-a4e9-48de-9620-4cd4012e0659', 7, 'legacy-pool',
                    jsonb_build_object('Pool', 'legacy-pool', 'Handler', '{"Id":"report","Version":1}'::jsonb,
                        'Cadence', jsonb_build_object('cadence', 'cron', 'Expression', '30 * * * *', 'TimeZoneId', zone),
                        'Payload', '{}'::jsonb, 'Class', 1, 'MissedFire', 1, 'Delivery', 0, 'AdmissionWindow', NULL)
                FROM (VALUES ('utc-cron', NULL), ('alias-cron', 'Etc/UTC'), ('local-cron', 'America/New_York'),
                    ('unverified-ordinal', 'UTC'), ('long-cron', 'UTC')) AS schedules(schedule_id, zone);
                INSERT INTO bifrost_v3_handover_fixture.schedule
                    (tenant, schedule_id, generation, version, lifecycle, anchor_at, jitter_seed, wake_revision, nominal_at, due_at, ordinal)
                SELECT 'tenant-a', schedule_id, '6a3cad54-a4e9-48de-9620-4cd4012e0659', 7, 0, '2026-01-01 00:00:00Z',
                    '00112233-4455-6677-8899-aabbccddeeff', '34f92af0-4c12-4515-9b40-859589fc295a',
                    clock::timestamptz, clock::timestamptz, ordinal
                FROM (VALUES ('utc-cron', '2026-01-01 02:30:00Z', 3), ('alias-cron', '2026-01-01 02:30:00Z', 3),
                    ('local-cron', '2026-01-01 02:30:00Z', 3), ('unverified-ordinal', '2026-01-01 02:30:00Z', 2),
                    ('long-cron', '2026-06-20 16:30:00Z', 4097)) AS cursors(schedule_id, clock, ordinal);
                """, ct);
            settings.Options = "-c default_transaction_read_only=on";
            await using var readOnly = BifrostNpgsqlDataSourceDefaults.CreatePooled(settings.ConnectionString);
            var reader = new PortableScheduleHandoverReader(readOnly);
            var source = new PortableScheduleSource("bifrost_v3_handover_fixture",
                Guid.Parse("a499a276-fc1c-4358-a6f4-e0559275898b"), "tenant-a", "utc-cron",
                Guid.Parse("6a3cad54-a4e9-48de-9620-4cd4012e0659"), 7);
            var clock = new PortableScheduleSourceSettings { MinimumCadence = TimeSpan.FromSeconds(10), LateThreshold = TimeSpan.FromMinutes(1), DefaultAdmissionWindow = TimeSpan.FromMinutes(5) };
            var anchor = new DateTimeOffset(2026, 1, 1, 0, 0, 0, TimeSpan.Zero);
            var target = new WorkflowSchedule(new("fixture", "tenant-a", "report"),
                new("report", 1, new("report", 1), CadenceDefinition.CronExpression("30 * * * *"),
                    "UTC", MissedOccurrencePolicy.Coalesce, null, new("report.request", [PlatformSchemas.Occurrence], "report.input")),
                new('a', 64), anchor, TimeSpan.FromMinutes(1) - TimeSpan.FromMicroseconds(1), TimeSpan.FromMinutes(5));
            var utc = await reader.CheckAsync(source, clock, target, ct);
            await Assert.That(utc.Compatibility).IsEqualTo(PortableScheduleCompatibility.EquivalentTiming);
            await Assert.That(utc.EquivalentNextDueAt).IsEqualTo(anchor.AddMinutes(150));
            await Assert.That(utc.TargetInitialDueAt).IsEqualTo(anchor.AddMinutes(30));
            var next = ScheduleOccurrenceCalculator.Reconcile(new WorkflowScheduleState(target, utc.EquivalentNextDueAt), anchor.AddMinutes(150));
            await Assert.That(next.Occurrences.Single().NominalAt).IsEqualTo(anchor.AddMinutes(150));
            await Assert.That(next.State.NextAt).IsEqualTo(anchor.AddMinutes(210));
            var alias = await reader.CheckAsync(source with { ScheduleId = "alias-cron" }, clock, target, ct);
            await Assert.That(alias.Compatibility).IsEqualTo(PortableScheduleCompatibility.EquivalentTiming);

            var local = await reader.CheckAsync(source with { ScheduleId = "local-cron" }, clock, target, ct);
            await Assert.That(local.Compatibility).IsEqualTo(PortableScheduleCompatibility.Unresolved);
            await Assert.That(local.EquivalentNextDueAt).IsNull();
            var adopted = target with { Definition = target.Definition with { TimeZone = "America/New_York" }, PortableCronTransitions = true };
            var zoned = await reader.CheckAsync(source with { ScheduleId = "local-cron" }, clock, adopted, ct);
            await Assert.That(zoned.Compatibility).IsEqualTo(PortableScheduleCompatibility.EquivalentTiming);
            var falseOrdinal = await reader.CheckAsync(source with { ScheduleId = "unverified-ordinal" }, clock, target, ct);
            await Assert.That(falseOrdinal.Compatibility).IsEqualTo(PortableScheduleCompatibility.Unresolved);
            var bounded = await reader.CheckAsync(source with { ScheduleId = "long-cron" }, clock, target, ct);
            await Assert.That(bounded.Compatibility).IsEqualTo(PortableScheduleCompatibility.Unresolved);
            await Assert.That(bounded.EquivalentNextDueAt).IsNull();
        }
        finally
        {
            await RunFixtureSqlAsync(admin, $"""DROP DATABASE {PgIdentifier.Quote(database)} """, CancellationToken.None);
        }
    }

    private static async Task SeedPortableScheduleFixtureAsync(NpgsqlDataSource fixture, CancellationToken ct, bool caseInsensitive = false)
    {
        var assembly = typeof(QuartzWakeTests).Assembly;
        await using var ddl = assembly.GetManifestResourceStream("Bifrost.Quartz.Tests.Fixtures.BifrostPortableSchedule.sql")
            ?? throw new InvalidOperationException("The portable Bifrost schedule fixture is missing.");
        using var script = new StreamReader(ddl);
        string fixtureSql = await script.ReadToEndAsync(ct);
        if (caseInsensitive)
        {
            await RunFixtureSqlAsync(fixture, """
                CREATE COLLATION case_insensitive (provider = icu, locale = 'und-u-ks-level2', deterministic = false);
                """, ct);
            fixtureSql = fixtureSql.Replace("COLLATE \"C\"", "COLLATE case_insensitive", StringComparison.Ordinal);
        }

        await RunFixtureSqlAsync(fixture, fixtureSql, ct);
        await RunFixtureSqlAsync(fixture, """
            INSERT INTO bifrost_v3_handover_fixture.runtime_namespace
            VALUES (TRUE, 'bifrost_v3_handover_fixture', 4, 'postgresql', 'a499a276-fc1c-4358-a6f4-e0559275898b');
            INSERT INTO bifrost_v3_handover_fixture.schedule_namespace
            VALUES (TRUE, 'bifrost_v3_handover_fixture', 'a499a276-fc1c-4358-a6f4-e0559275898b', 'postgresql');

            INSERT INTO bifrost_v3_handover_fixture.schedule_revision (tenant, schedule_id, generation, version, pool, definition)
            SELECT 'tenant-a', schedule_id, '6a3cad54-a4e9-48de-9620-4cd4012e0659', 7, 'legacy-pool',
                jsonb_build_object('Pool', 'legacy-pool', 'Handler', '{"Id":"report","Version":1}'::jsonb, 'Payload', '{}'::jsonb,
                    'Cadence', CASE WHEN schedule_id = 'one-shot'
                        THEN '{"cadence":"at","Instant":"2026-01-01T00:01:00+00:00"}'::jsonb
                        WHEN schedule_id = 'at-anchor' THEN '{"cadence":"at","Instant":"2026-01-01T00:00:00+00:00"}'::jsonb
                        ELSE jsonb_build_object('cadence', 'interval', 'Period', '00:01:00', 'Jitter', jitter) END,
                    'Class', 0, 'MissedFire', CASE WHEN schedule_id = 'late-replay' THEN 2 ELSE 1 END,
                    'Delivery', 0, 'AdmissionWindow', NULL)
            FROM (VALUES ('report', 0.25), ('mismatched-seed', 0.25), ('plain', 0.0), ('late', 0.0), ('late-replay', 0.0), ('one-shot', 0.0), ('at-anchor', 0.0))
                AS definitions(schedule_id, jitter);

            INSERT INTO bifrost_v3_handover_fixture.schedule
                (tenant, schedule_id, generation, version, lifecycle, anchor_at, jitter_seed, wake_revision, nominal_at, due_at, ordinal, late_range)
            SELECT 'tenant-a', schedule_id, '6a3cad54-a4e9-48de-9620-4cd4012e0659', 7, lifecycle, '2026-01-01 00:00:00Z',
                CASE WHEN schedule_id = 'mismatched-seed' THEN '10112233-4455-6677-8899-aabbccddeeff'::uuid
                    ELSE '00112233-4455-6677-8899-aabbccddeeff'::uuid END,
                '34f92af0-4c12-4515-9b40-859589fc295a', nominal_at::timestamptz, due_at::timestamptz,
                ordinal, late_range::jsonb
            FROM (VALUES
                ('report', 0, '2026-01-01 00:01:00Z', '2026-01-01 00:00:59.090024Z', 1, NULL),
                ('mismatched-seed', 0, '2026-01-01 00:01:00Z', '2026-01-01 00:00:59.090024Z', 1, NULL),
                ('at-anchor', 0, '2026-01-01 00:00:00Z', '2026-01-01 00:00:00Z', 1, NULL),
                ('one-shot', 0, '2026-01-01 00:01:00Z', '2026-01-01 00:01:00Z', 1, NULL),
                ('plain', 1, '2026-01-01 00:03:00Z', '2026-01-01 00:03:00Z', 3, NULL),
                ('late', 0, '2026-01-01 00:03:00Z', '2026-01-01 00:03:00Z', 3,
                    '{"Cutoff":"2026-01-01T00:06:00+00:00","Count":2,"Latest":{"NominalAt":"2026-01-01T00:02:00+00:00","DueAt":"2026-01-01T00:02:00+00:00","Ordinal":2}}'),
                ('late-replay', 0, '2026-01-01 08:39:00Z', '2026-01-01 08:39:00Z', 519,
                    '{"Cutoff":"2026-01-01T08:39:00+00:00","Count":512,"Latest":{"NominalAt":"2026-01-01T08:38:00+00:00","DueAt":"2026-01-01T08:38:00+00:00","Ordinal":518}}'),
                ('retired', 3, NULL, NULL, NULL, NULL)
            ) AS cursors(schedule_id, lifecycle, nominal_at, due_at, ordinal, late_range);
            """, ct);
    }
}
