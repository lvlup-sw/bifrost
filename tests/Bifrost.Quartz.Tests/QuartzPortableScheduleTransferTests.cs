using Bifrost.Postgres;
using Npgsql;

using Bifrost.Durable.Workflow.Scheduling;
using Bifrost.Services;
using Bifrost.Services.Scheduling;

namespace Bifrost.Quartz.Tests;

public sealed partial class QuartzWakeTests
{
    // Covers a writer holding an older snapshot and reapplying the original v8 transfer receipt.
    [Test]
    [QuartzPostgresRequired]
    public async Task PortableTransferFencesOldWritersAndImportsTheAuthorizedCursorAndManualKeys()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromMinutes(3));
        var ct = timeout.Token;
        var name = "portable_transfer_" + Guid.NewGuid().ToString("N");
        var settings = new NpgsqlConnectionStringBuilder(Environment.GetEnvironmentVariable(ConnectionVariable)!);
        await using var admin = BifrostNpgsqlDataSourceDefaults.CreatePooled(settings.ConnectionString);
        await RunFixtureSqlAsync(admin, Bifrost.Tests.Shared.AsyncResourceStack.CreateDatabaseSql(name), ct);
        var writerRole = "old_" + Guid.NewGuid().ToString("N");
        var group = "group_" + Guid.NewGuid().ToString("N");
        var historian = "history_" + Guid.NewGuid().ToString("N");
        await RunFixtureSqlAsync(
            admin,
            $"{Bifrost.Tests.Shared.AsyncResourceStack.CreateRoleSql(group)}; {Bifrost.Tests.Shared.AsyncResourceStack.CreateRoleSql(writerRole, $"IN ROLE {group}")}; {Bifrost.Tests.Shared.AsyncResourceStack.CreateRoleSql(historian)}",
            ct);
        try
        {
            settings.Database = name;
            settings.NoResetOnClose = false;
            await using var database = BifrostNpgsqlDataSourceDefaults.CreatePooled(settings.ConnectionString);
            await SeedPortableScheduleFixtureAsync(database, ct);
            await SeedPortableDeliveryFixtureAsync(database, ct);
            var journal = new PostgresWorkflowScheduleJournal(database);
            await journal.InitializeAsync(ct);
            await RunFixtureSqlAsync(database, $"""
                CREATE TABLE independently_observed_work (work_id uuid PRIMARY KEY);
                INSERT INTO independently_observed_work VALUES ('926d9030-7359-4a48-ae29-aa1876ab70fe');
                GRANT USAGE ON SCHEMA bifrost_v3_handover_fixture TO {group}, {historian};
                GRANT SELECT ON ALL TABLES IN SCHEMA bifrost_v3_handover_fixture TO {historian};
                GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA bifrost_v3_handover_fixture TO {group};
                WITH archive AS (DELETE FROM bifrost_v3_handover_fixture.schedule_manual_receipt WHERE manual_request_id = 'original-request' RETURNING *)
                INSERT INTO bifrost_v3_handover_fixture.occurrence
                    (occurrence_id, tenant, schedule_id, generation, schedule_version, pool, nominal_at, due_at, recorded_at,
                        admission_deadline, manual_request_id, delivery, state, work_id, reason, settled_at)
                SELECT occurrence_id, tenant, schedule_id, generation, schedule_version, 'legacy-pool', recorded_at, recorded_at, recorded_at,
                    admission_deadline, manual_request_id, 1, state, work_id, reason, recorded_at FROM archive;
                GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA bifrost_v3_handover_fixture TO {writerRole};
                INSERT INTO bifrost_v3_handover_fixture.schedule_revision (tenant, schedule_id, generation, version, pool, definition)
                SELECT tenant, 'plain', generation, extra, pool, definition
                FROM bifrost_v3_handover_fixture.schedule_revision CROSS JOIN generate_series(20, 230) extra
                WHERE schedule_id = 'plain' AND version = 8;
                """, ct);
            var scope = new ScheduleScope("fixture", "tenant-a", "imported");
            var target = new WorkflowSchedule(scope, new("imported", 1, new("report", 1), CadenceDefinition.Every(TimeSpan.FromMinutes(1)),
                "UTC", MissedOccurrencePolicy.Coalesce, null, new("report.request", [PlatformSchemas.Occurrence], "report.input")),
                new('a', 64), DateTimeOffset.Parse("2026-01-01T00:00:00Z", System.Globalization.CultureInfo.InvariantCulture),
                TimeSpan.FromMinutes(1) - TimeSpan.FromMicroseconds(1), TimeSpan.FromMinutes(5));
            var source = new PortableScheduleSource("bifrost_v3_handover_fixture",
                Guid.Parse("a499a276-fc1c-4358-a6f4-e0559275898b"), "tenant-a", "plain",
                Guid.Parse("6a3cad54-a4e9-48de-9620-4cd4012e0659"), 8);
            var transfer = new PortableScheduleTransfer(Guid.NewGuid(), source, Guid.Parse("34f92af0-4c12-4515-9b40-859589fc295a"),
                new() { MinimumCadence = TimeSpan.FromSeconds(10), LateThreshold = TimeSpan.FromMinutes(1), DefaultAdmissionWindow = TimeSpan.FromMinutes(5) }, target, "review-1", [writerRole]);
            var authority = new TransferFixtureAuthority(transfer);
            var installer = new PortableScheduleHandoverInstaller(journal, authority);

            await Assert.That(await installer.ApplyAsync(transfer, ct)).IsEqualTo(ScheduleRegistrationOutcome.Conflict);
            await Assert.That(await journal.ReadScheduleAsync(scope, ct)).IsNull();
            await RunFixtureSqlAsync(database, """
                DELETE FROM bifrost_v3_handover_fixture.occurrence_receipt_pin;
                DELETE FROM bifrost_v3_handover_fixture.occurrence WHERE state = 0;
                """, ct);
            await Assert.That(await installer.ApplyAsync(transfer, ct)).IsEqualTo(ScheduleRegistrationOutcome.Conflict);
            authority.CoverageVerified = true;
            await Assert.That(await installer.ApplyAsync(transfer, ct)).IsEqualTo(ScheduleRegistrationOutcome.Conflict);
            await RunFixtureSqlAsync(database, """
                UPDATE bifrost_v3_handover_fixture.work SET state = 3, next_eligible_at = NULL, wait_reason = NULL
                WHERE work_id = '926d9030-7359-4a48-ae29-aa1876ab70fe'
                """, ct);
            await Assert.That(await installer.ApplyAsync(transfer with { EvidenceId = "other" }, ct)).IsEqualTo(ScheduleRegistrationOutcome.Conflict);

            await RunFixtureSqlAsync(database, $"GRANT UPDATE (next_at) ON bifrost_schedule.schedule TO {writerRole}", ct);
            await Assert.That(await installer.ApplyAsync(transfer, ct)).IsEqualTo(ScheduleRegistrationOutcome.Conflict);
            await RunFixtureSqlAsync(database, $"REVOKE UPDATE (next_at) ON bifrost_schedule.schedule FROM {writerRole}", ct);

            await RunFixtureSqlAsync(database, $"ALTER ROLE {group} BYPASSRLS", ct);
            await Assert.That(await installer.ApplyAsync(transfer, ct)).IsEqualTo(ScheduleRegistrationOutcome.Conflict);
            await RunFixtureSqlAsync(database, $"ALTER ROLE {group} NOBYPASSRLS", ct);
            await RunFixtureSqlAsync(database, "CREATE POLICY dormant ON bifrost_v3_handover_fixture.occurrence USING (false)", ct);
            await Assert.That(await installer.ApplyAsync(transfer, ct)).IsEqualTo(ScheduleRegistrationOutcome.Conflict);
            await RunFixtureSqlAsync(database, "DROP POLICY dormant ON bifrost_v3_handover_fixture.occurrence", ct);

            authority.Hold = true;
            var first = installer.ApplyAsync(transfer, ct);
            await authority.Locked.Task.WaitAsync(ct);
            settings.ApplicationName = "stale_" + Guid.NewGuid().ToString("N");
            await using var staleConnection = BifrostNpgsqlDataSourceDefaults.CreatePooled(settings.ConnectionString);
            var staleWriter = RunFixtureSqlAsync(staleConnection,
                $"""
                SET ROLE {writerRole};
                DO $stale$ BEGIN
                    UPDATE bifrost_v3_handover_fixture.occurrence SET retry_at = now() WHERE schedule_id = 'plain';
                    IF FOUND THEN RAISE EXCEPTION 'stale writer changed transferred work'; END IF;
                END $stale$;
                """, ct);
            await WaitForPortableSnapshotDeliveryAsync(database, settings.ApplicationName, ct);
            authority.Release.TrySetResult();
            var results = await Task.WhenAll(first, installer.ApplyAsync(transfer, ct));
            try
            {
                await staleWriter;
            }
            catch (PostgresException staleError) when (staleError.SqlState == PostgresErrorCodes.CheckViolation)
            {
            }

            await RunFixtureSqlAsync(database, """
                DO $upgrade$ DECLARE name text; BEGIN
                    SELECT polname INTO STRICT name FROM pg_policy WHERE polrelid='bifrost_v3_handover_fixture.occurrence'::regclass
                        AND polname LIKE 'cleanup_%';
                    EXECUTE format('DROP POLICY %I ON bifrost_v3_handover_fixture.occurrence', name);
                END $upgrade$;
                CREATE POLICY existing_reader ON bifrost_v3_handover_fixture.occurrence FOR SELECT USING (true);
                UPDATE bifrost_schedule.portable_handover SET cleanup_fenced=false;
                """, ct);
            await Assert.That(await installer.ApplyAsync(transfer, ct)).IsEqualTo(ScheduleRegistrationOutcome.Duplicate);
            await VerifyMixedCleanupAsync(database, writerRole, group, historian, ct);
            await Assert.That(results.Count(result => result == ScheduleRegistrationOutcome.Registered)).IsEqualTo(1);
            await Assert.That(results.Count(result => result == ScheduleRegistrationOutcome.Duplicate)).IsEqualTo(1);
            var installed = (await journal.ReadScheduleAsync(scope, ct))!;
            await Assert.That(installed.Lifecycle).IsEqualTo(ScheduleLifecycle.Paused);
            await Assert.That(installed.NextAt).IsEqualTo(target.Anchor.AddMinutes(3));
            await Assert.That(installed.Wake).IsNull();
            var manual = await journal.TriggerAsync(scope, new(1, 0), "original-request", target.Anchor, ct);
            await Assert.That(manual).IsEqualTo(new ManualScheduleResult(ManualScheduleOutcome.Duplicate,
                "bacb6aaa48b82acdb9ff39e3f17c33572d0c84916a315f96632b75e13ac951c7"));
            var error = await Assert.ThrowsAsync<PostgresException>(() => RunFixtureSqlAsync(database,
                $"SET ROLE {writerRole}; UPDATE bifrost_v3_handover_fixture.schedule SET lifecycle = 0 WHERE schedule_id = 'plain'", ct));
            await Assert.That(error!.SqlState).IsEqualTo(PostgresErrorCodes.CheckViolation);
            foreach (string mutation in new[] { "DELETE FROM", "UPDATE" })
            {
                await AssertRevisionMutationRejectedAsync(ct, writerRole, database, mutation);
            }

            await RunFixtureSqlAsync(database, """
                UPDATE bifrost_v3_handover_fixture.schedule SET lifecycle = 1 WHERE schedule_id = 'report';
                """, ct);
            var resumed = await journal.ChangeLifecycleAsync(scope, new(1, 0), ScheduleControl.Resume, ct);
            await Assert.That(resumed.State!.Wake!.DueAt).IsEqualTo(target.Anchor.AddMinutes(3));
            await Assert.That(await installer.ApplyAsync(transfer, ct)).IsEqualTo(ScheduleRegistrationOutcome.Duplicate);
            await Assert.That((await journal.ReadScheduleAsync(scope, ct))!.Revision).IsEqualTo(resumed.State.Revision);
        }
        finally
        {
            await RunFixtureSqlAsync(admin, $"""DROP DATABASE {PgIdentifier.Quote(name)} """, CancellationToken.None);
            await RunFixtureSqlAsync(admin, $"DROP ROLE {writerRole}, {group}, {historian}", CancellationToken.None);
        }

        static async ValueTask AssertRevisionMutationRejectedAsync(
            CancellationToken ct,
            string writerRole,
            NpgsqlDataSource database,
            string mutation)
        {
            string assignment = mutation == "UPDATE" ? " SET schedule_id = 'different'" : string.Empty;
            var blocked = await Assert.ThrowsAsync<PostgresException>(() => RunFixtureSqlAsync(database,
                $"SET ROLE {writerRole}; {mutation} bifrost_v3_handover_fixture.schedule_revision{assignment} WHERE schedule_id = 'plain'", ct));
            await Assert.That(blocked!.SqlState).IsEqualTo(PostgresErrorCodes.CheckViolation);
        }
    }

    private static async Task VerifyMixedCleanupAsync(NpgsqlDataSource database, string writer, string inherited, string historian, CancellationToken ct)
    {
        await RunFixtureSqlAsync(database, $"""
            SET search_path TO bifrost_v3_handover_fixture;
            INSERT INTO schedule_revision (tenant,schedule_id,generation,version,pool,definition)
            SELECT tenant,'other-calendar',generation,version,pool,definition FROM schedule_revision WHERE schedule_id='plain' AND version=7;
            INSERT INTO occurrence (occurrence_id,tenant,schedule_id,generation,schedule_version,pool,nominal_at,due_at,recorded_at,
                admission_deadline,delivery,state,settled_at,manual_request_id)
            SELECT repeat(id,64),tenant,'other-calendar',generation,version,pool,'2026-02-01','2026-02-01','2026-02-01',
                '2026-02-02',1,2,'2026-02-01',request FROM schedule_revision CROSS JOIN (VALUES ('a',NULL),('b','other-manual')) v(id,request)
            WHERE schedule_id='other-calendar';
            SET ROLE {writer};
            DO $check$ BEGIN
                IF EXISTS(SELECT FROM occurrence WHERE schedule_id='plain')
                    OR NOT EXISTS(SELECT FROM occurrence WHERE schedule_id='other-calendar') THEN RAISE EXCEPTION 'wrong writer visibility'; END IF;
            END $check$;
            UPDATE occurrence SET retry_at=now() WHERE schedule_id='plain';
            DELETE FROM occurrence WHERE schedule_id='plain';
            SET ROLE {inherited};
            WITH cutoff AS MATERIALIZED (
                SELECT settled_at,occurrence_id FROM occurrence WHERE state<>0 AND manual_request_id IS NULL
                ORDER BY settled_at DESC,occurrence_id DESC OFFSET 0 LIMIT 1)
            DELETE FROM occurrence o WHERE o.state<>0 AND o.manual_request_id IS NULL AND (o.settled_at,o.occurrence_id)<=(SELECT * FROM cutoff);
            WITH eligible AS (SELECT occurrence_id FROM occurrence WHERE state<>0 AND manual_request_id IS NOT NULL
                AND settled_at <= '2026-03-01' ORDER BY settled_at,occurrence_id LIMIT 1), moved AS (
                DELETE FROM occurrence o USING eligible WHERE eligible.occurrence_id=o.occurrence_id RETURNING o.*)
            INSERT INTO schedule_manual_receipt(occurrence_id,tenant,schedule_id,generation,schedule_version,recorded_at,admission_deadline,
                state,work_id,reason,manual_request_id)
            SELECT occurrence_id,tenant,schedule_id,generation,schedule_version,recorded_at,admission_deadline,state,work_id,reason,manual_request_id FROM moved;
            SET ROLE {historian};
            DO $check$ BEGIN
                IF (SELECT count(*) FROM occurrence WHERE schedule_id='plain')<>3
                    OR (SELECT count(*) FROM occurrence WHERE schedule_id='plain' AND manual_request_id='original-request')<>1
                    OR EXISTS(SELECT FROM occurrence WHERE schedule_id='other-calendar')
                    OR NOT EXISTS(SELECT FROM schedule_manual_receipt WHERE manual_request_id='other-manual')
                    THEN RAISE EXCEPTION 'mixed compaction did not preserve the expected history'; END IF;
            END $check$;
            """, ct);
    }

    private sealed class TransferFixtureAuthority(PortableScheduleTransfer approved) : IPortableScheduleTransferAuthority
    {
        internal bool CoverageVerified { get; set; }

        internal bool Hold { get; set; }

        internal TaskCompletionSource Locked { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        internal TaskCompletionSource Release { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public ValueTask<bool> AuthorizesAsync(PortableScheduleTransfer transfer, CancellationToken cancellationToken) =>
            ValueTask.FromResult(transfer == approved);

        public async ValueTask<bool> CoversAsync(PortableScheduleTransfer transfer, PortableScheduleHandoverSnapshot snapshot,
            NpgsqlTransaction transaction, CancellationToken cancellationToken)
        {
            if (!this.CoverageVerified || transfer != approved || snapshot.Timing.SourceIdentity != approved.Source ||
                snapshot.Timing.Source?.WakeRevision != approved.WakeRevision || snapshot.Coverage != PortableScheduleSnapshotCoverage.Truncated)
            {
                return false;
            }

            await using var query = new NpgsqlCommand("""
                SELECT NOT EXISTS (SELECT 1 FROM independently_observed_work evidence
                    LEFT JOIN bifrost_v3_handover_fixture.work w USING (work_id) WHERE w.state IS DISTINCT FROM 3)
                """, transaction.Connection, transaction);
            if (this.Hold)
            {
                this.Locked.TrySetResult();
                await this.Release.Task.WaitAsync(cancellationToken);
            }

            return await query.ExecuteScalarAsync(cancellationToken) is true;
        }
    }
}
