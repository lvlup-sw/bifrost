using Npgsql;

using Strategos.Durable.Workflow.Scheduling;
using Strategos.Services;
using Strategos.Services.Scheduling;

namespace Strategos.Quartz.Tests;

public sealed partial class QuartzWakeTests
{
    [Test]
    [QuartzPostgresRequired]
    public async Task PortableTransferFencesOldWritersAndImportsTheAuthorizedCursorAndManualKeys()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(45));
        var ct = timeout.Token;
        var name = "portable_transfer_" + Guid.NewGuid().ToString("N");
        var settings = new NpgsqlConnectionStringBuilder(Environment.GetEnvironmentVariable(ConnectionVariable)!);
        await using var admin = NpgsqlDataSource.Create(settings.ConnectionString);
        await RunFixtureSqlAsync(admin, $"""CREATE DATABASE "{name}" """, ct);
        var writerRole = "old_" + Guid.NewGuid().ToString("N");
        await RunFixtureSqlAsync(admin, $"CREATE ROLE {writerRole}", ct);
        try
        {
            settings.Database = name;
            await using var database = NpgsqlDataSource.Create(settings.ConnectionString);
            await SeedPortableScheduleFixtureAsync(database, ct);
            await SeedPortableDeliveryFixtureAsync(database, ct);
            var journal = new PostgresWorkflowScheduleJournal(database);
            await journal.InitializeAsync(ct);
            await RunFixtureSqlAsync(database, $"""
                CREATE TABLE independently_observed_work (work_id uuid PRIMARY KEY);
                INSERT INTO independently_observed_work VALUES ('926d9030-7359-4a48-ae29-aa1876ab70fe');
                GRANT USAGE ON SCHEMA bifrost_v3_handover_fixture TO {writerRole};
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
                new(TimeSpan.FromSeconds(10), TimeSpan.FromMinutes(1), TimeSpan.FromMinutes(5)), target, "review-1", [writerRole]);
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

            await RunFixtureSqlAsync(database, $"GRANT UPDATE (next_at) ON strategos_schedule.schedule TO {writerRole}", ct);
            await Assert.That(await installer.ApplyAsync(transfer, ct)).IsEqualTo(ScheduleRegistrationOutcome.Conflict);
            await RunFixtureSqlAsync(database, $"REVOKE UPDATE (next_at) ON strategos_schedule.schedule FROM {writerRole}", ct);

            authority.Hold = true;
            var first = installer.ApplyAsync(transfer, ct);
            await authority.Locked.Task.WaitAsync(ct);
            settings.ApplicationName = "stale_" + Guid.NewGuid().ToString("N");
            await using var staleConnection = NpgsqlDataSource.Create(settings.ConnectionString);
            async Task<PostgresException?> RaceWriterAsync() =>
                await Assert.ThrowsAsync<PostgresException>(() => RunFixtureSqlAsync(staleConnection,
                    $"SET ROLE {writerRole}; UPDATE bifrost_v3_handover_fixture.occurrence SET retry_at = now() WHERE schedule_id = 'plain'", ct));
            var staleWriter = RaceWriterAsync();
            await WaitForPortableSnapshotDeliveryAsync(database, settings.ApplicationName, ct);
            authority.Release.TrySetResult();
            var results = await Task.WhenAll(first, installer.ApplyAsync(transfer, ct));
            var stale = await staleWriter;
            await Assert.That(stale!.SqlState).IsEqualTo(PostgresErrorCodes.CheckViolation);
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
                string assignment = mutation == "UPDATE" ? " SET schedule_id = 'different'" : string.Empty;
                var blocked = await Assert.ThrowsAsync<PostgresException>(() => RunFixtureSqlAsync(database,
                    $"SET ROLE {writerRole}; {mutation} bifrost_v3_handover_fixture.schedule_revision{assignment} WHERE schedule_id = 'plain'", ct));
                await Assert.That(blocked!.SqlState).IsEqualTo(PostgresErrorCodes.CheckViolation);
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
            await RunFixtureSqlAsync(admin, $"""DROP DATABASE "{name}" """, CancellationToken.None);
            await RunFixtureSqlAsync(admin, $"DROP ROLE {writerRole}", CancellationToken.None);
        }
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
