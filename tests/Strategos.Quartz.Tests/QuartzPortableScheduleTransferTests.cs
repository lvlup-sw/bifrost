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
        try
        {
            settings.Database = name;
            await using var database = NpgsqlDataSource.Create(settings.ConnectionString);
            await SeedPortableScheduleFixtureAsync(database, ct);
            await SeedPortableDeliveryFixtureAsync(database, ct);
            var journal = new PostgresWorkflowScheduleJournal(database);
            await journal.InitializeAsync(ct);
            var scope = new ScheduleScope("fixture", "tenant-a", "imported");
            var target = new WorkflowSchedule(scope, new("imported", 1, new("report", 1), CadenceDefinition.Every(TimeSpan.FromMinutes(1)),
                "UTC", MissedOccurrencePolicy.Coalesce, null, new("report.request", [PlatformSchemas.Occurrence], "report.input")),
                new('a', 64), DateTimeOffset.Parse("2026-01-01T00:00:00Z", System.Globalization.CultureInfo.InvariantCulture),
                TimeSpan.FromMinutes(1) - TimeSpan.FromMicroseconds(1), TimeSpan.FromMinutes(5));
            var source = new PortableScheduleSource("bifrost_v3_handover_fixture",
                Guid.Parse("a499a276-fc1c-4358-a6f4-e0559275898b"), "tenant-a", "plain",
                Guid.Parse("6a3cad54-a4e9-48de-9620-4cd4012e0659"), 8);
            var transfer = new PortableScheduleTransfer(Guid.NewGuid(), source, Guid.Parse("34f92af0-4c12-4515-9b40-859589fc295a"),
                new(TimeSpan.FromSeconds(10), TimeSpan.FromMinutes(1), TimeSpan.FromMinutes(5)), target, "review-1");
            var authority = new TransferFixtureAuthority(transfer);
            var installer = new PortableScheduleHandoverInstaller(journal, authority);

            // Earlier revisions still have pending deliveries. A matching current cursor alone cannot transfer them.
            await Assert.That(await installer.ApplyAsync(transfer, ct)).IsEqualTo(ScheduleRegistrationOutcome.Conflict);
            await Assert.That(await journal.ReadScheduleAsync(scope, ct)).IsNull();
            await RunFixtureSqlAsync(database, """
                DELETE FROM bifrost_v3_handover_fixture.occurrence_receipt_pin;
                DELETE FROM bifrost_v3_handover_fixture.occurrence WHERE state = 0;
                """, ct);
            await Assert.That(await installer.ApplyAsync(transfer, ct)).IsEqualTo(ScheduleRegistrationOutcome.Conflict);
            authority.CoverageVerified = true;
            await Assert.That(await installer.ApplyAsync(transfer with { EvidenceId = "other" }, ct)).IsEqualTo(ScheduleRegistrationOutcome.Conflict);

            var results = await Task.WhenAll(installer.ApplyAsync(transfer, ct), installer.ApplyAsync(transfer, ct));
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
                "UPDATE bifrost_v3_handover_fixture.schedule SET lifecycle = 0 WHERE schedule_id = 'plain'", ct));
            await Assert.That(error!.SqlState).IsEqualTo(PostgresErrorCodes.CheckViolation);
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
        }
    }

    private sealed class TransferFixtureAuthority(PortableScheduleTransfer approved) : IPortableScheduleTransferAuthority
    {
        internal bool CoverageVerified { get; set; }

        public ValueTask<bool> AuthorizesAsync(PortableScheduleTransfer transfer, CancellationToken cancellationToken) =>
            ValueTask.FromResult(transfer == approved);

        public ValueTask<bool> CoversAsync(PortableScheduleTransfer transfer, PortableScheduleHandoverSnapshot snapshot,
            NpgsqlTransaction transaction, CancellationToken cancellationToken) =>
            ValueTask.FromResult(this.CoverageVerified && transfer == approved && snapshot.Timing.SourceIdentity == approved.Source &&
                snapshot.Timing.Source?.WakeRevision == approved.WakeRevision && snapshot.Revisions.Count == 2);
    }
}
