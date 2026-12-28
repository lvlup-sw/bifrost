using Bifrost.Postgres;
using Npgsql;
using TUnit.Assertions.Enums;

namespace Bifrost.Quartz.Tests;

public sealed partial class QuartzWakeTests
{
    [Test]
    [QuartzPostgresRequired]
    public async Task PortableScheduleDeliveryPagesRetainOriginalPinsReceiptsAndWorkIdentity()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        var ct = timeout.Token;
        var database = "portable_delivery_" + Guid.NewGuid().ToString("N");
        var settings = new NpgsqlConnectionStringBuilder(Environment.GetEnvironmentVariable(ConnectionVariable) ?? throw new InvalidOperationException("Expected non-null value."));
        await using var admin = BifrostNpgsqlDataSourceDefaults.CreatePooled(settings.ConnectionString);
        await RunFixtureSqlAsync(admin, Bifrost.Tests.Shared.AsyncResourceStack.CreateDatabaseSql(database), ct);
        try
        {
            settings.Database = database;
            await using var fixture = BifrostNpgsqlDataSourceDefaults.CreatePooled(settings.ConnectionString);
            await SeedPortableScheduleFixtureAsync(fixture, ct);
            await SeedPortableDeliveryFixtureAsync(fixture, ct);
            settings.Options = "-c default_transaction_read_only=on";
            await using var readOnly = BifrostNpgsqlDataSourceDefaults.CreatePooled(settings.ConnectionString);
            var reader = new PortableScheduleDeliveryReader(readOnly);
            var source = new PortableScheduleSource("bifrost_v3_handover_fixture",
                Guid.Parse("a499a276-fc1c-4358-a6f4-e0559275898b"), "tenant-a", "plain",
                Guid.Parse("6a3cad54-a4e9-48de-9620-4cd4012e0659"), 7);
            var first = await reader.ReadAsync(source, limit: 2, cancellationToken: ct);
            await Assert.That(first.SourceKnown).IsTrue();
            await Assert.That(first.ObservedAt).IsNotNull();
            await Assert.That(first.Deliveries.Select(row => row.Link)).IsEquivalentTo(
                [PortableScheduleDeliveryLink.PinnedRejection, PortableScheduleDeliveryLink.PinnedAdmission], CollectionOrdering.Matching);
            await Assert.That((first.Deliveries[0].Pin ?? throw new InvalidOperationException("Expected non-null value.")).RejectionCode).IsEqualTo("Full");
            await Assert.That(first.Deliveries[0].Rejection).IsEqualTo(new PortableScheduleRejectionEvidence(PortableScheduleRejectionOutcome.Full, true));
            var admitted = first.Deliveries[1];
            await Assert.That(admitted.State).IsEqualTo(PortableScheduleDeliveryState.Pending);
            await Assert.That(admitted.SettledWorkId).IsNull();
            var pinnedWork = admitted.Pin?.WorkId ?? throw new InvalidOperationException("Expected a pinned admission.");
            var inbox = admitted.Inbox ?? throw new InvalidOperationException("Expected an admitted inbox entry.");
            await Assert.That(pinnedWork).IsEqualTo(Guid.Parse("926d9030-7359-4a48-ae29-aa1876ab70fe"));
            await Assert.That(inbox.WorkId).IsEqualTo(pinnedWork);
            await Assert.That(inbox.AdmissionDeadline).IsEqualTo(admitted.AdmissionDeadline);
            await Assert.That(inbox.WorkState).IsEqualTo(PortableScheduleInboxWorkState.Waiting);
            await Assert.That(first.Next).IsEqualTo(new PortableScheduleDeliveryCursor(source, admitted.OccurrenceId));

            var second = await reader.ReadAsync(source, first.Next, limit: 2, cancellationToken: ct);
            await Assert.That(second.Deliveries.Select(row => row.Link)).IsEquivalentTo(
                [PortableScheduleDeliveryLink.AdmissionEvidenceUnavailable, PortableScheduleDeliveryLink.SettledAdmission], CollectionOrdering.Matching);
            await Assert.That(second.Deliveries[0].SettledWorkId).IsEqualTo(Guid.Parse("ef546441-08d8-4fbd-9f1e-8fc81e435fed"));
            await Assert.That(second.Deliveries[0].Inbox).IsNull();
            await Assert.That(second.Deliveries[1].Pin).IsNull();
            var settled = second.Deliveries[1];
            Assert.NotNull(settled.Inbox);
            Assert.NotNull(settled.SettledWorkId);
            await Assert.That(settled.Inbox.WorkId).IsEqualTo(settled.SettledWorkId.Value);

            var third = await reader.ReadAsync(source, second.Next, limit: 2, cancellationToken: ct);
            await Assert.That(third.Deliveries.Select(row => row.Link)).IsEquivalentTo(
                [PortableScheduleDeliveryLink.SettledAdmission, PortableScheduleDeliveryLink.AwaitingAdmission], CollectionOrdering.Matching);
            var manual = third.Deliveries[0];
            await Assert.That(manual.ArchivedManualReceipt).IsTrue();
            await Assert.That(manual.NominalAt).IsNull();
            await Assert.That(manual.ManualRequestId).IsEqualTo("original-request");
            await Assert.That(manual.OccurrenceId).IsEqualTo("bacb6aaa48b82acdb9ff39e3f17c33572d0c84916a315f96632b75e13ac951c7");
            await Assert.That(third.Next).IsNull();

            await RunFixtureSqlAsync(fixture, """
                UPDATE bifrost_v3_handover_fixture.occurrence
                SET state = 4, settled_at = '2026-01-01 00:11:00Z', reason = 'DeadlineElapsed'
                WHERE occurrence_id = 'ca4314a27e594e1b84a0e88a53b106306ca5d1befe4b6c2d85e4a5a4cae1a01b';
                INSERT INTO bifrost_v3_handover_fixture.scheduled_admission_rejection
                    (occurrence_id, pool, tenant, outcome, portable_input)
                VALUES ('ca4314a27e594e1b84a0e88a53b106306ca5d1befe4b6c2d85e4a5a4cae1a01b', 'legacy-pool', 'tenant-a', 5,
                    '[null,"report",1,0,"2026-01-01T00:11:00.0000000+00:00",true,null,null,{}]');
                """, ct);
            var final = await reader.ReadAsync(source, second.Next, limit: 2, cancellationToken: ct);
            var rejected = final.Deliveries[1];
            await Assert.That(rejected.Link).IsEqualTo(PortableScheduleDeliveryLink.SettledRejection);
            await Assert.That(rejected.SettlementReason).IsEqualTo("DeadlineElapsed");
            await Assert.That(rejected.Rejection).IsEqualTo(new PortableScheduleRejectionEvidence(PortableScheduleRejectionOutcome.DeadlineElapsed, true));

            await RunFixtureSqlAsync(fixture, """
                UPDATE bifrost_v3_handover_fixture.scheduled_admission_rejection
                    SET portable_input = jsonb_set(portable_input, '{8}', '{"other":1}')
                    WHERE outcome = 5;
                DELETE FROM bifrost_v3_handover_fixture.scheduled_admission_rejection WHERE outcome = 4;
                """, ct);
            var mismatched = await reader.ReadAsync(source, second.Next, limit: 2, cancellationToken: ct);
            await Assert.That(mismatched.Deliveries[1].Link).IsEqualTo(PortableScheduleDeliveryLink.Inconsistent);
            var missingRejection = await reader.ReadAsync(source, limit: 1, cancellationToken: ct);
            await Assert.That(missingRejection.Deliveries[0].Link).IsEqualTo(PortableScheduleDeliveryLink.RejectionEvidenceUnavailable);

            var newRevision = await reader.ReadAsync(source with { Version = 8 }, cancellationToken: ct);
            await Assert.That(newRevision.SourceKnown).IsTrue();
            await Assert.That(newRevision.Deliveries).IsEmpty();
            var stale = await reader.ReadAsync(source with { Version = 6 }, cancellationToken: ct);
            await Assert.That(stale.SourceKnown).IsFalse();
            await Assert.ThrowsAsync<ArgumentException>(() => reader.ReadAsync(source with { Version = 8 }, first.Next, cancellationToken: ct));
        }
        finally
        {
            await RunFixtureSqlAsync(admin, $"""DROP DATABASE {PgIdentifier.Quote(database)} """, CancellationToken.None);
        }
    }

    private static async Task SeedPortableDeliveryFixtureAsync(NpgsqlDataSource fixture, CancellationToken ct)
    {
        var assembly = typeof(QuartzWakeTests).Assembly;
        await using var ddl = assembly.GetManifestResourceStream("Bifrost.Quartz.Tests.Fixtures.BifrostPortableDelivery.sql")
            ?? throw new InvalidOperationException("The portable Bifrost delivery fixture is missing.");
        using var script = new StreamReader(ddl);
        await RunFixtureSqlAsync(fixture, await script.ReadToEndAsync(ct), ct);
        await RunFixtureSqlAsync(fixture, """
            INSERT INTO bifrost_v3_handover_fixture.pool (name) VALUES ('legacy-pool');
            INSERT INTO bifrost_v3_handover_fixture.schedule_revision (tenant, schedule_id, generation, version, pool, definition)
            SELECT tenant, schedule_id, generation, 8, pool, definition FROM bifrost_v3_handover_fixture.schedule_revision
            WHERE schedule_id = 'plain' AND version = 7;
            UPDATE bifrost_v3_handover_fixture.schedule SET version = 8 WHERE schedule_id = 'plain';
            UPDATE bifrost_v3_handover_fixture.schedule_revision SET definition = jsonb_set(definition, '{Delivery}', '1')
            WHERE schedule_id = 'plain' AND version = 7;

            INSERT INTO bifrost_v3_handover_fixture.occurrence
                (occurrence_id, tenant, schedule_id, generation, schedule_version, pool, nominal_at, due_at, recorded_at,
                 admission_deadline, delivery, state, work_id, settled_at)
            SELECT occurrence_id, 'tenant-a', 'plain', '6a3cad54-a4e9-48de-9620-4cd4012e0659', 7, 'legacy-pool',
                nominal_at::timestamptz, nominal_at::timestamptz, '2026-01-01 00:06:00Z',  '2026-01-01 00:11:00Z', 1, state,
                work_id::uuid, CASE WHEN state = 1 THEN '2026-01-01 00:07:00Z'::timestamptz END
            FROM (VALUES ('ca4314a27e594e1b84a0e88a53b106306ca5d1befe4b6c2d85e4a5a4cae1a01b', '2026-01-01 00:01:00Z', 0, NULL),
                ('1b4e545e78ce7f45fa7c6f7a76a531f78d13a84a2b0bae430cf45c2d34872d29', '2026-01-01 00:02:00Z', 0, NULL),
                ('0d1585e3dfd6a8bc6d021b2f6a4267eed4e33e9bab4c813bd58de6c9a6ee6bb5', '2026-01-01 00:03:00Z', 0, NULL),
                ('b50d2cecae70315bcb569e46e591860e10b8fa7fcedb90c1737b3734b8f682e7', '2026-01-01 00:04:00Z', 1, '67abb280-3c50-4875-b7ce-08093b26cf80'),
                ('45b389a813b9828c1143bac2398ce1a4dc6cfc9dfa8313bb85f4b9d6a4febac0', '2026-01-01 00:05:00Z', 1, 'ef546441-08d8-4fbd-9f1e-8fc81e435fed')
            ) AS source(occurrence_id, nominal_at, state, work_id);

            INSERT INTO bifrost_v3_handover_fixture.schedule_manual_receipt
                (occurrence_id, tenant, schedule_id, generation, schedule_version, recorded_at, admission_deadline, state, work_id, manual_request_id)
            VALUES ('bacb6aaa48b82acdb9ff39e3f17c33572d0c84916a315f96632b75e13ac951c7', 'tenant-a', 'plain',
                '6a3cad54-a4e9-48de-9620-4cd4012e0659', 7, '2026-01-01 00:06:00Z', '2026-01-01 00:11:00Z', 1,
                '8f133cef-a606-44b5-82b2-01802c85f353', 'original-request');

            INSERT INTO bifrost_v3_handover_fixture.work
                (work_id, pool, tenant, policy_generation, source, request_id, schema_version, work_class, accepted_at, virtual_rank, stripe, state, last_admit_at)
            SELECT work_id::uuid, 'legacy-pool', 'tenant-a', 1, 1, request_id, 1, 0, '2026-01-01 00:07:00Z', 1, 0, 3, '2026-01-01 00:11:00Z'
            FROM (VALUES ('926d9030-7359-4a48-ae29-aa1876ab70fe', '1b4e545e78ce7f45fa7c6f7a76a531f78d13a84a2b0bae430cf45c2d34872d29'),
                ('67abb280-3c50-4875-b7ce-08093b26cf80', 'b50d2cecae70315bcb569e46e591860e10b8fa7fcedb90c1737b3734b8f682e7'),
                ('8f133cef-a606-44b5-82b2-01802c85f353', 'bacb6aaa48b82acdb9ff39e3f17c33572d0c84916a315f96632b75e13ac951c7')
            ) AS source(work_id, request_id);

            UPDATE bifrost_v3_handover_fixture.work SET state = 7, wait_reason = 'external-result', next_eligible_at = '2026-01-01 00:09:00Z',
                external_lifetime_ticks = 3000000000, external_deadline = '2026-01-01 00:12:00Z' WHERE work_id = '926d9030-7359-4a48-ae29-aa1876ab70fe';

            INSERT INTO bifrost_v3_handover_fixture.receipt
                (pool, tenant, source, request_id, work_id, subkey, handler_version, schema_version, work_class, last_admit_at)
            SELECT pool, tenant, source, request_id, work_id, subkey, handler_version, schema_version, work_class, last_admit_at
            FROM bifrost_v3_handover_fixture.work;

            INSERT INTO bifrost_v3_handover_fixture.occurrence_receipt_pin
                (occurrence_id, pool, tenant, outcome, work_id, rejection_code, recorded_at)
            VALUES ('1b4e545e78ce7f45fa7c6f7a76a531f78d13a84a2b0bae430cf45c2d34872d29', 'legacy-pool', 'tenant-a', 1,
                    '926d9030-7359-4a48-ae29-aa1876ab70fe', NULL, '2026-01-01 00:07:00Z'),
                ('0d1585e3dfd6a8bc6d021b2f6a4267eed4e33e9bab4c813bd58de6c9a6ee6bb5', 'legacy-pool', 'tenant-a', 2,
                    NULL, 'Full', '2026-01-01 00:07:00Z');

            INSERT INTO bifrost_v3_handover_fixture.scheduled_admission_rejection
                (occurrence_id, pool, tenant, outcome, portable_input)
            VALUES ('0d1585e3dfd6a8bc6d021b2f6a4267eed4e33e9bab4c813bd58de6c9a6ee6bb5', 'legacy-pool', 'tenant-a', 4,
                '[null,"report",1,0,"2026-01-01T00:11:00.0000000+00:00",true,null,null,{}]');
            """, ct);
    }
}
