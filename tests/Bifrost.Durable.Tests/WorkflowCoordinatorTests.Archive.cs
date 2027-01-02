using System.Net;
using System.Net.Http.Headers;

using Bifrost.AspNetCore;
using Bifrost.Client;
using Bifrost.Contracts;
using Bifrost.Postgres;
using Microsoft.AspNetCore.Authentication;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.DataProtection;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Npgsql;
using Bifrost.Durable.Workflow;
using Bifrost.Execution;

namespace Bifrost.Durable.Tests;

public sealed partial class WorkflowCoordinatorTests
{
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task ArchivedJournalReadsOriginalRevisionsAndSeparatelyGrantedAudit(bool portable)
    {
        var database = "archive_" + Guid.NewGuid().ToString("N");
        var schema = portable ? "bifrost_v3_archive" : "bifrost_durable";
        var settings = new NpgsqlConnectionStringBuilder(Environment.GetEnvironmentVariable(ConnectionVariable) ?? throw new InvalidOperationException("Expected non-null value."));
        await using var admin = BifrostNpgsqlDataSourceDefaults.CreatePooled(settings.ConnectionString);
        await using (var create = admin.CreateCommand(Bifrost.Tests.Shared.AsyncResourceStack.CreateDatabaseSql(database)))
        {
            await create.ExecuteNonQueryAsync();
        }

        var keys = Directory.CreateTempSubdirectory("bifrost-archive-keys-");
        try
        {
            settings.Database = database;
            await using var source = BifrostNpgsqlDataSourceDefaults.CreatePooled(settings.ConnectionString);
            var work = new RetainedBifrostWork(schema, "pool/a", Guid.NewGuid());
            var actionId = Guid.NewGuid();
            await SeedArchiveAsync(source, work, actionId, portable);
            settings.Options = "-c default_transaction_read_only=on";
            await using var readOnly = BifrostNpgsqlDataSourceDefaults.CreatePooled(settings.ConnectionString);
            var access = new ArchiveFixtureAccess();
            await using var app = CreateArchiveHost(readOnly, schema, keys, access);
            await Bifrost.Tests.Shared.AsyncResourceStack.StartWebApplicationAsync(app);
            using var firstHttp = new HttpClient { BaseAddress = new Uri(app.Urls.Single()) };
            firstHttp.DefaultRequestHeaders.Authorization = new AuthenticationHeaderValue("Bearer", "producer-fixture");
            var firstClient = new BifrostClient(firstHttp);
            app.Services.GetRequiredService<LocalDispatcher>().SetPoolConcurrencyTarget("invoices", 0);
            await CheckNativeAndArchiveAsync(firstHttp, firstClient, work);
            var begin = DateTimeOffset.UtcNow.AddHours(-1);
            var query = new ArchivedWorkSearchV1(1, schema, "tenant-test", work.Pool, begin, begin.AddHours(2), 1, JobType: "invoice");
            var page = (await firstClient.SearchArchivedWorkAsync(query)) ?? throw new InvalidOperationException("Expected non-null value.");
            await Assert.That(page.Items.Single().WorkId).IsEqualTo(work.WorkId.ToString("D"));
            await Assert.That(page.Cursor).IsNotNull();
            var nextQuery = query with { Cursor = page.Cursor };
            await Bifrost.Tests.Shared.AsyncResourceStack.StopWebApplicationAsync(app);
            await using var restart = CreateArchiveHost(readOnly, schema, keys, access);
            await Bifrost.Tests.Shared.AsyncResourceStack.StartWebApplicationAsync(restart);
            using var http = new HttpClient { BaseAddress = new Uri(restart.Urls.Single()) };
            http.DefaultRequestHeaders.Authorization = new AuthenticationHeaderValue("Bearer", "producer-fixture");
            var client = new BifrostClient(http);
            access.Discovery = false;
            await Assert.That(await client.SearchArchivedWorkAsync(nextQuery)).IsNull();
            access.Discovery = true;
            var nextPage = await client.SearchArchivedWorkAsync(nextQuery)
                ?? throw new InvalidOperationException("Expected the next archive page after restoring discovery access.");
            await Assert.That(nextPage.Items.Single().WorkId).IsNotEqualTo(work.WorkId.ToString("D"));
            await Assert.That(nextPage.Cursor).IsNull();
            await Assert.ThrowsAsync<HttpRequestException>(() => client.SearchArchivedWorkAsync(nextQuery with { State = 0 }));
            var acceptedAt = page.Items[0].AcceptedAt;
            var exact = query with { AcceptedFrom = acceptedAt, AcceptedBefore = acceptedAt.AddTicks(1) };
            await Assert.That(((await client.SearchArchivedWorkAsync(exact)) ?? throw new InvalidOperationException("Expected non-null value.")).Items.Single().WorkId).IsEqualTo(work.WorkId.ToString("D"));
            await Assert.That(((await client.SearchArchivedWorkAsync(query with { WorkClass = 1 })) ?? throw new InvalidOperationException("Expected non-null value.")).Items).IsEmpty();

            var first = await client.ReadArchivedHistoryAsync("tenant-test", work, limit: 1);
            await Assert.That((first ?? throw new InvalidOperationException("Expected non-null value.")).RerunUnavailableReason).Contains("verified native work receipt");
            await Assert.That(first.Events.Single().Revision).IsEqualTo(1L);
            var next = await client.ReadArchivedHistoryAsync("tenant-test", work, first.Events[0].Revision);
            var entry = (next ?? throw new InvalidOperationException("Expected non-null value.")).Events.Single();
            await Assert.That(entry.Revision).IsEqualTo(2L);
            await Assert.That(next.WorkRevision).IsEqualTo(2L);
            await Assert.That(entry.ActionId).IsEqualTo(actionId.ToString("D"));
            await Assert.That(entry.External?.Waits).IsEqualTo(portable ? 17L : (long?)null);
            if (portable)
            {
                var transition = next!.Events.Single();
                await Assert.That(transition.FailureCode).IsEqualTo("provider-timeout");
                await Assert.That(transition.External).IsEqualTo(new ArchivedWorkWaitV1(3, 17, true, "provider-busy",
                    new DateTimeOffset(2030, 3, 4, 1, 0, 0, TimeSpan.Zero), new DateTimeOffset(2030, 3, 4, 2, 0, 0, TimeSpan.Zero),
                    "reviewer", "stop-proof"));
            }

            await Assert.That(((await client.ReadArchivedHistoryAsync("tenant-test", work, afterRevision: 2)) ?? throw new InvalidOperationException("Expected non-null value.")).Events).IsEmpty();
            await Assert.That(entry.External?.StopEvidence).IsEqualTo(portable ? "stop-proof" : null);
            var audit = await client.ReadArchivedActionAsync("tenant-test", work, actionId);
            await Assert.That((audit ?? throw new InvalidOperationException("Expected non-null value.")).Actor).IsEqualTo("original-actor");
            await Assert.That(audit.Evidence).IsEqualTo("held-receipt");
            await Assert.That(audit.ResultingRevision).IsEqualTo(entry.Revision);
            await Assert.That(await client.ReadArchivedActionAsync("tenant-test", work, Guid.NewGuid())).IsNull();
            await Assert.That(await client.ReadArchivedHistoryAsync("tenant-test", work with { SourceSchema = "elsewhere" })).IsNull();
            await Assert.That(await client.ReadArchivedHistoryAsync("tenant-test", work with { Pool = "Pool/A" })).IsNull();

            http.DefaultRequestHeaders.Authorization = new AuthenticationHeaderValue("Bearer", "other-actor-fixture");
            await Assert.That(await client.SearchArchivedWorkAsync(query)).IsNull();
            var readWithoutAudit = await client.ReadArchivedHistoryAsync("tenant-test", work, afterRevision: 1);
            await Assert.That((readWithoutAudit ?? throw new InvalidOperationException("Expected non-null value.")).Events.Single().External?.StopEvidence).IsNull();
            await Assert.That(await client.ReadArchivedActionAsync("tenant-test", work, actionId)).IsNull();
            http.DefaultRequestHeaders.Authorization = new AuthenticationHeaderValue("Bearer", "other-tenant-fixture");
            await Assert.That(await client.ReadArchivedHistoryAsync("tenant-other", work)).IsNull();
            await Assert.That(((await client.SearchArchivedWorkAsync(query with { Tenant = "tenant-other" })) ?? throw new InvalidOperationException("Expected non-null value.")).Items).IsEmpty();
            await Assert.That(await client.SearchArchivedWorkAsync(query)).IsNull();

            await using var expire = source.CreateCommand($"""
                DELETE FROM {PgIdentifier.Quote(schema)}.work_event;
                UPDATE {PgIdentifier.Quote(schema)}.work SET history_expired = true;
                """);
            await expire.ExecuteNonQueryAsync();
            http.DefaultRequestHeaders.Authorization = new AuthenticationHeaderValue("Bearer", "producer-fixture");
            var expired = await client.ReadArchivedHistoryAsync("tenant-test", work);
            await Assert.That((expired ?? throw new InvalidOperationException("Expected non-null value.")).HistoryExpired).IsTrue();
            await Assert.That(expired.Events).IsEmpty();
        }
        finally
        {
            await using var drop = admin.CreateCommand($"""DROP DATABASE {PgIdentifier.Quote(database)} WITH (FORCE) """);
            await drop.ExecuteNonQueryAsync();
            keys.Delete(recursive: true);
        }
    }

    private static WebApplication CreateArchiveHost(NpgsqlDataSource readOnly, string schema, DirectoryInfo keys, ArchiveFixtureAccess access)
    {
        var builder = WebApplication.CreateSlimBuilder();
        builder.Logging.ClearProviders();
        builder.WebHost.ConfigureKestrel(options => options.Listen(IPAddress.Loopback, 0));
        builder.Services.AddAuthentication("fixture")
            .AddScheme<AuthenticationSchemeOptions, ProducerAuthentication>("fixture", _ => { });
        builder.Services.AddDataProtection().PersistKeysToFileSystem(keys).SetApplicationName("archive-fixture");
        builder.Services.AddBifrostJobHttp();
        AddNativeInvoice(builder.Services);
        builder.Services.AddBifrostRetainedBifrostJournal<ArchiveFixtureAccess>(readOnly, schema);
        builder.Services.AddSingleton(access);
        var app = builder.Build();
        app.UseAuthentication();
        app.UseAuthorization();
        app.MapBifrostArchivedWork();
        app.MapBifrostJobHttp();
        app.MapBifrostWorkStop();
        app.MapBifrostEffectFreeReruns();
        return app;
    }

    private sealed class ArchiveFixtureAccess : IRetainedBifrostJournalAccess
    {
        public bool Discovery { get; set; } = true;

        public ValueTask<bool> AllowsDiscoveryAsync(RemoteJobPrincipal principal, ArchivedWorkSearchV1 filter, CancellationToken cancellationToken) =>
            ValueTask.FromResult(this.Discovery && principal.ActorId == "producer");

        public ValueTask<bool> AllowsAsync(RemoteJobPrincipal principal, RetainedBifrostWork work, bool actionAudit,
            CancellationToken cancellationToken) => ValueTask.FromResult(!actionAudit || principal.ActorId == "producer");
    }

    private static async Task SeedArchiveAsync(NpgsqlDataSource source, RetainedBifrostWork work, Guid actionId, bool portable)
    {
        using var stream = typeof(WorkflowCoordinatorTests).Assembly.GetManifestResourceStream(portable ? "Archive.Portable.sql" : "Archive.Legacy.sql") ?? throw new InvalidOperationException("Expected non-null value.");
        using var reader = new StreamReader(stream);
        var sql = await reader.ReadToEndAsync();
        string schema = work.SourceSchema;
        await using var migration = source.CreateCommand(portable ? sql.Replace("bifrost_v3", schema, StringComparison.Ordinal) : sql);
        await migration.ExecuteNonQueryAsync();
        await using var pool = source.CreateCommand($"""INSERT INTO {PgIdentifier.Quote(schema)}.pool (name) VALUES ($1)""");
        PgParamBuilder.For(pool.Parameters).Text(work.Pool);
        await pool.ExecuteNonQueryAsync();

        await using var item = source.CreateCommand(portable ? $"""
            INSERT INTO {PgIdentifier.Quote(schema)}.work (pool, tenant, work_id, source, request_id, schema_version, work_class, payload, accepted_at, job_type, policy_generation, stripe, virtual_rank, revision)
            VALUES ($1, 'tenant-test', $2, 0, 'original-request', 1, 0, jsonb_build_object(), now(), 'invoice', 1, 0, 0, 2),
                ($1, 'tenant-test', gen_random_uuid(), 0, 'another-request', 1, 0, jsonb_build_object(), now() - interval '1 minute', 'invoice', 1, 0, 0, 2)
            """ : $"""
            INSERT INTO {PgIdentifier.Quote(schema)}.work (pool, tenant, work_id, source, request_id, schema_version, work_class, payload, accepted_at, job_type)
            VALUES ($1, 'tenant-test', $2, 0, 'original-request', 1, 0, jsonb_build_object(), now(), 'invoice'),
                ($1, 'tenant-test', gen_random_uuid(), 0, 'another-request', 1, 0, jsonb_build_object(), now() - interval '1 minute', 'invoice')
            """);
        PgParamBuilder.For(item.Parameters)
            .Text(work.Pool)
            .Uuid(work.WorkId);
        await item.ExecuteNonQueryAsync();
        await using var audit = source.CreateCommand($"""
            INSERT INTO {PgIdentifier.Quote(schema)}.work_action (pool, tenant, work_id, action_id, kind, actor, reason, evidence,
                expected_revision, disposition, resulting_revision, state)
            VALUES ($1, 'tenant-test', $2, $3, 0, 'original-actor', 'operator-reason', 'held-receipt', 1, NULL, 2, 6)
            """);
        PgParamBuilder.For(audit.Parameters)
            .Text(work.Pool)
            .Uuid(work.WorkId)
            .Uuid(actionId);
        await audit.ExecuteNonQueryAsync();
        var events = portable
            ? $"""
                INSERT INTO {PgIdentifier.Quote(schema)}.work_event (work_id, revision, kind, recorded_at, attempts, state, action_id, wait_count, external_stop_evidence, failure_count, wait_reason, next_eligible_at, external_deadline, dependency_permit_held, external_stop_actor, failure_code)
                VALUES ($1, 1, 1, now(), 0, 0, NULL, 0, NULL, 0, NULL, NULL, NULL, false, NULL, NULL),
                    ($1, 2, 20, now(), 1, 7, $2, 17, 'stop-proof', 3, 'provider-busy', '2030-03-04T01:00Z', '2030-03-04T02:00Z', true, 'reviewer', 'provider-timeout')
                """
            : $"""UPDATE {PgIdentifier.Quote(schema)}.work SET state = 6, last_action_id = $2 WHERE work_id = $1""";
        await using var history = source.CreateCommand(events);
        PgParamBuilder.For(history.Parameters)
            .Uuid(work.WorkId)
            .Uuid(actionId);
        await history.ExecuteNonQueryAsync();
    }
}
