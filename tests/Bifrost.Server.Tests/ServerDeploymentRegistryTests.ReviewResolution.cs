// =============================================================================
// <copyright file="ServerDeploymentRegistryTests.ReviewResolution.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Net;
using System.Net.Http.Headers;
using System.Net.Http.Json;
using System.Security.Cryptography;
using System.Text;
using System.Text.Json;
using Bifrost.Contracts.Generated;
using Bifrost.Postgres;
using Bifrost.Server.Sdk;
using Bifrost.Services.Compilation;
using Microsoft.Extensions.DependencyInjection;
using Npgsql;

namespace Bifrost.Server.Tests;

/// <summary>
/// The two ways out of review on the server (DR-5, task 5.11) and the adapter route that task 5.6 left: a run of a
/// published program in review moves to a fixed program with a new generation, a failed run migration leaves it
/// unchanged, an abandon refuses while an effect permit is open, and a schema adapter is stored as its canonical bytes.
/// </summary>
public sealed partial class ServerDeploymentRegistryTests
{
    /// <summary>
    /// A run whose success reducer overflows rests in review. A migration to a program whose run migration overflows
    /// too is refused with 422 and changes nothing, and so does a migration with another generation (409). A migration
    /// to the fixed program commits a new generation, pins the fixed program, and the run runs its job again and
    /// succeeds with the state that the migration and the job give. The repeat of that migration returns the first
    /// receipt (U-17). A run that is not in review cannot be migrated.
    /// </summary>
    [Test]
    public async Task ARunInReviewMigratesToAFixedProgramAndAFailedMigrationLeavesItUnchanged()
    {
        await using var db = await PrivateDatabase.CreateAsync(RequireDatabase());
        int handlerCalls = 0;
        await using var worker = await StartSdkWorkerAsync("migrate-worker", builder => builder
            .AddJobContract(PortableContract())
            .AddRawJobHandler("add", 1, (_, input, _) =>
            {
                Interlocked.Increment(ref handlerCalls);
                return ValueTask.FromResult(JsonSerializer.SerializeToElement(new { count = input.GetProperty("count").GetInt64(), tags = Array.Empty<int>() }));
            }, PortableSchema, PortableSchema));
        await using var server = await StartPortableHostAsync(db.ConnectionString, counter: null);
        var runtime = server.App.Services.GetRequiredService<ServerWorkflowRuntime>();
        var registry = server.App.Services.GetRequiredService<ServerDeploymentRegistry>();
        await registry.RegisterDeploymentAsync(PortableTenant, new ServerRegisterDeploymentRequest { DeploymentId = "dep-migrate", BaseUri = worker.BaseUri });
        var broken = PortableProgram(ReviewFlows());
        await PublishAndActivateAsync(server.BaseUri, broken);
        var fixedProgram = PortableProgram(MigratedOverflowFlow(broken.Digest, SetCount(Add(Field("count"), Integer(100)))));
        var failing = PortableProgram(MigratedOverflowFlow(broken.Digest, SetCount(Add(Field("count"), Integer(9007199254740991)))));
        await PublishAsync(server.BaseUri, fixedProgram);
        await PublishAsync(server.BaseUri, failing);

        var inReview = await SettleAsync(runtime, "overflow-flow", "migrate");
        await Assert.That(inReview.Status).IsEqualTo(ServerWorkflowRunStatus.ReviewRequired);
        await SettleAsync(runtime, "holding-flow", "done");
        string before = await RunFactsAsync(db.ConnectionString, "migrate");
        await Assert.That(before).IsEqualTo($"ReviewRequired/{inReview.Generation}/{broken.Digest}/7/0");

        using var http = PublisherClient(server.BaseUri);
        var refused = await PostAsync(http, "/bifrost/v1/workflows:migrate", Migrate("migrate", inReview.Generation, failing.Digest));
        await Assert.That(refused.Status).IsEqualTo(HttpStatusCode.UnprocessableEntity).Because(refused.Body);
        await Assert.That(refused.Body).Contains("run migration failed");
        var wrongGeneration = await PostAsync(http, "/bifrost/v1/workflows:migrate", Migrate("migrate", inReview.Generation + 1, fixedProgram.Digest));
        await Assert.That(wrongGeneration.Status).IsEqualTo(HttpStatusCode.Conflict);
        var notInReview = await PostAsync(http, "/bifrost/v1/workflows:migrate", Migrate("done", inReview.Generation, fixedProgram.Digest, "holding-flow"));
        await Assert.That(notInReview.Status).IsEqualTo(HttpStatusCode.Conflict);
        await Assert.That(await RunFactsAsync(db.ConnectionString, "migrate")).IsEqualTo(before);
        int callsBefore = Volatile.Read(ref handlerCalls);

        var moved = await PostAsync(http, "/bifrost/v1/workflows:migrate", Migrate("migrate", inReview.Generation, fixedProgram.Digest));
        await Assert.That(moved.Status).IsEqualTo(HttpStatusCode.OK).Because(moved.Body);
        var receipt = JsonSerializer.Deserialize<RunMigrateReceiptV1>(moved.Body, JsonSerializerOptions.Web)!;
        await Assert.That(receipt.Generation).IsEqualTo(inReview.Generation + 1);
        await Assert.That(receipt.TargetDigest).IsEqualTo(fixedProgram.Digest);
        await Assert.That(receipt.TargetStep).IsEqualTo("charge");
        await Assert.That(receipt.RunId).IsEqualTo(inReview.RunId.ToString("D"));

        var finished = await WaitForRunAsync(runtime, "overflow-flow", "migrate", static run => run.Status == ServerWorkflowRunStatus.Succeeded);
        await Assert.That(StateCount(finished)).IsEqualTo(107);
        await Assert.That(Volatile.Read(ref handlerCalls) - callsBefore).IsEqualTo(1);
        await Assert.That(await RunFactsAsync(db.ConnectionString, "migrate")).IsEqualTo($"Succeeded/{inReview.Generation + 1}/{fixedProgram.Digest}/107/1");

        var repeated = await PostAsync(http, "/bifrost/v1/workflows:migrate", Migrate("migrate", inReview.Generation, fixedProgram.Digest));
        await Assert.That(repeated.Status).IsEqualTo(HttpStatusCode.OK);
        await Assert.That(JsonSerializer.Deserialize<RunMigrateReceiptV1>(repeated.Body, JsonSerializerOptions.Web)!.Generation).IsEqualTo(inReview.Generation + 1);
    }

    /// <summary>
    /// An abandon of a run in review is refused while an effect permit of its generation is open, and the run stays in
    /// review. When the permit has an applied observation, the abandon cancels the run under a new generation and records
    /// the operator and the reason. The repeat returns the first receipt as a duplicate.
    /// </summary>
    [Test]
    public async Task AnAbandonRefusesWhileAPermitIsOpenAndThenCancelsTheRun()
    {
        await using var db = await PrivateDatabase.CreateAsync(RequireDatabase());
        await using var worker = await StartSdkWorkerAsync("abandon-worker", builder => builder
            .AddJobContract(PortableContract())
            .AddRawJobHandler("add", 1, (_, input, _) => ValueTask.FromResult(input), PortableSchema, PortableSchema));
        await using var server = await StartPortableHostAsync(db.ConnectionString, counter: null);
        var runtime = server.App.Services.GetRequiredService<ServerWorkflowRuntime>();
        var registry = server.App.Services.GetRequiredService<ServerDeploymentRegistry>();
        await registry.RegisterDeploymentAsync(PortableTenant, new ServerRegisterDeploymentRequest { DeploymentId = "dep-abandon", BaseUri = worker.BaseUri });
        await PublishAndActivateAsync(server.BaseUri, PortableProgram(ReviewFlows()));
        var inReview = await SettleAsync(runtime, "overflow-flow", "abandon");
        await Assert.That(inReview.Status).IsEqualTo(ServerWorkflowRunStatus.ReviewRequired);

        Guid permit = Guid.NewGuid();
        Guid invocation = Guid.NewGuid();
        await ExecuteAsync(
            db.ConnectionString,
            $"""
            INSERT INTO bifrost_allocation.intent (tenant, invocation_id, scope, generation, pool, operation_key, request_fingerprint, payload, deadline)
            VALUES ('{PortableTenant}', '{invocation}', 'wf:overflow-flow@1:abandon', {inReview.Generation}, 'p1', 'op', sha256(''::bytea), '',
                    clock_timestamp() + interval '1 hour');
            INSERT INTO bifrost_effects.review_case
                (tenant, scope, generation, invocation_id, case_id, kind, work_id, occurrence_id, item_key, destination, account,
                 adapter_version, payload_digest, replay_ticks, first_send_at, replay_until, last_send_revision)
            VALUES ('{PortableTenant}', 'wf:overflow-flow@1:abandon', {inReview.Generation}, '{invocation}', '{permit}', 1, gen_random_uuid(),
                    gen_random_uuid(), 'item', 'bank', 'account', '1', 'digest', 0, clock_timestamp(), clock_timestamp() + interval '1 hour', 1)
            """);
        using var http = PublisherClient(server.BaseUri);
        var abandon = new RunAbandonRequestV1 { WorkflowName = "overflow-flow", WorkflowVersion = 1, Scope = "abandon", ExpectedGeneration = inReview.Generation, Reason = "no fix" };
        var refused = await PostAsync(http, "/bifrost/v1/workflows:abandon", abandon);
        await Assert.That(refused.Status).IsEqualTo(HttpStatusCode.Conflict).Because(refused.Body);
        await Assert.That(await RunFactsAsync(db.ConnectionString, "abandon")).IsEqualTo($"ReviewRequired/{inReview.Generation}/{inReview.GraphDigest}/7/0");

        await ExecuteAsync(db.ConnectionString, $"UPDATE bifrost_effects.review_case SET observation = 2, evidence = 'applied' WHERE case_id = '{permit}'");
        var applied = await PostAsync(http, "/bifrost/v1/workflows:abandon", abandon);
        await Assert.That(applied.Status).IsEqualTo(HttpStatusCode.OK).Because(applied.Body);
        var receipt = JsonSerializer.Deserialize<RunAbandonReceiptV1>(applied.Body, JsonSerializerOptions.Web)!;
        await Assert.That(receipt.Generation).IsEqualTo(inReview.Generation + 1);
        await Assert.That(receipt.Disposition).IsEqualTo(ServerCommitDispositionV1.Committed);
        var cancelled = (await runtime.QueryWorkflowStateAsync(PortableTenant, "overflow-flow", 1, "abandon"))!;
        await Assert.That(cancelled.Status).IsEqualTo(ServerWorkflowRunStatus.Cancelled);
        await Assert.That(await CountAsync(
            db.ConnectionString,
            "SELECT count(*) FROM bifrost_server.workflow_operator_event WHERE tenant = $1 AND action = 'abandon' AND actor = 'publisher-1' AND reason = 'no fix'",
            PortableTenant)).IsEqualTo(1L);

        var repeated = await PostAsync(http, "/bifrost/v1/workflows:abandon", abandon);
        await Assert.That(repeated.Status).IsEqualTo(HttpStatusCode.OK);
        await Assert.That(JsonSerializer.Deserialize<RunAbandonReceiptV1>(repeated.Body, JsonSerializerOptions.Web)!.Disposition).IsEqualTo(ServerCommitDispositionV1.Duplicate);
    }

    /// <summary>
    /// The adapter route stores a schema adapter as its RFC 8785 bytes: a body with its members out of order and with
    /// white space is stored under the digest of its canonical form, and the same adapter again is a duplicate. A caller
    /// that can only start gets 403 and nothing is stored.
    /// </summary>
    [Test]
    public async Task TheAdapterRouteStoresTheCanonicalBytesOfAnAdapter()
    {
        await using var db = await PrivateDatabase.CreateAsync(RequireDatabase());
        await using var server = await StartPortableHostAsync(db.ConnectionString, counter: null);
        string body =
            $$"""
            { "target": {"digest": "{{PortableShapeDigest}}", "id": "{{PortableSchema}}"},
              "source": {"id": "acct.v0", "digest": "{{new string('b', 64)}}"},
              "expression": {"path": [], "input": "payload", "kind": "field"} }
            """;

        using var starter = CreateHttp2Client(server.BaseUri, PortableTenant);
        starter.DefaultRequestHeaders.Authorization = new AuthenticationHeaderValue("Bearer", $"{PortableTenant}|starter-1|workflows.start");
        using (var forbidden = await starter.PostAsync("/bifrost/v1/adapters:publish", new StringContent(body, Encoding.UTF8, "application/json")))
        {
            await Assert.That(forbidden.StatusCode).IsEqualTo(HttpStatusCode.Forbidden);
        }

        await Assert.That(await CountAsync(db.ConnectionString, "SELECT count(*) FROM bifrost_server.portable_schema_adapter WHERE tenant = $1", PortableTenant)).IsEqualTo(0L);

        using var http = PublisherClient(server.BaseUri);
        using (var created = await http.PostAsync("/bifrost/v1/adapters:publish", new StringContent(body, Encoding.UTF8, "application/json")))
        {
            await Assert.That(created.StatusCode).IsEqualTo(HttpStatusCode.Created).Because(await created.Content.ReadAsStringAsync());
        }

        using (var again = await http.PostAsync("/bifrost/v1/adapters:publish", new StringContent(body, Encoding.UTF8, "application/json")))
        {
            await Assert.That(again.StatusCode).IsEqualTo(HttpStatusCode.OK);
            var receipt = JsonSerializer.Deserialize<SchemaAdapterReceiptV1>(await again.Content.ReadAsStringAsync(), JsonSerializerOptions.Web)!;
            await Assert.That(receipt.Disposition).IsEqualTo(ServerCommitDispositionV1.Duplicate);
        }

        string canonical =
            "{\"expression\":{\"input\":\"payload\",\"kind\":\"field\",\"path\":[]},\"source\":{\"digest\":\"" + new string('b', 64) +
            "\",\"id\":\"acct.v0\"},\"target\":{\"digest\":\"" + PortableShapeDigest + "\",\"id\":\"" + PortableSchema + "\"}}";
        string digest = Convert.ToHexStringLower(SHA256.HashData(Encoding.UTF8.GetBytes(canonical)));
        await Assert.That(await CountAsync(
            db.ConnectionString,
            $"SELECT count(*) FROM bifrost_server.portable_schema_adapter WHERE tenant = $1 AND adapter_digest = '{digest}' AND convert_from(adapter, 'UTF8') = '{canonical}'",
            PortableTenant)).IsEqualTo(1L);
    }

    /// <summary>
    /// The workflow <c>overflow-flow</c> with a success reducer that holds, and a run migration from the program
    /// <paramref name="sourceDigest"/> that continues at the job with the state that <paramref name="migration"/> gives.
    /// </summary>
    private static string MigratedOverflowFlow(string sourceDigest, string migration) =>
        $$$$"""
        {"key":{"name":"overflow-flow","version":1},"stateSchema":"{{{{PortableSchema}}}}","entry":"charge","steps":[
         {{{{Dispatch("charge", "finish", "finish", Result())}}}},
         {"kind":"End","key":"finish"}],
         "migrations":[{"source":{"graphDigest":"{{{{sourceDigest}}}}","workflow":{"name":"overflow-flow","version":1}},"target":"charge","state":{{{{migration}}}}}]}
        """;

    private static RunMigrateRequestV1 Migrate(string scope, long generation, string target, string workflow = "overflow-flow") =>
        new() { WorkflowName = workflow, WorkflowVersion = 1, Scope = scope, ExpectedGeneration = generation, TargetDigest = target, Reason = "fixed" };

    private static async Task<ServerWorkflowSnapshot> SettleAsync(ServerWorkflowRuntime runtime, string workflow, string scope)
    {
        await runtime.StartWorkflowAsync(PortableTenant, PortableStart(workflow, scope, count: 7));
        using var attach = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        return (await runtime.AttachWorkflowAsync(PortableTenant, workflow, 1, scope, attach.Token))!;
    }

    private static async Task<(HttpStatusCode Status, string Body)> PostAsync<T>(HttpClient http, string path, T body)
    {
        using var response = await http.PostAsJsonAsync(path, body, JsonSerializerOptions.Web);
        return (response.StatusCode, await response.Content.ReadAsStringAsync());
    }

    /// <summary>Gives the status, generation, digest, count and number of migrate events of a run of the tenant.</summary>
    private static async Task<string> RunFactsAsync(string connectionString, string scope)
    {
        await using var connectionScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(connectionString);
        var connection = connectionScope.Connection;
        await using var read = new NpgsqlCommand(
            """
            SELECT wr.status || '/' || wr.generation || '/' || wr.graph_digest || '/' || (NULLIF(c.state_envelope, '')::jsonb->'payload'->>'count')
                || '/' || (SELECT count(*) FROM bifrost_server.workflow_operator_event AS e
                           WHERE e.tenant = wr.tenant AND e.scope = wr.scope AND e.action = 'migrate')
            FROM bifrost_server.workflow_run AS wr
            JOIN bifrost_server.workflow_checkpoint AS c ON c.run_id = wr.run_id AND c.revision = wr.revision
            WHERE wr.tenant = $1 AND wr.scope = $2
            """,
            connection);
        PgParamBuilder.For(read.Parameters)
            .Text(PortableTenant)
            .Text(scope);
        return (string)(await read.ExecuteScalarAsync())!;
    }

    private static async Task ExecuteAsync(string connectionString, string sql)
    {
        await using var connectionScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(connectionString);
        var connection = connectionScope.Connection;
        await using var command = new NpgsqlCommand(sql, connection);
        await command.ExecuteNonQueryAsync();
    }
}
