using System.Text.Json;
using Bifrost.Builders;
using Bifrost.Contracts;
using Bifrost.Durable.Workflow.Scheduling;
using Bifrost.Execution;
using Bifrost.Execution.Continuation;
using Bifrost.Postgres;
using Bifrost.Services.Compilation;
using Bifrost.Services.Scheduling;
using Microsoft.Extensions.DependencyInjection;
using System.Net;
using System.Security.Claims;
using System.Security.Cryptography;

using Bifrost.Client;
using Bifrost.Contracts.Generated;
using Bifrost.Durable.Workflow;
using Bifrost.Server;
using Bifrost.Services;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.Extensions.Logging;
using Npgsql;

namespace Bifrost.Durable.Tests;

public sealed partial class WorkflowCoordinatorTests
{
    [Test]
    [Property("Consumer", "14")]
    [Arguments("Started", false)]
    [Arguments("Started", true)]
    [Arguments("Completed", false)]
    [Arguments("Completed", true)]
    public async Task RunOrderIsStable(string sort, bool descending)
    {
        await using var fixture = await Fixture.StartAsync();
        var source = fixture.Database;
        var store = new OperationsStore(source, fixture.Documents.Options.DatabaseSchemaName, RandomNumberGenerator.GetBytes(32));
        var seed = await SearchSeedAsync(fixture);
        await store.InstallAsync();
        var known = await SeedRunsAsync(fixture, source, store, seed, 9);
        known.Add(seed);
        await using var host = await OperationsHostAsync(store, seed.Run.Tenant);
        using var http = new HttpClient { BaseAddress = new Uri(host.Urls.Single()) };
        var client = new BifrostClient(http);
        var query = new RunSearchV1 { Sort = sort, Descending = descending, Limit = 2 };
        var page = await client.SearchRunsAsync(query);
        var observed = page.ObservedAt;
        await SeedRunsAsync(fixture, source, store, seed, 3);
        await MarkSearchRunFailedAsync(fixture, seed);
        var actual = new List<RunObservationV1>();
        while (true)
        {
            await Assert.That(page.ObservedAt).IsEqualTo(observed);
            actual.AddRange(page.Runs);
            if (page.Cursor is null) break;
            page = await client.SearchRunsAsync(query with { Cursor = page.Cursor });
        }

        await Assert.That(actual.Select(x => Guid.Parse(x.RunId)).Order().ToArray()).IsEquivalentTo(known.Select(x => x.Id).Order().ToArray());
        await Assert.That(actual.Single(x => x.RunId == seed.Id.ToString("D")).Origin).IsEqualTo("Unknown");
        await Assert.That(actual.Single(x => x.RunId == seed.Id.ToString("D")).Status).IsEqualTo("Running");
        string? Stamp(RunObservationV1 x) => sort == "Started" ? x.StartedAt : x.CompletedAt;
        IComparer<string> comparer = descending ? Comparer<string>.Create((a, b) => string.CompareOrdinal(b, a)) : StringComparer.Ordinal;
        var expected = actual.OrderBy(x => Stamp(x) is null).ThenBy(x => Stamp(x) ?? "", comparer).ThenBy(x => x.RunId, comparer);
        await Assert.That(actual.SequenceEqual(expected)).IsTrue();
    }

    [Test]
    [Property("Consumer", "310")]
    public async Task TagsFilterWithinScope()
    {
        await using var fixture = await Fixture.StartAsync();
        var source = fixture.Database;
        var store = new OperationsStore(source, fixture.Documents.Options.DatabaseSchemaName, RandomNumberGenerator.GetBytes(32));
        var seed = await SearchSeedAsync(fixture);
        await store.InstallAsync();
        var local = await SeedRunsAsync(fixture, source, store, seed, 12);
        await SeedRunsAsync(fixture, source, store, seed with { Run = seed.Run with { Tenant = "foreign" } }, 12);
        await using var host = await OperationsHostAsync(store, seed.Run.Tenant);
        using var http = new HttpClient { BaseAddress = new Uri(host.Urls.Single()) };
        var client = new BifrostClient(http);
        var query = new RunSearchV1 { Tags = ["app:region=west", "sys:definition=import"], Limit = 1 };
        var page = await client.SearchRunsAsync(query);
        await Assert.That(page.Cursor).IsNotNull();
        var rest = await client.SearchRunsAsync(query with { Cursor = page.Cursor });
        await Assert.That(rest.Cursor).IsNull();
        await Assert.That(new[] { page.Runs.Single().RunId, rest.Runs.Single().RunId }).IsEquivalentTo(new[] { local[0].Id.ToString(), local[6].Id.ToString() });
        await DeniedAsync(client, query with { Tags = [], Cursor = page.Cursor });
        await DeniedAsync(client, query with { Tags = Enumerable.Repeat("app:region=west", 17).ToArray() });
        http.DefaultRequestHeaders.Add("test-actor", "other");
        await DeniedAsync(client, query with { Cursor = page.Cursor });
        http.DefaultRequestHeaders.Add("test-deny", "true");
        await DeniedAsync(client, query, HttpStatusCode.Forbidden);
    }

    [Test]
    [Property("Consumer", "325")]
    public async Task NegativeFilterPagesCorrectly()
    {
        await using var fixture = await Fixture.StartAsync();
        var source = fixture.Database;
        var store = new OperationsStore(source, fixture.Documents.Options.DatabaseSchemaName, RandomNumberGenerator.GetBytes(32));
        var seed = await SearchSeedAsync(fixture);
        await store.InstallAsync();
        var local = await SeedRunsAsync(fixture, source, store, seed, 18);
        await using var host = await OperationsHostAsync(store, seed.Run.Tenant);
        using var http = new HttpClient { BaseAddress = new Uri(host.Urls.Single()) };
        var client = new BifrostClient(http);
        var query = new RunSearchV1 { Exclude = ["poll", "heartbeat"], Status = "Failure", Limit = 2 };
        var page = await client.SearchRunsAsync(query);
        await Assert.That(page.Cursor).IsNotNull();
        await DeniedAsync(client, query with { Cursor = page.Cursor, Exclude = ["heartbeat"] });
        var ids = new List<Guid>();
        while (true)
        {
            ids.AddRange(page.Runs.Select(x => Guid.Parse(x.RunId)));
            if (page.Cursor is null) break;
            page = await client.SearchRunsAsync(query with { Cursor = page.Cursor });
        }

        await Assert.That(ids.ToArray()).IsEquivalentTo(local.Where(x => x.Run.Workflow.Name == "import" && x.TerminalOutcome == EdgeKind.Failure).Select(x => x.Id).ToArray());
    }

    [Test]
    [Property("Consumer", "322")]
    public async Task OriginSurvivesRetry()
    {
        using var timeout = new CancellationTokenSource(TestTiming.Deadline(TimeSpan.FromSeconds(45)));
        var ct = timeout.Token;
        var service = Service.Create("scheduled-flow-" + Guid.NewGuid().ToString("N"));
        var number = new Schema<int>(Schema);
        var job = service.Job("execute", 1, number, number).In(service.Pool("logical")).Handler("durable.execute");
        var flow = service.Workflow("flow", 1, number);
        flow.Dispatch("first", job, dispatch => dispatch.Request("scheduled.request", Project).Deadline("scheduled.deadline", Deadline)
                .OnSuccess("scheduled.reduce", Reduce, "done"))
            .End("done");
        service.Schedule("nightly", 1, flow, CadenceDefinition.Every(TimeSpan.FromDays(1))).Input("flow.seed", SeedFlow);
        var compiler = ServiceCompiler.Compile(service.Build());
        var compiled = compiler.Service ?? throw new InvalidOperationException(string.Join(Environment.NewLine, compiler.Diagnostics));
        var declared = compiled.Dispatcher.Schedules.Single();
        await Assert.That(declared.Target).IsEqualTo(ScheduleTargetKind.Workflow);
        var bindings = new PostgresScheduleBindings(compiled.Dispatcher, compiled.Digest,
            [ScheduleProjection.Create("flow.seed", number, FixtureFairnessJson.Default.Int32, SeedFlow)], []);
        var policy = new ProducerPolicy { Allowed = false };
        await using var db = BifrostNpgsqlDataSourceDefaults.CreatePooled(Environment.GetEnvironmentVariable(ConnectionVariable) ?? throw new InvalidOperationException("Expected non-null value."));
        await new PostgresWorkflowScheduleJournal(db).InitializeAsync(ct);
        await using var fixture = await Fixture.StartAsync(service: compiled, customBindings: InvokeScheduledBindings, configureProducer: services =>
        {
            services.AddSingleton<IDurableWorkflowStartPolicy>(policy);
            services.AddBifrostPostgresSchedules();
            services.AddBifrostPostgresScheduleDelivery([bindings], options =>
            {
                options.Service = compiled.Dispatcher.Header.ServiceKey;
                options.PollInterval = TimeSpan.FromHours(1);
            });
        });
        await using var scope = fixture.OpenEffectScope();
        var journal = scope.ServiceProvider.GetRequiredService<PostgresWorkflowScheduleJournal>();
        var tenant = "scheduled-" + Guid.NewGuid().ToString("N");
        var schedule = new ScheduleScope(compiled.Dispatcher.Header.ServiceKey, tenant, "nightly");
        var now = DateTimeOffset.UtcNow;
        var secret = RandomNumberGenerator.GetBytes(32);
        var schema = fixture.Documents.Options.DatabaseSchemaName;
        var index = new OperationsStore(fixture.Database, schema, secret);
        await index.InstallAsync(ct);
        var spec = new WorkflowSchedule(schedule, declared, compiled.Digest, now);
        await journal.RegisterAsync(spec, ct);
        var triggered = await journal.TriggerAsync(schedule, new(1, 0), "first", now, ct);
        var claim = (await journal.ClaimAsync(schedule.Service, now, TimeSpan.FromMinutes(1), ct)) ?? throw new InvalidOperationException("Expected non-null value.");
        await bindings.DeliverAsync(journal, claim, now, TimeSpan.FromSeconds(1), ct);
        var repeated = await journal.TriggerAsync(schedule, new(1, 0), "first", now, ct);
        await Assert.That(repeated.OccurrenceId).IsEqualTo(triggered.OccurrenceId);
        await Assert.That(await journal.RegisterAsync(spec with { GraphDigest = new string('a', 64) }, ct)).IsEqualTo(ScheduleRegistrationOutcome.Rebound);
        var origins = new[] { ("Manual", "dashboard"), ("Automation", "billing") };
        foreach (var (kind, sourceName) in origins)
        {
            await ProcessOriginsAsync(ct, compiled, fixture, tenant, schedule, index, kind, sourceName);
        }

        await using var host = await OperationsHostAsync(new OperationsStore(fixture.Database, schema, secret), tenant);
        using var http = new HttpClient { BaseAddress = new Uri(host.Urls.Single()) };
        var client = new BifrostClient(http);
        foreach (var (kind, sourceName) in origins.Append(("Schedule", "nightly")))
        {
            var filter = new RunSearchV1 { Definition = "flow", Limit = 10, Origin = kind, Source = sourceName };
            var match = await client.SearchRunsAsync(filter, ct);
            await Assert.That(match.Runs.Single().Origin).IsEqualTo(kind);
            await Assert.That((await client.SearchRunsAsync(filter with { Source = "other" }, ct)).Runs).IsEmpty();
        }

        static async ValueTask ProcessOriginsAsync(
            CancellationToken ct,
            CompiledService compiled,
            Fixture fixture,
            string tenant,
            ScheduleScope? schedule,
            OperationsStore index,
            string kind,
            string sourceName)
        {
            var actor = new RemoteJobPrincipal { TenantId = tenant, ActorId = sourceName };
            var run = new WorkflowRunIdentity(tenant, sourceName, 1, new("flow", 1), compiled.Digest);
            var grant = new DurableWorkflowStartGrant(JobStartAccess.Allowed, JsonSerializer.SerializeToElement(new { }), sourceName, 1);
            for (var attempt = 0; attempt < 2; attempt++)
            {
                await using var connectionScope = await WorkflowConnectionScope.OpenAsync(fixture.Database, ct);
                var connection = connectionScope.Connection;
                await using var transaction = await connection.BeginTransactionAsync(ct);
                var (result, commit) = await fixture.Coordinator.StartProducerInCallerTransactionAsync(transaction, actor,
                    new JobKeyV1(schedule.Service, "flow", 1), run.Workflow, Schema, Json(5), sourceName, grant, ct);
                var accepted = (WorkflowStartResult.Accepted)result;
                await Assert.That(accepted.Replayed).IsEqualTo(attempt == 1);
                if (!accepted.Replayed)
                {
                    await index.DescribeStartAsync(transaction, tenant, WorkflowRunDocument.Key(run), kind, sourceName, [], ct);
                }

                await FencedCommit.CommitOnceAsync(transaction, ct);
                await commit.AfterCommitAsync();
            }
        }
    }

    [Test]
    public async Task OperationsTraceIncludesTheFirstKernelLaunchBeforeAnyRetry()
    {
        var runner = new SupervisorRunner();
        await using var fixture = await Fixture.StartAsync(supervisedRunner: runner, supervisedLimits: NewSupervisorLimits());
        var run = fixture.NewRun();
        var issued = (await fixture.Coordinator.StartAsync(run, Json(2), Inputs(DateTimeOffset.UtcNow.AddMinutes(5)))) ?? throw new InvalidOperationException("Expected non-null value.");
        var grant = (await fixture.Dispatcher.TryClaimNextAsync(fixture.PhysicalPool)) ?? throw new InvalidOperationException("Expected non-null value.");
        var supervisor = fixture.Supervisor;
        runner.VerifyAuthority = supervisor.VerifyLaunchAuthorityAsync;
        var launch = await supervisor.AdvanceAsync(grant.Claim);
        await Assert.That(launch.LaunchId).IsNotNull();

        var store = new OperationsStore(fixture.Database, fixture.Documents.SchemaName, RandomNumberGenerator.GetBytes(32));
        await using var host = await OperationsHostAsync(store, run.Tenant);
        using var http = new HttpClient { BaseAddress = new Uri(host.Urls.Single()) };
        var client = new BifrostClient(http);
        var query = new TraceQueryV1 { Scope = run.Scope };
        var denied = await Assert.ThrowsAsync<HttpRequestException>(() => client.ReadTraceAsync(query));
        await Assert.That(denied!.StatusCode).IsEqualTo(HttpStatusCode.Forbidden);
        http.DefaultRequestHeaders.Add("test-diagnostics", "1");
        var trace = await client.ReadTraceAsync(query);
        await Assert.That(trace.RunId).IsEqualTo(WorkflowRunDocument.Key(run).ToString("D"));
        var visit = trace.Visits.Single();
        await Assert.That(visit.InvocationId).IsEqualTo(issued.InvocationId.ToString("D"));
        await Assert.That(visit.LaunchId).IsEqualTo(TestValue.Required(launch.LaunchId).ToString("D"));
        await Assert.That(visit.Role).IsEqualTo("durable.execute");
        await Assert.That(visit.Attempt).IsEqualTo(1);
        var byId = await client.ReadTraceAsync(new TraceQueryV1 { RunId = trace.RunId });
        await Assert.That(byId.Visits.Single()).IsEqualTo(visit);
    }

    private static async Task DeniedAsync(BifrostClient client, RunSearchV1 query, HttpStatusCode expected = HttpStatusCode.BadRequest)
    {
        var error = await Assert.ThrowsAsync<HttpRequestException>(() => client.SearchRunsAsync(query));
        await Assert.That(error!.StatusCode).IsEqualTo(expected);
    }

    internal static async Task<WebApplication> OperationsHostAsync(OperationsStore store, string tenant, bool fleet = false, bool drillDown = false, Action<Microsoft.Extensions.DependencyInjection.IServiceCollection>? configure = null)
    {
        var builder = WebApplication.CreateBuilder();
        builder.Logging.ClearProviders();
        builder.WebHost.UseUrls("http://127.0.0.1:0");
        configure?.Invoke(builder.Services);
        var host = builder.Build();
        host.Use(async (context, next) =>
        {
            var actor = context.Request.Headers["test-actor"].FirstOrDefault() ?? "reader";
            var claims = new List<Claim> { new("tenant", tenant), new("sub", actor) };
            if (!context.Request.Headers.ContainsKey("test-deny")) claims.Add(new("bifrost.operations", "read"));
            if (context.Request.Headers.ContainsKey("test-diagnostics") || context.Request.Headers.Authorization == "Bearer diagnostic-test") claims.Add(new("bifrost.operations", "diagnostics"));
            if (fleet) claims.Add(new("bifrost.operations", "fleet"));
            if (drillDown) claims.Add(new("bifrost.operations", "fleet-tenant"));
            context.User = new ClaimsPrincipal(new ClaimsIdentity(claims, "fixture"));
            await next(context);
        });
        host.MapBifrostOperations(store);
        await Bifrost.Tests.Shared.AsyncResourceStack.StartWebApplicationAsync(host);
        return host;
    }

    private static async Task<WorkflowRunDocument> SearchSeedAsync(Fixture fixture)
    {
        var run = fixture.NewRun();
        await fixture.Coordinator.StartAsync(run, Json(1), Inputs(DateTimeOffset.UtcNow.AddMinutes(5)));
        return (await fixture.ReadRunAsync(run)) ?? throw new InvalidOperationException("Expected non-null value.");
    }

    private static async Task<List<WorkflowRunDocument>> SeedRunsAsync(Fixture fixture, NpgsqlDataSource database,
        OperationsStore store, WorkflowRunDocument seed, int count)
    {
        var list = new List<WorkflowRunDocument>();
        await using var connectionScope = await WorkflowConnectionScope.OpenAsync(database);
        var connection = connectionScope.Connection;
        await using var transaction = await connection.BeginTransactionAsync();
        string serviceSchema = fixture.Documents.Options.DatabaseSchemaName;
        string[] names = ["import", "poll", "heartbeat"];
        for (int i = 0; i < count; i++)
        {
            var run = fixture.NewRun(seed.Run.Tenant) with { Workflow = new(names[i % 3], 1) };
            var capturedAt = seed.Inputs.CapturedAt.AddMinutes(-i / 3);
            var doc = seed with
            {
                Run = run, Id = WorkflowRunDocument.Key(run), TerminalOutcome = i % 4 == 1 ? null : EdgeKind.Failure,
                Inputs = seed.Inputs with { CapturedAt = capturedAt },
            };
            await using var insert = new NpgsqlCommand("""
                INSERT INTO bifrost_server.workflow_run (
                    tenant, workflow_name, workflow_version, scope, run_id, deployment_id, graph_digest,
                    generation, revision, status, started_at, updated_at, service_schema)
                VALUES ($1, $2, $3, $4, $5, $6, $7, $8, 1, $9, $10, $10, $11)
                """, connection, transaction);
            PgParamBuilder.For(insert.Parameters)
                .Text(run.Tenant)
                .Text(run.Workflow.Name)
                .Int(run.Workflow.Version)
                .Text(run.Scope)
                .Uuid(doc.Id)
                .Text(run.ActivationId ?? "test")
                .Text(run.GraphDigest)
                .BigInt(run.Generation)
                .Text(doc.TerminalOutcome is null ? "Running" : "Failed")
                .TimestampTz(capturedAt)
                .Text(serviceSchema);
            await insert.ExecuteNonQueryAsync();
            list.Add(doc);
        }

        for (int i = 0; i < count; i++)
        {
            await store.DescribeStartAsync(transaction, seed.Run.Tenant, list[i].Id, "Manual", "test",
                [i % 2 == 0 ? "app:region=west" : "app:region=east"]);
        }

        await FencedCommit.CommitOnceAsync(transaction);
        return list;
    }
}
