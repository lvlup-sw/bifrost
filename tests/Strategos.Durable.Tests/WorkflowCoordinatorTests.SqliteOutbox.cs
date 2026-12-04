using System.Collections.Concurrent;
using System.Net;
using System.Net.Http.Headers;
using System.Security.Claims;
using System.Text.Encodings.Web;
using System.Text.Json;

using Bifrost.AspNetCore;
using Bifrost.Client;
using Bifrost.Contracts;

using Microsoft.AspNetCore.Authentication;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Http;
using Microsoft.Data.Sqlite;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;

using Strategos.Execution;
using Strategos.Execution.Continuation;
using Strategos.Services.Compilation;
using Strategos.Wolverine;

namespace Strategos.Durable.Tests;

public sealed partial class WorkflowCoordinatorTests
{
    [Test]
    public async Task SqliteOutboxRollsBackAndReplaysTheExactAuthenticatedRemoteReceipt()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(55));
        var ct = timeout.Token;
        var compiled = Compile();
        await using var fixture = await Fixture.StartAsync(service: compiled);
        var run = fixture.NewRun();
        await using var app = await StartProducerAdmissionAsync(compiled, fixture, ct, issueRun: run);
        using var lostStart = new LostWorkflowStartReply();
        using var issuer = new HttpClient(lostStart) { BaseAddress = new Uri(app.Urls.Single()) };
        var startBody = "23"u8.ToArray();
        issuer.DefaultRequestHeaders.Authorization = new AuthenticationHeaderValue("Bearer", "other-actor-fixture");
        var deniedStart = await Assert.ThrowsAsync<HttpRequestException>(
            () => WorkflowJobProducer.IssueAsync(issuer, "/workflows/start", startBody, ct));
        await Assert.That(deniedStart!.StatusCode).IsEqualTo(HttpStatusCode.Forbidden);
        await Assert.That(await fixture.CountIntentsAsync(run)).IsEqualTo(0L);

        issuer.DefaultRequestHeaders.Authorization = new AuthenticationHeaderValue("Bearer", "producer-fixture");
        await Assert.ThrowsAsync<ArgumentException>(
            () => WorkflowJobProducer.IssueAsync(issuer, "//different.invalid/workflows/start", startBody, ct));
        await Assert.ThrowsAsync<HttpRequestException>(
            () => WorkflowJobProducer.IssueAsync(issuer, "/workflows/start", startBody, ct));
        await Assert.That(await fixture.CountIntentsAsync(run)).IsEqualTo(1L);
        var request = await WorkflowJobProducer.IssueAsync(issuer, "/workflows/start", startBody, ct);
        var intent = (await fixture.ReadVisitAsync(Guid.ParseExact(request.InvocationId, "N")))!.Visit.Intent;
        byte[] issued = WireJson.Serialize(request);
        await Assert.That(issued.SequenceEqual(WireJson.Serialize(ToWire(intent)))).IsTrue();
        await Assert.That(issued.SequenceEqual(lostStart.DroppedRequest!)).IsTrue();

        var scratch = Directory.CreateTempSubdirectory("strategos-sqlite-outbox-");
        string sqlite = new SqliteConnectionStringBuilder
        {
            DataSource = Path.Combine(scratch.FullName, "producer.sqlite"),
            Pooling = false,
        }.ToString();
        try
        {
            using var loss = new LostProducerReplies();
            var address = new Uri(app.Urls.Single());
            using var http = new HttpClient(loss) { BaseAddress = address };
            http.DefaultRequestHeaders.Authorization = new AuthenticationHeaderValue("Bearer", "producer-fixture");
            using var producer = await SqliteOutboxProducer.BuildAsync(sqlite, http, ct);
            await producer.StartAsync(ct);
            try
            {
                await ReadProducerSqliteAsync(sqlite, """
                    CREATE TRIGGER abort_document AFTER INSERT ON Documents
                    BEGIN
                        SELECT RAISE(ABORT, 'controlled producer transaction abort');
                    END;
                    """, ct);
                await Assert.ThrowsAsync<DbUpdateException>(() => SqliteOutboxProducer.EnqueueAsync(producer.Services, request, ct));
                await Assert.That((long)(await ReadProducerSqliteAsync(sqlite, "SELECT count(*) FROM Documents", ct))!).IsEqualTo(0L);
                await Assert.That((long)(await ReadProducerSqliteAsync(sqlite, "SELECT count(*) FROM wolverine_outgoing_envelopes", ct))!).IsEqualTo(0L);
                await Assert.That((long)(await ReadProducerSqliteAsync(sqlite, "SELECT count(*) FROM wolverine_incoming_envelopes", ct))!).IsEqualTo(0L);
                await Assert.That(await fixture.FindReceiptAsync(intent)).IsNull();
                await Assert.That(loss.Requests.Count).IsEqualTo(0);

                await ReadProducerSqliteAsync(sqlite, "DROP TRIGGER abort_document", ct);
                await SqliteOutboxProducer.EnqueueAsync(producer.Services, request, ct);
                var localWork = await WaitForProducerReceiptAsync(sqlite, ct);
                var committed = await fixture.FindReceiptAsync(intent);
                await Assert.That(committed?.WorkId.ToString("N")).IsEqualTo(localWork);
                await Assert.That(loss.DroppedReceipt?.WorkId).IsEqualTo(localWork);
                await Assert.That(await fixture.CountIntentsAsync(run)).IsEqualTo(1L);
                var requests = loss.Requests.ToArray();
                await Assert.That(requests.Select(sent => sent.Path).SequenceEqual(
                    ["/bifrost/v1/jobs", "/bifrost/v1/receipts/lookup", "/bifrost/v1/jobs"])).IsTrue();
                byte[] original = WireJson.Serialize(request);
                await Assert.That(requests.All(sent => sent.Body.AsSpan().SequenceEqual(original))).IsTrue();
                var client = new BifrostClient(http);
                await Assert.That(await client.FindReceiptAsync(request, ct)).IsEqualTo(loss.DroppedReceipt);

                using var denied = new HttpClient { BaseAddress = address };
                denied.DefaultRequestHeaders.Authorization = new AuthenticationHeaderValue("Bearer", "other-actor-fixture");
                await Assert.That(await new BifrostClient(denied).FindReceiptAsync(request, ct)).IsNull();
            }
            finally
            {
                await producer.StopAsync(CancellationToken.None);
            }
        }
        finally
        {
            await app.StopAsync(CancellationToken.None);
            scratch.Delete(recursive: true);
        }
    }

    private static async Task<WebApplication> StartProducerAdmissionAsync(CompiledService compiled, Fixture fixture, CancellationToken ct,
        Func<HttpContext, RequestDelegate, Task>? beforeAdmission = null, bool enablePoolSearch = true,
        WorkflowRunIdentity? issueRun = null, RemoteJobInput? registeredInput = null)
    {
        var builder = WebApplication.CreateSlimBuilder();
        builder.Logging.ClearProviders();
        builder.WebHost.ConfigureKestrel(options => options.Listen(IPAddress.Loopback, 0));
        builder.Services.AddAuthentication("producer-fixture")
            .AddScheme<AuthenticationSchemeOptions, ProducerAuthentication>("producer-fixture", _ => { });
        if (fixture.RemoteEffectReview is { } effectReview)
        {
            builder.Services.AddSingleton(effectReview);
        }

        builder.Services.AddSingleton(fixture.Remote);
        builder.Services.AddSingleton(fixture.RemoteStatus);
        builder.Services.AddSingleton(fixture.RemoteStatusByWorkId);
        builder.Services.AddSingleton(fixture.RemoteOutcomeHistory);
        builder.Services.AddSingleton(fixture.RemoteAttemptHistory);
        builder.Services.AddSingleton(fixture.RemoteAttemptHistoryV2);
        if (fixture.RemoteWaitHistory is { } waitHistory)
        {
            builder.Services.AddSingleton(waitHistory);
        }

        builder.Services.AddBifrostJobHttp().UseBifrostRemoteJobAdmission();
        if (registeredInput is null)
        {
            builder.Services.AddBifrostHttpJob(compiled.Dispatcher, compiled.Dispatcher.Jobs.Single().Key,
                FixtureFairnessJson.Default.Int32, (principal, operation) => principal.ActorId != "submit-only" || operation == JobHttpOperation.Submit);
        }
        else
        {
            builder.Services.AddBifrostHttpJob(registeredInput, (_, _) => true);
        }

        if (fixture.TenantCounts is { } counts)
        {
            builder.Services.AddSingleton(counts);
        }

        if (fixture.WorkStop is { } stop && fixture.ActionAudit is { } audit)
        {
            builder.Services.AddSingleton(stop);
            builder.Services.AddSingleton(audit);
            builder.Services.AddSingleton(fixture.EffectFreeReruns!);
        }

        var scopeSearch = fixture.RemoteWorkSearch;
        var poolSearch = fixture.RemotePoolWorkSearch;
        if (scopeSearch is not null || (poolSearch is not null && enablePoolSearch))
        {
            builder.Services.AddSingleton<Microsoft.AspNetCore.DataProtection.IDataProtectionProvider>(
                new Microsoft.AspNetCore.DataProtection.EphemeralDataProtectionProvider());
        }

        if (scopeSearch is not null)
        {
            builder.Services.AddSingleton(scopeSearch);
            builder.Services.UseBifrostScopedWorkSearch();
        }

        if (poolSearch is not null)
        {
            builder.Services.AddSingleton(poolSearch);
            if (enablePoolSearch)
            {
                builder.Services.UseBifrostPoolWorkSearch();
            }
        }

        const string startPolicy = "producer-workflow-start";
        if (issueRun is not null)
        {
            builder.Services.AddBifrostWorkflowHttpIngress().AddAuthorization(options =>
                options.AddPolicy(startPolicy, policy => policy.RequireAssertion(context =>
                    context.Resource is WorkflowHttpStartResource resource &&
                    resource.Principal.ActorId == "producer" && resource.Run == issueRun)));
        }

        var app = builder.Build();
        if (beforeAdmission is not null)
        {
            app.Use(beforeAdmission);
        }

        app.UseAuthentication();
        app.UseAuthorization();
        app.MapBifrostJobHttp();
        app.MapBifrostEffectFreeReruns();
        app.MapBifrostWorkStop();
        app.MapBifrostWorkActionAudit();
        if (fixture.RemoteEffectReview is not null)
        {
            app.MapBifrostEffectReviews();
        }

        if (issueRun is not null)
        {
            var inputs = Inputs(DateTimeOffset.UtcNow.AddMinutes(5));
            app.MapPost("/workflows/start", async (HttpContext context, JsonElement state) =>
            {
                try
                {
                    var request = await context.IssueBifrostWorkflowJobAsync(startPolicy, issueRun, state, inputs,
                        fixture.Coordinator.IssueWorkflowJobAsync);
                    return request is null ? Results.NoContent() : Results.Bytes(WireJson.Serialize(request), "application/json");
                }
                catch (UnauthorizedAccessException)
                {
                    return Results.Forbid();
                }
            }).RequireAuthorization();
        }

        try
        {
            await app.StartAsync(ct);
            return app;
        }
        catch
        {
            await app.DisposeAsync();
            throw;
        }
    }

    private static async Task<string> WaitForProducerReceiptAsync(string sqlite, CancellationToken ct)
    {
        while (true)
        {
            if (await ReadProducerSqliteAsync(sqlite, "SELECT WorkId FROM Documents", ct) is string workId)
            {
                return workId;
            }

            await Task.Delay(50, ct);
        }
    }

    private static async Task<object?> ReadProducerSqliteAsync(string sqlite, string sql, CancellationToken ct)
    {
        await using var connection = new SqliteConnection(sqlite);
        await connection.OpenAsync(ct);
        await using var command = connection.CreateCommand();
        command.CommandText = sql;
        return await command.ExecuteScalarAsync(ct);
    }

    private sealed class ProducerAuthentication(
        IOptionsMonitor<AuthenticationSchemeOptions> options, ILoggerFactory logger, UrlEncoder encoder)
        : AuthenticationHandler<AuthenticationSchemeOptions>(options, logger, encoder)
    {
        protected override Task<AuthenticateResult> HandleAuthenticateAsync()
        {
            string? actor = this.Request.Headers.Authorization.ToString() switch
            {
                "Bearer producer-fixture" or "Bearer other-tenant-fixture" => "producer",
                "Bearer other-actor-fixture" => "different-actor",
                "Bearer submit-only-fixture" => "submit-only",
                "Bearer operator-fixture" => "operator",
                _ => null,
            };
            if (actor is null)
            {
                return Task.FromResult(AuthenticateResult.NoResult());
            }

            string tenant = this.Request.Headers.Authorization.ToString() == "Bearer other-tenant-fixture" ? "tenant-other" : "tenant-test";
            var identity = new ClaimsIdentity(
                [new(JobHttpClaimsResolver.TenantClaim, tenant), new(ClaimTypes.NameIdentifier, actor)],
                this.Scheme.Name);
            return Task.FromResult(AuthenticateResult.Success(new(new(identity), this.Scheme.Name)));
        }
    }

    private sealed class LostWorkflowStartReply() : DelegatingHandler(new SocketsHttpHandler { AllowAutoRedirect = false })
    {
        private int successfulReplies;

        internal byte[]? DroppedRequest { get; private set; }

        protected override async Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken ct)
        {
            var reply = await base.SendAsync(request, ct);
            if (reply.IsSuccessStatusCode && Interlocked.Increment(ref this.successfulReplies) == 1)
            {
                using (reply)
                {
                    this.DroppedRequest = await reply.Content.ReadAsByteArrayAsync(ct);
                }

                throw new HttpRequestException("The fixture dropped the committed start reply.");
            }

            return reply;
        }
    }

    private sealed class LostProducerReplies() : DelegatingHandler(new SocketsHttpHandler { AllowAutoRedirect = false })
    {
        private int calls;

        internal ConcurrentQueue<(string Path, byte[] Body)> Requests { get; } = new();

        internal ReceiptV1? DroppedReceipt { get; private set; }

        protected override async Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken ct)
        {
            int call = Interlocked.Increment(ref this.calls);
            this.Requests.Enqueue((request.RequestUri!.AbsolutePath, await request.Content!.ReadAsByteArrayAsync(ct)));
            var reply = await base.SendAsync(request, ct);
            if (call is 1 or 2)
            {
                using (reply)
                {
                    reply.EnsureSuccessStatusCode();
                    if (call == 1)
                    {
                        this.DroppedReceipt = WireJson.Deserialize<ReceiptV1>(await reply.Content.ReadAsByteArrayAsync(ct));
                    }
                }

                throw new HttpRequestException("The fixture dropped a committed receipt reply.");
            }

            return reply;
        }
    }
}
