// =============================================================================
// <copyright file="BifrostServerTests.ProgramRoutes.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Net;
using System.Net.Http.Headers;
using System.Security.Claims;
using System.Text;
using System.Text.Encodings.Web;
using System.Text.Json;
using Bifrost.Client;
using Bifrost.Contracts.Generated;
using Bifrost.Postgres;
using Microsoft.AspNetCore.Authentication;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Http;
using Microsoft.AspNetCore.Server.Kestrel.Core;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using Npgsql;

namespace Bifrost.Server.Tests;

/// <summary>
/// The program, approval and operator routes of task 5.6 (DR-9, DR-12, U-17). Each route takes the actor from the
/// authenticated principal. The program routes ask their own policy and fail closed without one. The approval route
/// checks the tenant and returns the first receipt for a repeated decision.
/// </summary>
public sealed partial class BifrostServerTests
{
    private const string RouteAuthScheme = "RouteBearer";
    private const string StartPolicy = "bifrost.start";
    private const string PublishPolicy = "bifrost.publish";
    private const string OperatePolicy = "bifrost.operate";

    /// <summary>
    /// A caller that the start policy admits gets 403 on publish, activate, retire and pause, and nothing is stored.
    /// The control is the same request from a caller that the program policy admits: it is stored. A repeat of the
    /// publication and of the activation returns the first result.
    /// </summary>
    [Test]
    public async Task ACallerThatCanOnlyStartGets403OnPublishAndAPublisherIsServed()
    {
        await using var db = await PrivateDatabase.CreateAsync(RequireRouteDatabase());
        await using var server = await StartRouteHostAsync(db.ConnectionString, workerBaseUri: null, opts =>
        {
            opts.AuthorizationPolicy = StartPolicy;
            opts.ProgramAuthorizationPolicy = PublishPolicy;
            opts.OperatorAuthorizationPolicy = OperatePolicy;
        });
        var program = PortableDeclarationFixtures.Load().Single(fixture => fixture.Name == "signal-reducer/valid");
        var publish = PublishRequestOf(program);

        using var starter = CreateRouteClient(server.BaseUri, "tenant-programs", "starter-1", "workflows.start");
        using var publisherHttp = CreateRouteClient(server.BaseUri, "tenant-programs", "publisher-1", "programs.publish");
        using var operatorHttp = CreateRouteClient(server.BaseUri, "tenant-programs", "operator-1", "workflows.operate");

        using var refusedPublish = await starter.PostAsync("/bifrost/v1/programs:publish", JsonContent(publish));
        await Assert.That(refusedPublish.StatusCode).IsEqualTo(HttpStatusCode.Forbidden);
        await Assert.That(await CountProgramsAsync(db.ConnectionString)).IsEqualTo(0L);

        using var refusedActivate = await starter.PostAsync("/bifrost/v1/programs:activate", JsonContent(ActivateRequestOf(program, expected: null)));
        await Assert.That(refusedActivate.StatusCode).IsEqualTo(HttpStatusCode.Forbidden);

        using var refusedPause = await starter.PostAsync(
            "/bifrost/v1/workflows:pause", JsonContent(new { workflowName = "absent-flow", workflowVersion = 1, scope = "absent" }));
        await Assert.That(refusedPause.StatusCode).IsEqualTo(HttpStatusCode.Forbidden);
        using var operatorPause = await operatorHttp.PostAsync(
            "/bifrost/v1/workflows:pause", JsonContent(new { workflowName = "absent-flow", workflowVersion = 1, scope = "absent" }));
        await Assert.That(operatorPause.StatusCode).IsEqualTo(HttpStatusCode.NotFound);

        var publisher = new BifrostClient(publisherHttp);
        var published = await publisher.PublishProgramAsync(publish);
        await Assert.That(published.Digest).IsEqualTo(program.Digest);
        await Assert.That(published.Disposition).IsEqualTo(ServerCommitDispositionV1.Committed);
        await Assert.That(await CountProgramsAsync(db.ConnectionString)).IsEqualTo(1L);
        var republished = await publisher.PublishProgramAsync(publish);
        await Assert.That(republished.Disposition).IsEqualTo(ServerCommitDispositionV1.Duplicate);
        await Assert.That(await CountProgramsAsync(db.ConnectionString)).IsEqualTo(1L);

        var activated = await publisher.ActivateProgramAsync(ActivateRequestOf(program, expected: null));
        await Assert.That(activated.Digest).IsEqualTo(program.Digest);
        await Assert.That(Guid.TryParse(activated.ActivationId, out _)).IsTrue();
        var reactivated = await publisher.ActivateProgramAsync(ActivateRequestOf(program, expected: null));
        await Assert.That(reactivated.ActivationId).IsEqualTo(activated.ActivationId);

        using var refusedRetire = await starter.PostAsync("/bifrost/v1/programs:retire", JsonContent(new ProgramRetireRequestV1 { Digest = program.Digest }));
        await Assert.That(refusedRetire.StatusCode).IsEqualTo(HttpStatusCode.Forbidden);
        var activeRetire = await Assert.ThrowsAsync<HttpRequestException>(
            async () => await publisher.RetireProgramAsync(new ProgramRetireRequestV1 { Digest = program.Digest }));
        await Assert.That(activeRetire!.StatusCode).IsEqualTo(HttpStatusCode.Conflict);
    }

    /// <summary>
    /// A server with no program policy refuses publish, activate and retire with 403 for a caller with every grant,
    /// and stores nothing. The control is a server whose program policy admits the same caller: it stores the program.
    /// </summary>
    [Test]
    public async Task PublishFailsClosedWhenTheServerHasNoProgramPolicy()
    {
        await using var db = await PrivateDatabase.CreateAsync(RequireRouteDatabase());
        var program = PortableDeclarationFixtures.Load().Single(fixture => fixture.Name == "branch-case/valid");
        await using (var closed = await StartRouteHostAsync(db.ConnectionString, workerBaseUri: null, static _ => { }))
        {
            using var http = CreateRouteClient(closed.BaseUri, "tenant-closed", "admin-1", "programs.publish,workflows.start,workflows.operate");
            var client = new BifrostClient(http);
            var publishRefused = await Assert.ThrowsAsync<HttpRequestException>(async () => await client.PublishProgramAsync(PublishRequestOf(program)));
            await Assert.That(publishRefused!.StatusCode).IsEqualTo(HttpStatusCode.Forbidden);
            var activateRefused = await Assert.ThrowsAsync<HttpRequestException>(
                async () => await client.ActivateProgramAsync(ActivateRequestOf(program, expected: null)));
            await Assert.That(activateRefused!.StatusCode).IsEqualTo(HttpStatusCode.Forbidden);
            var retireRefused = await Assert.ThrowsAsync<HttpRequestException>(
                async () => await client.RetireProgramAsync(new ProgramRetireRequestV1 { Digest = program.Digest }));
            await Assert.That(retireRefused!.StatusCode).IsEqualTo(HttpStatusCode.Forbidden);
            await Assert.That(await CountProgramsAsync(db.ConnectionString)).IsEqualTo(0L);
        }

        await using var open = await StartRouteHostAsync(db.ConnectionString, workerBaseUri: null, static opts => opts.ProgramAuthorizationPolicy = PublishPolicy);
        using var admitted = CreateRouteClient(open.BaseUri, "tenant-closed", "admin-1", "programs.publish,workflows.start,workflows.operate");
        var receipt = await new BifrostClient(admitted).PublishProgramAsync(PublishRequestOf(program));
        await Assert.That(receipt.Disposition).IsEqualTo(ServerCommitDispositionV1.Committed);
        await Assert.That(await CountProgramsAsync(db.ConnectionString)).IsEqualTo(1L);
    }

    /// <summary>
    /// The approval route: another tenant gets 404 and the approval stays pending, a caller without the grant gets
    /// 403, the decision commits, the same decision again returns the first receipt, and the same decision id with
    /// another outcome, or another decision id, is a conflict. The broken control decides a second approval through
    /// the route-less path that has no tenant check: it decides the approval of another tenant, which the route must not.
    /// </summary>
    [Test]
    public async Task ARepeatedApprovalReturnsItsFirstReceiptAndAnotherTenantGets404()
    {
        await using var db = await PrivateDatabase.CreateAsync(RequireRouteDatabase());
        var compiled = CompileServerApprovalCatalog();
        await using var workerApp = await StartApprovalWorkerAsync(decides: true);
        await using var server = await StartRouteHostAsync(db.ConnectionString, workerApp.BaseUri, static _ => { });
        var runtime = server.App.Services.GetRequiredService<ServerWorkflowRuntime>();
        runtime.RegisterPortableServiceJson("dep-route-approvals", compiled.PortableJson);
        const string Owner = "tenant-approvals-a";
        Guid approvalId = await StartApprovalRunAsync(runtime, db.ConnectionString, Owner, "route-order-1");

        using var otherTenant = CreateRouteClient(server.BaseUri, "tenant-approvals-b", "manager-b", "orders.approve");
        using var viewer = CreateRouteClient(server.BaseUri, Owner, "viewer-a", "orders.viewer");
        using var managerHttp = CreateRouteClient(server.BaseUri, Owner, "manager-a", "orders.approve");
        Guid decisionId = Guid.NewGuid();
        var approve = new ApprovalDecisionRequestV1 { DecisionId = decisionId.ToString("D"), Outcome = ApprovalOutcomeV1.Approved };

        using var foreign = await otherTenant.PostAsync($"/bifrost/v1/approvals/{approvalId:D}/decisions", JsonContent(approve));
        await Assert.That(foreign.StatusCode).IsEqualTo(HttpStatusCode.NotFound);
        await Assert.That(await ApprovalStatusAsync(db.ConnectionString, approvalId)).IsEqualTo("Pending");

        using var ungranted = await viewer.PostAsync($"/bifrost/v1/approvals/{approvalId:D}/decisions", JsonContent(approve));
        await Assert.That(ungranted.StatusCode).IsEqualTo(HttpStatusCode.Forbidden);
        await Assert.That(await ApprovalStatusAsync(db.ConnectionString, approvalId)).IsEqualTo("Pending");

        var manager = new BifrostClient(managerHttp);
        var first = await manager.DecideApprovalAsync(approvalId, approve);
        await Assert.That(first.Disposition).IsEqualTo(ServerCommitDispositionV1.Committed);
        await Assert.That(first.ApprovalId).IsEqualTo(approvalId.ToString("D"));
        await Assert.That(first.DecisionId).IsEqualTo(decisionId.ToString("D"));
        await Assert.That(first.Outcome).IsEqualTo(ApprovalOutcomeV1.Approved);

        var repeated = await manager.DecideApprovalAsync(approvalId, approve);
        await Assert.That(repeated).IsEqualTo(first with { Disposition = ServerCommitDispositionV1.Duplicate });

        using var changedOutcome = await managerHttp.PostAsync(
            $"/bifrost/v1/approvals/{approvalId:D}/decisions", JsonContent(approve with { Outcome = ApprovalOutcomeV1.Rejected }));
        await Assert.That(changedOutcome.StatusCode).IsEqualTo(HttpStatusCode.Conflict);
        using var otherDecision = await managerHttp.PostAsync(
            $"/bifrost/v1/approvals/{approvalId:D}/decisions", JsonContent(approve with { DecisionId = Guid.NewGuid().ToString("D") }));
        await Assert.That(otherDecision.StatusCode).IsEqualTo(HttpStatusCode.Conflict);

        var finished = await runtime.QueryWorkflowStateAsync(Owner, "server-approval-flow", 1, "route-order-1");
        await Assert.That(finished!.Status).IsEqualTo(ServerWorkflowRunStatus.Succeeded);

        Guid secondApproval = await StartApprovalRunAsync(runtime, db.ConnectionString, Owner, "route-order-2");
        using var foreignSecond = await otherTenant.PostAsync($"/bifrost/v1/approvals/{secondApproval:D}/decisions", JsonContent(approve with { DecisionId = Guid.NewGuid().ToString("D") }));
        await Assert.That(foreignSecond.StatusCode).IsEqualTo(HttpStatusCode.NotFound);
        var broken = await runtime.DecideServerApprovalAsync(
            secondApproval, Guid.NewGuid(), "manager-b", approved: true, new HashSet<string>(["orders.approve"], StringComparer.Ordinal), CancellationToken.None);
        await Assert.That(broken).IsNotNull();
        await Assert.That(await ApprovalStatusAsync(db.ConnectionString, secondApproval)).IsEqualTo("Approved");
    }

    /// <summary>
    /// A decision that the server cannot store now is a conflict, as a signal is, and the caller sends it again: another
    /// transaction holds the run for longer than the server waits, or the worker does not evaluate the decision. The same
    /// decision then commits. Before, the route gave 500.
    /// </summary>
    [Test]
    [Arguments(true)]
    [Arguments(false)]
    public async Task ADecisionThatIsNotStoredIsAConflictAndCanGoAgain(bool held)
    {
        await using var db = await PrivateDatabase.CreateAsync(RequireRouteDatabase());
        var compiled = CompileServerApprovalCatalog();
        await using var workerApp = await StartApprovalWorkerAsync(decides: held);
        await using var server = await StartRouteHostAsync(db.ConnectionString, workerApp.BaseUri, static _ => { });
        var runtime = server.App.Services.GetRequiredService<ServerWorkflowRuntime>();
        runtime.RegisterPortableServiceJson("dep-route-approvals", compiled.PortableJson);
        const string Owner = "tenant-approvals-busy";
        Guid approvalId = await StartApprovalRunAsync(runtime, db.ConnectionString, Owner, "route-order-busy");
        using var manager = CreateRouteClient(server.BaseUri, Owner, "manager-a", "orders.approve");
        var approve = new ApprovalDecisionRequestV1 { DecisionId = Guid.NewGuid().ToString("D"), Outcome = ApprovalOutcomeV1.Approved };
        string route = $"/bifrost/v1/approvals/{approvalId:D}/decisions";

        await using (var holderScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(db.ConnectionString))
        {
            var holder = holderScope.Connection;
            await using var hold = await holder.BeginTransactionAsync();
            if (held)
            {
                await using var take = new NpgsqlCommand("SELECT 1 FROM bifrost_server.workflow_run WHERE tenant = $1 FOR UPDATE", holder, hold);
                PgParamBuilder.For(take.Parameters).Text(Owner);
                await Assert.That(await take.ExecuteScalarAsync()).IsEqualTo(1);
            }

            using var refused = await manager.PostAsync(route, JsonContent(approve));
            await Assert.That(refused.StatusCode).IsEqualTo(HttpStatusCode.Conflict);
            await Assert.That(await refused.Content.ReadAsStringAsync()).Contains("Send it again.");
            await Assert.That(await ApprovalStatusAsync(db.ConnectionString, approvalId)).IsEqualTo("Pending");
        }

        if (!held)
        {
            return;
        }

        var receipt = await new BifrostClient(manager).DecideApprovalAsync(approvalId, approve);
        await Assert.That(receipt.Disposition).IsEqualTo(ServerCommitDispositionV1.Committed);
        await Assert.That(await ApprovalStatusAsync(db.ConnectionString, approvalId)).IsEqualTo("Approved");
    }

    /// <summary>Starts a worker that sends each start to the approval, and ends the run at a decision when <paramref name="decides"/> is true.</summary>
    private static Task<RunningApp> StartApprovalWorkerAsync(bool decides) =>
        StartLoopbackHttp2AppAsync(endpoints =>
            endpoints.MapPost("/bifrost/v1/bindings:evaluate", async (HttpContext http) =>
            {
                var batch = (await JsonSerializer.DeserializeAsync<BindingEvaluateBatchRequestV1>(http.Request.Body, WireOptions, http.RequestAborted))!;
                var results = batch.Items.Select(item => item.EvaluateKind == BindingEvaluateKindV1.WorkflowStart
                    ? new BindingEvaluateResultV1
                    {
                        ItemId = item.ItemId,
                        Succeeded = true,
                        Continuation = new SpeculativeContinuationV1
                        {
                            ExpectedRunRevision = 0,
                            NextState = item.CurrentState!,
                            NextNode = "manager-approval",
                            LoopIterations = new Dictionary<string, int>(StringComparer.Ordinal),
                        },
                    }
                    : new BindingEvaluateResultV1
                    {
                        ItemId = item.ItemId,
                        Succeeded = decides,
                        Continuation = new SpeculativeContinuationV1
                        {
                            ExpectedRunRevision = item.ExpectedRunRevision ?? 1,
                            NextState = MakeStateEnvelope(JsonSerializer.SerializeToElement(new { stage = "decided" }, WireOptions)),
                            NextNode = null,
                            LoopIterations = new Dictionary<string, int>(StringComparer.Ordinal),
                        },
                    }).ToList();
                return Results.Json(new BindingEvaluateBatchResponseV1 { ProtocolVersion = "1.0", Results = results }, WireOptions);
            }));

    private static string RequireRouteDatabase() =>
        GetBaseConnectionString()
        ?? throw new InvalidOperationException("Set BIFROST_ALLOCATION_TEST_CONN to a disposable PostgreSQL server. A database case that does not run is a failure.");

    private static ProgramPublishRequestV1 PublishRequestOf(PortableDeclarationFixture program) => new()
    {
        Format = 4,
        Digest = program.Digest,
        Document = Encoding.UTF8.GetString(program.Canonical),
    };

    private static ProgramActivateRequestV1 ActivateRequestOf(PortableDeclarationFixture program, string? expected) => new()
    {
        ServiceSchema = "orders",
        ServiceKey = "orders-service",
        Digest = program.Digest,
        ExpectedActivationId = expected,
    };

    private static async Task<Guid> StartApprovalRunAsync(ServerWorkflowRuntime runtime, string connectionString, string tenant, string scope)
    {
        var started = await runtime.StartWorkflowAsync(
            tenant,
            new ServerWorkflowStartRequest
            {
                WorkflowName = "server-approval-flow",
                WorkflowVersion = 1,
                Scope = scope,
                DeploymentId = "dep-route-approvals",
                OperationKey = "op-" + scope,
                InitialState = MakeStateEnvelope(JsonSerializer.SerializeToElement(new { stage = "pending" }, WireOptions)),
            });
        await Assert.That(started.CurrentNode).IsEqualTo("manager-approval");
        await using var connectionScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(connectionString);
        var connection = connectionScope.Connection;
        await using var read = new NpgsqlCommand(
            "SELECT approval_id FROM bifrost_server.workflow_approval WHERE tenant = $1 AND scope = $2 AND status = 'Pending'", connection);
        PgParamBuilder.For(read.Parameters)
            .Text(tenant)
            .Text(scope);
        return (Guid)(await read.ExecuteScalarAsync())!;
    }

    private static async Task<string?> ApprovalStatusAsync(string connectionString, Guid approvalId)
    {
        await using var connectionScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(connectionString);
        var connection = connectionScope.Connection;
        await using var read = new NpgsqlCommand("SELECT status FROM bifrost_server.workflow_approval WHERE approval_id = $1", connection);
        PgParamBuilder.For(read.Parameters).Uuid(approvalId);
        return await read.ExecuteScalarAsync() as string;
    }

    private static async Task<long> CountProgramsAsync(string connectionString)
    {
        await using var connectionScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(connectionString);
        var connection = connectionScope.Connection;
        await using var count = new NpgsqlCommand("SELECT count(*) FROM bifrost_server.portable_program", connection);
        return (long)(await count.ExecuteScalarAsync())!;
    }

    private static HttpClient CreateRouteClient(Uri baseUri, string tenant, string actor, string grants)
    {
        var client = CreateHttp2Client(baseUri, tenant);
        client.DefaultRequestHeaders.Authorization = new AuthenticationHeaderValue("Bearer", $"{tenant}|{actor}|{grants}");
        return client;
    }

    private static async Task<RunningApp> StartRouteHostAsync(string connectionString, Uri? workerBaseUri, Action<BifrostServerOptions> configure)
    {
        var builder = WebApplication.CreateSlimBuilder(new WebApplicationOptions { EnvironmentName = "Development" });
        builder.Logging.ClearProviders();
        builder.WebHost.ConfigureKestrel(static kestrel => kestrel.Listen(IPAddress.Loopback, 0, static listen => listen.Protocols = HttpProtocols.Http2));
        builder.Services
            .AddAuthentication(RouteAuthScheme)
            .AddScheme<AuthenticationSchemeOptions, RouteGrantAuthHandler>(RouteAuthScheme, static _ => { });
        builder.Services.AddAuthorization(static authorization =>
        {
            authorization.AddPolicy(StartPolicy, static policy => policy.RequireClaim("grant", "workflows.start"));
            authorization.AddPolicy(PublishPolicy, static policy => policy.RequireClaim("grant", "programs.publish"));
            authorization.AddPolicy(OperatePolicy, static policy => policy.RequireClaim("grant", "workflows.operate"));
        });
        builder.Services.AddBifrostServer(connectionString, opts =>
        {
            opts.UseInsecureDevelopmentDefaults();
            opts.TenantClaimType = "bifrost:tenant";
            opts.DefaultHandlerBaseUri = workerBaseUri ?? new Uri("http://127.0.0.1:9");
            opts.DefaultPoolCapacity = 16;
            opts.AttachPollInterval = TimeSpan.FromMilliseconds(15);
            configure(opts);
        });

        var app = builder.Build();
        app.UseAuthentication();
        app.UseAuthorization();
        app.MapBifrostServer();
        await Bifrost.Tests.Shared.AsyncResourceStack.StartWebApplicationAsync(app);
        return new RunningApp(app, new Uri(app.Urls.First()));
    }

    /// <summary>A test scheme: the bearer token is <c>tenant|actor|grant,grant</c>.</summary>
    private sealed class RouteGrantAuthHandler(
        IOptionsMonitor<AuthenticationSchemeOptions> options,
        ILoggerFactory logger,
        UrlEncoder encoder) : AuthenticationHandler<AuthenticationSchemeOptions>(options, logger, encoder)
    {
        protected override Task<AuthenticateResult> HandleAuthenticateAsync()
        {
            string raw = this.Request.Headers.Authorization.ToString();
            if (!raw.StartsWith("Bearer ", StringComparison.OrdinalIgnoreCase))
            {
                return Task.FromResult(AuthenticateResult.NoResult());
            }

            string[] parts = raw["Bearer ".Length..].Trim().Split('|');
            if (parts.Length != 3)
            {
                return Task.FromResult(AuthenticateResult.Fail("Malformed test bearer token."));
            }

            var claims = new List<Claim>
            {
                new(ClaimTypes.NameIdentifier, parts[1]),
                new(ClaimTypes.Name, parts[1]),
                new("bifrost:tenant", parts[0]),
            };
            claims.AddRange(parts[2].Split(',', StringSplitOptions.RemoveEmptyEntries).Select(static grant => new Claim("grant", grant)));
            var identity = new ClaimsIdentity(claims, RouteAuthScheme);
            return Task.FromResult(AuthenticateResult.Success(new AuthenticationTicket(new ClaimsPrincipal(identity), RouteAuthScheme)));
        }
    }
}
