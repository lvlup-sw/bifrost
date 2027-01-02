using System.Net;
using System.Net.Http.Headers;
using System.Net.Http.Json;
using System.Security.Claims;
using System.Text.Encodings.Web;
using System.Text.Json;
using Bifrost.Execution;
using Bifrost.Services;
using Bifrost.Services.Compilation;
using BifrostStarter.Catalog;
using BifrostStarter.Worker;
using Microsoft.AspNetCore.Authentication;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using Microsoft.Extensions.Time.Testing;

namespace Bifrost.Inspector.Tests;

public sealed class BifrostInspectorEndpointTests
{
    private static readonly JsonSerializerOptions Json = new(JsonSerializerDefaults.Web);

    // 1. HTML + strict CSP header + static assets.
    //
    // 2. Dispatch work across tenant-a (batch) and tenant-b (interactive) and verify /api/pools.
    //
    // 3. Park a high-value workflow run at approve-high-value and inspect /api/workflows, /svg, and /api/approvals.
    //
    // 4. Invalid decision returns 400; unknown approval returns 404.
    //
    // 5. Commit Approved decision, verify receipt, idempotent replay, conflict on opposite decision, and run transition to 'fulfilled'.
    [Test]
    public async Task DevelopmentAutoEnablesUiSvgPoolsAndApprovalDecisionLifecycle()
    {
        await using var host = await StartHostAsync(Environments.Development, enableTestAuth: true);
        using var client = new HttpClient { BaseAddress = host.BaseAddress };

        var htmlResponse = await client.GetAsync("/bifrost");
        await Assert.That(htmlResponse.StatusCode).IsEqualTo(HttpStatusCode.OK);
        await Assert.That(htmlResponse.Content.Headers.ContentType?.MediaType).IsEqualTo("text/html");
        var csp = htmlResponse.Headers.TryGetValues("Content-Security-Policy", out var cspValues)
            ? string.Join(";", cspValues)
            : string.Empty;
        await Assert.That(csp).Contains("default-src 'self'");
        await Assert.That(csp).DoesNotContain("unsafe-inline");

        var html = await htmlResponse.Content.ReadAsStringAsync();
        await Assert.That(html).Contains("/bifrost/assets/inspector.css");
        await Assert.That(html).Contains("/bifrost/assets/inspector.js");

        var cssResponse = await client.GetAsync("/bifrost/assets/inspector.css");
        await Assert.That(cssResponse.StatusCode).IsEqualTo(HttpStatusCode.OK);
        var css = await cssResponse.Content.ReadAsStringAsync();
        await Assert.That(css).Contains("--neutral-layer-1");

        var jsResponse = await client.GetAsync("/bifrost/assets/inspector.js");
        await Assert.That(jsResponse.StatusCode).IsEqualTo(HttpStatusCode.OK);

        var dispatcher = host.App.Services.GetRequiredService<LocalDispatcher>();
        var state = host.App.Services.GetRequiredService<InMemoryInspectorStateProvider>();
        var job = OrderFulfillmentCatalog.ValidateAndPrice.ToTypedJob();

        state.RecordJobQueued("keyed-relaxed", "tenant-a", "cust-batch-1", PoolWorkClass.Batch);
        var batchInvocation = Guid.NewGuid();
        var batchTicket = dispatcher.TryDispatch(
            job,
            new LocalDispatchRequest<OrderRequest>(
                "tenant-a",
                batchInvocation,
                new OperationKey($"op-{batchInvocation:N}"),
                DateTimeOffset.UtcNow.AddMinutes(1),
                new OrderRequest("ord-100", "cust-batch-1", 200m, ItemCount: 2),
                PoolWorkClass.Batch)).Ticket!;
        var pricedBatch = await batchTicket.Completion.WaitAsync(TimeSpan.FromSeconds(5));
        await Assert.That(pricedBatch.RequiresApproval).IsFalse();

        var pools = await client.GetFromJsonAsync<InspectorPoolSnapshot[]>("/bifrost/api/pools", Json);
        await Assert.That(pools).IsNotNull();
        await Assert.That(pools!).HasSingleItem();
        var pool = pools![0];
        await Assert.That(pool.PoolKey).IsEqualTo("keyed-relaxed");
        await Assert.That(pool.Ordering).IsEqualTo(nameof(PoolOrdering.TenantRotationRelaxedPriority));
        await Assert.That(pool.HasFairnessKey).IsTrue();
        await Assert.That(pool.RelaxedStripes).IsNotNull();
        await Assert.That(pool.Slices.Any(s => s.Tenant == "tenant-a" && s.FairnessKey == "cust-batch-1" && s.Completed == 1))
            .IsTrue();

        var workflowKey = new VersionedKey(FulfillOrder.WorkflowId, 1);
        state.ParkForApproval(
            runId: "run-hv-1",
            workflow: workflowKey,
            nodeKey: "approve-high-value",
            tenant: "tenant-b",
            scope: "ord-9001",
            summary: "Order ord-9001 ($12,448.75) requires executive approval.",
            approvalId: "apr-hv-1");

        var workflowsJson = await client.GetStringAsync("/bifrost/api/workflows");
        await Assert.That(workflowsJson).Contains("fulfill-order");
        await Assert.That(workflowsJson).Contains("orders.approve-high-value");

        var svgResponse = await client.GetAsync("/bifrost/api/workflows/fulfill-order/svg");
        await Assert.That(svgResponse.StatusCode).IsEqualTo(HttpStatusCode.OK);
        await Assert.That(svgResponse.Content.Headers.ContentType?.MediaType).IsEqualTo("image/svg+xml");
        var svg = await svgResponse.Content.ReadAsStringAsync();
        await Assert.That(svg).Contains("data-parked-count=\"1\"");
        await Assert.That(svg).Contains("bf-cursor-pulse");

        var pending = await client.GetFromJsonAsync<InspectorApprovalItem[]>("/bifrost/api/approvals", Json);
        await Assert.That(pending).IsNotNull();
        await Assert.That(pending!).HasSingleItem();
        await Assert.That(pending![0].ApprovalId).IsEqualTo("apr-hv-1");
        await Assert.That(pending[0].RequiredGrant).IsEqualTo(OrderFulfillmentCatalog.HighValueGrant);

        var anonymous = await client.PostAsJsonAsync(
            "/bifrost/api/approvals/apr-hv-1/decide", new InspectorApprovalDecisionRequest("Approved"), Json);
        await Assert.That(anonymous.StatusCode).IsEqualTo(HttpStatusCode.Unauthorized);

        client.DefaultRequestHeaders.Authorization = new AuthenticationHeaderValue("Test", "operator");
        var withoutGrant = await client.PostAsJsonAsync(
            "/bifrost/api/approvals/apr-hv-1/decide", new InspectorApprovalDecisionRequest("Approved"), Json);
        await Assert.That(withoutGrant.StatusCode).IsEqualTo(HttpStatusCode.Forbidden);

        client.DefaultRequestHeaders.Authorization = new AuthenticationHeaderValue("Test", "approver");
        var badDecision = await client.PostAsJsonAsync(
            "/bifrost/api/approvals/apr-hv-1/decide",
            new InspectorApprovalDecisionRequest("Maybe"),
            Json);
        await Assert.That(badDecision.StatusCode).IsEqualTo(HttpStatusCode.BadRequest);

        var missingDecision = await client.PostAsJsonAsync(
            "/bifrost/api/approvals/unknown-id/decide",
            new InspectorApprovalDecisionRequest("Approved"),
            Json);
        await Assert.That(missingDecision.StatusCode).IsEqualTo(HttpStatusCode.NotFound);

        var approveResponse = await client.PostAsJsonAsync(
            "/bifrost/api/approvals/apr-hv-1/decide",
            new InspectorApprovalDecisionRequest("Approved", "alice@acme.test", "Verified budget PO"),
            Json);
        await Assert.That(approveResponse.StatusCode).IsEqualTo(HttpStatusCode.OK);
        var receipt = await approveResponse.Content.ReadFromJsonAsync<InspectorApprovalDecisionReceipt>(Json);
        await Assert.That(receipt).IsNotNull();
        await Assert.That(receipt!.Outcome).IsEqualTo("Approved");
        await Assert.That(receipt.NextNode).IsEqualTo("fulfilled");
        await Assert.That(receipt.Actor).IsEqualTo("approver");

        var replayResponse = await client.PostAsJsonAsync(
            "/bifrost/api/approvals/apr-hv-1/decide",
            new InspectorApprovalDecisionRequest("Approved", "alice@acme.test"),
            Json);
        await Assert.That(replayResponse.StatusCode).IsEqualTo(HttpStatusCode.OK);

        var conflictResponse = await client.PostAsJsonAsync(
            "/bifrost/api/approvals/apr-hv-1/decide",
            new InspectorApprovalDecisionRequest("Rejected", "mallory@acme.test"),
            Json);
        await Assert.That(conflictResponse.StatusCode).IsEqualTo(HttpStatusCode.Conflict);

        var remainingPending = await client.GetFromJsonAsync<InspectorApprovalItem[]>("/bifrost/api/approvals", Json);
        await Assert.That(remainingPending!).IsEmpty();

        var resolved = await client.GetFromJsonAsync<InspectorApprovalItem[]>("/bifrost/api/approvals?includeResolved=true", Json);
        await Assert.That(resolved!).HasSingleItem();
        await Assert.That(resolved![0].Status).IsEqualTo("Approved");

        var runtimeAfter = await state.GetWorkflowRuntimeAsync(workflowKey);
        var updatedRun = runtimeAfter.ActiveRuns.Single(r => r.RunId == "run-hv-1");
        await Assert.That(updatedRun.CurrentNode).IsEqualTo("fulfilled");
        await Assert.That(updatedRun.Status).IsEqualTo("Completed");
    }

    // Background LocalDispatcher job execution continues normally even while Inspector routes fail closed.
    [Test]
    public async Task ProductionFailsClosedByDefaultWithoutDisruptingBackgroundExecution()
    {
        await using var host = await StartHostAsync(Environments.Production);
        using var client = new HttpClient { BaseAddress = host.BaseAddress };

        foreach (var path in new[]
        {
            "/bifrost",
            "/bifrost/api/overview",
            "/bifrost/api/workflows",
            "/bifrost/api/pools",
            "/bifrost/api/approvals",
        })
        {
            var response = await client.GetAsync(path);
            await Assert.That(response.StatusCode).IsEqualTo(HttpStatusCode.Forbidden);
        }

        var dispatcher = host.App.Services.GetRequiredService<LocalDispatcher>();
        var job = OrderFulfillmentCatalog.ValidateAndPrice.ToTypedJob();
        var invocation = Guid.NewGuid();
        var admission = dispatcher.TryDispatch(
            job,
            new LocalDispatchRequest<OrderRequest>(
                "tenant-prod",
                invocation,
                new OperationKey($"prod-{invocation:N}"),
                DateTimeOffset.UtcNow.AddMinutes(1),
                new OrderRequest("ord-prod-1", "cust-1", 100m, ItemCount: 1)));

        await Assert.That(admission.Outcome).IsEqualTo(LocalAdmissionOutcome.Accepted);
        var result = await admission.Ticket!.Completion.WaitAsync(TimeSpan.FromSeconds(5));
        await Assert.That(result.OrderId).IsEqualTo("ord-prod-1");
    }

    [Test]
    public async Task ProductionWithExplicitOptInAndAuthorizationPolicyEnforcesAuthentication()
    {
        await using var host = await StartHostAsync(
            Environments.Production,
            configureInspector: options =>
            {
                options.AllowProductionHosting = true;
                options.AuthorizationPolicy = "OperatorsOnly";
            },
            enableTestAuth: true);

        using var anonymous = new HttpClient { BaseAddress = host.BaseAddress };
        var unauthenticated = await anonymous.GetAsync("/bifrost/api/overview");
        await Assert.That(unauthenticated.StatusCode).IsEqualTo(HttpStatusCode.Unauthorized);

        using var nonOperator = new HttpClient { BaseAddress = host.BaseAddress };
        nonOperator.DefaultRequestHeaders.Authorization = new AuthenticationHeaderValue("Test", "viewer");
        var forbidden = await nonOperator.GetAsync("/bifrost/api/overview");
        await Assert.That(forbidden.StatusCode).IsEqualTo(HttpStatusCode.Forbidden);

        using var authorized = new HttpClient { BaseAddress = host.BaseAddress };
        authorized.DefaultRequestHeaders.Authorization = new AuthenticationHeaderValue("Test", "operator");
        var ok = await authorized.GetAsync("/bifrost/api/overview");
        await Assert.That(ok.StatusCode).IsEqualTo(HttpStatusCode.OK);
    }

    [Test]
    public async Task ProductionWithOptInAndNoPolicyStillFailsClosedOnReadAndProbeRoutes()
    {
        await using var host = await StartHostAsync(
            Environments.Production,
            configureInspector: options =>
            {
                options.AllowProductionHosting = true;
                options.BurstProbeHandler = (_, _) => ValueTask.FromResult("executed");
            },
            enableTestAuth: true);

        using var anonymous = new HttpClient { BaseAddress = host.BaseAddress };
        foreach (var path in new[]
        {
            "/bifrost",
            "/bifrost/api/overview",
            "/bifrost/api/workflows",
            "/bifrost/api/pools",
            "/bifrost/api/approvals",
            "/bifrost/api/events",
        })
        {
            var response = await anonymous.GetAsync(path);
            await Assert.That(response.StatusCode).IsEqualTo(HttpStatusCode.Unauthorized);
        }

        var anonymousProbe = await anonymous.PostAsync("/bifrost/api/commands/burst-probe", content: null);
        await Assert.That(anonymousProbe.StatusCode).IsEqualTo(HttpStatusCode.Unauthorized);

        using var authenticated = new HttpClient { BaseAddress = host.BaseAddress };
        authenticated.DefaultRequestHeaders.Authorization = new AuthenticationHeaderValue("Test", "viewer");
        var okOverview = await authenticated.GetAsync("/bifrost/api/overview");
        await Assert.That(okOverview.StatusCode).IsEqualTo(HttpStatusCode.OK);
        var okProbe = await authenticated.PostAsync("/bifrost/api/commands/burst-probe", content: null);
        await Assert.That(okProbe.StatusCode).IsEqualTo(HttpStatusCode.OK);
    }

    [Test]
    public async Task ProductionWithOptInAndNoAuthServicesThrowsAtStartupUnlessAnonymousExplicitlyAllowed()
    {
        await Assert.ThrowsAsync<InvalidOperationException>(async () =>
        {
            await using var _ = await StartHostAsync(
                Environments.Production,
                configureInspector: options => options.AllowProductionHosting = true,
                enableTestAuth: false);
        });

        await using var explicitAnonHost = await StartHostAsync(
            Environments.Production,
            configureInspector: options =>
            {
                options.AllowProductionHosting = true;
                options.AllowAnonymousInProduction = true;
            },
            enableTestAuth: false);

        using var anonymous = new HttpClient { BaseAddress = explicitAnonHost.BaseAddress };
        var overview = await anonymous.GetAsync("/bifrost/api/overview");
        await Assert.That(overview.StatusCode).IsEqualTo(HttpStatusCode.OK);
    }

    [Test]
    public async Task DurableInspectorStateProviderAutoSelectsAndEnforcesTenantGrantApprovalDecisions()
    {
        var compiled = OrderFulfillmentCatalog.CompiledService;
        var workflow = new VersionedKey(FulfillOrder.WorkflowId, 1);
        var runId = Guid.NewGuid();
        var cursorId = Guid.NewGuid();
        var now = DateTimeOffset.UtcNow;
        var fakeSource = new FakeWorkflowInspectionSource(
            runs:
            [
                new WorkflowInspectedRun(
                    runId,
                    workflow,
                    "tenant-b",
                    "ord-500",
                    1,
                    "approve-high-value",
                    null,
                    now.AddMinutes(-2),
                    now,
                    ["validate-and-price", "approve-high-value"]),
            ],
            pools: new WorkflowInspectedPoolStore(
                new Dictionary<string, WorkflowInspectedPoolConfig>(StringComparer.Ordinal)
                {
                    ["keyed-relaxed"] = new(128, 8, 16),
                },
                [
                    new WorkflowInspectedPoolSlice("keyed-relaxed", "tenant-b", "cust-vip", 2, 3, 19, 1),
                ]),
            approval: new WorkflowInspectedApproval(
                cursorId,
                runId,
                workflow,
                "approve-high-value",
                "tenant-b",
                "ord-500",
                1,
                now.AddMinutes(-1),
                "Pending"));

        var services = new ServiceCollection();
        services.AddSingleton<IWorkflowInspectionSource>(fakeSource);
        services.AddBifrostInspector(compiled);
        await using var provider = services.BuildServiceProvider();

        var resolvedProvider = provider.GetRequiredService<IBifrostInspectorStateProvider>();
        await Assert.That(resolvedProvider).IsTypeOf<DurableInspectorStateProvider>();

        var runtime = await resolvedProvider.GetWorkflowRuntimeAsync(workflow);
        await Assert.That(runtime.ActiveRuns).HasSingleItem();
        await Assert.That(runtime.ActiveRuns[0].Status).IsEqualTo("WaitingApproval");
        await Assert.That(runtime.NodeCounts["approve-high-value"].ParkedCount).IsEqualTo(1);

        var pools = await resolvedProvider.GetPoolsAsync();
        await Assert.That(pools).HasSingleItem();
        await Assert.That(pools[0].PendingCapacity).IsEqualTo(128);
        await Assert.That(pools[0].RelaxedStripes).IsEqualTo(16);
        await Assert.That(pools[0].Slices[0].Completed).IsEqualTo(19);

        var approvals = await resolvedProvider.GetApprovalsAsync();
        await Assert.That(approvals).HasSingleItem();
        await Assert.That(approvals[0].ApprovalId).IsEqualTo(cursorId.ToString("N"));

        var wrongTenantPrincipal = new ClaimsPrincipal(new ClaimsIdentity(
        [
            new Claim(ClaimTypes.Name, "approver"),
            new Claim("grant", OrderFulfillmentCatalog.HighValueGrant),
            new Claim("bifrost:tenant", "tenant-other"),
        ], "Test"));
        var wrongTenantResult = await resolvedProvider.DecideApprovalAsync(
            cursorId.ToString("N"),
            new InspectorApprovalDecisionRequest("Approved"),
            wrongTenantPrincipal);
        await Assert.That(wrongTenantResult.Disposition).IsEqualTo(InspectorApprovalDisposition.Forbidden);

        var matchingPrincipal = new ClaimsPrincipal(new ClaimsIdentity(
        [
            new Claim(ClaimTypes.Name, "approver"),
            new Claim("grant", OrderFulfillmentCatalog.HighValueGrant),
            new Claim("bifrost:tenant", "tenant-b"),
        ], "Test"));
        var committedResult = await resolvedProvider.DecideApprovalAsync(
            cursorId.ToString("N"),
            new InspectorApprovalDecisionRequest("Approved", Reason: "CFO verified"),
            matchingPrincipal);
        await Assert.That(committedResult.Disposition).IsEqualTo(InspectorApprovalDisposition.Committed);
        await Assert.That((committedResult.Receipt ?? throw new InvalidOperationException("Expected non-null value.")).Outcome).IsEqualTo("Approved");
        await Assert.That(committedResult.Receipt.NextNode).IsEqualTo("fulfilled");
    }

    [Test]
    public async Task OperatorCommandsAndBurstLeapfrogAndRejectionTransitionWorkEndToEnd()
    {
        var completionOrder = new System.Collections.Concurrent.ConcurrentQueue<string>();
        var releaseBatch = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        await using var host = await StartHostAsync(
            Environments.Development,
            enableTestAuth: true,
            beforeBatchWork: releaseBatch.Task,
            configureInspector: options =>
            {
                options.BurstProbeHandler = async (services, ct) =>
                {
                    var dispatcher = services.GetRequiredService<LocalDispatcher>();
                    var inspector = services.GetRequiredService<InMemoryInspectorStateProvider>();
                    var job = OrderFulfillmentCatalog.ValidateAndPrice.ToTypedJob();
                    var deadline = DateTimeOffset.UtcNow.AddMinutes(2);
                    var tasks = new List<Task>(28);

                    for (int i = 1; i <= 25; i++)
                    {
                        var key = $"cust-batch-{(i % 3) + 1}";
                        var req = new OrderRequest($"ord-a-{i:00}", key, 100m + i, ItemCount: 25);
                        inspector.RecordJobQueued("keyed-relaxed", "tenant-a", key, PoolWorkClass.Batch);
                        var inv = Guid.NewGuid();
                        var ticket = dispatcher.TryDispatch(
                            job,
                            new LocalDispatchRequest<OrderRequest>("tenant-a", inv, new($"a-{inv:N}"), deadline, req, PoolWorkClass.Batch),
                            ct).Ticket ?? throw new InvalidOperationException("Expected non-null value.");
                        tasks.Add(RecordOrderAsync(ticket.Completion, $"tenant-a:{req.OrderId}", completionOrder, ct));
                    }

                    for (int i = 1; i <= 3; i++)
                    {
                        var key = $"cust-vip-{i}";
                        var req = new OrderRequest($"ord-b-{i}", key, 300m, ItemCount: 1);
                        inspector.RecordJobQueued("keyed-relaxed", "tenant-b", key, PoolWorkClass.Interactive);
                        var inv = Guid.NewGuid();
                        var ticket = dispatcher.TryDispatch(
                            job,
                            new LocalDispatchRequest<OrderRequest>("tenant-b", inv, new($"b-{inv:N}"), deadline, req, PoolWorkClass.Interactive),
                            ct).Ticket ?? throw new InvalidOperationException("Expected non-null value.");
                        tasks.Add(RecordOrderAsync(ticket.Completion, $"tenant-b:{req.OrderId}", completionOrder, ct));
                    }

                    releaseBatch.TrySetResult();
                    inspector.ParkForApproval(
                        runId: "run-burst-hv",
                        workflow: new VersionedKey(FulfillOrder.WorkflowId, 1),
                        nodeKey: "approve-high-value",
                        tenant: "tenant-b",
                        scope: "ord-hv-999",
                        summary: "Burst high-value order.",
                        approvalId: "apr-burst-hv");

                    await Task.WhenAll(tasks);
                    return "Burst probe completed.";
                };
            });

        using var client = new HttpClient { BaseAddress = host.BaseAddress };

        var probeResponse = await client.PostAsync("/bifrost/api/commands/burst-probe", content: null);
        await Assert.That(probeResponse.StatusCode).IsEqualTo(HttpStatusCode.OK);

        var ordered = completionOrder.ToArray();
        await Assert.That(ordered.Length).IsEqualTo(28);
        int firstTenantB = Array.FindIndex(ordered, item => item.StartsWith("tenant-b:", StringComparison.Ordinal));
        await Assert.That(firstTenantB).IsGreaterThanOrEqualTo(0);
        await Assert.That(firstTenantB).IsLessThan(15);

        var healthResponse = await client.PostAsync("/bifrost/api/commands/refresh-health", content: null);
        await Assert.That(healthResponse.StatusCode).IsEqualTo(HttpStatusCode.OK);
        var healthJson = await healthResponse.Content.ReadAsStringAsync();
        await Assert.That(healthJson).Contains("\"pendingApprovals\":1");

        client.DefaultRequestHeaders.Authorization = new AuthenticationHeaderValue("Test", "approver");
        var rejectResponse = await client.PostAsJsonAsync(
            "/bifrost/api/approvals/apr-burst-hv/decide",
            new InspectorApprovalDecisionRequest("Rejected", "risk-ops", "Flagged for manual credit check"),
            Json);
        await Assert.That(rejectResponse.StatusCode).IsEqualTo(HttpStatusCode.OK);
        var receipt = await rejectResponse.Content.ReadFromJsonAsync<InspectorApprovalDecisionReceipt>(Json);
        await Assert.That((receipt ?? throw new InvalidOperationException("Expected non-null value.")).Outcome).IsEqualTo("Rejected");
        await Assert.That(receipt.NextNode).IsEqualTo("rejected");
    }

    [Test]
    public async Task OnlyTheCurrentGenerationCanDecideAndAnExpiredApprovalTakesTheRejectedPath()
    {
        var clock = new FakeTimeProvider();
        var state = new InMemoryInspectorStateProvider(OrderFulfillmentCatalog.CompiledService, clock: clock);
        var flow = new VersionedKey(FulfillOrder.WorkflowId, 1);
        var actor = new ClaimsPrincipal(new ClaimsIdentity(
            [new Claim(ClaimTypes.Name, "approver"), new Claim("grant", OrderFulfillmentCatalog.HighValueGrant)],
            "Test"));

        var previous = state.ParkForApproval("run", flow, "approve-high-value", "tenant", "order", "First", "first");
        var current = state.ParkForApproval("run", flow, "approve-high-value", "tenant", "order", "Second", "second", generation: 2);
        var retry = state.ParkForApproval("run", flow, "approve-high-value", "tenant", "order", "Second", "second", generation: 2);
        await Assert.That(retry).IsEqualTo(current);
        await Assert.ThrowsAsync<InvalidOperationException>(() => Task.FromResult(
            state.ParkForApproval("other", flow, "approve-high-value", "tenant", "other", "Duplicate", "second")));

        var old = await state.DecideApprovalAsync(previous.ApprovalId, new("Approved"), actor);
        await Assert.That(old.Disposition).IsEqualTo(InspectorApprovalDisposition.Conflict);
        var snapshot = await state.GetWorkflowRuntimeAsync(flow);
        await Assert.That(snapshot.ActiveRuns.Single().Generation).IsEqualTo(2);

        clock.Advance(TimeSpan.FromHours(4));
        var late = await state.DecideApprovalAsync(current.ApprovalId, new("Approved"), actor);
        await Assert.That(late.Disposition).IsEqualTo(InspectorApprovalDisposition.Conflict);
        await Assert.That(await state.GetApprovalsAsync()).IsEmpty();
        var resolved = await state.GetApprovalsAsync(includeResolved: true);
        await Assert.That(resolved.Single(item => item.ApprovalId == current.ApprovalId).Status).IsEqualTo("TimedOut");
        snapshot = await state.GetWorkflowRuntimeAsync(flow);
        await Assert.That(snapshot.ActiveRuns.Single().CurrentNode).IsEqualTo("rejected");
    }

    private static async Task RecordOrderAsync(
        Task<PricedOrder> task,
        string label,
        System.Collections.Concurrent.ConcurrentQueue<string> log,
        CancellationToken ct)
    {
        await task.WaitAsync(ct);
        log.Enqueue(label);
    }

    private static async Task<RunningInspectorHost> StartHostAsync(
        string environmentName,
        Action<BifrostInspectorOptions>? configureInspector = null,
        bool enableTestAuth = false,
        Task? beforeBatchWork = null)
    {
        var builder = WebApplication.CreateSlimBuilder(new WebApplicationOptions
        {
            EnvironmentName = environmentName,
        });
        builder.Logging.ClearProviders();
        builder.WebHost.ConfigureKestrel(kestrel => kestrel.Listen(IPAddress.Loopback, 0));

        var compiled = OrderFulfillmentCatalog.CompiledService;
        var validateJob = OrderFulfillmentCatalog.ValidateAndPrice.ToTypedJob();

        builder.Services.AddScoped<ValidateAndPriceHandler>();
        builder.Services.AddBifrostHostProfile(HostProfile.Development);

        IServiceScopeFactory? hostScopes = null;
        var worker = new WorkerBindings(compiled.Worker, compiled.Digest)
            .Bind(validateJob, OrderFulfillmentCatalog.ValidateAndPrice.HandlerKey, async (ctx, req, ct) =>
            {
                var scopes = hostScopes ?? throw new InvalidOperationException("Worker started before the host was built.");
                await using var scope = scopes.CreateAsyncScope();
                var state = scope.ServiceProvider.GetRequiredService<InMemoryInspectorStateProvider>();
                state.RecordJobStarted("keyed-relaxed", ctx.Tenant, req.CustomerKey, PoolWorkClass.Batch);
                if (beforeBatchWork is not null && req.ItemCount > 10)
                {
                    await beforeBatchWork.WaitAsync(ct);
                }

                var handler = scope.ServiceProvider.GetRequiredService<ValidateAndPriceHandler>();
                var output = await handler.HandleAsync(req, ctx, ct);
                state.RecordJobCompleted("keyed-relaxed", ctx.Tenant, req.CustomerKey, succeeded: true);
                return output;
            })
            .Build();

        builder.Services.AddBifrostKeyedLocalExecution(
            compiled,
            worker,
            new Dictionary<string, LocalPoolLimits>(StringComparer.Ordinal)
            {
                [OrderFulfillmentCatalog.KeyedRelaxed.Key] = new()
                {
                    Pending = 64,
                    PendingPerTenant = 32,
                    Concurrency = 2,
                    InteractiveBoost = TimeSpan.FromSeconds(10),
                    TerminalHistoryCapacity = 64,
                    FairnessKey = new LocalFairnessKeyLimits { Pending = 16, Concurrency = 1 },
                },
            },
            [
                LocalFairnessBinding.Create(
                    OrderFulfillmentCatalog.KeyedRelaxed.Key,
                    OrderFulfillmentCatalog.FairnessRoute,
                    validateJob.Input,
                    OrderFulfillmentCatalog.SelectCustomerKey),
            ]);

        if (enableTestAuth)
        {
            builder.Services
                .AddAuthentication("Test")
                .AddScheme<AuthenticationSchemeOptions, TestOperatorAuthHandler>("Test", null);
            builder.Services
                .AddAuthorizationBuilder()
                .AddPolicy("OperatorsOnly", policy => policy.RequireRole("operator"));
        }

        builder.Services.AddBifrostInspector(compiled, configureInspector);

        var app = builder.Build();
        hostScopes = app.Services.GetRequiredService<IServiceScopeFactory>();

        if (enableTestAuth)
        {
            app.UseAuthentication();
            app.UseAuthorization();
        }

        app.MapBifrostInspector("/bifrost");
        await Bifrost.Tests.Shared.AsyncResourceStack.StartWebApplicationAsync(app);

        var address = new Uri(app.Urls.Single());
        return new RunningInspectorHost(app, address);
    }

    private sealed class RunningInspectorHost(WebApplication app, Uri baseAddress) : IAsyncDisposable
    {
        public WebApplication App { get; } = app;

        public Uri BaseAddress { get; } = baseAddress;

        public async ValueTask DisposeAsync()
        {
            await Bifrost.Tests.Shared.AsyncResourceStack.StopWebApplicationAsync(this.App);
            await this.App.DisposeAsync();
        }
    }

    private sealed class TestOperatorAuthHandler(
        IOptionsMonitor<AuthenticationSchemeOptions> options,
        ILoggerFactory logger,
        UrlEncoder encoder)
        : AuthenticationHandler<AuthenticationSchemeOptions>(options, logger, encoder)
    {
        protected override Task<AuthenticateResult> HandleAuthenticateAsync()
        {
            var header = this.Request.Headers.Authorization.ToString();
            if (!header.StartsWith("Test ", StringComparison.Ordinal))
            {
                return Task.FromResult(AuthenticateResult.NoResult());
            }

            var role = header["Test ".Length..].Trim();
            var claims = new List<Claim>
            {
                new(ClaimTypes.Name, role),
                new(ClaimTypes.Role, role),
            };
            if (role == "approver")
            {
                claims.Add(new Claim("grant", OrderFulfillmentCatalog.HighValueGrant));
            }

            var principal = new ClaimsPrincipal(new ClaimsIdentity(claims, "Test"));
            return Task.FromResult(AuthenticateResult.Success(new AuthenticationTicket(principal, "Test")));
        }
    }

    private sealed class FakeWorkflowInspectionSource(
        IReadOnlyList<WorkflowInspectedRun> runs,
        WorkflowInspectedPoolStore pools,
        WorkflowInspectedApproval approval) : IWorkflowInspectionSource
    {
        private WorkflowInspectedApproval current = approval;

        public ValueTask<IReadOnlyList<WorkflowInspectedRun>> ReadWorkflowRunsAsync(
            VersionedKey workflow,
            int maxRuns,
            CancellationToken cancellationToken = default) =>
            ValueTask.FromResult<IReadOnlyList<WorkflowInspectedRun>>(
                runs.Where(item => item.Workflow == workflow).Take(maxRuns).ToArray());

        public ValueTask<WorkflowInspectedPoolStore> ReadPoolStoreAsync(
            CancellationToken cancellationToken = default) =>
            ValueTask.FromResult(pools);

        public ValueTask<IReadOnlyList<WorkflowInspectedApproval>> ReadApprovalsAsync(
            bool includeResolved,
            int maxApprovals,
            CancellationToken cancellationToken = default) =>
            ValueTask.FromResult<IReadOnlyList<WorkflowInspectedApproval>>(
                includeResolved || this.current.Status == "Pending" ? [this.current] : []);

        public ValueTask<WorkflowInspectedApproval?> FindApprovalAsync(
            Guid cursorId,
            CancellationToken cancellationToken = default) =>
            ValueTask.FromResult(this.current.CursorId == cursorId ? this.current : null);

        public ValueTask<WorkflowInspectedApproval?> DecideApprovalAsync(
            Guid cursorId,
            Guid decisionId,
            string actor,
            bool approved,
            IReadOnlySet<string> grants,
            CancellationToken cancellationToken = default)
        {
            if (this.current.CursorId != cursorId)
            {
                return ValueTask.FromResult<WorkflowInspectedApproval?>(null);
            }

            if (this.current.Status == "Pending")
            {
                this.current = this.current with
                {
                    Status = approved ? "Approved" : "Rejected",
                    DecisionId = decisionId,
                    Actor = actor,
                    DecidedAt = DateTimeOffset.UtcNow,
                };
            }

            return ValueTask.FromResult<WorkflowInspectedApproval?>(this.current);
        }
    }
}
