using System.Collections.Concurrent;
using Bifrost.Execution;
using Bifrost.Inspector;
using Bifrost.Services;
using Bifrost.Services.Compilation;
using BifrostStarter.Catalog;
using BifrostStarter.Worker;

var builder = WebApplication.CreateBuilder(args);

var compiled = OrderFulfillmentCatalog.CompiledService;
var validateJob = OrderFulfillmentCatalog.ValidateAndPrice.ToTypedJob();
var fulfillWorkflow = new VersionedKey(FulfillOrder.WorkflowId, 1);

builder.Services.AddScoped<ValidateAndPriceHandler>();
builder.Services.AddBifrostHostProfile(HostProfile.Development);

IServiceScopeFactory? hostScopes = null;
var boundWorker = new WorkerBindings(compiled.Worker, compiled.Digest)
    .Bind(validateJob, OrderFulfillmentCatalog.ValidateAndPrice.HandlerKey, async (ctx, req, ct) =>
    {
        var factory = hostScopes ?? throw new InvalidOperationException("Host service scope factory is not initialized.");
        await using var scope = factory.CreateAsyncScope();
        var state = scope.ServiceProvider.GetRequiredService<InMemoryInspectorStateProvider>();
        state.RecordJobStarted(
            OrderFulfillmentCatalog.KeyedRelaxed.Key,
            ctx.Tenant,
            req.CustomerKey,
            req.ItemCount > 10 ? PoolWorkClass.Batch : PoolWorkClass.Interactive);

        try
        {
            var handler = scope.ServiceProvider.GetRequiredService<ValidateAndPriceHandler>();
            var priced = await handler.HandleAsync(req, ctx, ct);
            state.RecordJobCompleted(OrderFulfillmentCatalog.KeyedRelaxed.Key, ctx.Tenant, req.CustomerKey, succeeded: true);
            return priced;
        }
        catch
        {
            state.RecordJobCompleted(OrderFulfillmentCatalog.KeyedRelaxed.Key, ctx.Tenant, req.CustomerKey, succeeded: false);
            throw;
        }
    })
    .Build();

var poolLimits = new Dictionary<string, LocalPoolLimits>(StringComparer.Ordinal)
{
    [OrderFulfillmentCatalog.KeyedRelaxed.Key] = new(
        Pending: 128,
        PendingPerTenant: 64,
        Concurrency: 2,
        InteractiveBoost: TimeSpan.FromSeconds(15))
    {
        TerminalHistoryCapacity = 256,
        FairnessKey = new LocalFairnessKeyLimits(Pending: 32, Concurrency: 1),
    },
};

builder.Services.AddBifrostKeyedLocalExecution(
    compiled,
    boundWorker,
    poolLimits,
    [
        LocalFairnessBinding.Create(
            OrderFulfillmentCatalog.KeyedRelaxed.Key,
            OrderFulfillmentCatalog.FairnessRoute,
            validateJob.Input,
            OrderFulfillmentCatalog.SelectCustomerKey),
    ]);

builder.Services.AddBifrostInspector(compiled, options =>
{
    options.Title = "Order Fulfillment · Bifrost Inspector";
    options.BurstProbeHandler = async (services, ct) =>
    {
        var result = await RunBurstSimulationAsync(services, validateJob, fulfillWorkflow, ct);
        return result.Summary;
    };
});

var app = builder.Build();
hostScopes = app.Services.GetRequiredService<IServiceScopeFactory>();

app.MapGet("/", () => Results.Redirect("/bifrost"));
app.MapBifrostInspector("/bifrost");

app.MapPost("/demo/simulate-burst", async (IServiceProvider services, CancellationToken ct) =>
{
    var outcome = await RunBurstSimulationAsync(services, validateJob, fulfillWorkflow, ct);
    return Results.Ok(outcome);
});

await app.RunAsync();

static async Task<BurstSimulationOutcome> RunBurstSimulationAsync(
    IServiceProvider services,
    TypedJob<OrderRequest, PricedOrder> job,
    VersionedKey workflow,
    CancellationToken ct)
{
    var dispatcher = services.GetRequiredService<LocalDispatcher>();
    var inspector = services.GetRequiredService<InMemoryInspectorStateProvider>();
    var completionOrder = new ConcurrentQueue<string>();
    var tasks = new List<Task>(30);
    var deadline = DateTimeOffset.UtcNow.AddMinutes(2);

    // 1. Enqueue a 25-job batch backlog for tenant-a across 3 fairness keys.
    for (int i = 1; i <= 25; i++)
    {
        string customerKey = $"cust-batch-{(i % 3) + 1}";
        var req = new OrderRequest($"ord-a-{i:00}", customerKey, 120m + i, ItemCount: 25);
        inspector.RecordJobQueued(OrderFulfillmentCatalog.KeyedRelaxed.Key, "tenant-a", customerKey, PoolWorkClass.Batch);

        var invocation = Guid.NewGuid();
        var admission = dispatcher.TryDispatch(
            job,
            new LocalDispatchRequest<OrderRequest>(
                "tenant-a",
                invocation,
                new OperationKey($"batch-{invocation:N}"),
                deadline,
                req,
                PoolWorkClass.Batch),
            ct);

        if (admission.Ticket is { } ticket)
        {
            tasks.Add(ContinueRecordingAsync(ticket.Completion, $"tenant-a:{req.OrderId}", completionOrder));
        }
    }

    // 2. Submit interactive tenant-b turns that leapfrog tenant-a's queued batch backlog!
    for (int i = 1; i <= 3; i++)
    {
        string customerKey = $"cust-vip-{i}";
        var req = new OrderRequest($"ord-b-vip-{i}", customerKey, 340m * i, ItemCount: 2);
        inspector.RecordJobQueued(OrderFulfillmentCatalog.KeyedRelaxed.Key, "tenant-b", customerKey, PoolWorkClass.Interactive);

        var invocation = Guid.NewGuid();
        var admission = dispatcher.TryDispatch(
            job,
            new LocalDispatchRequest<OrderRequest>(
                "tenant-b",
                invocation,
                new OperationKey($"vip-{invocation:N}"),
                deadline,
                req,
                PoolWorkClass.Interactive),
            ct);

        if (admission.Ticket is { } ticket)
        {
            tasks.Add(ContinueRecordingAsync(ticket.Completion, $"tenant-b:{req.OrderId}", completionOrder));
        }
    }

    // 3. Price and park a high-value enterprise order at the ApproveHighValue workflow gate!
    string runId = $"run-hv-{Guid.NewGuid().ToString("N")[..8]}";
    var highValueReq = new OrderRequest($"ord-hv-{runId[^4..]}", "cust-enterprise", 11_500m, ItemCount: 4);
    inspector.RecordWorkflowVisit(runId, workflow, "tenant-b", highValueReq.OrderId, "validate-and-price");
    inspector.RecordJobQueued(OrderFulfillmentCatalog.KeyedRelaxed.Key, "tenant-b", highValueReq.CustomerKey, PoolWorkClass.Interactive);

    var hvInvocation = Guid.NewGuid();
    var hvAdmission = dispatcher.TryDispatch(
        job,
        new LocalDispatchRequest<OrderRequest>(
            "tenant-b",
            hvInvocation,
            new OperationKey($"hv-{hvInvocation:N}"),
            deadline,
            highValueReq,
            PoolWorkClass.Interactive),
        ct);

    PricedOrder? pricedHighValue = null;
    if (hvAdmission.Ticket is { } hvTicket)
    {
        pricedHighValue = await hvTicket.Completion.WaitAsync(ct);
    }

    inspector.RecordWorkflowVisit(runId, workflow, "tenant-b", highValueReq.OrderId, "route-by-value");
    var parked = inspector.ParkForApproval(
        runId: runId,
        workflow: workflow,
        nodeKey: "approve-high-value",
        tenant: "tenant-b",
        scope: highValueReq.OrderId,
        summary: $"Order {highValueReq.OrderId} priced at {pricedHighValue?.Total ?? 12_448.75m:C} exceeds the $5,000.00 executive threshold.");

    await Task.WhenAll(tasks);
    var ordered = completionOrder.ToArray();
    int firstTenantBIndex = Array.FindIndex(ordered, item => item.StartsWith("tenant-b:", StringComparison.Ordinal));

    string summary =
        $"Dispatched 25 batch jobs for tenant-a + 3 interactive VIP turns for tenant-b (first tenant-b completion at position #{firstTenantBIndex + 1} of {ordered.Length}) and parked high-value run '{runId}' at 'approve-high-value' ({parked.ApprovalId}).";

    return new BurstSimulationOutcome(
        Summary: summary,
        ParkedApprovalId: parked.ApprovalId,
        ParkedRunId: runId,
        FirstTenantBCompletionIndex: firstTenantBIndex,
        CompletionOrder: ordered);
}

static async Task ContinueRecordingAsync(
    Task<PricedOrder> completion,
    string tag,
    ConcurrentQueue<string> log)
{
    await completion;
    log.Enqueue(tag);
}

/// <summary>Structured summary returned by <c>POST /demo/simulate-burst</c>.</summary>
public sealed record BurstSimulationOutcome(
    string Summary,
    string ParkedApprovalId,
    string ParkedRunId,
    int FirstTenantBCompletionIndex,
    IReadOnlyList<string> CompletionOrder);
