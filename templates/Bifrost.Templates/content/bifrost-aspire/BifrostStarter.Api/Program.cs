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
builder.Services.AddSingleton<ConcurrentDictionary<Guid, byte>>();
builder.Services.AddBifrostHostProfile(HostProfile.Development);

IServiceScopeFactory? hostScopes = null;
var boundWorker = new WorkerBindings(compiled.Worker, compiled.Digest)
    .Bind(validateJob, OrderFulfillmentCatalog.ValidateAndPrice.HandlerKey, async (ctx, req, ct) =>
    {
        var factory = hostScopes ?? throw new InvalidOperationException("Host service scope factory is not initialized.");
        await using var scope = factory.CreateAsyncScope();
        var state = scope.ServiceProvider.GetRequiredService<InMemoryInspectorStateProvider>();
        scope.ServiceProvider.GetRequiredService<ConcurrentDictionary<Guid, byte>>().TryRemove(ctx.InvocationId, out _);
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
        FairnessKey = new LocalFairnessKeyLimits { Pending = 32, Concurrency = 1 },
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

if (app.Environment.IsDevelopment())
{
    app.MapPost("/demo/simulate-burst", async (IServiceProvider services, CancellationToken ct) =>
    {
        var outcome = await RunBurstSimulationAsync(services, validateJob, fulfillWorkflow, ct);
        return outcome.AdmissionFailure is null
            ? Results.Ok(outcome)
            : Results.Problem(outcome.Summary, statusCode: StatusCodes.Status503ServiceUnavailable);
    });
}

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

    var queued = services.GetRequiredService<ConcurrentDictionary<Guid, byte>>();
    var poolKey = OrderFulfillmentCatalog.KeyedRelaxed.Key;

    (LocalAdmissionOutcome Outcome, Task<PricedOrder>? Completion) Dispatch(
        string tenant, OrderRequest request, PoolWorkClass workClass, string keyPrefix)
    {
        var invocation = Guid.NewGuid();
        queued.TryAdd(invocation, 0);
        inspector.RecordJobQueued(poolKey, tenant, request.CustomerKey, workClass);

        void RemoveBeforeStart()
        {
            if (queued.TryRemove(invocation, out _))
            {
                inspector.RecordJobRemovedBeforeStart(poolKey, tenant, request.CustomerKey);
            }
        }

        async Task<PricedOrder> ObserveAsync(Task<PricedOrder> completion)
        {
            try
            {
                return await completion;
            }
            finally
            {
                RemoveBeforeStart();
            }
        }

        try
        {
            var admission = dispatcher.TryDispatch(
                job,
                new LocalDispatchRequest<OrderRequest>(
                    tenant, invocation, new OperationKey($"{keyPrefix}-{invocation:N}"), deadline, request, workClass),
                ct);
            if (admission.Ticket is { } ticket)
            {
                return (admission.Outcome, ObserveAsync(ticket.Completion));
            }

            RemoveBeforeStart();
            return (admission.Outcome, null);
        }
        catch
        {
            RemoveBeforeStart();
            throw;
        }
    }

    for (int i = 1; i <= 25; i++)
    {
        string customerKey = $"cust-batch-{(i % 3) + 1}";
        var req = new OrderRequest($"ord-a-{i:00}", customerKey, 120m + i, ItemCount: 25);
        if (Dispatch("tenant-a", req, PoolWorkClass.Batch, "batch").Completion is { } completion)
        {
            tasks.Add(ContinueRecordingAsync(completion, $"tenant-a:{req.OrderId}", completionOrder));
        }
    }

    for (int i = 1; i <= 3; i++)
    {
        string customerKey = $"cust-vip-{i}";
        var req = new OrderRequest($"ord-b-vip-{i}", customerKey, 340m * i, ItemCount: 2);
        if (Dispatch("tenant-b", req, PoolWorkClass.Interactive, "vip").Completion is { } completion)
        {
            tasks.Add(ContinueRecordingAsync(completion, $"tenant-b:{req.OrderId}", completionOrder));
        }
    }

    string runId = $"run-hv-{Guid.NewGuid():N}";
    var highValueReq = new OrderRequest($"ord-hv-{runId[^4..]}", "cust-enterprise", 11_500m, ItemCount: 4);
    var (outcome, pricing) = Dispatch("tenant-b", highValueReq, PoolWorkClass.Interactive, "hv");
    if (pricing is null)
    {
        await Task.WhenAll(tasks);
        return new BurstSimulationOutcome(
            $"The high-value order was not admitted ({outcome}).",
            null, null, -1, completionOrder.ToArray(), outcome.ToString());
    }

    tasks.Add(pricing);
    await Task.WhenAll(tasks);
    var pricedHighValue = await pricing;
    inspector.RecordWorkflowVisit(runId, workflow, "tenant-b", highValueReq.OrderId, "validate-and-price");
    inspector.RecordWorkflowVisit(runId, workflow, "tenant-b", highValueReq.OrderId, "route-by-value");
    var parked = inspector.ParkForApproval(
        runId: runId,
        workflow: workflow,
        nodeKey: "approve-high-value",
        tenant: "tenant-b",
        scope: highValueReq.OrderId,
        summary: $"Order {highValueReq.OrderId} priced at {pricedHighValue.Total:C} exceeds the $5,000.00 executive threshold.");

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
    string? ParkedApprovalId,
    string? ParkedRunId,
    int FirstTenantBCompletionIndex,
    IReadOnlyList<string> CompletionOrder,
    string? AdmissionFailure = null);
