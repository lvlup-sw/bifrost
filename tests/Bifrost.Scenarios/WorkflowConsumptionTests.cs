using System.Security.Cryptography;
using System.Text.Json;
using System.Text.Json.Serialization;
using Bifrost.Contracts;
using Bifrost.Durable.Workflow;
using Bifrost.Durable.Workflow.Supervisor;
using Bifrost.Execution;
using Bifrost.Execution.Continuation;
using Bifrost.Postgres;
using Bifrost.Scenarios.GettingStarted.Collections;
using Bifrost.Services;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Npgsql;
using TUnit.Core;
using Wolverine;

namespace Bifrost.Scenarios;

public sealed class WorkflowConsumptionTests
{
    private const string Database = "BIFROST_ALLOCATION_TEST_CONN";

    [Test]
    [RequiresPostgres]
    public async Task BothTransactionModesResumeInAFreshHost()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromMinutes(2));
        var ct = timeout.Token;
        string tenant = "t" + Guid.NewGuid().ToString("N");
        await using var source = BifrostNpgsqlDataSourceDefaults.CreatePooled(Environment.GetEnvironmentVariable(Database) ?? throw new InvalidOperationException("Expected non-null value."));
        var first = new Invoice("INV-1");
        var second = new Invoice("INV-2");
        WorkflowRunId automatic;
        WorkflowRunId staged;
        using (var host = CreateHost(source, tenant))
        {
            await host.Services.MigrateBifrostWorkflowStorageAsync();
            await host.StartAsync(ct);
            await using var scope = host.Services.CreateAsyncScope();
            var workflows = scope.ServiceProvider.GetRequiredService<IWorkflowRunClient>();
            automatic = await WorkflowConsumption.StartAsync(workflows, first, ct);
            await using var connectionScope = await WorkflowConnectionScope.OpenAsync(source, ct);
            var connection = connectionScope.Connection;
            await using var create = new NpgsqlCommand("CREATE TEMP TABLE invoices (id text PRIMARY KEY, run_id text NOT NULL)", connection);
            await create.ExecuteNonQueryAsync(ct);
            var client = scope.ServiceProvider.GetRequiredService<DurableWorkflowClient>();
            var saved = await WorkflowConsumption.SaveAndStartAsync(client, connection, second, ct);
            await using var query = new NpgsqlCommand("SELECT run_id FROM invoices WHERE id = $1", connection);
            PgParamBuilder.For(query.Parameters).Text(second.Id);
            staged = new WorkflowRunId((string)((await query.ExecuteScalarAsync(ct)) ?? throw new InvalidOperationException("Expected non-null value.")));
            await Assert.That(staged).IsEqualTo(saved);
            await host.StopAsync(ct);
        }

        using var restarted = CreateHost(source, tenant);
        await restarted.StartAsync(ct);
        await using var next = restarted.Services.CreateAsyncScope();
        var reconnected = next.ServiceProvider.GetRequiredService<IWorkflowRunClient>();
        foreach (var (invoice, id) in new[] { (first, automatic), (second, staged) })
        {
            var payment = new Payment("paid-" + invoice.Id);
            var updates = new List<WorkflowUpdate>();
            var snapshot = await WorkflowConsumption.RecordPaymentAsync(reconnected, id, payment, updates.Add, ct);
            var expected = invoice with { PaidBy = payment.Reference };
            await Assert.That(snapshot.State).IsEqualTo(expected);
            await Assert.That(snapshot.Completion).IsEqualTo(new WorkflowCompletion<Invoice>.Succeeded(expected));
            await Assert.That(updates.First().Kind).IsEqualTo("WorkflowStarted");
            await Assert.That(updates.Any(update => update.Kind == "SignalConsumed")).IsTrue();
            await Assert.That(updates.All(update => update.Cursor.RunId == id)).IsTrue();
        }

        await restarted.StopAsync(ct);
    }

    private static IHost CreateHost(NpgsqlDataSource source, string tenant)
    {
        var service = Payments.CompiledService;
        var digest = Convert.ToHexStringLower(SHA256.HashData(File.ReadAllBytes(typeof(Payments).Assembly.Location)));
        var deployment = new WorkflowDeployment
        {
            Bindings = new PaymentsContinuationBindings(PaymentsJson.Default.Options).Activate(service.Coordinator, digest),
            Workers = [],
            Settings = JsonSerializer.SerializeToElement(new { }),
            Capabilities = [],
        };
        var schemas = new DurableWorkflowSchemas { Documents = tenant + "doc", Messages = tenant + "msg", Queues = tenant + "q" };
        var limits = new SupervisorLimits
        {
            Budget = tenant, CpuSlots = 1, ProviderPermits = 1, SpendLimit = 1, LaunchSpend = 1, WaitSlots = 1,
            ExternalWait = TimeSpan.FromSeconds(10), HeartbeatLease = TimeSpan.FromMinutes(1), ExecutionTimeout = TimeSpan.FromMinutes(1),
        };
        return Host.CreateDefaultBuilder().ConfigureLogging(logging => logging.ClearProviders()).UseWolverine(options =>
        {
            options.Services.AddScoped(_ => new RemoteJobPrincipal { TenantId = tenant, ActorId = "collector" });
            options.Services.AddSingleton<IDurableWorkflowStartPolicy, InvoiceAccess>();
            options.Services.AddSingleton<IDurableResultReader, NoJobs>();
            options.Services.AddSingleton<IWorkerEffectReconciler, NoJobs>();
            options.Services.AddWorkflowHistory();
            options.Services.AddBifrost(service, PaymentsJson.Default)
                .UsePostgres(options, source, schemas)
                .AddAllRoles<InvoiceAccess>(deployment, new DurableDispatchRoutes([service.Dispatcher], []),
                    limits, new() { Interval = TimeSpan.FromSeconds(1), MaxOwned = 1, ScanBatch = 1 });
        }).Build();
    }

    private sealed class InvoiceAccess : IDurableWorkflowStartPolicy, IWorkflowRunAccess
    {
        public ValueTask<DurableWorkflowStartGrant> AuthorizeAsync(RemoteJobPrincipal principal, string service, VersionedKey workflow,
            string stateSchema, JsonElement initialState, string deliveryKey, CancellationToken cancellationToken) =>
            ValueTask.FromResult(new DurableWorkflowStartGrant(
                principal.ActorId == "collector" && service == "payments" && workflow.Name == "collect" &&
                initialState.Deserialize(PaymentsJson.Default.Invoice) is { PaidBy: null } invoice && invoice.Id == deliveryKey
                    ? JobStartAccess.Allowed : JobStartAccess.Forbidden, JsonSerializer.SerializeToElement(new { })));

        public ValueTask<bool> AuthorizeAsync(RemoteJobPrincipal principal, WorkflowRunIdentity run,
            WorkflowRunOperation operation, CancellationToken cancellationToken) =>
            ValueTask.FromResult(principal.TenantId == run.Tenant && principal.ActorId == "collector" &&
                operation is WorkflowRunOperation.Connect or WorkflowRunOperation.Read or WorkflowRunOperation.Observe or WorkflowRunOperation.Signal);
    }

    private sealed class NoJobs : IDurableResultReader, IWorkerEffectReconciler
    {
        public bool Accepts(string schema, string readerDigest, JsonElement result) => false;

        public ValueTask<WorkerEffectDecision> ReconcileAsync(WorkflowTransactionContext context, SupervisedClaim claim,
            IsolatedWorkerRequest request, CancellationToken cancellationToken) =>
            throw new InvalidOperationException("The payment workflow has no worker jobs.");
    }

    internal sealed class RequiresPostgresAttribute() : SkipAttribute("Set BIFROST_ALLOCATION_TEST_CONN to a disposable PostgreSQL database")
    {
        public override Task<bool> ShouldSkip(TestRegisteredContext context) =>
            Task.FromResult(string.IsNullOrWhiteSpace(Environment.GetEnvironmentVariable(Database)));
    }
}

[JsonSerializable(typeof(Invoice))]
[JsonSerializable(typeof(Payment))]
internal partial class PaymentsJson : JsonSerializerContext;
