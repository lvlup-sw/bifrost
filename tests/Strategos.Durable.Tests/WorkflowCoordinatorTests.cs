using System.Collections.Immutable;
using System.Security.Cryptography;
using System.Text;
using System.Text.Json;

using Marten;

using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;

using Npgsql;

using Strategos.Builders;
using Strategos.Durable.Allocation;
using Strategos.Durable.Workflow;
using Strategos.Execution;
using Strategos.Execution.Continuation;
using Strategos.Services;
using Strategos.Services.Compilation;

using Wolverine;
using Wolverine.Postgresql;

namespace Strategos.Durable.Tests;

[PostgresAllocatorTests.SkipIfNoAllocationDatabase]
public sealed class WorkflowCoordinatorTests
{
    private const string Schema = "durable.value";
    private const string Pool = "durable-test-pool";
    private const string ConnectionVariable = "STRATEGOS_ALLOCATION_TEST_CONN";

    [Test]
    public async Task EveryBoundaryRollsBackAndResumeStagesExactlyOneSuccessor()
    {
        await using var fixture = await Fixture.StartAsync();
        var run = fixture.NewRun();
        var inputs = Inputs(DateTimeOffset.UtcNow.AddMinutes(5));

        fixture.Fault.Cut(ExecutionTransaction.Request);
        await Assert.ThrowsAsync<FixtureFault>(() => fixture.Coordinator.StartAsync(run, Json(0), inputs));
        using (var documents = fixture.Documents.QuerySession())
        {
            await Assert.That(await documents.Query<WorkflowRunDocument>().CountAsync()).IsEqualTo(0);
        }

        await Assert.That(await fixture.CountIntentsAsync(run)).IsEqualTo(0L);
        var intent = (await fixture.Coordinator.StartAsync(run, Json(0), inputs))!;
        var retried = await fixture.Coordinator.StartAsync(run, Json(0), inputs);
        await Assert.That(retried?.InvocationId).IsEqualTo(intent.InvocationId);

        fixture.Fault.Cut(ExecutionTransaction.Admit);
        await Assert.ThrowsAsync<FixtureFault>(() => fixture.Dispatcher.AdmitAsync(new(intent.Address)));
        var unresolved = await fixture.ReadVisitAsync(intent.InvocationId);
        await Assert.That(unresolved!.Visit.WorkId).IsNull();
        await Assert.That(await fixture.FindReceiptAsync(intent)).IsNull();

        var receipt = (await fixture.Dispatcher.AdmitAsync(new(intent.Address))).Receipt!;
        await Assert.That((await fixture.ReadVisitAsync(intent.InvocationId))!.Visit.WorkId).IsEqualTo(receipt.WorkId);
        var lease = (await fixture.ClaimAsync(run.Tenant, receipt.WorkId))!;
        var result = new DurableTypedResult(Schema, Json(17));
        var outcome = new AllocationOutcome(AllocationOutcomeKind.Succeeded);
        await Assert.ThrowsAsync<ArgumentException>(() => fixture.Writer.CompleteAsync(intent.Address, receipt.WorkId, lease.LeaseId, outcome));

        fixture.Fault.Cut(ExecutionTransaction.Outcome);
        await Assert.ThrowsAsync<FixtureFault>(() => fixture.Writer.CompleteAsync(intent.Address, receipt.WorkId, lease.LeaseId, outcome, result));
        await Assert.That(await fixture.FindOutcomeAsync(run.Tenant, receipt.WorkId, 1)).IsNull();
        using (var documents = fixture.Documents.QuerySession())
        {
            await Assert.That(await documents.Query<WorkflowResultDocument>().CountAsync()).IsEqualTo(0);
        }

        var committed = await fixture.Writer.CompleteAsync(intent.Address, receipt.WorkId, lease.LeaseId, outcome, result);
        var notice = new OutcomeNotification(intent.Address, receipt.WorkId, committed.Receipt!.Revision);
        await Assert.That(committed.Status).IsEqualTo(OutcomeStatus.Applied);
        fixture.Fault.Cut(ExecutionTransaction.Resume);
        await Assert.ThrowsAsync<FixtureFault>(() => fixture.Coordinator.ResumeAsync(notice));
        await Assert.That((await fixture.ReadVisitAsync(intent.InvocationId))!.Visit.LastOutcomeRevision).IsEqualTo(0);
        await Assert.That(await fixture.CountIntentsAsync(run)).IsEqualTo(1L);

        var resumed = await fixture.Coordinator.ResumeAsync(notice);
        await Assert.That(resumed.Disposition).IsEqualTo(ContinuationDisposition.Selected);
        var next = resumed.Mutation!.NextIntent!;
        await Assert.That(next.InvocationId).IsNotEqualTo(intent.InvocationId);
        using var body = JsonDocument.Parse(next.InputBytes.AsMemory());
        await Assert.That(body.RootElement.GetInt32()).IsEqualTo(17);
        await Assert.That(await fixture.CountIntentsAsync(run)).IsEqualTo(2L);
        await Assert.That((await fixture.Coordinator.ResumeAsync(notice)).Disposition).IsEqualTo(ContinuationDisposition.Ignored);
        await Assert.That(await fixture.CountIntentsAsync(run)).IsEqualTo(2L);
    }

    [Test]
    public async Task DurableInboxRoutesAdmissionAndOutcomeToRegisteredHandlers()
    {
        await using var fixture = await Fixture.StartAsync(listen: true);
        var run = fixture.NewRun();
        var intent = (await fixture.Coordinator.StartAsync(run, Json(0), Inputs(DateTimeOffset.UtcNow.AddMinutes(5))))!;
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(15));
        Guid originalWork = await fixture.WaitForAsync(async () => (await fixture.ReadVisitAsync(intent.InvocationId))?.Visit.WorkId, timeout.Token);
        var lease = (await fixture.ClaimAsync(run.Tenant, originalWork))!;
        var update = await fixture.Writer.CompleteAsync(intent.Address, originalWork, lease.LeaseId,
            new(AllocationOutcomeKind.Succeeded), new(Schema, Json(41)));
        await Assert.That(update.Status).IsEqualTo(OutcomeStatus.Applied);

        Guid successor = await fixture.WaitForAsync(async () => await fixture.CountIntentsAsync(run) == 2
            ? (await fixture.ReadRunAsync(run))?.CurrentInvocation : null, timeout.Token);
        await Assert.That(successor).IsNotEqualTo(intent.InvocationId);
        await Assert.That((await fixture.ReadVisitAsync(intent.InvocationId))!.Visit.LastOutcomeRevision).IsEqualTo(1);
        var linked = await fixture.WaitForAsync(async () => (await fixture.ReadVisitAsync(successor))?.Visit.WorkId, timeout.Token);
        await Assert.That(linked).IsNotEqualTo(originalWork);
    }

    [Test]
    public async Task FullPoolDefersAndAnExpiredIntentOpensAVisitCase()
    {
        await using var fixture = await Fixture.StartAsync();
        var first = (await fixture.Coordinator.StartAsync(fixture.NewRun(), Json(0), Inputs(DateTimeOffset.UtcNow.AddMinutes(5))))!;
        await Assert.That((await fixture.Dispatcher.AdmitAsync(new(first.Address))).Status).IsEqualTo(AdmissionStatus.Accepted);

        var waiting = (await fixture.Coordinator.StartAsync(fixture.NewRun(), Json(1), Inputs(DateTimeOffset.UtcNow.AddMinutes(5))))!;
        await Assert.That((await fixture.Dispatcher.AdmitAsync(new(waiting.Address))).Status).IsEqualTo(AdmissionStatus.Full);
        var wakeAt = (await fixture.ReadVisitAsync(waiting.InvocationId))!.WakeAt;
        await Assert.That(wakeAt.HasValue).IsTrue();
        await Assert.That((await fixture.Dispatcher.AdmitAsync(new(waiting.Address))).Status).IsEqualTo(AdmissionStatus.Full);
        await Assert.That((await fixture.ReadVisitAsync(waiting.InvocationId))!.WakeAt).IsEqualTo(wakeAt);
        await Assert.That(await fixture.FindReceiptAsync(waiting)).IsNull();

        var expired = (await fixture.Coordinator.StartAsync(fixture.NewRun(), Json(2), Inputs(DateTimeOffset.UtcNow.AddMinutes(-10))))!;
        await Assert.That((await fixture.Dispatcher.AdmitAsync(new(expired.Address))).Status).IsEqualTo(AdmissionStatus.Expired);
        var visit = (await fixture.ReadVisitAsync(expired.InvocationId))!.Visit;
        await Assert.That(visit.Phase).IsEqualTo(DispatchPhase.AwaitingReview);
        await Assert.That(visit.WorkId).IsNull();
        using var documents = fixture.Documents.QuerySession();
        var review = await documents.Query<WorkflowReconciliationDocument>().SingleAsync();
        await Assert.That(review.Address).IsEqualTo(expired.Address);
        await Assert.That(review.Revision).IsEqualTo(0);
    }

    [Test]
    public async Task ReviewSuspendsWithoutSelectingItsCurrentCursorAndLaterSettlesTheSameVisit()
    {
        await using var fixture = await Fixture.StartAsync();
        var run = fixture.NewRun();
        var intent = (await fixture.Coordinator.StartAsync(run, Json(0), Inputs(DateTimeOffset.UtcNow.AddMinutes(5))))!;
        var receipt = (await fixture.Dispatcher.AdmitAsync(new(intent.Address))).Receipt!;
        var lease = (await fixture.ClaimAsync(run.Tenant, receipt.WorkId))!;
        var review = await fixture.Writer.CompleteAsync(intent.Address, receipt.WorkId, lease.LeaseId,
            new(AllocationOutcomeKind.ReviewRequired, Reason: "operator confirmation required"));
        var suspended = await fixture.Coordinator.ResumeAsync(new(intent.Address, receipt.WorkId, review.Receipt!.Revision));
        await Assert.That(suspended.Mutation!.After.Phase).IsEqualTo(DispatchPhase.AwaitingReview);
        await Assert.That(suspended.Mutation.NextNode).IsNull();
        await Assert.That(suspended.Mutation.NextCursorId).IsNull();
        await Assert.That((await fixture.ReadRunAsync(run))!.CurrentInvocation).IsEqualTo(intent.InvocationId);
        await Assert.That(await fixture.CountIntentsAsync(run)).IsEqualTo(1L);

        var approved = await fixture.Writer.DecideAsync(intent.Address, receipt.WorkId,
            new(Guid.NewGuid(), review.Receipt.Revision, "operator", "reviewed", new(AllocationOutcomeKind.Succeeded)),
            new(Schema, Json(14)));
        await Assert.That(approved.Status).IsEqualTo(OutcomeStatus.Applied);

        var resumed = await fixture.Coordinator.ResumeAsync(new(intent.Address, receipt.WorkId, approved.Receipt!.Revision));
        await Assert.That(resumed.Mutation!.NextIntent!.InvocationId).IsNotEqualTo(intent.InvocationId);
        await Assert.That(await fixture.CountIntentsAsync(run)).IsEqualTo(2L);
    }

    private static WorkflowActivationInputs Inputs(DateTimeOffset deadline) =>
        WorkflowActivationInputs.Capture(DateTimeOffset.UtcNow, JsonSerializer.SerializeToElement(deadline));

    private static JsonElement Json(int input) => JsonSerializer.SerializeToElement(input);

    private static CompiledService Compile()
    {
        var definition = Service.Create("durable-proof");
        var number = new Schema<int>(Schema);
        var pool = definition.Pool("logical");
        var job = definition.Job("execute", 1, number, number).In(pool).Handler("durable.execute");
        definition.Workflow("flow", 1, number)
            .Dispatch("first", job, dispatch => dispatch.Request("durable.request", Project).Deadline("durable.deadline", Deadline)
                .OnSuccess("durable.reduce", Reduce, "second"))
            .Dispatch("second", job, dispatch => dispatch.Request("durable.request", Project).Deadline("durable.deadline", Deadline)
                .OnSuccess("durable.reduce", Reduce, "done"))
            .End("done");
        return ServiceCompiler.Compile(definition.Build()).Service!;
    }

    private static int Project(int state) => state;

    private static DateTimeOffset Deadline(int _) => DateTimeOffset.UnixEpoch;

    private static int Reduce(int _, int result) => result;

    private static string Digest(string name) => Convert.ToHexStringLower(SHA256.HashData(Encoding.UTF8.GetBytes(name)));

    private sealed class Fixture(IHost host, AsyncServiceScope scope, NpgsqlDataSource inspector, string digest, string pool, FaultObserver fault)
        : IAsyncDisposable
    {
        public DurableCoordinator Coordinator => scope.ServiceProvider.GetRequiredService<DurableCoordinator>();

        public DurableDispatcher Dispatcher => scope.ServiceProvider.GetRequiredService<DurableDispatcher>();

        public DurableOutcomeWriter Writer => scope.ServiceProvider.GetRequiredService<DurableOutcomeWriter>();

        public IDocumentStore Documents => host.Services.GetRequiredService<IDocumentStore>();

        public FaultObserver Fault { get; } = fault;

        public WorkflowRunIdentity NewRun() => new("tenant-test", Guid.NewGuid().ToString("N"), 1, new("flow", 1), digest);

        public async Task<WorkflowVisitDocument?> ReadVisitAsync(Guid invocation)
        {
            using var documents = this.Documents.QuerySession();
            return await documents.LoadAsync<WorkflowVisitDocument>(invocation);
        }

        public async Task<WorkflowRunDocument?> ReadRunAsync(WorkflowRunIdentity run)
        {
            using var documents = this.Documents.QuerySession();
            string scopeId = run.Scope;
            return await documents.Query<WorkflowRunDocument>().Where(item => item.Run.Scope == scopeId).SingleOrDefaultAsync();
        }

        public Task<AllocationReceipt?> FindReceiptAsync(DispatchIntent intent) => this.ReadAllocationAsync(
            (owner, tx) => owner.FindReceiptAsync(tx, intent.Run.Tenant, intent.Run.Scope, pool, intent.OperationKey));

        public Task<AllocationOutcomeReceipt?> FindOutcomeAsync(string tenant, Guid work, long revision) =>
            this.ReadAllocationAsync((owner, tx) => owner.FindOutcomeAsync(tx, tenant, work, revision));

        public Task<AllocationLease?> ClaimAsync(string tenant, Guid work) =>
            this.ReadAllocationAsync((owner, tx) => owner.ClaimAsync(tx, tenant, work, TimeSpan.FromMinutes(1)));

        public async Task<long> CountIntentsAsync(WorkflowRunIdentity run)
        {
            await using var connection = await inspector.OpenConnectionAsync();
            await using var command = new NpgsqlCommand(
                "SELECT count(*) FROM strategos_allocation.intent WHERE tenant = $1 AND scope = $2", connection);
            command.Parameters.AddWithValue(run.Tenant);
            command.Parameters.AddWithValue(run.Scope);
            return (long)(await command.ExecuteScalarAsync())!;
        }

        public async Task<Guid> WaitForAsync(Func<Task<Guid?>> load, CancellationToken cancellationToken)
        {
            while (true)
            {
                if (await load() is { } id)
                {
                    return id;
                }

                await Task.Delay(50, cancellationToken);
            }
        }

        public static async Task<Fixture> StartAsync(bool listen = false)
        {
            string connection = Environment.GetEnvironmentVariable(ConnectionVariable)!;
            string schema = "p" + Guid.NewGuid().ToString("N");
            string pool = Pool + schema;
            var compiled = Compile();
            var bindings = new FixtureBindings(compiled.Coordinator);
            var worker = compiled.Worker.Jobs.Single();
            var activation = ActivationManifest.Create(compiled.Coordinator, compiled.Worker, bindings.ArtifactDigest,
                bindings.Bindings, bindings.Readers,
                [new ActivatedJobExecutable(worker.Key, worker.Handler.Id, Digest("worker"), Digest("handler"), Digest("input"), Digest(Schema))],
                JsonSerializer.SerializeToElement(new { }));
            var catalog = new WorkflowActivationCatalog(new WorkflowActivation(activation, compiled.Coordinator, bindings));
            var fault = new FaultObserver();
            var host = Host.CreateDefaultBuilder().ConfigureLogging(logging => logging.ClearProviders()).UseWolverine(options =>
            {
                options.Services.AddSingleton<ITransactionObserver>(fault);
                options.Services.AddSingleton<IDurableResultReader>(bindings);
                options.Services.AddSingleton(catalog);
                options.Services.AddSingleton(new DurableDispatchRoutes([new(compiled.Digest, worker.Key, pool, new(1, 1))]));
                if (listen)
                {
                    options.UseStrategosDurableWorkflow(
                        connection, schema + "doc", schema + "msg", schema + "queue",
                        Check(RoleArtifacts.Requirements(compiled.Coordinator)),
                        Check(RoleArtifacts.Requirements(compiled.Dispatcher)),
                        Check(RoleArtifacts.Requirements(compiled.Worker)));
                }
                else
                {
                    options.UseStrategosWorkflowPostgresql(connection, schema + "doc", schema + "msg", schema + "queue",
                        DurableWorkflowDocuments.Configure);
                    options.Services.AddScoped<DurableCoordinator>();
                    options.Services.AddScoped<DurableDispatcher>();
                    options.Services.AddScoped<DurableOutcomeWriter>();
                    options.Discovery.DisableConventionalDiscovery();
                    options.PublishMessage<DurableAdmissionMessage>().ToPostgresqlQueue("admit").UseDurableOutbox();
                    options.PublishMessage<DurableOutcomeMessage>().ToPostgresqlQueue("outcome").UseDurableOutbox();
                }
            }).Build();

            try
            {
                await host.Services.MigrateStrategosWorkflowStorageAsync();
                await host.StartAsync();
                return new Fixture(host, host.Services.CreateAsyncScope(), NpgsqlDataSource.Create(connection), compiled.Digest, pool, fault);
            }
            catch
            {
                host.Dispose();
                throw;
            }
        }

        private static HostActivationCheck Check(RoleRequirements requirements) =>
            new(requirements, new HostRegistration(HostExecutionMode.Durable, requirements.Bindings, requirements.SchemaIds,
                requirements.Header.RequiredCapabilities, requirements.Resources), requirements.Header.Role,
                requirements.Header.GraphDigest, HostConfigurationSource.CSharp("WorkflowCoordinatorTests.cs", 1));

        public async ValueTask DisposeAsync()
        {
            await scope.DisposeAsync();
            await host.StopAsync();
            host.Dispose();
            await inspector.DisposeAsync();
        }

        private async Task<T> ReadAllocationAsync<T>(Func<PostgresAllocator, NpgsqlTransaction, Task<T>> action)
        {
            await using var connection = await inspector.OpenConnectionAsync();
            await using var tx = await connection.BeginTransactionAsync();
            var data = await action(new PostgresAllocator(), tx);
            await tx.CommitAsync();
            return data;
        }
    }

    private sealed class FixtureBindings(CoordinatorManifest coordinator) : IActivatedContinuationBindings, IDurableResultReader
    {
        public string ArtifactDigest { get; } = Digest("coordinator");

        public ImmutableArray<ActivationComponent> Bindings { get; } =
            [.. RoleArtifacts.Requirements(coordinator).Bindings.Select(binding => new ActivationComponent(binding.Id, Digest(binding.Id)))];

        public ImmutableArray<ActivationComponent> Readers { get; } =
            [.. RoleArtifacts.Requirements(coordinator).SchemaIds.Select(schema => new ActivationComponent(schema, Digest(schema)))];

        public JsonElement Invoke(BindingReference binding, ImmutableArray<JsonElement> args, WorkflowActivationContext context) =>
            binding.Id switch
            {
                "durable.request" => args[0],
                "durable.reduce" => args[1],
                "durable.deadline" => context.Facts,
                _ => throw new InvalidOperationException($"Unknown fixture binding {binding.Id}."),
            };

        public bool Accepts(string schema, string readerDigest, JsonElement result) =>
            schema == Schema && readerDigest == Digest(Schema) && result.TryGetInt32(out _);
    }

    private sealed class FaultObserver : ITransactionObserver
    {
        private ExecutionTransaction? cut;

        public void Cut(ExecutionTransaction transaction) => this.cut = transaction;

        public ValueTask ReachAsync(TransactionCheckpoint checkpoint, CancellationToken cancellationToken = default)
        {
            if (checkpoint.Transaction == this.cut && checkpoint.Moment == TransactionMoment.BeforeCommit)
            {
                this.cut = null;
                throw new FixtureFault();
            }

            return ValueTask.CompletedTask;
        }
    }

    private sealed class FixtureFault : InvalidOperationException;
}
