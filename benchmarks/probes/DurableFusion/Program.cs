using System.Buffers.Binary;
using System.Collections.Concurrent;
using System.Collections.Immutable;
using System.Diagnostics;
using System.Globalization;
using System.Linq.Expressions;
using System.Net.Sockets;
using System.Reflection;
using System.Security.Cryptography;
using System.Text;
using System.Text.Json;

using Bifrost.Buffers;
using Bifrost.Contracts;

using Bifrost.Postgres;
using JasperFx.CodeGeneration;

using Marten;

using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;

using Npgsql;

using NSubstitute;

using Bifrost.Builders;
using Bifrost.Durable.Allocation;
using Bifrost.Durable.Workflow;
using Bifrost.Execution;
using Bifrost.Execution.Continuation;
using Bifrost.Services;
using Bifrost.Services.Compilation;

using Wolverine;

namespace Bifrost.Durable.Benchmarks;

/// <summary>Deterministic Release benchmark suite for Track 1 Durable Step Fusion, NpgsqlBatch, UTF-8 Spine, and LISTEN/NOTIFY Wake.</summary>
public static class Program
{
    private const string Tenant = "tenant-fusion";
    private const string Pool = "pool-fusion";
    private const string SchemaName = "fusion.value.v1";

    /// <summary>Runs the deterministic benchmark suite and prints Markdown tables.</summary>
    public static async Task<int> Main(string[] args)
    {
        CultureInfo.CurrentCulture = CultureInfo.InvariantCulture;
        using var harness = await FusionBenchmarkHarness.CreateAsync();
        await harness.RunAllAsync(Console.Out);
        return 0;
    }

    private sealed class FusionBenchmarkHarness : IDisposable
    {
        private readonly FusionPgWireServer server;
        private readonly NpgsqlDataSource dataSource;
        private readonly NpgsqlConnection sharedConnection;
        private readonly IHost eagerHost;
        private readonly InMemoryDocumentStore documentStore;
        private readonly PostgresAllocator allocator;
        private readonly DurableDispatchRoutes dispatchRoutes;
        private readonly WorkflowActivationCatalog catalog;
        private readonly DurableCoordinator standaloneCoordinator;
        private readonly DurableOutcomeWriter standaloneWriter;
        private readonly DurableTenantCounts tenantCounts;
        private readonly Func<DurableCoordinator, WorkflowRunDocument, DateTimeOffset, int> restoreExecutionInvoker;
        private readonly Func<DurableOutcomeWriter, DispatchIntent, AllocationOutcome, DurableTypedResult?, string?> validateResultInvoker;
        private readonly Func<WorkflowTransactionContext, DispatchIntent, OutcomeNotification, AllocationOutcomeReceipt, CancellationToken, Task<CommittedDispatchOutcome?>> readOutcomeInvoker;
        private readonly WorkflowRunDocument sampleRunDoc;
        private readonly WorkflowVisitDocument sampleVisit103B;
        private readonly WorkflowVisitDocument sampleVisit4KiB;
        private readonly PendingIntentFacts sampleFacts103B;
        private readonly PendingIntentFacts sampleFacts4KiB;
        private readonly DispatchIntent sampleIntent103B;
        private readonly DispatchIntent sampleIntent4KiB;
        private readonly AllocationOutcome expectedOutcome103B;
        private readonly AllocationOutcome expectedOutcome4KiB;
        private readonly DurableTypedResult typedResult103B;
        private readonly DurableTypedResult typedResult4KiB;
        private readonly AllocationRequest deferredRequest103B;
        private readonly AllocationLimits poolLimits;
        private readonly IDocumentSession resultSession103B;
        private readonly IDocumentSession resultSession4KiB;
        private readonly OutcomeNotification sampleNotice;
        private readonly AllocationOutcomeReceipt sampleReceipt103B;
        private readonly AllocationOutcomeReceipt sampleReceipt4KiB;
        private readonly string manifestJsonWithInference;
        private readonly VersionedKey jobKey;
        private readonly VersionedKey workflowKey;
        private readonly string graphDigest;
        private readonly RemoteJobPrincipal samplePrincipal;
        private readonly JobKeyV1 wireJobKey;
        private readonly JsonDocument doc103B;
        private readonly JsonDocument doc4KiB;
        private readonly JsonDocument initialStateDoc;
        private readonly WorkflowActivationInputs sampleInputs;
        private readonly DateTimeOffset baseUtc;

        private FusionBenchmarkHarness(
            FusionPgWireServer server,
            NpgsqlDataSource dataSource,
            NpgsqlConnection sharedConnection,
            IHost eagerHost,
            InMemoryDocumentStore documentStore,
            PostgresAllocator allocator,
            DurableDispatchRoutes dispatchRoutes,
            WorkflowActivationCatalog catalog,
            DurableCoordinator standaloneCoordinator,
            DurableOutcomeWriter standaloneWriter,
            DurableTenantCounts tenantCounts,
            Func<DurableCoordinator, WorkflowRunDocument, DateTimeOffset, int> restoreExecutionInvoker,
            Func<DurableOutcomeWriter, DispatchIntent, AllocationOutcome, DurableTypedResult?, string?> validateResultInvoker,
            Func<WorkflowTransactionContext, DispatchIntent, OutcomeNotification, AllocationOutcomeReceipt, CancellationToken, Task<CommittedDispatchOutcome?>> readOutcomeInvoker,
            WorkflowRunDocument sampleRunDoc,
            WorkflowVisitDocument sampleVisit103B,
            WorkflowVisitDocument sampleVisit4KiB,
            PendingIntentFacts sampleFacts103B,
            PendingIntentFacts sampleFacts4KiB,
            DispatchIntent sampleIntent103B,
            DispatchIntent sampleIntent4KiB,
            AllocationOutcome expectedOutcome103B,
            AllocationOutcome expectedOutcome4KiB,
            DurableTypedResult typedResult103B,
            DurableTypedResult typedResult4KiB,
            AllocationRequest deferredRequest103B,
            AllocationLimits poolLimits,
            IDocumentSession resultSession103B,
            IDocumentSession resultSession4KiB,
            OutcomeNotification sampleNotice,
            AllocationOutcomeReceipt sampleReceipt103B,
            AllocationOutcomeReceipt sampleReceipt4KiB,
            string manifestJsonWithInference,
            VersionedKey jobKey,
            VersionedKey workflowKey,
            string graphDigest,
            RemoteJobPrincipal samplePrincipal,
            JobKeyV1 wireJobKey,
            JsonDocument doc103B,
            JsonDocument doc4KiB,
            JsonDocument initialStateDoc,
            WorkflowActivationInputs sampleInputs,
            DateTimeOffset baseUtc)
        {
            this.server = server;
            this.dataSource = dataSource;
            this.sharedConnection = sharedConnection;
            this.eagerHost = eagerHost;
            this.documentStore = documentStore;
            this.allocator = allocator;
            this.dispatchRoutes = dispatchRoutes;
            this.catalog = catalog;
            this.standaloneCoordinator = standaloneCoordinator;
            this.standaloneWriter = standaloneWriter;
            this.tenantCounts = tenantCounts;
            this.restoreExecutionInvoker = restoreExecutionInvoker;
            this.validateResultInvoker = validateResultInvoker;
            this.readOutcomeInvoker = readOutcomeInvoker;
            this.sampleRunDoc = sampleRunDoc;
            this.sampleVisit103B = sampleVisit103B;
            this.sampleVisit4KiB = sampleVisit4KiB;
            this.sampleFacts103B = sampleFacts103B;
            this.sampleFacts4KiB = sampleFacts4KiB;
            this.sampleIntent103B = sampleIntent103B;
            this.sampleIntent4KiB = sampleIntent4KiB;
            this.expectedOutcome103B = expectedOutcome103B;
            this.expectedOutcome4KiB = expectedOutcome4KiB;
            this.typedResult103B = typedResult103B;
            this.typedResult4KiB = typedResult4KiB;
            this.deferredRequest103B = deferredRequest103B;
            this.poolLimits = poolLimits;
            this.resultSession103B = resultSession103B;
            this.resultSession4KiB = resultSession4KiB;
            this.sampleNotice = sampleNotice;
            this.sampleReceipt103B = sampleReceipt103B;
            this.sampleReceipt4KiB = sampleReceipt4KiB;
            this.manifestJsonWithInference = manifestJsonWithInference;
            this.jobKey = jobKey;
            this.workflowKey = workflowKey;
            this.graphDigest = graphDigest;
            this.samplePrincipal = samplePrincipal;
            this.wireJobKey = wireJobKey;
            this.doc103B = doc103B;
            this.doc4KiB = doc4KiB;
            this.initialStateDoc = initialStateDoc;
            this.sampleInputs = sampleInputs;
            this.baseUtc = baseUtc;
        }

        public static async Task<FusionBenchmarkHarness> CreateAsync()
        {
            var baseUtc = new DateTimeOffset(2027, 6, 1, 12, 0, 0, TimeSpan.Zero);
            var deadline = PostgresAllocator.ToPostgresTimestamp(baseUtc.AddMinutes(10));
            var compiled = CompileTwoStepWorkflow();
            var bindings = new BenchBindings(compiled.Coordinator);
            var worker = compiled.Worker.Jobs.Single();
            var emptySettings = JsonSerializer.SerializeToElement(new { });
            var activationManifest = ActivationManifest.Create(
                compiled.Coordinator,
                compiled.Worker,
                bindings.ArtifactDigest,
                bindings.Bindings,
                bindings.Readers,
                [new ActivatedJobExecutable(worker.Key, worker.Handler.Id, Sha256Hex("worker"), Sha256Hex("handler"), Sha256Hex("input"), Sha256Hex(SchemaName))],
                emptySettings);

            var inferenceSettings = JsonSerializer.SerializeToElement(new
            {
                workerInference = new Dictionary<string, object>
                {
                    [$"{worker.Key.Name}@{worker.Key.Version}"] = new { model = "gpt-bench-1" },
                },
            });
            var inferenceManifest = ActivationManifest.Create(
                compiled.Coordinator,
                compiled.Worker,
                bindings.ArtifactDigest,
                bindings.Bindings,
                bindings.Readers,
                [new ActivatedJobExecutable(worker.Key, worker.Handler.Id, Sha256Hex("worker"), Sha256Hex("handler"), Sha256Hex("input"), Sha256Hex(SchemaName))],
                inferenceSettings);

            var activation = new WorkflowActivation(activationManifest, compiled.Coordinator, bindings);
            var catalog = new WorkflowActivationCatalog(activation);
            var poolLimits = new AllocationLimits { Pool = 64, PerTenant = 64 };
            var routes = new DurableDispatchRoutes(
                [compiled.Dispatcher],
                [new DurableJobRoute(compiled.Digest, worker.Key, Pool, poolLimits) { Pending = new WorkflowPendingLimits { Pool = 512, PerTenant = 512 } }]);

            string rawJson103B = """{"jobId":"bench-0001","tenant":"tenant-fusion","items":[1,2,3,4,5],"mode":"interactive","ok":true}""";
            var sb = new StringBuilder(4096);
            sb.Append("""{"jobId":"bench-4k","records":[""");
            for (int i = 0; i < 62; i++)
            {
                if (i > 0)
                {
                    sb.Append(',');
                }

                sb.Append(CultureInfo.InvariantCulture, $"{{\"idx\":{i},\"code\":\"item-{i:D4}\",\"score\":{(i * 17) % 100},\"active\":true}}");
            }

            sb.Append("]}");
            string rawJson4KiB = sb.ToString();

            var doc103B = JsonDocument.Parse(rawJson103B);
            var doc4KiB = JsonDocument.Parse(rawJson4KiB);
            var initialStateDoc = JsonDocument.Parse("""{"step":0,"value":10}""");
            using var factsDoc = JsonDocument.Parse(JsonSerializer.Serialize(deadline));
            var sampleInputs = WorkflowActivationInputs.Capture(baseUtc, factsDoc.RootElement);

            string digest103B = DurableOutcomeWriter.Digest(rawJson103B);
            string digest4KiB = DurableOutcomeWriter.Digest(rawJson4KiB);
            var expectedOutcome103B = new AllocationOutcome(AllocationOutcomeKind.Succeeded, ResultReference: digest103B);
            var expectedOutcome4KiB = new AllocationOutcome(AllocationOutcomeKind.Succeeded, ResultReference: digest4KiB);
            var typedResult103B = new DurableTypedResult(SchemaName, doc103B.RootElement);
            var typedResult4KiB = new DurableTypedResult(SchemaName, doc4KiB.RootElement);

            var workflowKey = compiled.Coordinator.Workflows.Single().Key;
            var sampleRun = new WorkflowRunIdentity(Tenant, "scope-sample", 1, workflowKey, compiled.Digest)
            {
                ActivationId = activationManifest.Identity,
            };
            var sampleInvocationId = Guid.Parse("11111111-2222-3333-4444-555555555555");
            var sampleWorkId = Guid.Parse("aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee");
            var sampleCursorId = Guid.Parse("22222222-3333-4444-5555-666666666666");
            var executable = activationManifest.GetExecutable(worker.Key);

            var sampleIntent103B = new DispatchIntent(
                sampleRun,
                "step-1",
                sampleCursorId,
                sampleInvocationId,
                worker.Key,
                SchemaName,
                SchemaName,
                "op-103b",
                deadline,
                ImmutableArray.Create(Encoding.UTF8.GetBytes(rawJson103B)))
            {
                Executable = executable,
            };
            var sampleIntent4KiB = sampleIntent103B with
            {
                OperationKey = "op-4kib",
                InputBytes = ImmutableArray.Create(Encoding.UTF8.GetBytes(rawJson4KiB)),
            };

            var sampleVisit103B = routes.CreateVisit(sampleIntent103B);
            var sampleVisit4KiB = routes.CreateVisit(sampleIntent4KiB);

            var sampleFacts103B = new PendingIntentFacts(
                Tenant,
                sampleInvocationId,
                sampleRun.Scope,
                1,
                Pool,
                "op-103b",
                Utf8Sha256.Digest(rawJson103B),
                deadline,
                null,
                null,
                PendingEligible: true);
            var sampleFacts4KiB = new PendingIntentFacts(
                Tenant,
                sampleInvocationId,
                sampleRun.Scope,
                1,
                Pool,
                "op-4kib",
                Utf8Sha256.Digest(rawJson4KiB),
                deadline,
                null,
                null,
                PendingEligible: true);

            var sampleRunDoc = new WorkflowRunDocument(
                WorkflowRunDocument.Key(sampleRun),
                sampleRun,
                sampleInputs,
                activationManifest.CanonicalJson,
                initialStateDoc.RootElement.GetRawText(),
                initialStateDoc.RootElement.Clone(),
                1,
                sampleInvocationId,
                sampleInvocationId,
                "step-1",
                sampleCursorId,
                ImmutableDictionary<string, int>.Empty);

            var deferredRequest103B = DurableDispatchRoutes.Request(sampleVisit103B);
            string socketDir = ResolveSocketDirectory();
            var server = new FusionPgWireServer(socketDir, sampleInvocationId, sampleWorkId, deadline);
            var csb = new NpgsqlConnectionStringBuilder
            {
                Host = socketDir,
                Port = server.Port,
                Username = "fusion",
                Database = "fusion",
                Pooling = true,
                MinPoolSize = 0,
                MaxPoolSize = 16,
                MaxAutoPrepare = 0,
                NoResetOnClose = true,
            };
            string connectionString = csb.ConnectionString + ";Server Compatibility Mode=NoTypeLoading";
            var dataSource = BifrostNpgsqlDataSourceDefaults.CreatePooled(connectionString);
            var sharedConnection = await WorkflowConnectionScope.OpenRetainedAsync(dataSource);
            await using (var warmScope = await WorkflowConnectionScope.OpenAsync(dataSource))
            {
            }

            var inMemoryDocs = new InMemoryDocumentStore();
            var coordRole = CheckRole(RoleArtifacts.Requirements(compiled.Coordinator), compiled.Digest);
            var dispRole = CheckRole(RoleArtifacts.Requirements(compiled.Dispatcher), compiled.Digest);
            var workRole = CheckRole(RoleArtifacts.Requirements(compiled.Worker), compiled.Digest);

            var eagerHost = Host.CreateDefaultBuilder()
                .ConfigureLogging(logging => logging.ClearProviders())
                .UseWolverine(opts =>
                {
                    opts.CodeGeneration.TypeLoadMode = TypeLoadMode.Dynamic;
                    opts.Services.AddSingleton(catalog);
                    opts.Services.AddSingleton(routes);
                    opts.Services.AddSingleton<IDurableResultReader>(bindings);
                    opts.Services.AddSingleton(new DurableCompletionBatchOptions { MaxBatchSize = 1 });
                    opts.UseBifrostDurableWorkflow(
                        connectionString,
                        new DurableWorkflowSchemas { Documents = "fusion_docs", Messages = "fusion_messages", Queues = "fusion_queues" },
                        coordRole,
                        dispRole,
                        workRole);
                    opts.Durability.Mode = DurabilityMode.Solo;
                    opts.Durability.DurabilityMetricsEnabled = false;
                    opts.Durability.ScheduledJobPollingTime = TimeSpan.FromHours(1);
                    opts.Durability.NodeReassignmentPollingTime = TimeSpan.FromHours(1);
                    opts.DisableAllExternalListeners = true;
                    for (int idx = opts.Services.Count - 1; idx >= 0; idx--)
                    {
                        var sd = opts.Services[idx];
                        if (sd.ServiceType == typeof(IHostedService) &&
                            (sd.ImplementationType == typeof(DurableSchemaPreflight) || sd.ImplementationType == typeof(TerminalMessagePreflight)))
                        {
                            opts.Services.RemoveAt(idx);
                        }
                    }

                    opts.Services.RemoveAll<IDocumentStore>();
                    opts.Services.AddSingleton<IDocumentStore>(inMemoryDocs.Store);
                })
                .Build();
            await eagerHost.StartAsync();

            using var initScope = eagerHost.Services.CreateScope();
            var standaloneCoordinator = initScope.ServiceProvider.GetRequiredService<DurableCoordinator>();
            var standaloneWriter = initScope.ServiceProvider.GetRequiredService<DurableOutcomeWriter>();
            var allocator = new PostgresAllocator();
            var tenantCounts = new DurableTenantCounts(
                dataSource,
                allocator,
                catalog,
                new AllowAllTenantCountAccess());

            var restoreMethod = typeof(DurableCoordinator).GetMethod("RestoreExecution", BindingFlags.Instance | BindingFlags.NonPublic)!;
            var coordParam = Expression.Parameter(typeof(DurableCoordinator), "c");
            var runParam = Expression.Parameter(typeof(WorkflowRunDocument), "r");
            var timeParam = Expression.Parameter(typeof(DateTimeOffset), "t");
            var restoreExecutionInvoker = Expression.Lambda<Func<DurableCoordinator, WorkflowRunDocument, DateTimeOffset, int>>(
                Expression.Block(Expression.Call(coordParam, restoreMethod, runParam, timeParam), Expression.Constant(1)),
                coordParam,
                runParam,
                timeParam).Compile();

            var validateMethod = typeof(DurableOutcomeWriter).GetMethod("ValidateResult", BindingFlags.Instance | BindingFlags.NonPublic)!;
            var writerParam = Expression.Parameter(typeof(DurableOutcomeWriter), "w");
            var intentParam = Expression.Parameter(typeof(DispatchIntent), "i");
            var outcomeParam = Expression.Parameter(typeof(AllocationOutcome), "o");
            var resultParam = Expression.Parameter(typeof(DurableTypedResult), "r");
            var validateResultInvoker = Expression.Lambda<Func<DurableOutcomeWriter, DispatchIntent, AllocationOutcome, DurableTypedResult?, string?>>(
                Expression.Call(writerParam, validateMethod, intentParam, outcomeParam, resultParam),
                writerParam,
                intentParam,
                outcomeParam,
                resultParam).Compile();

            var readOutcomeMethod = typeof(DurableCoordinator).GetMethod("ReadOutcomeAsync", BindingFlags.Static | BindingFlags.NonPublic)!;
            var readOutcomeInvoker = readOutcomeMethod.CreateDelegate<Func<WorkflowTransactionContext, DispatchIntent, OutcomeNotification, AllocationOutcomeReceipt, CancellationToken, Task<CommittedDispatchOutcome?>>>();

            var sampleAddress = sampleIntent103B.Address;
            var sampleNotice = new OutcomeNotification(sampleAddress, sampleWorkId, 1);
            var sampleReceipt103B = new AllocationOutcomeReceipt(1, expectedOutcome103B, baseUtc);
            var sampleReceipt4KiB = new AllocationOutcomeReceipt(1, expectedOutcome4KiB, baseUtc);

            string resultKey = WorkflowResultDocument.Key(sampleWorkId, 1);
            var resultDoc103B = new WorkflowResultDocument(resultKey, sampleAddress, activationManifest.Identity, SchemaName, digest103B, rawJson103B);
            var resultDoc4KiB = new WorkflowResultDocument(resultKey, sampleAddress, activationManifest.Identity, SchemaName, digest4KiB, rawJson4KiB);

            var resultSession103B = Substitute.For<IDocumentSession>();
            resultSession103B.LoadAsync<WorkflowResultDocument>(resultKey, Arg.Any<CancellationToken>())
                .Returns(Task.FromResult<WorkflowResultDocument?>(resultDoc103B));

            var resultSession4KiB = Substitute.For<IDocumentSession>();
            resultSession4KiB.LoadAsync<WorkflowResultDocument>(resultKey, Arg.Any<CancellationToken>())
                .Returns(Task.FromResult<WorkflowResultDocument?>(resultDoc4KiB));

            var samplePrincipal = new RemoteJobPrincipal { TenantId = Tenant, ActorId = "actor-fusion" };
            var wireJobKey = new JobKeyV1(activationManifest.Service, worker.Key.Name, worker.Key.Version);

            return new FusionBenchmarkHarness(
                server,
                dataSource,
                sharedConnection,
                eagerHost,
                inMemoryDocs,
                allocator,
                routes,
                catalog,
                standaloneCoordinator,
                standaloneWriter,
                tenantCounts,
                restoreExecutionInvoker,
                validateResultInvoker,
                readOutcomeInvoker,
                sampleRunDoc,
                sampleVisit103B,
                sampleVisit4KiB,
                sampleFacts103B,
                sampleFacts4KiB,
                sampleIntent103B,
                sampleIntent4KiB,
                expectedOutcome103B,
                expectedOutcome4KiB,
                typedResult103B,
                typedResult4KiB,
                deferredRequest103B,
                poolLimits,
                resultSession103B,
                resultSession4KiB,
                sampleNotice,
                sampleReceipt103B,
                sampleReceipt4KiB,
                inferenceManifest.CanonicalJson,
                worker.Key,
                workflowKey,
                compiled.Digest,
                samplePrincipal,
                wireJobKey,
                doc103B,
                doc4KiB,
                initialStateDoc,
                sampleInputs,
                baseUtc);
        }

        public async Task RunAllAsync(TextWriter output)
        {
            await output.WriteLineAsync("### 1. Activation Cache & UTF-8 Payload Spine Microbenchmarks (No I/O)");
            await output.WriteLineAsync();
            await output.WriteLineAsync("| Benchmark | Mean (ns) | P95 (ns) | Ops/sec | Allocated (B/op) |");
            await output.WriteLineAsync("|---|---:|---:|---:|---:|");

            await MeasureSyncAsync(output, "DurableCoordinator.RestoreExecution (warm, with FactsJson)", 10_000, () =>
                this.restoreExecutionInvoker(this.standaloneCoordinator, this.sampleRunDoc, this.baseUtc));

            await MeasureSyncAsync(output, "InferenceCompletion.RequiresEvidence (manifest JSON)", 10_000, () =>
                InferenceCompletion.RequiresEvidence(this.manifestJsonWithInference, this.jobKey));

            await MeasureSyncAsync(output, "DurableDispatchRoutes.Request + Facts.Matches (103 B)", 10_000, () =>
            {
                var req = DurableDispatchRoutes.Request(this.sampleVisit103B);
                return this.sampleFacts103B.Matches(req);
            });

            await MeasureSyncAsync(output, "DurableDispatchRoutes.Request + Facts.Matches (4 KiB)", 8_000, () =>
            {
                var req = DurableDispatchRoutes.Request(this.sampleVisit4KiB);
                return this.sampleFacts4KiB.Matches(req);
            });

            await MeasureSyncAsync(output, "DurableOutcomeWriter.ValidateAndDigestResult (103 B)", 8_000, () =>
                this.validateResultInvoker(this.standaloneWriter, this.sampleIntent103B, this.expectedOutcome103B, this.typedResult103B));

            await MeasureSyncAsync(output, "DurableOutcomeWriter.ValidateAndDigestResult (4 KiB)", 5_000, () =>
                this.validateResultInvoker(this.standaloneWriter, this.sampleIntent4KiB, this.expectedOutcome4KiB, this.typedResult4KiB));

            await MeasureSyncAsync(output, "DurableCoordinator.ReadOutcomeAsync (103 B)", 8_000, () =>
            {
                var ctx = new WorkflowTransactionContext(null!, this.resultSession103B, null!, ExecutionTransaction.Resume, this.sampleNotice.Address.InvocationId, null, null);
                var task = this.readOutcomeInvoker(ctx, this.sampleIntent103B, this.sampleNotice, this.sampleReceipt103B, CancellationToken.None);
                if (!task.IsCompleted)
                {
                    throw new InvalidOperationException("In-memory benchmark stub must complete synchronously.");
                }

                return task.GetAwaiter().GetResult();
            });

            await MeasureSyncAsync(output, "DurableCoordinator.ReadOutcomeAsync (4 KiB)", 5_000, () =>
            {
                var ctx = new WorkflowTransactionContext(null!, this.resultSession4KiB, null!, ExecutionTransaction.Resume, this.sampleNotice.Address.InvocationId, null, null);
                var task = this.readOutcomeInvoker(ctx, this.sampleIntent4KiB, this.sampleNotice, this.sampleReceipt4KiB, CancellationToken.None);
                if (!task.IsCompleted)
                {
                    throw new InvalidOperationException("In-memory benchmark stub must complete synchronously.");
                }

                return task.GetAwaiter().GetResult();
            });

            await output.WriteLineAsync();
            await output.WriteLineAsync("### 2. NpgsqlBatch Pipelining, Eager Step Fusion & LISTEN/NOTIFY Wakeup (0-ms Unix-Socket Wire Server)");
            await output.WriteLineAsync();
            await output.WriteLineAsync("| Benchmark | Mean (us) | P95 (us) | Ops/sec | Allocated (B/op) | SQL RTs/op |");
            await output.WriteLineAsync("|---|---:|---:|---:|---:|---:|");

            await this.MeasureDbAsync(output, "PostgresAllocator.ObserveVisitAsync", 2_000, txOverheadRts: 2, async () =>
            {
                await using var tx = await this.sharedConnection.BeginTransactionAsync();
                var snap = await this.allocator.ObserveVisitAsync(tx, Tenant, this.sampleRunDoc.Run.Scope, this.sampleIntent103B.InvocationId);
                if (snap is null)
                {
                    throw new InvalidOperationException("Expected visit snapshot.");
                }
            });

            await this.MeasureDbAsync(output, "PostgresAllocator.AdmitWorkflowAsync (Deferred Full)", 2_000, txOverheadRts: 2, async () =>
            {
                await using var tx = await this.sharedConnection.BeginTransactionAsync();
                var res = await this.allocator.AdmitWorkflowAsync(tx, this.deferredRequest103B, this.poolLimits, CancellationToken.None, allowNewAllocation: false);
                if (res.Status != AdmissionStatus.Full)
                {
                    throw new InvalidOperationException($"Expected Full, got {res.Status}.");
                }
            });

            await this.MeasureDbAsync(output, "DurableTenantCounts.ReadAsync (RepeatableRead)", 1_500, txOverheadRts: 2, async () =>
            {
                var counts = await this.tenantCounts.ReadAsync(this.samplePrincipal, this.wireJobKey, Pool, CancellationToken.None);
                if (counts is null)
                {
                    throw new InvalidOperationException("Expected tenant counts.");
                }
            });

            int stepCounter = 0;
            await this.MeasureDbAsync(output, "Co-Located 2-Step Advance (Start->Step1->Resume->Step2)", 400, txOverheadRts: 0, async () =>
            {
                int seq = Interlocked.Increment(ref stepCounter);
                await this.ExecuteTwoStepTransitionAsync(seq);
            });

            await this.MeasureWakeLatencyAsync(output, "PostgresWorkDispatcher Idle Wake Latency (PollDelay=50ms)", 40);
            await this.MeasureCoalescedNotifyAsync(output, "PostgresWakeNotifier.NotifyAsync (64 concurrent coalesced)", 120);
        }

        public void Dispose()
        {
            this.sharedConnection.Dispose();
            this.eagerHost.Dispose();
            this.dataSource.Dispose();
            this.server.Dispose();
            this.doc103B.Dispose();
            this.doc4KiB.Dispose();
            this.initialStateDoc.Dispose();
        }

        private static CompiledService CompileTwoStepWorkflow()
        {
            var service = Service.Create("fusion-bench");
            var pool = service.Pool("workers");
            var schema = new Schema<JsonElement>(SchemaName);
            var job = service.Job("compute", 1, schema, schema).In(pool).Handler("fusion.compute");
            service.Workflow("pipeline", 1, schema)
                .Dispatch("step-1", job, d => d
                    .Request("fusion.req", PassThrough)
                    .Deadline("fusion.deadline", ReadDeadline)
                    .OnSuccess("fusion.reduce", ReduceResult, "step-2"))
                .Dispatch("step-2", job, d => d
                    .Request("fusion.req", PassThrough)
                    .Deadline("fusion.deadline", ReadDeadline)
                    .OnSuccess("fusion.reduce", ReduceResult, "done"))
                .End("done");
            return ServiceCompiler.Compile(service.Build()).Service!;
        }

        private static JsonElement PassThrough(JsonElement state) => state;

        private static DateTimeOffset ReadDeadline(JsonElement state) => DateTimeOffset.UnixEpoch;

        private static JsonElement ReduceResult(JsonElement state, JsonElement result) => result;

        private static HostActivationCheck CheckRole(RoleRequirements requirements, string digest) =>
            new(
                requirements,
                new HostRegistration(
                    HostExecutionMode.Durable,
                    requirements.Bindings,
                    requirements.SchemaIds,
                    requirements.Header.RequiredCapabilities,
                    requirements.Resources),
                requirements.Header.Role,
                digest,
                HostConfigurationSource.CSharp("DurableFusion", 1),
                requirements.Header.RoleSchemaVersion);

        private static string Sha256Hex(string input) =>
            Utf8Sha256.HexLower(input);

        private static async Task MeasureSyncAsync<T>(TextWriter output, string name, int iterations, Func<T> action)
        {
            int warmup = Math.Min(500, Math.Max(40, iterations / 4));
            for (int i = 0; i < warmup; i++)
            {
                _ = action();
            }

            GC.Collect();
            GC.WaitForPendingFinalizers();
            GC.Collect();

            var samples = new double[iterations];
            long allocBefore = GC.GetAllocatedBytesForCurrentThread();
            for (int i = 0; i < iterations; i++)
            {
                long t0 = Stopwatch.GetTimestamp();
                _ = action();
                samples[i] = Stopwatch.GetElapsedTime(t0).TotalNanoseconds;
            }

            long allocPerOp = (GC.GetAllocatedBytesForCurrentThread() - allocBefore) / iterations;
            Array.Sort(samples);
            double meanNs = samples.Average();
            double p95Ns = samples[(int)(iterations * 0.95)];
            double opsPerSec = 1_000_000_000.0 / meanNs;
            await output.WriteLineAsync(
                FormattableString.Invariant($"| {name} | {meanNs:F1} | {p95Ns:F1} | {opsPerSec:F0} | {allocPerOp} |"));
        }

        private async Task ExecuteTwoStepTransitionAsync(int sequence)
        {
            this.documentStore.Clear();
            this.server.ResetWorkflowState();
            var run = new WorkflowRunIdentity(Tenant, $"scope-step-{sequence}", 1, this.workflowKey, this.graphDigest);
            Guid runDocId = WorkflowRunDocument.Key(run);

            await using var scope = this.eagerHost.Services.CreateAsyncScope();
            var coordinator = scope.ServiceProvider.GetRequiredService<DurableCoordinator>();
            var dispatcher = scope.ServiceProvider.GetRequiredService<DurableDispatcher>();
            var writer = scope.ServiceProvider.GetRequiredService<DurableOutcomeWriter>();

            var intent1 = (await coordinator.StartAsync(run, this.initialStateDoc.RootElement, this.sampleInputs))!;
            var visit1 = this.documentStore.Get<WorkflowVisitDocument>(intent1.InvocationId);
            if (visit1.Visit.WorkId is null)
            {
                await dispatcher.AdmitAsync(new DurableAdmissionMessage(intent1.Address));
                visit1 = this.documentStore.Get<WorkflowVisitDocument>(intent1.InvocationId);
            }

            Guid work1 = visit1.Visit.WorkId!.Value;
            Guid lease1 = this.server.AssignLease(work1);
            var outcome1 = await writer.CompleteAsync(
                intent1.Address,
                work1,
                lease1,
                new AllocationOutcome(AllocationOutcomeKind.Succeeded),
                this.typedResult103B);
            if (outcome1.Status != OutcomeStatus.Applied)
            {
                throw new InvalidOperationException($"Expected Applied outcome, got {outcome1.Status}.");
            }

            var updatedRun = this.documentStore.Get<WorkflowRunDocument>(runDocId);
            if (updatedRun.CurrentInvocation == intent1.InvocationId)
            {
                var decision = await coordinator.ResumeAsync(
                    new OutcomeNotification(intent1.Address, work1, outcome1.Receipt!.Revision));
                if (decision.Disposition != ContinuationDisposition.Selected)
                {
                    throw new InvalidOperationException($"Expected Selected continuation, got {decision.Disposition}: {decision.Reason}");
                }

                updatedRun = this.documentStore.Get<WorkflowRunDocument>(runDocId);
            }

            Guid step2Invocation = updatedRun.CurrentInvocation
                ?? throw new InvalidOperationException("Expected step-2 invocation.");
            var visit2 = this.documentStore.Get<WorkflowVisitDocument>(step2Invocation);
            if (visit2.Visit.WorkId is null)
            {
                var admit2 = await dispatcher.AdmitAsync(new DurableAdmissionMessage(visit2.Visit.Intent.Address));
                if (admit2.Status != AdmissionStatus.Accepted)
                {
                    throw new InvalidOperationException($"Expected step-2 Accepted, got {admit2.Status}.");
                }

                visit2 = this.documentStore.Get<WorkflowVisitDocument>(step2Invocation);
            }

            if (visit2.Visit.WorkId is null || updatedRun.NextNode != "step-2")
            {
                throw new InvalidOperationException("Step-2 failed to reach admitted state.");
            }
        }

        private async Task MeasureDbAsync(TextWriter output, string name, int iterations, int txOverheadRts, Func<Task> action)
        {
            int warmup = Math.Min(60, Math.Max(15, iterations / 5));
            for (int i = 0; i < warmup; i++)
            {
                await action();
            }

            GC.Collect();
            GC.WaitForPendingFinalizers();
            GC.Collect();

            this.server.ResetCounters();
            await action();
            long rtsSingle = Math.Max(0, this.server.QueryRoundTrips - txOverheadRts);

            var samples = new double[iterations];
            long allocStart = GC.GetTotalAllocatedBytes(precise: true);
            for (int i = 0; i < iterations; i++)
            {
                long t0 = Stopwatch.GetTimestamp();
                await action();
                samples[i] = Stopwatch.GetElapsedTime(t0).TotalMicroseconds;
            }

            long allocPerOp = (GC.GetTotalAllocatedBytes(precise: true) - allocStart) / iterations;
            Array.Sort(samples);
            double meanUs = samples.Average();
            double p95Us = samples[(int)(iterations * 0.95)];
            double opsPerSec = 1_000_000.0 / meanUs;
            await output.WriteLineAsync(
                FormattableString.Invariant($"| {name} | {meanUs:F2} | {p95Us:F2} | {opsPerSec:F0} | {allocPerOp} | {rtsSingle} |"));
        }

        private async Task MeasureWakeLatencyAsync(TextWriter output, string name, int iterations)
        {
            var pollDelay = TimeSpan.FromMilliseconds(50);
            var samples = new double[iterations];
            long allocTotal = 0;

            for (int i = -4; i < iterations; i++)
            {
                await using var dispatcher = new PostgresWorkDispatcher(
                    this.dataSource,
                    Pool,
                    this.poolLimits,
                    (_, _) => ValueTask.FromResult(this.expectedOutcome103B),
                    new PostgresWorkDispatcherOptions
                    {
                        WorkerCount = 1,
                        PrefetchPerWorker = 0,
                        MaxGrantBatchSize = 8,
                        CompletionBatchSize = 8,
                        CompletionFlushInterval = TimeSpan.Zero,
                        PollDelay = pollDelay,
                    });

                var notifier = dispatcher.ActiveWakeNotifier as PostgresWakeNotifier
                    ?? throw new InvalidOperationException("The wake probe requires the PostgreSQL notifier.");
                using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(30));
                Task<long> runTask;
                await using (var startup = notifier.AcquireScope())
                {
                    await notifier.WaitUntilListeningOrDisabledAsync(TimeSpan.FromSeconds(5), timeout.Token);
                    if (!notifier.IsListening)
                    {
                        throw new InvalidOperationException("The wake probe did not establish LISTEN.");
                    }

                    var idle = this.server.ExpectEmptyGrantResponse();
                    runTask = dispatcher.RunUntilCompletedAsync(1, timeout.Token);
                    if (await Task.WhenAny(runTask, idle) == runTask)
                    {
                        throw new InvalidOperationException($"Dispatcher completed {await runTask} grants before the wake.");
                    }
                }

                long allocBefore = GC.GetTotalAllocatedBytes(precise: true);
                long wakeStart = Stopwatch.GetTimestamp();
                this.server.EnqueueBatchGrantsAndNotify(1, Pool);
                long completed = await runTask;
                double wakeUs = Stopwatch.GetElapsedTime(wakeStart).TotalMicroseconds;
                long allocDelta = GC.GetTotalAllocatedBytes(precise: true) - allocBefore;
                if (completed != 1)
                {
                    throw new InvalidOperationException($"Expected 1 completion, got {completed}.");
                }
                if (i < 0)
                {
                    continue;
                }

                samples[i] = wakeUs;
                allocTotal += allocDelta;
            }

            Array.Sort(samples);
            double meanUs = samples.Average();
            double p95Us = samples[(int)(iterations * 0.95)];
            double opsPerSec = 1_000_000.0 / meanUs;
            long allocPerOp = allocTotal / iterations;
            await output.WriteLineAsync(
                FormattableString.Invariant($"| {name} | {meanUs:F2} | {p95Us:F2} | {opsPerSec:F0} | {allocPerOp} | 1 |"));
        }

        private async Task MeasureCoalescedNotifyAsync(TextWriter output, string name, int iterations)
        {
            const int concurrency = 64;
            await using var notifier = new PostgresWakeNotifier(this.dataSource);
            var tasks = new Task[concurrency];
            for (int w = 0; w < 10; w++)
            {
                for (int c = 0; c < concurrency; c++)
                {
                    tasks[c] = notifier.NotifyAsync(Pool).AsTask();
                }

                await Task.WhenAll(tasks);
            }

            GC.Collect();
            GC.WaitForPendingFinalizers();
            GC.Collect();

            long cmdsBefore = notifier.SentNotifyCommandCount;
            var samples = new double[iterations];
            long allocStart = GC.GetTotalAllocatedBytes(precise: true);
            for (int i = 0; i < iterations; i++)
            {
                long t0 = Stopwatch.GetTimestamp();
                for (int c = 0; c < concurrency; c++)
                {
                    tasks[c] = notifier.NotifyAsync(Pool).AsTask();
                }

                await Task.WhenAll(tasks);
                samples[i] = Stopwatch.GetElapsedTime(t0).TotalMicroseconds;
            }

            long allocPerBatch = (GC.GetTotalAllocatedBytes(precise: true) - allocStart) / iterations;
            long cmdsPerBatch = Math.Max(1, (notifier.SentNotifyCommandCount - cmdsBefore) / iterations);
            Array.Sort(samples);
            double meanUs = samples.Average();
            double p95Us = samples[(int)(iterations * 0.95)];
            double batchesPerSec = 1_000_000.0 / meanUs;
            await output.WriteLineAsync(
                FormattableString.Invariant($"| {name} | {meanUs:F2} | {p95Us:F2} | {batchesPerSec:F0} | {allocPerBatch} | {cmdsPerBatch} |"));
        }

        private static string ResolveSocketDirectory()
        {
            string?[] candidates =
            [
                Environment.GetEnvironmentVariable("BENCH_SOCKET_DIR"),
                Environment.GetEnvironmentVariable("TMPDIR"),
                Path.GetTempPath(),
            ];

            foreach (string? candidate in candidates)
            {
                if (string.IsNullOrWhiteSpace(candidate))
                {
                    continue;
                }

                string trimmed = candidate.TrimEnd(Path.DirectorySeparatorChar);
                if (trimmed.Length > 88)
                {
                    continue;
                }

                try
                {
                    Directory.CreateDirectory(trimmed);
                    string probe = Path.Combine(trimmed, $".probe-{Guid.NewGuid():N}");
                    File.WriteAllBytes(probe, []);
                    File.Delete(probe);
                    return trimmed;
                }
                catch (IOException)
                {
                }
                catch (UnauthorizedAccessException)
                {
                }
            }

            throw new InvalidOperationException("No writable short Unix-domain socket directory (<= 88 chars) was found.");
        }
    }

    private sealed class AllowAllTenantCountAccess : IRemoteTenantCountAccess
    {
        public ValueTask<bool> AllowsAsync(RemoteJobPrincipal principal, JobKeyV1 job, string physicalPool, CancellationToken cancellationToken) =>
            ValueTask.FromResult(true);
    }

    private sealed class BenchBindings(CoordinatorManifest coordinator) : IActivatedContinuationBindings, IDurableResultReader
    {
        private readonly string expectedSchemaDigest = Utf8Sha256.HexLower(SchemaName);

        public string ArtifactDigest { get; } = Convert.ToHexStringLower(SHA256.HashData("bench-coordinator"u8));

        public ImmutableArray<ActivationComponent> Bindings { get; } =
            [.. RoleArtifacts.Requirements(coordinator).Bindings.Select(b =>
                new ActivationComponent(b.Id, Utf8Sha256.HexLower(b.Id)))];

        public ImmutableArray<ActivationComponent> Readers { get; } =
            [.. RoleArtifacts.Requirements(coordinator).SchemaIds.Select(s =>
                new ActivationComponent(s, Utf8Sha256.HexLower(s)))];

        public JsonElement Invoke(BindingReference binding, ImmutableArray<JsonElement> arguments, WorkflowActivationContext context) =>
            binding.Id switch
            {
                "fusion.req" => arguments[0],
                "fusion.deadline" => context.Facts,
                "fusion.reduce" => arguments[1],
                _ => throw new InvalidOperationException($"Unknown binding '{binding.Id}'."),
            };

        public bool Accepts(string schema, string readerDigest, JsonElement result) =>
            schema == SchemaName && readerDigest == this.expectedSchemaDigest && result.ValueKind == JsonValueKind.Object;
    }

    private sealed class InMemoryDocumentStore
    {
        private readonly ConcurrentDictionary<(Type DocType, object Id), object> storage = new();

        public InMemoryDocumentStore()
        {
            this.Store = Substitute.For<IDocumentStore>();
            this.Store.LightweightSession(Arg.Any<Marten.Services.SessionOptions>()).Returns(_ => this.CreateSession());
            this.Store.LightweightSession().Returns(_ => this.CreateSession());
            this.Store.QuerySession().Returns(_ => this.CreateSession());
        }

        public IDocumentStore Store { get; }

        public void Clear() => this.storage.Clear();

        public T Get<T>(object id)
            where T : class =>
            this.storage.TryGetValue((typeof(T), id), out object? found)
                ? (T)found
                : throw new KeyNotFoundException($"Document {typeof(T).Name}({id}) not found.");

        private IDocumentSession CreateSession()
        {
            var staged = new List<(Type DocType, object Id, object Entity)>(4);
            var session = Substitute.For<IDocumentSession>();
            session.LoadAsync<WorkflowRunDocument>(Arg.Any<Guid>(), Arg.Any<CancellationToken>())
                .Returns(call => Task.FromResult(this.TryResolve<WorkflowRunDocument>(staged, call.ArgAt<Guid>(0))));
            session.LoadAsync<WorkflowVisitDocument>(Arg.Any<Guid>(), Arg.Any<CancellationToken>())
                .Returns(call => Task.FromResult(this.TryResolve<WorkflowVisitDocument>(staged, call.ArgAt<Guid>(0))));
            session.LoadAsync<WorkflowResultDocument>(Arg.Any<string>(), Arg.Any<CancellationToken>())
                .Returns(call => Task.FromResult(this.TryResolve<WorkflowResultDocument>(staged, call.ArgAt<string>(0))));
            session.LoadAsync<WorkflowReconciliationDocument>(Arg.Any<string>(), Arg.Any<CancellationToken>())
                .Returns(call => Task.FromResult(this.TryResolve<WorkflowReconciliationDocument>(staged, call.ArgAt<string>(0))));

            session.When(s => s.Insert(Arg.Any<WorkflowRunDocument[]>())).Do(call =>
            {
                foreach (var entity in call.ArgAt<WorkflowRunDocument[]>(0))
                {
                    StageEntity(staged, entity);
                }
            });
            session.When(s => s.Insert(Arg.Any<WorkflowVisitDocument[]>())).Do(call =>
            {
                foreach (var entity in call.ArgAt<WorkflowVisitDocument[]>(0))
                {
                    StageEntity(staged, entity);
                }
            });
            session.When(s => s.Insert(Arg.Any<WorkflowResultDocument[]>())).Do(call =>
            {
                foreach (var entity in call.ArgAt<WorkflowResultDocument[]>(0))
                {
                    StageEntity(staged, entity);
                }
            });
            session.When(s => s.Insert(Arg.Any<WorkflowReconciliationDocument[]>())).Do(call =>
            {
                foreach (var entity in call.ArgAt<WorkflowReconciliationDocument[]>(0))
                {
                    StageEntity(staged, entity);
                }
            });
            session.When(s => s.Store(Arg.Any<WorkflowRunDocument[]>())).Do(call =>
            {
                foreach (var entity in call.ArgAt<WorkflowRunDocument[]>(0))
                {
                    StageEntity(staged, entity);
                }
            });
            session.When(s => s.Store(Arg.Any<WorkflowVisitDocument[]>())).Do(call =>
            {
                foreach (var entity in call.ArgAt<WorkflowVisitDocument[]>(0))
                {
                    StageEntity(staged, entity);
                }
            });
            session.SaveChangesAsync(Arg.Any<CancellationToken>()).Returns(_ =>
            {
                foreach (var item in staged)
                {
                    this.storage[(item.DocType, item.Id)] = item.Entity;
                }

                staged.Clear();
                return Task.CompletedTask;
            });
            return session;
        }

        private static void StageEntity<T>(List<(Type DocType, object Id, object Entity)> staged, T entity)
            where T : class
        {
            object id = entity switch
            {
                WorkflowRunDocument run => run.Id,
                WorkflowVisitDocument visit => visit.Id,
                WorkflowResultDocument res => res.Id,
                WorkflowReconciliationDocument rec => rec.Id,
                _ => throw new NotSupportedException($"Unsupported entity {entity.GetType().Name}"),
            };
            for (int i = 0; i < staged.Count; i++)
            {
                if (!(staged[i].DocType == typeof(T) && Equals(staged[i].Id, id)))
                {
                    continue;
                }

                staged[i] = (typeof(T), id, entity);
                return;
            }

            staged.Add((typeof(T), id, entity));
        }

        private T? TryResolve<T>(List<(Type DocType, object Id, object Entity)> staged, object id)
            where T : class
        {
            for (int i = staged.Count - 1; i >= 0; i--)
            {
                if (staged[i].DocType == typeof(T) && Equals(staged[i].Id, id))
                {
                    return (T)staged[i].Entity;
                }
            }

            return this.storage.TryGetValue((typeof(T), id), out object? found) ? (T)found : null;
        }
    }

    private sealed class FusionPgWireServer : IDisposable
    {
        private const int OidBool = 16;
        private const int OidBytea = 17;
        private const int OidInt8 = 20;
        private const int OidInt2 = 21;
        private const int OidInt4 = 23;
        private const int OidText = 25;
        private const int OidTimestampTz = 1184;
        private const int OidUuid = 2950;
        private const int OidVoid = 2278;
        private static readonly DateTime PgEpoch = new(2000, 1, 1, 0, 0, 0, DateTimeKind.Utc);

        private readonly string socketPath;
        private readonly Socket listener;
        private readonly CancellationTokenSource cts = new();
        private readonly Task acceptLoop;
        private readonly Guid sampleInvocationId;
        private readonly Guid sampleWorkId;
        private readonly DateTime sampleDeadlineUtc;
        private readonly ConcurrentDictionary<Guid, IntentRow> intents = new();
        private readonly ConcurrentDictionary<Guid, Guid> workToInvocation = new();
        private readonly ConcurrentDictionary<NetworkStream, SemaphoreSlim> listeningClients = new();
        private long queryRoundTrips;
        private int remainingBatchGrants;
        private EmptyGrantResponse? emptyGrant;

        public FusionPgWireServer(string directory, Guid sampleInvocationId, Guid sampleWorkId, DateTimeOffset sampleDeadline)
        {
            this.sampleInvocationId = sampleInvocationId;
            this.sampleWorkId = sampleWorkId;
            this.sampleDeadlineUtc = sampleDeadline.UtcDateTime;
            this.Port = Random.Shared.Next(15000, 55000);
            this.socketPath = Path.Combine(directory, $".s.PGSQL.{this.Port}");
            if (File.Exists(this.socketPath))
            {
                File.Delete(this.socketPath);
            }

            this.listener = new Socket(AddressFamily.Unix, SocketType.Stream, ProtocolType.Unspecified);
            this.listener.Bind(new UnixDomainSocketEndPoint(this.socketPath));
            this.listener.Listen(16);
            this.acceptLoop = Task.Run(() => this.AcceptAsync(this.cts.Token));
        }

        public int Port { get; }

        public long QueryRoundTrips => Interlocked.Read(ref this.queryRoundTrips);

        public void ResetCounters() => Interlocked.Exchange(ref this.queryRoundTrips, 0);

        public void ResetWorkflowState()
        {
            this.intents.Clear();
            this.workToInvocation.Clear();
        }

        public Guid AssignLease(Guid workId)
        {
            Guid leaseId = Guid.NewGuid();
            if (this.workToInvocation.TryGetValue(workId, out Guid invId) &&
                this.intents.TryGetValue(invId, out var row))
            {
                row.LeaseId = leaseId;
            }

            return leaseId;
        }

        // An Execute message builds the empty result. Only Sync sends that result back to the dispatcher.
        // Match the issuing connection so another session's Sync cannot start the timer.
        private sealed class EmptyGrantResponse
        {
            public TaskCompletionSource Written { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);
            public NetworkStream? Connection { get; set; }
        }

        public Task ExpectEmptyGrantResponse()
        {
            var response = new EmptyGrantResponse();
            Volatile.Write(ref this.remainingBatchGrants, 0);
            Volatile.Write(ref this.emptyGrant, response);
            return response.Written.Task;
        }

        private void SignalEmptyGrantWritten(NetworkStream stream)
        {
            var response = Volatile.Read(ref this.emptyGrant);
            if (response is null || response.Connection != stream)
            {
                return;
            }

            if (Interlocked.CompareExchange(ref this.emptyGrant, null, response) == response)
            {
                response.Written.TrySetResult();
            }
        }

        public void EnqueueBatchGrantsAndNotify(int count, string pool)
        {
            Interlocked.Add(ref this.remainingBatchGrants, count);
            this.BroadcastNotification("bifrost_pool_wake", pool);
        }

        public void Dispose()
        {
            this.cts.Cancel();
            this.listener.Dispose();
            try
            {
                if (File.Exists(this.socketPath))
                {
                    File.Delete(this.socketPath);
                }
            }
            catch (IOException)
            {
            }
        }

        private void BroadcastNotification(string channel, string payload)
        {
            byte[] channelBytes = Encoding.UTF8.GetBytes(channel);
            byte[] payloadBytes = Encoding.UTF8.GetBytes(payload);
            int msgLen = 4 + 4 + channelBytes.Length + 1 + payloadBytes.Length + 1;
            byte[] frame = new byte[1 + msgLen];
            frame[0] = (byte)'A';
            BinaryPrimitives.WriteInt32BigEndian(frame.AsSpan(1, 4), msgLen);
            BinaryPrimitives.WriteInt32BigEndian(frame.AsSpan(5, 4), 1);
            channelBytes.CopyTo(frame.AsSpan(9));
            frame[9 + channelBytes.Length] = 0;
            int payloadOffset = 10 + channelBytes.Length;
            payloadBytes.CopyTo(frame.AsSpan(payloadOffset));
            frame[payloadOffset + payloadBytes.Length] = 0;

            foreach (var (stream, writeGate) in this.listeningClients)
            {
                _ = Task.Run(() => this.PushNotificationFrameAsync(stream, writeGate, frame));
            }
        }

        private async Task PushNotificationFrameAsync(NetworkStream stream, SemaphoreSlim writeGate, byte[] frame)
        {
            await writeGate.WaitAsync();
            try
            {
                await stream.WriteAsync(frame);
                await stream.FlushAsync();
            }
            catch
            {
                this.listeningClients.TryRemove(stream, out _);
            }
            finally
            {
                writeGate.Release();
            }
        }

        private async Task AcceptAsync(CancellationToken ct)
        {
            while (!ct.IsCancellationRequested)
            {
                Socket client;
                try
                {
                    client = await this.listener.AcceptAsync(ct);
                }
                catch (OperationCanceledException)
                {
                    break;
                }
                catch (ObjectDisposedException)
                {
                    break;
                }

                _ = Task.Run(() => this.ServeClientAsync(client, ct), CancellationToken.None);
            }
        }

        private async Task ServeClientAsync(Socket socket, CancellationToken ct)
        {
            await using var stream = new NetworkStream(socket, ownsSocket: true);
            using var writeGate = new SemaphoreSlim(1, 1);
            try
            {
                await SendStartupHandshakeAsync(stream, ct);
                await this.ProcessClientMessagesAsync(stream, writeGate, ct);
            }
            finally
            {
                this.listeningClients.TryRemove(stream, out _);
            }
        }

        private static async Task SendStartupHandshakeAsync(NetworkStream stream, CancellationToken ct)
        {
            byte[] header = new byte[8];
            await stream.ReadExactlyAsync(header.AsMemory(0, 8), ct);
            int startupLen = BinaryPrimitives.ReadInt32BigEndian(header.AsSpan(0, 4));
            int code = BinaryPrimitives.ReadInt32BigEndian(header.AsSpan(4, 4));
            if (code == 80877103)
            {
                await stream.WriteAsync(new byte[] { (byte)'N' }, ct);
                await stream.ReadExactlyAsync(header.AsMemory(0, 8), ct);
                startupLen = BinaryPrimitives.ReadInt32BigEndian(header.AsSpan(0, 4));
            }

            if (startupLen > 8)
            {
                byte[] rest = new byte[startupLen - 8];
                await stream.ReadExactlyAsync(rest, ct);
            }

            var init = new List<byte>(256);
            init.Add((byte)'R');
            AddInt32(init, 8);
            AddInt32(init, 0);
            WriteParamStatus(init, "server_version", "16.16");
            WriteParamStatus(init, "client_encoding", "UTF8");
            WriteParamStatus(init, "DateStyle", "ISO, MDY");
            WriteParamStatus(init, "integer_datetimes", "on");
            WriteParamStatus(init, "TimeZone", "UTC");
            init.Add((byte)'K');
            AddInt32(init, 12);
            AddInt32(init, 1);
            AddInt32(init, 2);
            WriteReady(init, (byte)'I');
            await stream.WriteAsync(init.ToArray(), ct);
        }

        private async Task ProcessClientMessagesAsync(NetworkStream stream, SemaphoreSlim writeGate, CancellationToken ct)
        {
            var statements = new Dictionary<string, (string Sql, int[] ParamOids)>(StringComparer.Ordinal);
            var portals = new Dictionary<string, (string Sql, byte[]?[] Params)>(StringComparer.Ordinal);
            byte txState = (byte)'I';
            var outBuf = new List<byte>(4096);
            byte[] msgHeader = new byte[5];

            while (!ct.IsCancellationRequested)
            {
                int read = await ReadHeaderOrEofAsync(stream, msgHeader, ct);
                if (read == 0)
                {
                    break;
                }

                byte msgType = msgHeader[0];
                int len = BinaryPrimitives.ReadInt32BigEndian(msgHeader.AsSpan(1, 4)) - 4;
                byte[] payload = len > 0 ? new byte[len] : [];
                if (len > 0)
                {
                    await stream.ReadExactlyAsync(payload, ct);
                }

                if (msgType == (byte)'X')
                {
                    break;
                }

                txState = await this.DispatchWireMessageAsync(msgType, payload, statements, portals, txState, outBuf, stream, writeGate, ct);
            }
        }

        private async Task<byte> DispatchWireMessageAsync(
            byte msgType,
            byte[] payload,
            Dictionary<string, (string Sql, int[] ParamOids)> statements,
            Dictionary<string, (string Sql, byte[]?[] Params)> portals,
            byte txState,
            List<byte> outBuf,
            NetworkStream stream,
            SemaphoreSlim writeGate,
            CancellationToken ct)
        {
            switch (msgType)
            {
                case (byte)'Q':
                    return await this.HandleSimpleQueryAsync(payload, txState, outBuf, stream, writeGate, ct);
                case (byte)'P':
                    HandleParseMessage(payload, statements, outBuf);
                    return txState;
                case (byte)'B':
                    HandleBindMessage(payload, statements, portals, outBuf);
                    return txState;
                case (byte)'D':
                    return this.HandleDescribeMessage(payload, statements, portals, txState, outBuf, stream, writeGate);
                case (byte)'E':
                    return this.HandleExecuteMessage(payload, portals, txState, outBuf, stream, writeGate);
                case (byte)'C':
                    WriteSimpleFrame(outBuf, (byte)'3');
                    return txState;
                case (byte)'S':
                    WriteReady(outBuf, txState);
                    Interlocked.Increment(ref this.queryRoundTrips);
                    await SendSynchronizedAsync(stream, writeGate, outBuf, ct);
                    this.SignalEmptyGrantWritten(stream);
                    outBuf.Clear();
                    return txState;
                default:
                    return txState;
            }
        }

        private async Task<byte> HandleSimpleQueryAsync(
            byte[] payload,
            byte txState,
            List<byte> outBuf,
            NetworkStream stream,
            SemaphoreSlim writeGate,
            CancellationToken ct)
        {
            string q = ReadNullTerminated(payload, 0, out _);
            UpdateTxState(q, ref txState);
            bool isListen = q.Contains("LISTEN", StringComparison.OrdinalIgnoreCase);
            if (isListen)
            {
                this.listeningClients[stream] = writeGate;
            }

            outBuf.Clear();
            WriteCommandComplete(outBuf, isListen ? "LISTEN" : "OK");
            WriteReady(outBuf, txState);
            Interlocked.Increment(ref this.queryRoundTrips);
            await SendSynchronizedAsync(stream, writeGate, outBuf, ct);
            outBuf.Clear();
            return txState;
        }

        private static void HandleParseMessage(
            byte[] payload,
            Dictionary<string, (string Sql, int[] ParamOids)> statements,
            List<byte> outBuf)
        {
            string stmtName = ReadNullTerminated(payload, 0, out int idx);
            string sql = ReadNullTerminated(payload, idx, out int oidIdx);
            int paramCount = oidIdx + 2 <= payload.Length
                ? BinaryPrimitives.ReadInt16BigEndian(payload.AsSpan(oidIdx, 2))
                : 0;
            int[] paramOids = paramCount > 0 ? new int[paramCount] : [];
            for (int k = 0; k < paramCount; k++)
            {
                int rawOid = BinaryPrimitives.ReadInt32BigEndian(payload.AsSpan(oidIdx + 2 + (k * 4), 4));
                paramOids[k] = rawOid == 0 ? OidText : rawOid;
            }

            statements[stmtName] = (sql, paramOids);
            WriteSimpleFrame(outBuf, (byte)'1');
        }

        private static void HandleBindMessage(
            byte[] payload,
            Dictionary<string, (string Sql, int[] ParamOids)> statements,
            Dictionary<string, (string Sql, byte[]?[] Params)> portals,
            List<byte> outBuf)
        {
            string portalName = ReadNullTerminated(payload, 0, out int idx);
            string stmtName = ReadNullTerminated(payload, idx, out int fmtIdx);
            int numFmt = BinaryPrimitives.ReadInt16BigEndian(payload.AsSpan(fmtIdx, 2));
            int valIdx = fmtIdx + 2 + (numFmt * 2);
            int numParams = BinaryPrimitives.ReadInt16BigEndian(payload.AsSpan(valIdx, 2));
            var boundParams = numParams > 0 ? new byte[]?[numParams] : [];
            int cursor = valIdx + 2;
            for (int p = 0; p < numParams; p++)
            {
                int pLen = BinaryPrimitives.ReadInt32BigEndian(payload.AsSpan(cursor, 4));
                cursor += 4;
                if (pLen < 0)
                {
                    continue;
                }

                boundParams[p] = payload.AsSpan(cursor, pLen).ToArray();
                cursor += pLen;
            }

            string sql = statements.TryGetValue(stmtName, out var stmt) ? stmt.Sql : string.Empty;
            portals[portalName] = (sql, boundParams);
            WriteSimpleFrame(outBuf, (byte)'2');
        }

        private byte HandleDescribeMessage(
            byte[] payload,
            Dictionary<string, (string Sql, int[] ParamOids)> statements,
            Dictionary<string, (string Sql, byte[]?[] Params)> portals,
            byte txState,
            List<byte> outBuf,
            NetworkStream stream,
            SemaphoreSlim writeGate)
        {
            byte target = payload[0];
            string name = ReadNullTerminated(payload, 1, out _);
            string sql;
            if (target == (byte)'S')
            {
                var stmt = statements.TryGetValue(name, out var s) ? s : (string.Empty, Array.Empty<int>());
                WriteParamDescription(outBuf, stmt.Item2);
                sql = stmt.Item1;
            }
            else
            {
                sql = portals.TryGetValue(name, out var p) ? p.Sql : string.Empty;
            }

            var spec = this.ResolveQuery(sql, [], ref txState, executePhase: false, stream, writeGate);
            if (spec.Oids.Length == 0)
            {
                WriteSimpleFrame(outBuf, (byte)'n');
            }
            else
            {
                WriteRowDescription(outBuf, spec.Oids);
            }

            return txState;
        }

        private byte HandleExecuteMessage(
            byte[] payload,
            Dictionary<string, (string Sql, byte[]?[] Params)> portals,
            byte txState,
            List<byte> outBuf,
            NetworkStream stream,
            SemaphoreSlim writeGate)
        {
            string portalName = ReadNullTerminated(payload, 0, out _);
            var portal = portals.TryGetValue(portalName, out var p) ? p : (string.Empty, Array.Empty<byte[]?>());
            var spec = this.ResolveQuery(portal.Item1, portal.Item2, ref txState, executePhase: true, stream, writeGate);
            foreach (var row in spec.Rows)
            {
                WriteDataRow(outBuf, row);
            }

            WriteCommandComplete(outBuf, spec.Tag);
            return txState;
        }

        private RowSpec ResolveQuery(
            string sql,
            byte[]?[] boundParams,
            ref byte txState,
            bool executePhase,
            NetworkStream stream,
            SemaphoreSlim writeGate)
        {
            if (executePhase)
            {
                UpdateTxState(sql, ref txState);
            }

            if (sql.StartsWith("BEGIN", StringComparison.OrdinalIgnoreCase)
                || sql.StartsWith("COMMIT", StringComparison.OrdinalIgnoreCase)
                || sql.StartsWith("ROLLBACK", StringComparison.OrdinalIgnoreCase)
                || sql.StartsWith("SAVEPOINT", StringComparison.OrdinalIgnoreCase)
                || sql.StartsWith("RELEASE", StringComparison.OrdinalIgnoreCase))
            {
                return new RowSpec([], [], "OK");
            }

            if (sql.Contains("LISTEN", StringComparison.OrdinalIgnoreCase))
            {
                if (executePhase)
                {
                    this.listeningClients[stream] = writeGate;
                }

                return new RowSpec([], [], "LISTEN");
            }

            if (sql.Contains("pg_notify", StringComparison.OrdinalIgnoreCase))
            {
                int[] oids = [OidVoid];
                if (!executePhase)
                {
                    return new RowSpec(oids, [], "SELECT 0");
                }

                string notifyPool = boundParams.Length > 0 && boundParams[0] is { } pBytes
                    ? Encoding.UTF8.GetString(pBytes)
                    : Pool;
                this.BroadcastNotification("bifrost_pool_wake", notifyPool);
                return new RowSpec(oids, [[Array.Empty<byte>()]], "SELECT 1");
            }

            if (sql.Contains("grant_workflow_batch", StringComparison.Ordinal))
            {
                int[] oids = [OidText, OidUuid, OidUuid, OidTimestampTz, OidUuid, OidText, OidTimestampTz];
                if (!executePhase)
                {
                    return new RowSpec(oids, [], "SELECT 0");
                }

                int wanted = boundParams.Length > 1 && boundParams[1] is { Length: 4 } w
                    ? BinaryPrimitives.ReadInt32BigEndian(w)
                    : 1;
                int granted = this.TakeBatchGrants(wanted);
                if (granted == 0)
                {
                    Volatile.Read(ref this.emptyGrant)?.Connection = stream;
                    return new RowSpec(oids, [], "SELECT 0");
                }

                var ts = EncodeTimestamp(this.sampleDeadlineUtc);
                var rows = new byte[]?[granted][];
                for (int i = 0; i < granted; i++)
                {
                    rows[i] =
                    [
                        EncodeText(Tenant),
                        EncodeUuid(Guid.NewGuid()),
                        EncodeUuid(Guid.NewGuid()),
                        ts,
                        EncodeUuid(Guid.NewGuid()),
                        EncodeText("{}"),
                        ts,
                    ];
                }

                return new RowSpec(oids, rows, $"SELECT {granted}");
            }

            if (sql.Contains("complete_workflow_batch", StringComparison.Ordinal))
            {
                int[] oids = [OidText, OidUuid, OidInt8, OidTimestampTz];
                if (!executePhase)
                {
                    return new RowSpec(oids, [], "SELECT 0");
                }

                int count = ReadBinaryArrayCount(boundParams.Length > 0 ? boundParams[0] : null);
                var ts = EncodeTimestamp(this.sampleDeadlineUtc);
                var rows = new byte[]?[count][];
                for (int i = 0; i < count; i++)
                {
                    rows[i] = [EncodeText(Tenant), EncodeUuid(Guid.NewGuid()), EncodeInt8(1L), ts];
                }

                return new RowSpec(oids, rows, $"SELECT {count}");
            }

            if (sql.Contains("handoff_workflow_batch", StringComparison.Ordinal))
            {
                int[] oids = [OidBool, OidText, OidUuid, OidUuid, OidInt8, OidTimestampTz, OidUuid, OidText, OidTimestampTz];
                if (!executePhase)
                {
                    return new RowSpec(oids, [], "SELECT 0");
                }

                int count = ReadBinaryArrayCount(boundParams.Length > 0 ? boundParams[0] : null);
                int maxGrants = boundParams.Length > 7 && boundParams[7] is { Length: 4 } mg
                    ? BinaryPrimitives.ReadInt32BigEndian(mg)
                    : 0;
                int granted = this.TakeBatchGrants(maxGrants);
                int total = count + granted;
                var ts = EncodeTimestamp(this.sampleDeadlineUtc);
                var rows = new byte[]?[total][];
                for (int i = 0; i < count; i++)
                {
                    rows[i] = [EncodeBool(true), EncodeText(Tenant), null, EncodeUuid(Guid.NewGuid()), EncodeInt8(1L), ts, null, null, null];
                }

                for (int i = 0; i < granted; i++)
                {
                    rows[count + i] =
                    [
                        EncodeBool(false),
                        EncodeText(Tenant),
                        EncodeUuid(Guid.NewGuid()),
                        EncodeUuid(Guid.NewGuid()),
                        null,
                        ts,
                        EncodeUuid(Guid.NewGuid()),
                        EncodeText("{}"),
                        ts,
                    ];
                }

                return new RowSpec(oids, rows, $"SELECT {total}");
            }

            if (sql.Contains("INSERT INTO bifrost_allocation.generation", StringComparison.Ordinal))
            {
                return new RowSpec([], [], "INSERT 0 1");
            }

            if (sql.Contains("SELECT generation FROM bifrost_allocation.generation", StringComparison.Ordinal))
            {
                return new RowSpec([OidInt8], [[EncodeInt8(1L)]], "SELECT 1");
            }

            if (sql.Contains("INSERT INTO bifrost_allocation.intent", StringComparison.Ordinal))
            {
                if (executePhase && boundParams.Length >= 8 && boundParams[1] is { Length: 16 } invBytes)
                {
                    string tenant = Encoding.UTF8.GetString(boundParams[0]!);
                    Guid invId = new Guid(invBytes, bigEndian: true);
                    string scope = Encoding.UTF8.GetString(boundParams[2]!);
                    long gen = BinaryPrimitives.ReadInt64BigEndian(boundParams[3]!);
                    string pool = Encoding.UTF8.GetString(boundParams[4]!);
                    string opKey = Encoding.UTF8.GetString(boundParams[5]!);
                    byte[] fp = boundParams[6]!;
                    DateTime dl = DecodeTimestamp(boundParams[8]!);
                    this.intents[invId] = new IntentRow
                    {
                        Tenant = tenant,
                        InvocationId = invId,
                        Scope = scope,
                        Generation = gen,
                        Pool = pool,
                        OperationKey = opKey,
                        Fingerprint = fp,
                        DeadlineUtc = dl,
                        Pending = false,
                    };
                }

                return new RowSpec([], [], "INSERT 0 1");
            }

            if (sql.Contains("SELECT workflow_capacity = $2 AND workflow_tenant_capacity = $3", StringComparison.Ordinal))
            {
                return new RowSpec([OidBool], [[EncodeBool(true)]], "SELECT 1");
            }

            if (sql.Contains("INSERT INTO bifrost_allocation.workflow_pending", StringComparison.Ordinal))
            {
                if (executePhase &&
                    boundParams.Length >= 2 &&
                    boundParams[1] is { Length: 16 } invBytes &&
                    this.intents.TryGetValue(new Guid(invBytes, bigEndian: true), out var row))
                {
                    row.Pending = true;
                }

                return new RowSpec([], [], "INSERT 0 1");
            }

            if (sql.Contains("SELECT e.invocation_id IS NOT NULL, e.matches, e.pruned", StringComparison.Ordinal))
            {
                int[] oids = [OidBool, OidBool, OidBool, OidUuid, OidUuid, OidTimestampTz, OidBool, OidBool, OidBool, OidBool];
                if (!executePhase)
                {
                    return new RowSpec(oids, [], "SELECT 0");
                }

                return new RowSpec(
                    oids,
                    [[
                        EncodeBool(true),
                        EncodeBool(true),
                        EncodeBool(false),
                        EncodeUuid(this.sampleInvocationId),
                        null,
                        null,
                        EncodeBool(true),
                        EncodeBool(false),
                        EncodeBool(false),
                        EncodeBool(false),
                    ]],
                    "SELECT 1");
            }

            if (sql.Contains("FROM bifrost_allocation.intent", StringComparison.Ordinal)
                && sql.Contains("request_fingerprint = $7", StringComparison.Ordinal))
            {
                int[] oids = [OidUuid, OidUuid, OidTimestampTz, OidBool, OidBool];
                if (!executePhase)
                {
                    return new RowSpec(oids, [], "SELECT 0");
                }

                Guid invId = boundParams.Length > 1 && boundParams[1] is { Length: 16 } b
                    ? new Guid(b, bigEndian: true)
                    : this.sampleInvocationId;
                if (this.intents.TryGetValue(invId, out var row))
                {
                    return new RowSpec(
                        oids,
                        [[
                            EncodeUuid(row.InvocationId),
                            row.WorkId is { } w ? EncodeUuid(w) : null,
                            row.AdmittedAtUtc is { } a ? EncodeTimestamp(a) : null,
                            EncodeBool(true),
                            EncodeBool(false),
                        ]],
                        "SELECT 1");
                }

                return new RowSpec(oids, [], "SELECT 0");
            }

            if (sql.Contains("SELECT clock_timestamp() >= $9", StringComparison.Ordinal))
            {
                int[] oids = [OidBool, OidBool, OidBool, OidBool];
                if (!executePhase)
                {
                    return new RowSpec(oids, [], "SELECT 0");
                }

                return new RowSpec(
                    oids,
                    [[EncodeBool(false), EncodeBool(false), EncodeBool(false), EncodeBool(false)]],
                    "SELECT 1");
            }

            if (sql.Contains("SELECT last_workflow_tenant, last_workflow_position", StringComparison.Ordinal))
            {
                int[] oids = [OidText, OidInt8];
                if (!executePhase)
                {
                    return new RowSpec(oids, [], "SELECT 0");
                }

                return new RowSpec(oids, [[null, EncodeInt8(1L)]], "SELECT 1");
            }

            if (sql.Contains("SELECT count(*) < $3 AND count(*) FILTER", StringComparison.Ordinal))
            {
                int[] oids = [OidBool, OidBool, OidBool, OidBool];
                if (!executePhase)
                {
                    return new RowSpec(oids, [], "SELECT 0");
                }

                return new RowSpec(
                    oids,
                    [[EncodeBool(true), EncodeBool(false), EncodeBool(false), EncodeBool(false)]],
                    "SELECT 1");
            }

            if (sql.Contains("SELECT (SELECT count(*) FROM (", StringComparison.Ordinal)
                && sql.Contains("LIMIT $9) AS open_rows) >= $9", StringComparison.Ordinal))
            {
                int[] oids = [OidBool];
                if (!executePhase)
                {
                    return new RowSpec(oids, [], "SELECT 0");
                }

                return new RowSpec(oids, [[EncodeBool(false)]], "SELECT 1");
            }

            if (sql.Contains("SELECT tenant, lane_key, scope, generation, invocation_id FROM fast", StringComparison.Ordinal))
            {
                int[] oids = [OidText, OidText, OidText, OidInt8, OidUuid];
                if (!executePhase)
                {
                    return new RowSpec(oids, [], "SELECT 0");
                }

                var pending = this.intents.Values.FirstOrDefault(r => r.Pending && r.WorkId is null);
                if (pending is null)
                {
                    return new RowSpec(oids, [], "SELECT 0");
                }

                return new RowSpec(
                    oids,
                    [[
                        EncodeText(pending.Tenant),
                        EncodeText(string.Empty),
                        EncodeText(pending.Scope),
                        EncodeInt8(pending.Generation),
                        EncodeUuid(pending.InvocationId),
                    ]],
                    "SELECT 1");
            }

            if (sql.Contains("SELECT i.deadline, i.fairness_key, i.pool, i.operation_key", StringComparison.Ordinal))
            {
                int[] oids = [OidTimestampTz, OidText, OidText, OidText, OidBytea, OidTimestampTz, OidBool];
                if (!executePhase)
                {
                    return new RowSpec(oids, [], "SELECT 0");
                }

                Guid invId = boundParams.Length > 3 && boundParams[3] is { Length: 16 } b
                    ? new Guid(b, bigEndian: true)
                    : Guid.Empty;
                if (this.intents.TryGetValue(invId, out var row))
                {
                    return new RowSpec(
                        oids,
                        [[
                            EncodeTimestamp(row.DeadlineUtc),
                            null,
                            EncodeText(row.Pool),
                            EncodeText(row.OperationKey),
                            row.Fingerprint,
                            null,
                            EncodeBool(row.WorkId is null),
                        ]],
                        "SELECT 1");
                }

                return new RowSpec(oids, [], "SELECT 0");
            }

            if (sql.Contains("SELECT i.deadline, i.fairness_key", StringComparison.Ordinal))
            {
                int[] oids = [OidTimestampTz, OidText];
                if (!executePhase)
                {
                    return new RowSpec(oids, [], "SELECT 0");
                }

                Guid invId = boundParams.Length > 3 && boundParams[3] is { Length: 16 } b
                    ? new Guid(b, bigEndian: true)
                    : Guid.Empty;
                DateTime dl = this.intents.TryGetValue(invId, out var row) ? row.DeadlineUtc : this.sampleDeadlineUtc;
                return new RowSpec(oids, [[EncodeTimestamp(dl), null]], "SELECT 1");
            }

            if (sql.Contains("SELECT allocated.admitted_at, timing.now > $5", StringComparison.Ordinal))
            {
                int[] oids = [OidTimestampTz, OidBool];
                if (!executePhase)
                {
                    return new RowSpec(oids, [], "SELECT 0");
                }

                Guid invId = new Guid(boundParams[1]!, bigEndian: true);
                Guid workId = new Guid(boundParams[2]!, bigEndian: true);
                DateTime nowUtc = this.sampleDeadlineUtc.AddMinutes(-5);
                if (this.intents.TryGetValue(invId, out var row))
                {
                    row.WorkId = workId;
                    row.AdmittedAtUtc = nowUtc;
                    row.Pending = false;
                    this.workToInvocation[workId] = invId;
                }

                return new RowSpec(oids, [[EncodeTimestamp(nowUtc), EncodeBool(false)]], "SELECT 1");
            }

            if (sql.Contains("SELECT checks.too_long, checks.expired, checks.invalid_policy, checks.available, allocated.admitted_at", StringComparison.Ordinal))
            {
                int[] oids = [OidBool, OidBool, OidBool, OidBool, OidTimestampTz];
                if (!executePhase)
                {
                    return new RowSpec(oids, [], "SELECT 0");
                }

                Guid workId = new Guid(boundParams[9]!, bigEndian: true);
                Guid invId = new Guid(boundParams[12]!, bigEndian: true);
                DateTime nowUtc = this.sampleDeadlineUtc.AddMinutes(-5);
                if (this.intents.TryGetValue(invId, out var row))
                {
                    row.WorkId = workId;
                    row.AdmittedAtUtc = nowUtc;
                    row.Pending = false;
                    this.workToInvocation[workId] = invId;
                }

                return new RowSpec(
                    oids,
                    [[EncodeBool(false), EncodeBool(false), EncodeBool(false), EncodeBool(true), EncodeTimestamp(nowUtc)]],
                    "SELECT 1");
            }

            if (sql.Contains("SELECT o.revision, o.outcome_kind, o.result_reference", StringComparison.Ordinal))
            {
                int[] oids = [OidInt8, OidInt2, OidText, OidText, OidTimestampTz, OidInt8, OidUuid];
                if (!executePhase)
                {
                    return new RowSpec(oids, [], "SELECT 0");
                }

                Guid invId = boundParams.Length > 2 && boundParams[2] is { Length: 16 } b
                    ? new Guid(b, bigEndian: true)
                    : this.sampleInvocationId;
                if (this.intents.TryGetValue(invId, out var row))
                {
                    return new RowSpec(
                        oids,
                        [[
                            row.Revision > 0 ? EncodeInt8(row.Revision) : null,
                            row.OutcomeKind.HasValue ? EncodeInt2(row.OutcomeKind.Value) : null,
                            row.ResultRef is not null ? EncodeText(row.ResultRef) : null,
                            row.Reason is not null ? EncodeText(row.Reason) : null,
                            row.RecordedAtUtc.HasValue ? EncodeTimestamp(row.RecordedAtUtc.Value) : null,
                            EncodeInt8(row.Generation),
                            row.WorkId.HasValue ? EncodeUuid(row.WorkId.Value) : null,
                        ]],
                        "SELECT 1");
                }

                return new RowSpec(
                    oids,
                    [[null, null, null, null, null, EncodeInt8(1L), EncodeUuid(this.sampleWorkId)]],
                    "SELECT 1");
            }

            if (sql.Contains("SET external_recheck_at = NULL, outcome_kind = $3, revision = revision + 1", StringComparison.Ordinal))
            {
                int[] oids = [OidInt8, OidInt2, OidText, OidText, OidTimestampTz];
                if (!executePhase)
                {
                    return new RowSpec(oids, [], "SELECT 0");
                }

                Guid workId = new Guid(boundParams[1]!, bigEndian: true);
                short kind = BinaryPrimitives.ReadInt16BigEndian(boundParams[2]!);
                string resRef = Encoding.UTF8.GetString(boundParams[3]!);
                string reason = Encoding.UTF8.GetString(boundParams[4]!);
                DateTime nowUtc = this.sampleDeadlineUtc.AddMinutes(-4);
                long rev = 1L;
                if (this.workToInvocation.TryGetValue(workId, out Guid invId) &&
                    this.intents.TryGetValue(invId, out var row))
                {
                    row.Revision++;
                    rev = row.Revision;
                    row.OutcomeKind = kind;
                    row.ResultRef = string.IsNullOrEmpty(resRef) ? null : resRef;
                    row.Reason = string.IsNullOrEmpty(reason) ? null : reason;
                    row.RecordedAtUtc = nowUtc;
                }

                return new RowSpec(
                    oids,
                    [[
                        EncodeInt8(rev),
                        EncodeInt2(kind),
                        string.IsNullOrEmpty(resRef) ? null : EncodeText(resRef),
                        string.IsNullOrEmpty(reason) ? null : EncodeText(reason),
                        EncodeTimestamp(nowUtc),
                    ]],
                    "SELECT 1");
            }

            if (sql.Contains("SELECT EXISTS (SELECT 1 FROM bifrost_allocation.workflow_pending WHERE pool=$1)", StringComparison.Ordinal))
            {
                int[] oids = [OidBool];
                if (!executePhase)
                {
                    return new RowSpec(oids, [], "SELECT 0");
                }

                bool hasPending = this.intents.Values.Any(r => r.Pending && r.WorkId is null);
                return new RowSpec(oids, [[EncodeBool(hasPending)]], "SELECT 1");
            }

            if (sql.Contains("SELECT count(*) FROM bifrost_allocation.workflow_pending WHERE pool = $1 AND tenant = $2", StringComparison.Ordinal))
            {
                int[] oids = [OidInt8];
                if (!executePhase)
                {
                    return new RowSpec(oids, [], "SELECT 0");
                }

                return new RowSpec(oids, [[EncodeInt8(3L)]], "SELECT 1");
            }

            if (sql.Contains("supervisor_waiting IS FALSE AND supervisor_retry_at IS NULL", StringComparison.Ordinal))
            {
                int[] oids = [OidInt8, OidInt8, OidInt8, OidInt8, OidInt8, OidInt8, OidInt8, OidInt8, OidInt8, OidInt8, OidInt8];
                if (!executePhase)
                {
                    return new RowSpec(oids, [], "SELECT 0");
                }

                return new RowSpec(
                    oids,
                    [[
                        EncodeInt8(1L), EncodeInt8(2L), EncodeInt8(0L), EncodeInt8(5L),
                        EncodeInt8(0L), EncodeInt8(0L), EncodeInt8(0L), EncodeInt8(0L),
                        EncodeInt8(0L), EncodeInt8(0L), EncodeInt8(0L),
                    ]],
                    "SELECT 1");
            }

            return new RowSpec([], [], "INSERT 0 1");
        }

        private int TakeBatchGrants(int wanted)
        {
            if (wanted <= 0)
            {
                return 0;
            }

            while (true)
            {
                int rem = Volatile.Read(ref this.remainingBatchGrants);
                if (rem <= 0)
                {
                    return 0;
                }

                int take = Math.Min(rem, wanted);
                if (Interlocked.CompareExchange(ref this.remainingBatchGrants, rem - take, rem) == rem)
                {
                    return take;
                }
            }
        }

        private static async Task SendSynchronizedAsync(NetworkStream stream, SemaphoreSlim gate, List<byte> bytes, CancellationToken ct)
        {
            byte[] arr = bytes.ToArray();
            await gate.WaitAsync(ct);
            try
            {
                await stream.WriteAsync(arr, ct);
            }
            finally
            {
                gate.Release();
            }
        }

        private static int ReadBinaryArrayCount(byte[]? raw)
        {
            if (raw is null || raw.Length < 16)
            {
                return 0;
            }

            int ndim = BinaryPrimitives.ReadInt32BigEndian(raw.AsSpan(0, 4));
            return ndim <= 0 ? 0 : BinaryPrimitives.ReadInt32BigEndian(raw.AsSpan(12, 4));
        }

        private static void UpdateTxState(string sql, ref byte txState)
        {
            if (sql.StartsWith("BEGIN", StringComparison.OrdinalIgnoreCase))
            {
                txState = (byte)'T';
            }
            else if (sql.StartsWith("COMMIT", StringComparison.OrdinalIgnoreCase)
                || sql.StartsWith("ROLLBACK", StringComparison.OrdinalIgnoreCase))
            {
                txState = (byte)'I';
            }
        }

        private static async Task<int> ReadHeaderOrEofAsync(NetworkStream stream, byte[] buf, CancellationToken ct)
        {
            int read = 0;
            while (read < 5)
            {
                int n = await stream.ReadAsync(buf.AsMemory(read, 5 - read), ct);
                if (n == 0)
                {
                    return 0;
                }

                read += n;
            }

            return read;
        }

        private static string ReadNullTerminated(byte[] buf, int offset, out int next)
        {
            int end = Array.IndexOf(buf, (byte)0, offset);
            if (end < 0)
            {
                end = buf.Length;
            }

            next = Math.Min(buf.Length, end + 1);
            return Encoding.UTF8.GetString(buf, offset, end - offset);
        }

        private static void WriteSimpleFrame(List<byte> buf, byte t)
        {
            buf.Add(t);
            AddInt32(buf, 4);
        }

        private static void WriteParamStatus(List<byte> buf, string k, string v)
        {
            byte[] kb = Encoding.UTF8.GetBytes(k);
            byte[] vb = Encoding.UTF8.GetBytes(v);
            buf.Add((byte)'S');
            AddInt32(buf, 4 + kb.Length + 1 + vb.Length + 1);
            buf.AddRange(kb);
            buf.Add(0);
            buf.AddRange(vb);
            buf.Add(0);
        }

        private static void WriteReady(List<byte> buf, byte state)
        {
            buf.Add((byte)'Z');
            AddInt32(buf, 5);
            buf.Add(state);
        }

        private static void WriteCommandComplete(List<byte> buf, string tag)
        {
            byte[] tb = Encoding.UTF8.GetBytes(tag);
            buf.Add((byte)'C');
            AddInt32(buf, 4 + tb.Length + 1);
            buf.AddRange(tb);
            buf.Add(0);
        }

        private static void WriteParamDescription(List<byte> buf, int[] oids)
        {
            buf.Add((byte)'t');
            AddInt32(buf, 6 + (oids.Length * 4));
            AddInt16(buf, (short)oids.Length);
            foreach (int oid in oids)
            {
                AddInt32(buf, oid);
            }
        }

        private static void WriteRowDescription(List<byte> buf, int[] oids)
        {
            buf.Add((byte)'T');
            AddInt32(buf, 6 + (oids.Length * 21));
            AddInt16(buf, (short)oids.Length);
            for (int i = 0; i < oids.Length; i++)
            {
                buf.Add((byte)'c');
                buf.Add((byte)('0' + (i % 10)));
                buf.Add(0);
                AddInt32(buf, 0);
                AddInt16(buf, 0);
                AddInt32(buf, oids[i]);
                AddInt16(buf, oids[i] switch
                {
                    OidBool => 1,
                    OidInt2 => 2,
                    OidInt4 => 4,
                    OidInt8 or OidTimestampTz => 8,
                    OidUuid => 16,
                    _ => -1,
                });
                AddInt32(buf, -1);
                AddInt16(buf, 1);
            }
        }

        private static void WriteDataRow(List<byte> buf, byte[]?[] cols)
        {
            int body = 2;
            foreach (byte[]? c in cols)
            {
                body += 4 + (c?.Length ?? 0);
            }

            buf.Add((byte)'D');
            AddInt32(buf, 4 + body);
            AddInt16(buf, (short)cols.Length);
            foreach (byte[]? c in cols)
            {
                if (c is null)
                {
                    AddInt32(buf, -1);
                }
                else
                {
                    AddInt32(buf, c.Length);
                    buf.AddRange(c);
                }
            }
        }

        private static byte[] EncodeBool(bool v) => [v ? (byte)1 : (byte)0];

        private static byte[] EncodeInt2(short v)
        {
            byte[] b = new byte[2];
            BinaryPrimitives.WriteInt16BigEndian(b, v);
            return b;
        }

        private static byte[] EncodeInt8(long v)
        {
            byte[] b = new byte[8];
            BinaryPrimitives.WriteInt64BigEndian(b, v);
            return b;
        }

        private static byte[] EncodeTimestamp(DateTime utc) => EncodeInt8((utc.Ticks - PgEpoch.Ticks) / 10);

        private static DateTime DecodeTimestamp(byte[] raw) =>
            new(PgEpoch.Ticks + (BinaryPrimitives.ReadInt64BigEndian(raw) * 10), DateTimeKind.Utc);

        private static byte[] EncodeUuid(Guid g)
        {
            byte[] b = new byte[16];
            g.TryWriteBytes(b, bigEndian: true, out _);
            return b;
        }

        private static byte[] EncodeText(string s) => Encoding.UTF8.GetBytes(s);

        private static void AddInt16(List<byte> buf, short v)
        {
            Span<byte> s = stackalloc byte[2];
            BinaryPrimitives.WriteInt16BigEndian(s, v);
            buf.Add(s[0]);
            buf.Add(s[1]);
        }

        private static void AddInt32(List<byte> buf, int v)
        {
            Span<byte> s = stackalloc byte[4];
            BinaryPrimitives.WriteInt32BigEndian(s, v);
            buf.Add(s[0]);
            buf.Add(s[1]);
            buf.Add(s[2]);
            buf.Add(s[3]);
        }

        private sealed class IntentRow
        {
            public string Tenant { get; set; } = string.Empty;

            public Guid InvocationId { get; set; }

            public string Scope { get; set; } = string.Empty;

            public long Generation { get; set; }

            public string Pool { get; set; } = string.Empty;

            public string OperationKey { get; set; } = string.Empty;

            public byte[] Fingerprint { get; set; } = [];

            public DateTime DeadlineUtc { get; set; }

            public bool Pending { get; set; }

            public Guid? WorkId { get; set; }

            public DateTime? AdmittedAtUtc { get; set; }

            public Guid? LeaseId { get; set; }

            public long Revision { get; set; }

            public short? OutcomeKind { get; set; }

            public string? ResultRef { get; set; }

            public string? Reason { get; set; }

            public DateTime? RecordedAtUtc { get; set; }
        }

        private sealed record RowSpec(int[] Oids, byte[]?[][] Rows, string Tag);
    }
}
