using System.Buffers.Binary;
using System.Collections.Immutable;
using System.Diagnostics;
using System.Globalization;
using System.Net.Sockets;
using System.Runtime.CompilerServices;
using System.Text;
using System.Text.Json;

using BenchmarkDotNet.Attributes;
using BenchmarkDotNet.Configs;
using BenchmarkDotNet.Jobs;
using BenchmarkDotNet.Running;
using BenchmarkDotNet.Toolchains.InProcess.Emit;

using Bifrost.Contracts;

using Bifrost.Postgres;

using Microsoft.Extensions.Logging.Abstractions;

using Npgsql;

using NSubstitute;

using Bifrost.Durable.Allocation;
using Bifrost.Durable.Workflow;
using Bifrost.Execution;
using Bifrost.Execution.Continuation;
using Bifrost.Services;
using Bifrost.Services.Compilation;

namespace Bifrost.Durable.Benchmarks;

[MemoryDiagnoser]
public class ManagedAllocatorProbe : IDisposable
{
    private const string Tenant = "tenant-bench";
    private const string Scope = "scope-bench";
    private const string Pool = "pool-bench";
    private const string Schema = "bench.result.v1";
    private const string ReaderDigest = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";

    private LoopbackPgServer? server;
    private NpgsqlDataSource? dataSource;
    private NpgsqlDataSource? pooledDataSource;
    private NpgsqlConnection? connection;
    private PostgresAllocator allocator = null!;
    private DurableOutcomeWriter outcomeWriter = null!;
    private VisitAndResultSession visitDocumentSession = null!;
    private DurableStandaloneJobStore standaloneStore = null!;
    private RemoteJobPrincipal samplePrincipal = null!;
    private JobKeyV1 sampleJobKey = null!;
    private JobStartV1 oversizedStart = null!;
    private JsonDocument oversizedDoc = null!;
    private AllocationRequest request103B = null!;
    private AllocationRequest request4KiB = null!;
    private AllocationLimits keyedExactLimits;
    private AllocationLimits keyedRelaxedLimits;
    private DispatchAddress sampleAddress = null!;
    private DispatchIntent dispatchIntent = null!;
    private AllocationOutcome expectedOutcome103B = null!;
    private AllocationOutcome expectedOutcome4KiB = null!;
    private AllocationDecision sampleDecision4KiB = null!;
    private DurableTypedResult typedResult103B = null!;
    private DurableTypedResult typedResult4KiB = null!;
    private JsonDocument doc103B = null!;
    private JsonDocument doc4KiB = null!;
    private string rawJson103B = null!;
    private string rawJson4KiB = null!;
    private AllocationCompletionItem[] completions32 = null!;
    private AllocationCompletionItem[] completions128 = null!;
    private ScheduledPendingIdentity[] scheduled16 = null!;
    private Guid sampleWorkId;
    private Guid sampleLeaseId;
    private Guid sampleDecisionId;
    private AllocationOutcome sampleSucceeded = null!;

    private LoopbackPgServer Server => this.server ?? throw new InvalidOperationException("Run GlobalSetupAsync before measuring.");
    private NpgsqlDataSource PooledDataSource => this.pooledDataSource ?? throw new InvalidOperationException("Run GlobalSetupAsync before measuring.");
    private NpgsqlConnection Connection => this.connection ?? throw new InvalidOperationException("Run GlobalSetupAsync before measuring.");

    public static async Task<int> Main(string[] args)
    {
        if (args is ["--summary", ..])
        {
            using var probe = new ManagedAllocatorProbe();
            await probe.GlobalSetupAsync();
            await probe.RunDeterministicSummaryAsync(Console.Out);
            return 0;
        }

        var config = ManualConfig.Create(DefaultConfig.Instance)
            .AddJob(Job.ShortRun.WithToolchain(InProcessEmitToolchain.Instance));
        BenchmarkSwitcher.FromAssembly(typeof(ManagedAllocatorProbe).Assembly).Run(args, config);
        return 0;
    }

    [GlobalSetup]
    public async Task GlobalSetupAsync()
    {
        this.allocator = new PostgresAllocator();
        var deadline = new DateTimeOffset(2027, 1, 1, 0, 0, 0, TimeSpan.Zero).AddTicks(7);
        var firstGrantAfter = deadline.AddMinutes(-5).AddTicks(3);
        this.rawJson103B = """{"jobId":"bench-0001","tenant":"tenant-bench","items":[1,2,3,4,5],"mode":"interactive","ok":true}""";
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
        this.rawJson4KiB = sb.ToString();

        this.doc103B = JsonDocument.Parse(this.rawJson103B);
        this.doc4KiB = JsonDocument.Parse(this.rawJson4KiB);
        this.typedResult103B = new DurableTypedResult(Schema, this.doc103B.RootElement);
        this.typedResult4KiB = new DurableTypedResult(Schema, this.doc4KiB.RootElement);

        string digest103B = DurableOutcomeWriter.Digest(this.rawJson103B);
        string digest4KiB = DurableOutcomeWriter.Digest(this.rawJson4KiB);
        this.expectedOutcome103B = new AllocationOutcome(AllocationOutcomeKind.Succeeded, ResultReference: digest103B);
        this.expectedOutcome4KiB = new AllocationOutcome(AllocationOutcomeKind.Succeeded, ResultReference: digest4KiB);

        var jobVersionKey = new VersionedKey("bench-job", 1);
        var invocationId = Guid.Parse("11111111-2222-3333-4444-555555555555");
        this.sampleWorkId = Guid.Parse("aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee");
        this.sampleLeaseId = Guid.Parse("99999999-8888-7777-6666-555555555555");
        this.sampleDecisionId = Guid.Parse("77777777-6666-5555-4444-333333333333");
        this.sampleAddress = new DispatchAddress(Tenant, Scope, 1, invocationId);

        var run = new WorkflowRunIdentity(Tenant, Scope, 1, new VersionedKey("bench-wf", 1), new string('a', 64))
        {
            ActivationId = "act-bench-1",
        };
        this.dispatchIntent = new DispatchIntent(
            run,
            "step-1",
            Guid.Parse("00000000-0000-0000-0000-000000000001"),
            invocationId,
            jobVersionKey,
            "bench.input.v1",
            Schema,
            "op-bench-1",
            deadline,
            ImmutableArray.Create(Encoding.UTF8.GetBytes(this.rawJson103B)))
        {
            Executable = new ActivatedJobExecutable(jobVersionKey, "handler.bench", ReaderDigest, ReaderDigest, ReaderDigest, ReaderDigest),
        };

        this.request103B = new AllocationRequest(
            Tenant,
            Scope,
            1,
            invocationId,
            Pool,
            "op-bench-1",
            this.rawJson103B,
            deadline)
        {
            FairnessKey = "lane-0",
            FirstGrantAfter = firstGrantAfter,
        };
        this.request4KiB = this.request103B with { Payload = this.rawJson4KiB };
        byte[] request103Fingerprint = CallFingerprint(this.request103B);

        this.keyedExactLimits = new AllocationLimits
        {
            Pool = 32,
            PerTenant = 16,
            FairnessKey = new DurableFairnessLimits { Pending = 2048, Concurrency = 8 },
        };

        this.keyedRelaxedLimits = new AllocationLimits
        {
            Pool = 32,
            PerTenant = 16,
            FairnessKey = new DurableFairnessLimits { Pending = 2048, Concurrency = 8 },
            RelaxedPriority = new DurableRelaxedPriority(4, 16),
        };

        this.sampleSucceeded = new AllocationOutcome(AllocationOutcomeKind.Succeeded, ResultReference: digest103B);
        this.sampleDecision4KiB = new AllocationDecision(
            this.sampleDecisionId,
            0,
            "operator-bench",
            "approve result",
            new AllocationOutcome(AllocationOutcomeKind.Succeeded));

        this.completions32 = BuildCompletions(32, this.sampleSucceeded);
        this.completions128 = BuildCompletions(128, this.sampleSucceeded);
        this.scheduled16 = Enumerable.Range(0, 16)
            .Select(i => new ScheduledPendingIdentity(Tenant, Scope, 1, Guid.NewGuid(), $"sched-op-{i}"))
            .ToArray();

        this.samplePrincipal = new RemoteJobPrincipal { TenantId = Tenant, ActorId = "actor-bench" };
        this.sampleJobKey = new JobKeyV1("bench-svc", "bench-job", 1);
        string bigJson = "{\"blob\":\"" + new string('x', 1_049_000) + "\"}";
        this.oversizedDoc = JsonDocument.Parse(bigJson);
        this.oversizedStart = new JobStartV1(1, this.sampleJobKey, "delivery-bench-1", "bench.input.v1", this.oversizedDoc.RootElement);

        string socketDir = ResolveSocketDirectory();
        this.server = new LoopbackPgServer(socketDir, this.request103B, request103Fingerprint, this.sampleWorkId, digest103B, digest4KiB);
        var csb = new NpgsqlConnectionStringBuilder
        {
            Host = socketDir,
            Port = this.server.Port,
            Username = "bench",
            Database = "bench",
            Pooling = false,
            ServerCompatibilityMode = ServerCompatibilityMode.NoTypeLoading,
            NoResetOnClose = true,
        };
        this.dataSource = BifrostNpgsqlDataSourceDefaults.CreatePooled(csb.ConnectionString);
        var pooledCsb = new NpgsqlConnectionStringBuilder(csb.ConnectionString)
        {
            Pooling = true,
            MaxPoolSize = 8,
            MinPoolSize = 0,
            MaxAutoPrepare = 0,
        };
        this.pooledDataSource = BifrostNpgsqlDataSourceDefaults.CreatePooled(pooledCsb.ConnectionString);
        await using (var warm0Scope = await WorkflowConnectionScope.OpenAsync(this.pooledDataSource))
        await using (var warm1Scope = await WorkflowConnectionScope.OpenAsync(this.pooledDataSource))
        {
        }

        this.connection = await WorkflowConnectionScope.OpenRetainedAsync(this.dataSource);

        var route = new DurableJobRoute(new string('a', 64), jobVersionKey, Pool, this.keyedRelaxedLimits);
        var visitDoc = new WorkflowVisitDocument(
            invocationId,
            new DispatchVisit(this.dispatchIntent, DispatchPhase.AwaitingOutcome) { WorkId = this.sampleWorkId },
            route)
        {
            Origin = new StandaloneOrigin(new JobStartKeyV1(1, this.sampleJobKey, "delivery-1"), "actor-bench", "{}"),
        };
        var documentStore = new VisitAndResultStore("bench", new VisitFixture(visitDoc));
        this.visitDocumentSession = documentStore.LightweightSession();
        var transactions = new WorkflowTransactions(
            this.dataSource,
            documentStore,
            Substitute.For<IServiceProvider>(),
            NullLogger<WorkflowTransactions>.Instance);
        this.outcomeWriter = new DurableOutcomeWriter(transactions, this.allocator, new AcceptAllResultReader());

        this.standaloneStore = new DurableStandaloneJobStore(
            transactions,
            this.allocator,
            activations: null!,
            routes: null!,
            new AllowAllJobStartPolicy(),
            [],
            documentStore,
            this.dataSource,
            catalog: null!,
            dispatcher: null!,
            TimeSpan.FromMinutes(5));
    }

    private sealed class VisitFixture(WorkflowVisitDocument visit) : VisitAndResultStore.ITestRecordOverride
    {
        public T? TryLoad<T>(string key, Guid guidId) where T : class =>
            guidId == visit.Id ? visit as T : null;

        public void Store(string kind, string key, Guid guidId, object? entity, bool deleted) =>
            throw new InvalidOperationException("The allocation probe rolls back all pending writes.");
    }

    [GlobalCleanup]
    public void Dispose()
    {
        this.visitDocumentSession?.Dispose();
        this.connection?.Dispose();
        this.pooledDataSource?.Dispose();
        this.dataSource?.Dispose();
        this.server?.Dispose();
        this.doc103B?.Dispose();
        this.doc4KiB?.Dispose();
        this.oversizedDoc?.Dispose();
    }

    [Benchmark]
    public byte[] Fingerprint_103B() => CallFingerprint(this.request103B);

    [Benchmark]
    public byte[] Fingerprint_4KiB() => CallFingerprint(this.request4KiB);

    [Benchmark]
    public string Digest_103B() => DurableOutcomeWriter.Digest(this.rawJson103B);

    [Benchmark]
    public string Digest_4KiB() => DurableOutcomeWriter.Digest(this.rawJson4KiB);

    [Benchmark]
    public string? ValidateResultAndDigest_103B() =>
        CallValidateResult(this.outcomeWriter, this.dispatchIntent, this.expectedOutcome103B, this.typedResult103B);

    [Benchmark]
    public string? ValidateResultAndDigest_4KiB() =>
        CallValidateResult(this.outcomeWriter, this.dispatchIntent, this.expectedOutcome4KiB, this.typedResult4KiB);

    [Benchmark]
    public Guid DeliveryId_Ascii() =>
        DurableStandaloneJobStore.DeliveryId(Tenant, "job", this.sampleJobKey, "delivery-0001-key");

    [Benchmark]
    public Guid DeliveryId_UnicodeEscaped() =>
        DurableStandaloneJobStore.DeliveryId("tenant-αβ/\"quoted\"", "job", this.sampleJobKey, "deliv-ω+1<tag>");

    [Benchmark]
    public ValueTask<JobStartResult> StandaloneStart_Oversized1MiB() =>
        this.standaloneStore.StartAsync(this.samplePrincipal, this.oversizedStart, CancellationToken.None);

    [Benchmark]
    public int PackCompletions_32()
    {
        PostgresAllocator.PackCompletions(
            this.completions32, out var tenants, out _, out _, out _, out _, out _);
        return tenants.Length;
    }

    [Benchmark]
    public int PackCompletions_128()
    {
        PostgresAllocator.PackCompletions(
            this.completions128, out var tenants, out _, out _, out _, out _, out _);
        return tenants.Length;
    }

    [Benchmark]
    public async Task<long> WorkDispatcher_Exact_Drain256_Batch32()
    {
        this.Server.RemainingBatchGrants = 256;
        await using var dispatcher = new PostgresWorkDispatcher(
            this.PooledDataSource,
            Pool,
            this.keyedExactLimits,
            (_, _) => ValueTask.FromResult(this.sampleSucceeded),
            new PostgresWorkDispatcherOptions
            {
                WorkerCount = 4,
                PrefetchPerWorker = 7,
                MaxGrantBatchSize = 32,
                CompletionBatchSize = 32,
                CompletionFlushInterval = TimeSpan.Zero,
                PollDelay = TimeSpan.Zero,
            });
        return await dispatcher.DrainAsync();
    }

    [Benchmark]
    public async Task<long> WorkDispatcher_ShardedRelaxed_Drain256_Shards2()
    {
        this.Server.RemainingBatchGrants = 256;
        await using var dispatcher = new PostgresWorkDispatcher(
            this.PooledDataSource,
            Pool,
            this.keyedRelaxedLimits,
            (_, _) => ValueTask.FromResult(this.sampleSucceeded),
            new PostgresWorkDispatcherOptions
            {
                WorkerCount = 4,
                PrefetchPerWorker = 7,
                MaxShardSessions = 2,
                MaxGrantBatchSize = 32,
                CompletionBatchSize = 32,
                CompletionFlushInterval = TimeSpan.Zero,
                PollDelay = TimeSpan.Zero,
            });
        return await dispatcher.DrainAsync();
    }

    [Benchmark]
    public async Task<long> WorkDispatcher_ShardedRelaxed_Drain1024_Shards2()
    {
        this.Server.RemainingBatchGrants = 1024;
        await using var dispatcher = new PostgresWorkDispatcher(
            this.PooledDataSource,
            Pool,
            this.keyedRelaxedLimits,
            (_, _) => ValueTask.FromResult(this.sampleSucceeded),
            new PostgresWorkDispatcherOptions
            {
                WorkerCount = 4,
                PrefetchPerWorker = 15,
                MaxShardSessions = 2,
                MaxGrantBatchSize = 32,
                CompletionBatchSize = 32,
                CompletionFlushInterval = TimeSpan.Zero,
                PollDelay = TimeSpan.Zero,
            });
        return await dispatcher.DrainAsync();
    }

    [Benchmark]
    public Task<IReadOnlyList<AllocatedWorkGrant>> GrantBatch_32()
    {
        this.Server.RemainingBatchGrants = 32;
        return this.allocator.GrantBatchAsync(this.Connection, Pool, 32, this.keyedRelaxedLimits, TimeSpan.FromMinutes(5));
    }

    [Benchmark]
    public Task<IReadOnlyList<AppliedOutcomeItem>> CompleteBatch_32() =>
        this.allocator.CompleteBatchAsync(this.Connection, this.completions32);

    [Benchmark]
    public Task<AllocationHandoffResult> HandoffBatch_32()
    {
        this.Server.RemainingBatchGrants = 32;
        return this.allocator.HandoffBatchAsync(
            this.Connection, this.completions32, Pool, 32, this.keyedRelaxedLimits, TimeSpan.FromMinutes(5));
    }

    /// <remarks>
    /// Each iteration starts from the same awaiting-outcome visit. The transaction never commits.
    /// </remarks>
    [Benchmark]
    public async Task<OutcomeResult> OutcomeWriter_DecideInTx_4KiB()
    {
        this.visitDocumentSession.EjectAllPendingChanges();
        this.Server.OutcomeResultIs4KiB = true;
        await using var tx = await this.Connection.BeginTransactionAsync();
        await using var ctx = new WorkflowTransactionContext(
            tx,
            this.visitDocumentSession,
            outbox: null!,
            ExecutionTransaction.Outcome,
            this.sampleAddress.InvocationId,
            observer: null,
            recovery: null);
        return await this.outcomeWriter.DecideInTransactionAsync(
            ctx,
            this.sampleAddress,
            this.sampleWorkId,
            this.sampleDecision4KiB,
            this.typedResult4KiB,
            CancellationToken.None);
    }

    [Benchmark]
    public async Task<GenerationAdvanceResult> AdvanceGeneration_Gen1()
    {
        await using var tx = await this.Connection.BeginTransactionAsync();
        return await this.allocator.AdvanceGenerationAsync(tx, Tenant, Scope, 1);
    }

    [Benchmark]
    public async Task<IntentStatus> RecordWorkflowIntent_WarmPool()
    {
        await using var tx = await this.Connection.BeginTransactionAsync();
        return await this.allocator.RecordWorkflowIntentAsync(
            tx,
            this.request103B,
            new WorkflowPendingLimits { Pool = 256, PerTenant = 256 },
            5,
            this.keyedRelaxedLimits,
            CancellationToken.None);
    }

    [Benchmark]
    public async Task<AdmissionResult> GrantNext_Accepted()
    {
        this.Server.Saturated = false;
        await using var tx = await this.Connection.BeginTransactionAsync();
        var (_, result) = await this.allocator.GrantNextWorkflowAsync(
            tx,
            Pool,
            this.keyedRelaxedLimits,
            static (_, _) => ValueTask.FromResult<DateTimeOffset?>(DateTimeOffset.MaxValue),
            CancellationToken.None);
        return result;
    }

    [Benchmark]
    public async Task<AdmissionResult> GrantNext_Saturated_Full()
    {
        this.Server.Saturated = true;
        await using var tx = await this.Connection.BeginTransactionAsync();
        var (_, result) = await this.allocator.GrantNextWorkflowAsync(
            tx,
            Pool,
            this.keyedRelaxedLimits,
            static (_, _) => ValueTask.FromResult<DateTimeOffset?>(DateTimeOffset.MaxValue),
            CancellationToken.None);
        return result;
    }

    [Benchmark]
    public async Task<AdmissionResult> AdmitWorkflow_Deferred_Full()
    {
        this.Server.Saturated = true;
        await using var tx = await this.Connection.BeginTransactionAsync();
        return await this.allocator.AdmitWorkflowAsync(
            tx,
            this.request103B,
            this.keyedRelaxedLimits,
            CancellationToken.None,
            allowNewAllocation: false);
    }

    [Benchmark]
    public async Task<OutcomeResult> CompleteAsync_Applied()
    {
        this.Server.OutcomeResultIs4KiB = false;
        await using var tx = await this.Connection.BeginTransactionAsync();
        return await this.allocator.CompleteAsync(
            tx,
            Tenant,
            this.sampleWorkId,
            this.sampleLeaseId,
            this.sampleSucceeded);
    }

    [Benchmark]
    public async Task<OutcomeResult> RequestStopAsync_Unleased()
    {
        await using var tx = await this.Connection.BeginTransactionAsync();
        return await this.allocator.RequestStopAsync(
            tx,
            Tenant,
            this.sampleWorkId,
            this.sampleDecisionId,
            "operator-1",
            "withdraw queued work",
            CancellationToken.None);
    }

    [Benchmark]
    public async Task CloseScheduledPending_Count16()
    {
        await using var tx = await this.Connection.BeginTransactionAsync();
        await PostgresAllocator.CloseScheduledPendingAsync(tx, this.scheduled16, CancellationToken.None);
    }

    public async Task RunDeterministicSummaryAsync(TextWriter output)
    {
        await output.WriteLineAsync("### Pure Managed CPU & Allocation Microbenchmarks (No I/O)");
        await output.WriteLineAsync();
        await output.WriteLineAsync("| Operation | Mean (ns) | P95 (ns) | Ops/sec | Allocated (B) |");
        await output.WriteLineAsync("|---|---:|---:|---:|---:|");

        await MeasureSyncAsync(output, "Fingerprint (103 B)", 8000, () => this.Fingerprint_103B());
        await MeasureSyncAsync(output, "Fingerprint (4 KiB)", 8000, () => this.Fingerprint_4KiB());
        await MeasureSyncAsync(output, "DurableOutcomeWriter.Digest (103 B)", 8000, () => this.Digest_103B());
        await MeasureSyncAsync(output, "DurableOutcomeWriter.Digest (4 KiB)", 8000, () => this.Digest_4KiB());
        await MeasureSyncAsync(output, "ValidateResult + Digest (103 B)", 6000, () => this.ValidateResultAndDigest_103B());
        await MeasureSyncAsync(output, "ValidateResult + Digest (4 KiB)", 4000, () => this.ValidateResultAndDigest_4KiB());
        await MeasureSyncAsync(output, "DurableStandaloneJobStore.DeliveryId (ASCII)", 8000, () => this.DeliveryId_Ascii());
        await MeasureSyncAsync(output, "DurableStandaloneJobStore.DeliveryId (Unicode/Escaped)", 8000, () => this.DeliveryId_UnicodeEscaped());
        await MeasureSyncAsync(output, "StandaloneStart Oversized Guard (1.05 MiB)", 400, () =>
        {
            var task = this.StandaloneStart_Oversized1MiB();
            if (!task.IsCompleted)
            {
                throw new InvalidOperationException("Oversized guard must complete synchronously.");
            }

            return task.GetAwaiter().GetResult();
        });
        await MeasureSyncAsync(output, "PackCompletions (32 items)", 8000, () => this.PackCompletions_32());
        await MeasureSyncAsync(output, "PackCompletions (128 items)", 6000, () => this.PackCompletions_128());

        await output.WriteLineAsync();
        await output.WriteLineAsync("### Loopback PostgreSQL Wire-Protocol, Batch Dispatcher & Allocator Benchmarks (0-ms Unix-Socket Responder)");
        await output.WriteLineAsync();
        await output.WriteLineAsync("| Operation | Mean (us) | P95 (us) | Ops/sec | Allocated (B) | SQL RTs/op | Wire TX (B/op) |");
        await output.WriteLineAsync("|---|---:|---:|---:|---:|---:|---:|");

        await this.MeasureDbAsync(output, "PostgresWorkDispatcher.DrainAsync Exact (256 items, batch=32)", 200, txOverheadRts: 0, async () =>
        {
            long drained = await this.WorkDispatcher_Exact_Drain256_Batch32();
            if (drained != 256)
            {
                throw new InvalidOperationException($"Expected 256 drained, got {drained}.");
            }
        });

        await this.MeasureDbAsync(output, "PostgresWorkDispatcher.DrainAsync ShardedRelaxed (256 items, 2 shards)", 200, txOverheadRts: 0, async () =>
        {
            long drained = await this.WorkDispatcher_ShardedRelaxed_Drain256_Shards2();
            if (drained != 256)
            {
                throw new InvalidOperationException($"Expected 256 drained, got {drained}.");
            }
        });

        await this.MeasureDbAsync(output, "PostgresWorkDispatcher.DrainAsync ShardedRelaxed (1024 items, 2 shards)", 150, txOverheadRts: 0, async () =>
        {
            long drained = await this.WorkDispatcher_ShardedRelaxed_Drain1024_Shards2();
            if (drained != 1024)
            {
                throw new InvalidOperationException($"Expected 1024 drained, got {drained}.");
            }
        });

        await this.MeasureDbAsync(output, "PostgresAllocator.GrantBatchAsync (32 leased)", 1500, txOverheadRts: 0, async () =>
        {
            var grants = await this.GrantBatch_32();
            if (grants.Count != 32)
            {
                throw new InvalidOperationException($"Expected 32 grants, got {grants.Count}.");
            }
        });

        await this.MeasureDbAsync(output, "PostgresAllocator.CompleteBatchAsync (32 items)", 1500, txOverheadRts: 0, async () =>
        {
            var applied = await this.CompleteBatch_32();
            if (applied.Count != 32)
            {
                throw new InvalidOperationException($"Expected 32 completions, got {applied.Count}.");
            }
        });

        await this.MeasureDbAsync(output, "PostgresAllocator.HandoffBatchAsync (32+32 items)", 1500, txOverheadRts: 0, async () =>
        {
            var handoff = await this.HandoffBatch_32();
            if (handoff.Completed.Count != 32 || handoff.Granted.Count != 32)
            {
                throw new InvalidOperationException($"Expected 32+32 handoff, got {handoff.Completed.Count}+{handoff.Granted.Count}.");
            }
        });

        await this.MeasureDbAsync(output, "DurableOutcomeWriter.DecideInTx (4 KiB result)", 1500, txOverheadRts: 2, async () =>
        {
            var res = await this.OutcomeWriter_DecideInTx_4KiB();
            if (res.Status != OutcomeStatus.Applied)
            {
                throw new InvalidOperationException($"Expected Applied, got {res.Status}.");
            }
        });

        await this.MeasureDbAsync(output, "AdvanceGenerationAsync (gen=1)", 2000, txOverheadRts: 2, async () =>
        {
            var r = await this.AdvanceGeneration_Gen1();
            if (!r.Active)
            {
                throw new InvalidOperationException("Expected active generation.");
            }
        });

        await this.MeasureDbAsync(output, "RecordWorkflowIntentAsync (warm pool)", 1500, txOverheadRts: 2, async () =>
        {
            var s = await this.RecordWorkflowIntent_WarmPool();
            if (s != IntentStatus.Recorded)
            {
                throw new InvalidOperationException($"Expected Recorded, got {s}.");
            }
        });

        await this.MeasureDbAsync(output, "GrantNextWorkflowAsync (Accepted)", 1500, txOverheadRts: 2, async () =>
        {
            var r = await this.GrantNext_Accepted();
            if (r.Status != AdmissionStatus.Accepted)
            {
                throw new InvalidOperationException($"Expected Accepted, got {r.Status}.");
            }
        });

        await this.MeasureDbAsync(output, "GrantNextWorkflowAsync (Saturated Full)", 2000, txOverheadRts: 2, async () =>
        {
            var r = await this.GrantNext_Saturated_Full();
            if (r.Status != AdmissionStatus.Full)
            {
                throw new InvalidOperationException($"Expected Full, got {r.Status}.");
            }
        });

        await this.MeasureDbAsync(output, "AdmitWorkflowAsync (Deferred Full)", 2000, txOverheadRts: 2, async () =>
        {
            var r = await this.AdmitWorkflow_Deferred_Full();
            if (r.Status != AdmissionStatus.Full)
            {
                throw new InvalidOperationException($"Expected Full, got {r.Status}.");
            }
        });

        await this.MeasureDbAsync(output, "CompleteAsync (Applied)", 2000, txOverheadRts: 2, async () =>
        {
            var r = await this.CompleteAsync_Applied();
            if (r.Status != OutcomeStatus.Applied)
            {
                throw new InvalidOperationException($"Expected Applied, got {r.Status}.");
            }
        });

        await this.MeasureDbAsync(output, "RequestStopAsync (Unleased)", 2000, txOverheadRts: 2, async () =>
        {
            var r = await this.RequestStopAsync_Unleased();
            if (r.Status != OutcomeStatus.Applied || r.Receipt?.Outcome.Kind != AllocationOutcomeKind.Cancelled)
            {
                throw new InvalidOperationException($"Expected Cancelled Applied, got {r.Status}.");
            }
        });

        await this.MeasureDbAsync(output, "CloseScheduledPendingAsync (16 items)", 2000, txOverheadRts: 2, () => this.CloseScheduledPending_Count16());
    }

    private static AllocationCompletionItem[] BuildCompletions(int count, AllocationOutcome outcome)
    {
        var items = new AllocationCompletionItem[count];
        for (int i = 0; i < count; i++)
        {
            items[i] = new AllocationCompletionItem(
                Tenant,
                new Guid(i + 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11),
                new Guid(i + 1001, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11),
                outcome);
        }

        return items;
    }

    private static async Task MeasureSyncAsync<T>(TextWriter output, string name, int iterations, Func<T> action)
    {
        int warmup = Math.Min(500, Math.Max(30, iterations / 4));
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

    private async Task MeasureDbAsync(TextWriter output, string name, int iterations, int txOverheadRts, Func<Task> action)
    {
        int warmup = Math.Min(150, Math.Max(20, iterations / 5));
        for (int i = 0; i < warmup; i++)
        {
            await action();
        }

        GC.Collect();
        GC.WaitForPendingFinalizers();
        GC.Collect();

        var loopback = this.Server;
        loopback.ResetCounters();
        await action();
        long rtsSingle = Math.Max(0, loopback.QueryRoundTrips - txOverheadRts);
        long wireTxSingle = loopback.BytesReceivedFromClient;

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
            FormattableString.Invariant($"| {name} | {meanUs:F2} | {p95Us:F2} | {opsPerSec:F0} | {allocPerOp} | {rtsSingle} | {wireTxSingle} |"));
    }

    private static string ResolveSocketDirectory()
    {
        var candidates = new List<string?>
        {
            Environment.GetEnvironmentVariable("BENCH_SOCKET_DIR"),
            Environment.GetEnvironmentVariable("TMPDIR"),
            Path.GetTempPath(),
        };
        if (Environment.GetEnvironmentVariable("DOTNET_CLI_HOME") is { Length: > 0 } cliHome)
        {
            var info = new DirectoryInfo(cliHome);
            candidates.Add(info.Parent?.FullName);
            candidates.Add(info.Parent?.Parent?.FullName);
        }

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

        throw new InvalidOperationException("No writable directory <= 88 chars available for Unix domain socket.");
    }

    [UnsafeAccessor(UnsafeAccessorKind.StaticMethod, Name = "Fingerprint")]
    private static extern byte[] CallFingerprint(PostgresAllocator? target, AllocationRequest request);

    private static byte[] CallFingerprint(AllocationRequest request) => CallFingerprint(null, request);

    [UnsafeAccessor(UnsafeAccessorKind.Method, Name = "ValidateResult")]
    private static extern string? CallValidateResult(
        DurableOutcomeWriter writer,
        DispatchIntent intent,
        AllocationOutcome outcome,
        DurableTypedResult? result);

    private sealed class AcceptAllResultReader : IDurableResultReader
    {
        public bool Accepts(string schema, string readerDigest, JsonElement result) =>
            schema == Schema && readerDigest == ReaderDigest && result.ValueKind == JsonValueKind.Object;
    }

    private sealed class AllowAllJobStartPolicy : IJobStartPolicy
    {
        public ValueTask<JobStartAccess> AuthorizeAsync(
            RemoteJobPrincipal principal,
            JobKeyV1 job,
            JobStartOperation operation,
            CancellationToken cancellationToken) =>
            ValueTask.FromResult(JobStartAccess.Allowed);
    }

    private sealed class LoopbackPgServer : IDisposable
    {
        private const int OidBool = 16;
        private const int OidBytea = 17;
        private const int OidInt8 = 20;
        private const int OidInt2 = 21;
        private const int OidInt4 = 23;
        private const int OidText = 25;
        private const int OidTimestampTz = 1184;
        private const int OidUuid = 2950;
        private static readonly DateTime PgEpoch = new(2000, 1, 1, 0, 0, 0, DateTimeKind.Utc);

        private readonly string socketPath;
        private readonly Socket listener;
        private readonly CancellationTokenSource cts = new();
        private readonly Task acceptLoop;
        private readonly AllocationRequest sampleRequest;
        private readonly string sampleFairnessKey;
        private readonly byte[] sampleFingerprint;
        private readonly Guid sampleWorkId;
        private readonly string digest103B;
        private readonly string digest4KiB;
        private readonly byte[]?[][] prebuiltGrantRows;
        private readonly byte[]?[][] prebuiltCompletedRows;
        private readonly byte[]?[][] prebuiltHandoffCompletedRows;
        private readonly byte[]?[][] prebuiltHandoffGrantedRows;
        private readonly byte[]?[][][] prebuiltShardGrantRows;
        private readonly byte[]?[][] prebuiltShardHandoffCompletedRows;
        private readonly byte[]?[][][] prebuiltShardHandoffGrantedRows;
        private long queryRoundTrips;
        private long bytesSent;
        private long bytesReceived;
        private int remainingBatchGrants;

        public LoopbackPgServer(
            string directory,
            AllocationRequest sampleRequest,
            byte[] sampleFingerprint,
            Guid sampleWorkId,
            string digest103B,
            string digest4KiB)
        {
            this.sampleRequest = sampleRequest;
            this.sampleFairnessKey = sampleRequest.FairnessKey ?? throw new ArgumentException("The keyed probe needs a fairness key.", nameof(sampleRequest));
            this.sampleFingerprint = sampleFingerprint;
            this.sampleWorkId = sampleWorkId;
            this.digest103B = digest103B;
            this.digest4KiB = digest4KiB;
            this.Port = Random.Shared.Next(15000, 55000);
            this.socketPath = Path.Combine(directory, $".s.PGSQL.{this.Port}");
            if (File.Exists(this.socketPath))
            {
                File.Delete(this.socketPath);
            }

            var admittedTs = EncodeTimestamp(sampleRequest.Deadline.UtcDateTime.AddMinutes(-5));
            var expiresTs = EncodeTimestamp(sampleRequest.Deadline.UtcDateTime.AddMinutes(5));
            var payloadBytes = EncodeText(sampleRequest.Payload);
            var tenantBytes = EncodeText(sampleRequest.Tenant);
            this.prebuiltGrantRows = new byte[128][][];
            this.prebuiltCompletedRows = new byte[128][][];
            this.prebuiltHandoffCompletedRows = new byte[128][][];
            this.prebuiltHandoffGrantedRows = new byte[128][][];
            this.prebuiltShardGrantRows = new byte[4][][][];
            this.prebuiltShardHandoffCompletedRows = new byte[128][][];
            this.prebuiltShardHandoffGrantedRows = new byte[4][][][];
            for (int s = 0; s < 4; s++)
            {
                this.prebuiltShardGrantRows[s] = new byte[128][][];
                this.prebuiltShardHandoffGrantedRows[s] = new byte[128][][];
            }

            for (int i = 0; i < 128; i++)
            {
                var inv = new Guid(i + 1, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10);
                var wid = new Guid(i + 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11);
                var lid = new Guid(i + 1001, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11);
                var rankBytes = EncodeInt8(i % 8);
                this.prebuiltGrantRows[i] =
                [
                    tenantBytes,
                    EncodeUuid(inv),
                    EncodeUuid(wid),
                    admittedTs,
                    EncodeUuid(lid),
                    payloadBytes,
                    expiresTs,
                ];
                this.prebuiltCompletedRows[i] =
                [
                    tenantBytes,
                    EncodeUuid(wid),
                    EncodeInt8(1L),
                    admittedTs,
                ];
                this.prebuiltHandoffCompletedRows[i] =
                [
                    EncodeBool(true),
                    tenantBytes,
                    null,
                    EncodeUuid(wid),
                    EncodeInt8(1L),
                    admittedTs,
                    null,
                    null,
                    null,
                ];
                this.prebuiltHandoffGrantedRows[i] =
                [
                    EncodeBool(false),
                    tenantBytes,
                    EncodeUuid(inv),
                    EncodeUuid(wid),
                    null,
                    admittedTs,
                    EncodeUuid(lid),
                    payloadBytes,
                    expiresTs,
                ];
                this.prebuiltShardHandoffCompletedRows[i] =
                [
                    EncodeBool(true),
                    tenantBytes,
                    null,
                    EncodeUuid(wid),
                    EncodeInt8(1L),
                    admittedTs,
                    null,
                    null,
                    null,
                    null,
                    null,
                ];
                for (int s = 0; s < 4; s++)
                {
                    var shardBytes = EncodeInt4(s);
                    this.prebuiltShardGrantRows[s][i] =
                    [
                        tenantBytes,
                        EncodeUuid(inv),
                        EncodeUuid(wid),
                        admittedTs,
                        EncodeUuid(lid),
                        payloadBytes,
                        expiresTs,
                        rankBytes,
                        shardBytes,
                    ];
                    this.prebuiltShardHandoffGrantedRows[s][i] =
                    [
                        EncodeBool(false),
                        tenantBytes,
                        EncodeUuid(inv),
                        EncodeUuid(wid),
                        null,
                        admittedTs,
                        EncodeUuid(lid),
                        payloadBytes,
                        expiresTs,
                        rankBytes,
                        shardBytes,
                    ];
                }
            }

            this.listener = new Socket(AddressFamily.Unix, SocketType.Stream, ProtocolType.Unspecified);
            this.listener.Bind(new UnixDomainSocketEndPoint(this.socketPath));
            this.listener.Listen(8);
            this.acceptLoop = Task.Run(() => this.AcceptAsync(this.cts.Token));
        }

        public int Port { get; }

        public bool Saturated { get; set; }

        public bool OutcomeResultIs4KiB { get; set; }

        public int RemainingBatchGrants
        {
            get => Volatile.Read(ref this.remainingBatchGrants);
            set => Volatile.Write(ref this.remainingBatchGrants, value);
        }

        public long QueryRoundTrips => Interlocked.Read(ref this.queryRoundTrips);

        public long BytesSentToClient => Interlocked.Read(ref this.bytesSent);

        public long BytesReceivedFromClient => Interlocked.Read(ref this.bytesReceived);

        public void ResetCounters()
        {
            Interlocked.Exchange(ref this.queryRoundTrips, 0);
            Interlocked.Exchange(ref this.bytesSent, 0);
            Interlocked.Exchange(ref this.bytesReceived, 0);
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

                _ = Task.Run(() => this.HandleClientAsync(client, ct), CancellationToken.None);
            }
        }

        private async Task HandleClientAsync(Socket socket, CancellationToken ct)
        {
            await using var stream = new NetworkStream(socket, ownsSocket: true);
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

            var startupReply = new List<byte>(256);
            WriteAuthOk(startupReply);
            WriteParamStatus(startupReply, "server_version", "16.16");
            WriteParamStatus(startupReply, "client_encoding", "UTF8");
            WriteParamStatus(startupReply, "DateStyle", "ISO, MDY");
            WriteParamStatus(startupReply, "integer_datetimes", "on");
            WriteParamStatus(startupReply, "TimeZone", "UTC");
            WriteBackendKey(startupReply);
            WriteReady(startupReply, (byte)'I');
            await this.SendAsync(stream, startupReply, ct);

            var statements = new Dictionary<string, StatementSpec>(StringComparer.Ordinal);
            var portals = new Dictionary<string, PortalSpec>(StringComparer.Ordinal);
            byte txState = (byte)'I';
            var outBuf = new List<byte>(8192);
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

                Interlocked.Add(ref this.bytesReceived, 5 + len);

                if (msgType == (byte)'X')
                {
                    break;
                }

                if (msgType == (byte)'Q')
                {
                    string q = ReadNullTerminated(payload, 0, out _);
                    UpdateTxState(q, ref txState);
                    outBuf.Clear();
                    WriteCommandComplete(outBuf, "OK");
                    WriteReady(outBuf, txState);
                    Interlocked.Increment(ref this.queryRoundTrips);
                    await this.SendAsync(stream, outBuf, ct);
                    outBuf.Clear();
                    continue;
                }

                txState = await this.DispatchWireMessageAsync(msgType, payload, statements, portals, txState, outBuf, stream, ct);
            }
        }

        private async Task<byte> DispatchWireMessageAsync(
            byte msgType,
            byte[] payload,
            Dictionary<string, StatementSpec> statements,
            Dictionary<string, PortalSpec> portals,
            byte txState,
            List<byte> outBuf,
            NetworkStream stream,
            CancellationToken ct)
        {
            switch (msgType)
            {
                case (byte)'P':
                    HandleParseMessage(payload, statements, outBuf);
                    return txState;
                case (byte)'B':
                    HandleBindMessage(payload, statements, portals, outBuf);
                    return txState;
                case (byte)'D':
                    return this.HandleDescribeMessage(payload, statements, portals, txState, outBuf);
                case (byte)'E':
                    return this.HandleExecuteMessage(payload, portals, txState, outBuf);
                case (byte)'C':
                    WriteSimpleFrame(outBuf, (byte)'3');
                    return txState;
                case (byte)'S':
                    WriteReady(outBuf, txState);
                    Interlocked.Increment(ref this.queryRoundTrips);
                    await this.SendAsync(stream, outBuf, ct);
                    outBuf.Clear();
                    return txState;
                default:
                    return txState;
            }
        }

        private static void HandleParseMessage(
            byte[] payload,
            Dictionary<string, StatementSpec> statements,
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

            statements[stmtName] = new StatementSpec(sql, paramOids);
            WriteSimpleFrame(outBuf, (byte)'1');
        }

        private static void HandleBindMessage(
            byte[] payload,
            Dictionary<string, StatementSpec> statements,
            Dictionary<string, PortalSpec> portals,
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
            portals[portalName] = new PortalSpec(sql, boundParams);
            WriteSimpleFrame(outBuf, (byte)'2');
        }

        private byte HandleDescribeMessage(
            byte[] payload,
            Dictionary<string, StatementSpec> statements,
            Dictionary<string, PortalSpec> portals,
            byte txState,
            List<byte> outBuf)
        {
            byte target = payload[0];
            string name = ReadNullTerminated(payload, 1, out _);
            string sql;
            if (target == (byte)'S')
            {
                var stmt = statements.TryGetValue(name, out var s) ? s : new StatementSpec(string.Empty, []);
                WriteParamDescription(outBuf, stmt.ParamOids);
                sql = stmt.Sql;
            }
            else
            {
                sql = portals.TryGetValue(name, out var p) ? p.Sql : string.Empty;
            }

            var spec = this.ResolveQuery(sql, [], ref txState, executePhase: false);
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
            Dictionary<string, PortalSpec> portals,
            byte txState,
            List<byte> outBuf)
        {
            string portalName = ReadNullTerminated(payload, 0, out _);
            var portal = portals.TryGetValue(portalName, out var p) ? p : new PortalSpec(string.Empty, []);
            var spec = this.ResolveQuery(portal.Sql, portal.Params, ref txState, executePhase: true);
            foreach (var row in spec.Rows)
            {
                WriteDataRow(outBuf, row);
            }

            WriteCommandComplete(outBuf, spec.Tag);
            return txState;
        }

        private async Task SendAsync(NetworkStream stream, List<byte> bytes, CancellationToken ct)
        {
            byte[] arr = bytes.ToArray();
            Interlocked.Add(ref this.bytesSent, arr.Length);
            await stream.WriteAsync(arr, ct);
        }

        /// <remarks>
        /// The allocator inserts under the generation lock and returns zero for a fresh intent. The fused first outcome includes
        /// the invocation after the five journal columns.
        /// </remarks>
        private RowSpec ResolveQuery(string sql, byte[]?[] boundParams, ref byte txState, bool executePhase)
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

            if (sql.Contains("grant_workflow_batch", StringComparison.Ordinal))
            {
                int[] oids = [OidText, OidUuid, OidUuid, OidTimestampTz, OidUuid, OidText, OidTimestampTz];
                if (!executePhase)
                {
                    return new RowSpec(oids, [], "SELECT 0");
                }

                int wanted = boundParams.Length > 1 && boundParams[1] is { Length: 4 } w
                    ? BinaryPrimitives.ReadInt32BigEndian(w)
                    : 0;
                int granted = this.TakeBatchGrants(wanted);
                var rows = granted == 0 ? [] : this.prebuiltGrantRows.AsSpan(0, granted).ToArray();
                return new RowSpec(oids, rows, $"SELECT {granted}");
            }

            if (sql.Contains("complete_workflow_batch", StringComparison.Ordinal))
            {
                int[] oids = [OidText, OidUuid, OidInt8, OidTimestampTz];
                if (!executePhase)
                {
                    return new RowSpec(oids, [], "SELECT 0");
                }

                int completed = ReadBinaryArrayCount(boundParams.Length > 0 ? boundParams[0] : null);
                var rows = completed == 0 ? [] : this.prebuiltCompletedRows.AsSpan(0, completed).ToArray();
                return new RowSpec(oids, rows, $"SELECT {completed}");
            }

            if (sql.Contains("handoff_workflow_batch", StringComparison.Ordinal))
            {
                int[] oids = [OidBool, OidText, OidUuid, OidUuid, OidInt8, OidTimestampTz, OidUuid, OidText, OidTimestampTz];
                if (!executePhase)
                {
                    return new RowSpec(oids, [], "SELECT 0");
                }

                int completed = ReadBinaryArrayCount(boundParams.Length > 0 ? boundParams[0] : null);
                int maxGrants = boundParams.Length > 7 && boundParams[7] is { Length: 4 } mg
                    ? BinaryPrimitives.ReadInt32BigEndian(mg)
                    : 0;
                int granted = this.TakeBatchGrants(maxGrants);
                int total = completed + granted;
                byte[]?[][] rows = total == 0 ? [] : new byte[]?[total][];
                for (int i = 0; i < completed; i++)
                {
                    rows[i] = this.prebuiltHandoffCompletedRows[i];
                }

                for (int i = 0; i < granted; i++)
                {
                    rows[completed + i] = this.prebuiltHandoffGrantedRows[i];
                }

                return new RowSpec(oids, rows, $"SELECT {total}");
            }

            if (sql.Contains("ensure_pool_shards", StringComparison.Ordinal))
            {
                int[] oids = [OidInt4];
                if (!executePhase)
                {
                    return new RowSpec(oids, [], "SELECT 0");
                }

                int desired = boundParams.Length > 1 && boundParams[1] is { Length: 4 } d
                    ? BinaryPrimitives.ReadInt32BigEndian(d)
                    : 1;
                int actual = Volatile.Read(ref this.remainingBatchGrants) > 0 ? Math.Clamp(desired, 1, 4) : 0;
                return new RowSpec(oids, [[EncodeInt4(actual)]], "SELECT 1");
            }

            if (sql.Contains("grant_relaxed_shard_batch", StringComparison.Ordinal))
            {
                int[] oids = [OidText, OidUuid, OidUuid, OidTimestampTz, OidUuid, OidText, OidTimestampTz, OidInt8, OidInt4];
                if (!executePhase)
                {
                    return new RowSpec(oids, [], "SELECT 0");
                }

                int shardIdx = boundParams.Length > 1 && boundParams[1] is { Length: 4 } s
                    ? Math.Clamp(BinaryPrimitives.ReadInt32BigEndian(s), 0, 3)
                    : 0;
                int wanted = boundParams.Length > 2 && boundParams[2] is { Length: 4 } w
                    ? BinaryPrimitives.ReadInt32BigEndian(w)
                    : 0;
                int granted = this.TakeBatchGrants(wanted);
                var rows = granted == 0 ? [] : this.prebuiltShardGrantRows[shardIdx].AsSpan(0, granted).ToArray();
                return new RowSpec(oids, rows, $"SELECT {granted}");
            }

            if (sql.Contains("complete_relaxed_shard_batch", StringComparison.Ordinal))
            {
                int[] oids = [OidText, OidUuid, OidInt8, OidTimestampTz];
                if (!executePhase)
                {
                    return new RowSpec(oids, [], "SELECT 0");
                }

                int completed = ReadBinaryArrayCount(boundParams.Length > 0 ? boundParams[0] : null);
                var rows = completed == 0 ? [] : this.prebuiltCompletedRows.AsSpan(0, completed).ToArray();
                return new RowSpec(oids, rows, $"SELECT {completed}");
            }

            if (sql.Contains("handoff_relaxed_shard_batch", StringComparison.Ordinal))
            {
                int[] oids = [OidBool, OidText, OidUuid, OidUuid, OidInt8, OidTimestampTz, OidUuid, OidText, OidTimestampTz, OidInt8, OidInt4];
                if (!executePhase)
                {
                    return new RowSpec(oids, [], "SELECT 0");
                }

                int completed = ReadBinaryArrayCount(boundParams.Length > 0 ? boundParams[0] : null);
                int shardIdx = boundParams.Length > 7 && boundParams[7] is { Length: 4 } s
                    ? Math.Clamp(BinaryPrimitives.ReadInt32BigEndian(s), 0, 3)
                    : 0;
                int maxGrants = boundParams.Length > 8 && boundParams[8] is { Length: 4 } mg
                    ? BinaryPrimitives.ReadInt32BigEndian(mg)
                    : 0;
                int granted = this.TakeBatchGrants(maxGrants);
                int total = completed + granted;
                byte[]?[][] rows = total == 0 ? [] : new byte[]?[total][];
                for (int i = 0; i < completed; i++)
                {
                    rows[i] = this.prebuiltShardHandoffCompletedRows[i];
                }

                for (int i = 0; i < granted; i++)
                {
                    rows[completed + i] = this.prebuiltShardHandoffGrantedRows[shardIdx][i];
                }

                return new RowSpec(oids, rows, $"SELECT {total}");
            }

            if (sql.Contains("INSERT INTO bifrost_allocation.generation", StringComparison.Ordinal))
            {
                return new RowSpec([], [], "INSERT 0 1");
            }

            if (sql.Contains("WITH retired AS", StringComparison.Ordinal))
            {
                return new RowSpec([OidUuid, OidUuid, OidInt8], [], "SELECT 0");
            }

            if (sql.StartsWith("DELETE FROM bifrost_allocation.workflow_pending AS p", StringComparison.Ordinal))
            {
                return new RowSpec([], [], "DELETE 1");
            }

            if (sql.Contains("INSERT INTO bifrost_allocation.intent", StringComparison.Ordinal))
            {
                this.IsRecordIntentLookup = false;
                return new RowSpec([OidInt8], [[EncodeInt8(0L)]], "SELECT 1");
            }

            if (sql.Contains("SELECT generation FROM bifrost_allocation.generation", StringComparison.Ordinal))
            {
                return new RowSpec([OidInt8], [[EncodeInt8(1L)]], "SELECT 1");
            }

            if (sql.Contains("SELECT o.revision, o.outcome_kind, o.result_reference", StringComparison.Ordinal))
            {
                return new RowSpec(
                    [OidInt8, OidInt2, OidText, OidText, OidTimestampTz, OidInt8, OidUuid],
                    [[null, null, null, null, null, EncodeInt8(1L), EncodeUuid(this.sampleWorkId)]],
                    "SELECT 1");
            }

            if (sql.Contains("revised.invocation_id FROM revised", StringComparison.Ordinal))
            {
                int[] oids = [OidInt8, OidInt2, OidText, OidText, OidTimestampTz, OidUuid];
                if (!executePhase)
                {
                    return new RowSpec(oids, [], "SELECT 0");
                }

                return new RowSpec(
                    oids,
                    [[
                        EncodeInt8(1L),
                        boundParams[2],
                        boundParams[3] is { Length: > 0 } reference ? reference : null,
                        boundParams[4] is { Length: > 0 } reason ? reason : null,
                        EncodeTimestamp(this.sampleRequest.Deadline.UtcDateTime.AddMinutes(-4)),
                        EncodeUuid(this.sampleRequest.InvocationId),
                    ]],
                    "SELECT 1");
            }

            if (sql.Contains("SELECT g.generation, i.invocation_id", StringComparison.Ordinal))
            {
                return new RowSpec([OidInt8, OidUuid], [[EncodeInt8(1L), EncodeUuid(this.sampleRequest.InvocationId)]], "SELECT 1");
            }

            if (sql.Contains("SELECT e.invocation_id IS NOT NULL, e.matches, e.pruned", StringComparison.Ordinal))
            {
                return new RowSpec(
                    [OidBool, OidBool, OidBool, OidUuid, OidUuid, OidTimestampTz, OidBool, OidBool, OidBool, OidBool],
                    [[
                        EncodeBool(true),
                        EncodeBool(true),
                        EncodeBool(false),
                        EncodeUuid(this.sampleRequest.InvocationId),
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
                return new RowSpec(
                    [OidUuid, OidUuid, OidTimestampTz, OidBool, OidBool],
                    this.IsRecordIntentLookup && !sql.Contains("FOR NO KEY UPDATE", StringComparison.Ordinal)
                        ? []
                        : [[EncodeUuid(this.sampleRequest.InvocationId), null, null, EncodeBool(true), EncodeBool(false)]],
                    "SELECT 1");
            }

            if (sql.Contains("SELECT clock_timestamp() >= $9,", StringComparison.Ordinal))
            {
                return new RowSpec(
                    [OidBool, OidBool, OidBool, OidBool],
                    [[EncodeBool(false), EncodeBool(false), EncodeBool(false), EncodeBool(true)]],
                    "SELECT 1");
            }

            if (sql.Contains("SELECT (p.active_count", StringComparison.Ordinal)
                && sql.Contains("LIMIT $9) AS open_rows)) >= $9", StringComparison.Ordinal))
            {
                return new RowSpec([OidBool], [[EncodeBool(this.Saturated)]], "SELECT 1");
            }

            if (sql.Contains("SELECT last_workflow_tenant, last_workflow_position", StringComparison.Ordinal))
            {
                return new RowSpec([OidText, OidInt8], [[EncodeText("tenant-prev"), EncodeInt8(42L)]], "SELECT 1");
            }

            if (sql.Contains("INSERT INTO bifrost_allocation.pool", StringComparison.Ordinal))
            {
                return new RowSpec([], [], "INSERT 0 0");
            }

            if (sql.Contains("SELECT pool FROM bifrost_allocation.pool", StringComparison.Ordinal))
            {
                return new RowSpec([OidText], [[EncodeText(Pool)]], "SELECT 1");
            }

            if (sql.Contains("SELECT workflow_capacity = $2", StringComparison.Ordinal)
                || sql.Contains("WHERE pool = $1 AND workflow_capacity = $2", StringComparison.Ordinal))
            {
                return new RowSpec([OidBool], [[EncodeBool(true)]], "SELECT 1");
            }

            if (sql.Contains("SELECT EXISTS (SELECT 1 FROM bifrost_allocation.workflow_pending", StringComparison.Ordinal))
            {
                return new RowSpec([OidBool], [[EncodeBool(false)]], "SELECT 1");
            }

            if (sql.Contains("INSERT INTO bifrost_allocation.workflow_pending", StringComparison.Ordinal))
            {
                this.IsRecordIntentLookup = true;
                return new RowSpec([], [], "INSERT 0 1");
            }

            if (sql.Contains("SELECT tenant, lane_key, scope, generation, invocation_id FROM fast", StringComparison.Ordinal))
            {
                return new RowSpec(
                    [OidText, OidText, OidText, OidInt8, OidUuid],
                    [[
                        EncodeText(this.sampleRequest.Tenant),
                        EncodeText(this.sampleFairnessKey),
                        EncodeText(this.sampleRequest.Scope),
                        EncodeInt8(this.sampleRequest.Generation),
                        EncodeUuid(this.sampleRequest.InvocationId),
                    ]],
                    "SELECT 1");
            }

            if (sql.Contains("SELECT i.deadline, i.fairness_key, i.pool, i.operation_key", StringComparison.Ordinal))
            {
                this.IsRecordIntentLookup = false;
                return new RowSpec(
                    [OidTimestampTz, OidText, OidText, OidText, OidBytea, OidTimestampTz, OidBool],
                    [[
                        EncodeTimestamp(this.sampleRequest.Deadline.UtcDateTime),
                        EncodeText(this.sampleFairnessKey),
                        EncodeText(this.sampleRequest.Pool),
                        EncodeText(this.sampleRequest.OperationKey),
                        this.sampleFingerprint,
                        this.sampleRequest.FirstGrantAfter is { } fga ? EncodeTimestamp(fga.UtcDateTime) : null,
                        EncodeBool(true),
                    ]],
                    "SELECT 1");
            }

            if (sql.Contains("SELECT i.deadline, i.fairness_key", StringComparison.Ordinal))
            {
                this.IsRecordIntentLookup = false;
                return new RowSpec(
                    [OidTimestampTz, OidText],
                    [[EncodeTimestamp(this.sampleRequest.Deadline.UtcDateTime), EncodeText(this.sampleFairnessKey)]],
                    "SELECT 1");
            }

            if (sql.Contains("SELECT checks.too_long, checks.expired, checks.invalid_policy, checks.available, allocated.admitted_at", StringComparison.Ordinal))
            {
                return new RowSpec(
                    [OidBool, OidBool, OidBool, OidBool, OidTimestampTz],
                    [[
                        EncodeBool(false),
                        EncodeBool(false),
                        EncodeBool(false),
                        EncodeBool(!this.Saturated),
                        this.Saturated ? null : EncodeTimestamp(this.sampleRequest.Deadline.UtcDateTime.AddMinutes(-5)),
                    ]],
                    "SELECT 1");
            }

            if (sql.Contains("SELECT COALESCE(sum(weight) FILTER (WHERE counts_pool), 0) < $3", StringComparison.Ordinal))
            {
                return new RowSpec(
                    [OidBool, OidBool, OidBool, OidBool],
                    [[EncodeBool(!this.Saturated), EncodeBool(false), EncodeBool(false), EncodeBool(false)]],
                    "SELECT 1");
            }

            if (sql.Contains("SELECT allocated.admitted_at, timing.now > $5", StringComparison.Ordinal))
            {
                return new RowSpec(
                    [OidTimestampTz, OidBool],
                    [[EncodeTimestamp(this.sampleRequest.Deadline.UtcDateTime.AddMinutes(-5)), EncodeBool(false)]],
                    "SELECT 1");
            }

            if (sql.Contains("SELECT ever_leased IS DISTINCT FROM false", StringComparison.Ordinal))
            {
                return new RowSpec([OidBool], [[EncodeBool(false)]], "SELECT 1");
            }

            if (sql.Contains("INSERT INTO bifrost_allocation.outcome", StringComparison.Ordinal))
            {
                bool isStop = sql.Contains("An authorized stop withdrew work", StringComparison.Ordinal) || this.LastWasStopCheck(sql);
                string activeDigest = this.OutcomeResultIs4KiB ? this.digest4KiB : this.digest103B;
                return new RowSpec(
                    [OidInt8, OidInt2, OidText, OidText, OidTimestampTz],
                    [[
                        EncodeInt8(1L),
                        EncodeInt2(isStop ? (short)3 : (short)1),
                        isStop ? null : EncodeText(activeDigest),
                        isStop ? EncodeText("An authorized stop withdrew work before its first worker lease.") : null,
                        EncodeTimestamp(this.sampleRequest.Deadline.UtcDateTime.AddMinutes(-4)),
                    ]],
                    "SELECT 1");
            }

            if (sql.Contains("FROM bifrost_allocation.outcome WHERE tenant = $1", StringComparison.Ordinal))
            {
                return new RowSpec(
                    [OidInt8, OidInt2, OidText, OidText, OidTimestampTz, OidInt8, OidText, OidText],
                    [],
                    "SELECT 0");
            }

            return new RowSpec([], [], "SELECT 0");
        }

        private int TakeBatchGrants(int requested)
        {
            if (requested <= 0)
            {
                return 0;
            }

            while (true)
            {
                int current = Volatile.Read(ref this.remainingBatchGrants);
                if (current <= 0)
                {
                    return 0;
                }

                int taken = Math.Min(Math.Min(requested, current), 128);
                if (Interlocked.CompareExchange(ref this.remainingBatchGrants, current - taken, current) == current)
                {
                    return taken;
                }
            }
        }

        private static int ReadBinaryArrayCount(byte[]? raw)
        {
            if (raw is null || raw.Length < 16)
            {
                return 0;
            }

            int ndim = BinaryPrimitives.ReadInt32BigEndian(raw.AsSpan(0, 4));
            if (ndim <= 0)
            {
                return 0;
            }

            return Math.Min(128, BinaryPrimitives.ReadInt32BigEndian(raw.AsSpan(12, 4)));
        }

        private bool IsRecordIntentLookup { get; set; } = true;

        private bool LastWasStopCheck(string sql) =>
            sql.Contains("$12 AND i.outcome_kind IS NULL", StringComparison.Ordinal) && this.InStopMode;

        public bool InStopMode { get; set; }

        private void UpdateTxState(string sql, ref byte txState)
        {
            if (sql.StartsWith("BEGIN", StringComparison.OrdinalIgnoreCase))
            {
                txState = (byte)'T';
                this.IsRecordIntentLookup = true;
                this.InStopMode = false;
            }
            else if (sql.Contains("SELECT ever_leased IS DISTINCT FROM false", StringComparison.Ordinal))
            {
                this.InStopMode = true;
            }
            else if ((sql.StartsWith("COMMIT", StringComparison.OrdinalIgnoreCase)
                || sql.StartsWith("ROLLBACK", StringComparison.OrdinalIgnoreCase))
                && !sql.Contains("TO ", StringComparison.OrdinalIgnoreCase))
            {
                txState = (byte)'I';
            }
        }

        private static async Task<int> ReadHeaderOrEofAsync(NetworkStream stream, byte[] buffer, CancellationToken ct)
        {
            int total = 0;
            while (total < 5)
            {
                int n = await stream.ReadAsync(buffer.AsMemory(total, 5 - total), ct);
                if (n == 0)
                {
                    return 0;
                }

                total += n;
            }

            return total;
        }

        private static string ReadNullTerminated(byte[] buffer, int start, out int next)
        {
            int end = Array.IndexOf(buffer, (byte)0, start);
            if (end < 0)
            {
                end = buffer.Length;
            }

            next = Math.Min(buffer.Length, end + 1);
            return Encoding.UTF8.GetString(buffer, start, end - start);
        }

        private static void WriteSimpleFrame(List<byte> buf, byte type)
        {
            buf.Add(type);
            AddInt32(buf, 4);
        }

        private static void WriteParamDescription(List<byte> buf, int[] paramOids)
        {
            buf.Add((byte)'t');
            AddInt32(buf, 6 + (paramOids.Length * 4));
            AddInt16(buf, (short)paramOids.Length);
            foreach (int oid in paramOids)
            {
                AddInt32(buf, oid);
            }
        }

        private static void WriteAuthOk(List<byte> buf)
        {
            buf.Add((byte)'R');
            AddInt32(buf, 8);
            AddInt32(buf, 0);
        }

        private static void WriteParamStatus(List<byte> buf, string name, string val)
        {
            byte[] nb = Encoding.UTF8.GetBytes(name);
            byte[] vb = Encoding.UTF8.GetBytes(val);
            buf.Add((byte)'S');
            AddInt32(buf, 4 + nb.Length + 1 + vb.Length + 1);
            buf.AddRange(nb);
            buf.Add(0);
            buf.AddRange(vb);
            buf.Add(0);
        }

        private static void WriteBackendKey(List<byte> buf)
        {
            buf.Add((byte)'K');
            AddInt32(buf, 12);
            AddInt32(buf, 1234);
            AddInt32(buf, 5678);
        }

        private static void WriteReady(List<byte> buf, byte status)
        {
            buf.Add((byte)'Z');
            AddInt32(buf, 5);
            buf.Add(status);
        }

        private static void WriteCommandComplete(List<byte> buf, string tag)
        {
            byte[] tb = Encoding.UTF8.GetBytes(tag);
            buf.Add((byte)'C');
            AddInt32(buf, 4 + tb.Length + 1);
            buf.AddRange(tb);
            buf.Add(0);
        }

        private static void WriteRowDescription(List<byte> buf, int[] oids)
        {
            int bodyLen = 2 + (oids.Length * 21);
            buf.Add((byte)'T');
            AddInt32(buf, 4 + bodyLen);
            AddInt16(buf, (short)oids.Length);
            for (int i = 0; i < oids.Length; i++)
            {
                buf.Add((byte)'c');
                buf.Add((byte)('0' + (i % 10)));
                buf.Add(0);
                AddInt32(buf, 0);
                AddInt16(buf, 0);
                AddInt32(buf, oids[i]);
                AddInt16(buf, GetTypeSize(oids[i]));
                AddInt32(buf, -1);
                AddInt16(buf, 1);
            }
        }

        private static short GetTypeSize(int oid) => oid switch
        {
            OidBool => 1,
            OidInt2 => 2,
            OidInt4 => 4,
            OidInt8 or OidTimestampTz => 8,
            OidUuid => 16,
            _ => -1,
        };

        private static void WriteDataRow(List<byte> buf, byte[]?[] cols)
        {
            int bodyLen = 2;
            foreach (byte[]? col in cols)
            {
                bodyLen += 4 + (col?.Length ?? 0);
            }

            buf.Add((byte)'D');
            AddInt32(buf, 4 + bodyLen);
            AddInt16(buf, (short)cols.Length);
            foreach (byte[]? col in cols)
            {
                if (col is null)
                {
                    AddInt32(buf, -1);
                }
                else
                {
                    AddInt32(buf, col.Length);
                    buf.AddRange(col);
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

        private static byte[] EncodeInt4(int v)
        {
            byte[] b = new byte[4];
            BinaryPrimitives.WriteInt32BigEndian(b, v);
            return b;
        }

        private static byte[] EncodeInt8(long v)
        {
            byte[] b = new byte[8];
            BinaryPrimitives.WriteInt64BigEndian(b, v);
            return b;
        }

        private static byte[] EncodeTimestamp(DateTime utc)
        {
            long micros = (utc.Ticks - PgEpoch.Ticks) / 10;
            return EncodeInt8(micros);
        }

        private static byte[] EncodeUuid(Guid id)
        {
            byte[] b = new byte[16];
            id.TryWriteBytes(b, bigEndian: true, out _);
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

        private sealed record StatementSpec(string Sql, int[] ParamOids);

        private sealed record PortalSpec(string Sql, byte[]?[] Params);

        private sealed record RowSpec(int[] Oids, byte[]?[][] Rows, string Tag);
    }
}
