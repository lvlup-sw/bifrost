using System.Collections.Concurrent;
using System.Diagnostics;
using System.Globalization;
using System.Threading.Channels;

using Bifrost.Postgres;
using Microsoft.Extensions.DependencyInjection;
using Npgsql;

using Bifrost.Durable.Allocation;
using Bifrost.Durable.Workflow;
using Bifrost.Durable.Workflow.Supervisor;
using Bifrost.Execution;
using Bifrost.Execution.Continuation;
using Bifrost.Services.Compilation;

namespace Bifrost.Durable.Tests;

// Drains a preloaded backlog of two-step workflows through the full durable host: Marten visit documents, the Wolverine
// outbox and inbox, the coordinator resume, eager admission and capacity refill. The executor stands in for the
// supervisor poll with an immediate handler. Each cell uses a fresh database.
public sealed partial class WorkflowCoordinatorTests
{
    private const int DrainStepsPerRun = 2;

    [Test]
    [HostedDrainRequested]
    [NotInParallel]
    public async Task MeasureHostedDurableDrain()
    {
        string csv = Environment.GetEnvironmentVariable("BIFROST_DURABLE_DRAIN_CSV")!;
        int[] depths = Ints("BIFROST_DURABLE_DRAIN_DEPTHS", "64,2048");
        string[] modes = (Environment.GetEnvironmentVariable("BIFROST_DURABLE_DRAIN_MODES") ?? "visit").Split(',');
        int slots = Ints("BIFROST_DURABLE_DRAIN_SLOTS", "64")[0];
        int workers = Ints("BIFROST_DURABLE_DRAIN_WORKERS", "16")[0];
        int repeats = Ints("BIFROST_DURABLE_DRAIN_REPEATS", "1")[0];
        int batch = Ints("BIFROST_DURABLE_DRAIN_BATCH", "32")[0];
        string admin = Environment.GetEnvironmentVariable(ConnectionVariable)!;
        bool header = !File.Exists(csv);
        await using var output = new StreamWriter(csv, append: true);
        if (header)
        {
            await output.WriteLineAsync("mode,runs,steps,slots,workers,batch,repeat,drain_ms,steps_per_s,xact_commit,wal_bytes,commits_per_step,wal_b_per_step,idle_polls");
        }

        for (int repeat = 1; repeat <= repeats; repeat++)
        {
            foreach (int depth in depths)
            {
                await ProcessModesAsync(modes, slots, workers, batch, admin, output, repeat, depth);
            }
        }

        static async ValueTask ProcessModesAsync(
            string[] modes,
            int slots,
            int workers,
            int batch,
            string admin,
            StreamWriter output,
            int repeat,
            int depth)
        {
            foreach (string mode in modes)
            {
                var cell = await RunDrainCellAsync(admin, mode, depth, slots, workers, batch);
                double perStep = cell.Steps == 0 ? 0 : 1.0 / cell.Steps;
                await output.WriteLineAsync(string.Join(',', mode, depth, cell.Steps, slots, workers, batch, repeat,
                    cell.Elapsed.TotalMilliseconds.ToString("F1", CultureInfo.InvariantCulture),
                    (cell.Steps / cell.Elapsed.TotalSeconds).ToString("F1", CultureInfo.InvariantCulture),
                    cell.Commits, cell.WalBytes,
                    (cell.Commits * perStep).ToString("F3", CultureInfo.InvariantCulture),
                    (cell.WalBytes * perStep).ToString("F0", CultureInfo.InvariantCulture), cell.IdlePolls));
                await output.FlushAsync();
            }
        }
    }

    private sealed record DrainCell(TimeSpan Elapsed, int Steps, long Commits, long WalBytes, long IdlePolls);

    private static async Task<DrainCell> RunDrainCellAsync(string admin, string mode, int runs, int slots, int workers, int batch)
    {
        string database = "drain_" + Guid.NewGuid().ToString("N")[..12];
        await using (var control = BifrostNpgsqlDataSourceDefaults.CreatePooled(admin))
        {
            await using var create = control.CreateCommand(Bifrost.Tests.Shared.AsyncResourceStack.CreateDatabaseSql(database));
            await create.ExecuteNonQueryAsync();
        }

        var settings = new NpgsqlConnectionStringBuilder(admin) { Database = database, MaxPoolSize = 200 };
        try
        {
            var service = Compile();
            string pool = "drain-" + Guid.NewGuid().ToString("N");
            await using var fixture = await Fixture.StartAsync(listen: true, service: service, physicalPool: pool,
                allocationLimits: new() { Pool = slots, PerTenant = slots }, pending: new() { Pool = runs + 1024, PerTenant = runs + 1024 },
                connectionString: settings.ConnectionString, productionFastPath: true,
                configureProducer: services =>
                {
                    services.AddSingleton(new DurableCompletionBatchOptions { MaxBatchSize = batch });
                    services.AddSingleton(new DurableWorkflowOptions { BatchDispatch = mode != "visit", EnableEagerAdmission = mode == "visit" });
                });
            var role = Fixture.Check(RoleArtifacts.Requirements(service.Dispatcher));
            var executor = new DrainExecutor(fixture, mode, role, workers, batch, slots, Ints("BIFROST_DURABLE_DRAIN_GRANT", "128")[0]);

            await PreloadAsync(fixture, 64);
            await executor.DrainAsync(64 * DrainStepsPerRun, TimeSpan.FromMinutes(2));

            await PreloadAsync(fixture, runs);
            await using (var vacuum = fixture.Database.CreateCommand("VACUUM ANALYZE"))
            {
                await vacuum.ExecuteNonQueryAsync();
            }

            await ResetStatementsAsync(admin);
            var (commitsBefore, walBefore) = await HostedDrainBenchmarkCounters.ReadAsync(fixture.Database, database);
            var elapsed = await executor.DrainAsync(runs * DrainStepsPerRun, TimeSpan.FromMinutes(30));
            var (commitsAfter, walAfter) = await HostedDrainBenchmarkCounters.ReadAsync(fixture.Database, database);
            await DumpStatementsAsync(admin, database, $"{mode}-{runs}");
            return new(elapsed, runs * DrainStepsPerRun, commitsAfter - commitsBefore, walAfter - walBefore, executor.IdlePolls);
        }
        finally
        {
            NpgsqlConnection.ClearAllPools();
            await using var control = BifrostNpgsqlDataSourceDefaults.CreatePooled(admin);
            await using var drop = control.CreateCommand($"DROP DATABASE IF EXISTS {PgIdentifier.Quote(database)} WITH (FORCE)");
            await drop.ExecuteNonQueryAsync();
        }
    }

    private static async Task ResetStatementsAsync(string admin)
    {
        if (Environment.GetEnvironmentVariable("BIFROST_DURABLE_DRAIN_STATS") is null)
        {
            return;
        }

        await using var control = BifrostNpgsqlDataSourceDefaults.CreatePooled(admin);
        await using var reset = control.CreateCommand("SELECT pg_stat_statements_reset()");
        await reset.ExecuteNonQueryAsync();
    }

    // Writes the top statements of the timed window when BIFROST_DURABLE_DRAIN_STATS names a directory.
    private static async Task DumpStatementsAsync(string admin, string database, string cell)
    {
        if (Environment.GetEnvironmentVariable("BIFROST_DURABLE_DRAIN_STATS") is not { } directory)
        {
            return;
        }

        await using var control = BifrostNpgsqlDataSourceDefaults.CreatePooled(admin);
        await using var read = control.CreateCommand("""
            SELECT s.calls, round(s.total_exec_time::numeric, 1), s.rows, left(regexp_replace(s.query, '\s+', ' ', 'g'), 240)
            FROM pg_stat_statements s JOIN pg_database d ON d.oid = s.dbid
            WHERE d.datname = $1 ORDER BY s.calls DESC LIMIT 60
            """);
        PgParamBuilder.For(read.Parameters).Text(database);
        await using var rows = await read.ExecuteReaderAsync();
        await using var output = new StreamWriter(Path.Combine(directory, cell + ".tsv"));
        while (await rows.ReadAsync())
        {
            await output.WriteLineAsync($"{rows.GetInt64(0)}\t{rows.GetDecimal(1)}\t{rows.GetInt64(2)}\t{rows.GetString(3)}");
        }
    }

    private static async Task PreloadAsync(Fixture fixture, int runs)
    {
        var inputs = Inputs(DateTimeOffset.UtcNow.AddHours(2));
        int next = -1;
        await Task.WhenAll(Enumerable.Range(0, 16).Select(async _ =>
        {
            await using var scope = fixture.OpenEffectScope();
            var coordinator = scope.ServiceProvider.GetRequiredService<DurableCoordinator>();
            for (int i = Interlocked.Increment(ref next); i < runs; i = Interlocked.Increment(ref next))
            {
                if (await coordinator.StartAsync(fixture.NewRun(), Json(i), inputs) is null)
                {
                    throw new InvalidOperationException("The preload did not start a workflow.");
                }
            }
        }));
    }

    private static class HostedDrainBenchmarkCounters
    {
        public static async Task<(long Commits, long Wal)> ReadAsync(NpgsqlDataSource source, string database)
        {
            await using var connectionScope = await WorkflowConnectionScope.OpenAsync(source);
            var connection = connectionScope.Connection;
            await using (var flush = new NpgsqlCommand("SELECT pg_stat_force_next_flush()", connection))
            {
                await flush.ExecuteNonQueryAsync();
            }

            await using var read = new NpgsqlCommand(
                "SELECT xact_commit, pg_wal_lsn_diff(pg_current_wal_lsn(), '0/0')::bigint FROM pg_stat_database WHERE datname = $1", connection);
            PgParamBuilder.For(read.Parameters).Text(database);
            await using var row = await read.ExecuteReaderAsync();
            await row.ReadAsync();
            return (row.GetInt64(0), row.GetInt64(1));
        }
    }

    private static int[] Ints(string variable, string fallback) =>
        [.. (Environment.GetEnvironmentVariable(variable) ?? fallback).Split(',').Select(value => int.Parse(value, CultureInfo.InvariantCulture))];

    private sealed class DrainExecutor(Fixture fixture, string mode, HostActivationCheck role, int workers, int batch, int slots, int maxGrant)
    {
        private static readonly TimeSpan Lease = TimeSpan.FromMinutes(5);
        private readonly HostActivationCheck[] roles = [role];
        private long applied;
        private long idlePolls;

        public long IdlePolls => Interlocked.Read(ref this.idlePolls);

        public int Batch => batch;

        public async Task<TimeSpan> DrainAsync(int expected, TimeSpan limit)
        {
            Interlocked.Exchange(ref this.applied, 0);
            Interlocked.Exchange(ref this.idlePolls, 0);
            using var timeout = new CancellationTokenSource(limit);
            var start = Stopwatch.GetTimestamp();
            if (mode == "visit")
            {
                await Task.WhenAll(Enumerable.Range(0, workers).Select(_ => this.RunVisitWorkerAsync(expected, timeout.Token)));
            }
            else
            {
                await this.RunBatchAsync(expected, timeout.Token);
            }

            return Stopwatch.GetElapsedTime(start);
        }

        // One pump grants, leases and links batches up to the free slots; workers complete through the outcome writer,
        // whose coalescing batch commits concurrent outcomes together. An outcome pulses the pool instead of refilling.
        private async Task RunBatchAsync(int expected, CancellationToken cancellationToken)
        {
            using var failed = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
            var queue = Channel.CreateUnbounded<SupervisedClaim>(new UnboundedChannelOptions { SingleReader = false, SingleWriter = true });
            using var released = new SemaphoreSlim(0);
            int outstanding = 0;
            var notifier = fixture.Services.GetRequiredService<IPoolWakeNotifier>();
            var completers = Enumerable.Range(0, workers).Select(_ => CompleteClaimsAsync()).ToArray();

            try
            {
                await DispatchBatchesAsync();
            }
            catch
            {
                await failed.CancelAsync();
                throw;
            }
            finally
            {
                queue.Writer.TryComplete();
                await Task.WhenAll(completers);
            }

            async Task CompleteClaimsAsync()
            {
                await using var scope = fixture.OpenEffectScope();
                var writer = scope.ServiceProvider.GetRequiredService<DurableOutcomeWriter>();
                try
                {
                    await foreach (var claim in queue.Reader.ReadAllAsync(failed.Token))
                    {
                        await CompleteOneAsync(writer, claim);
                    }
                }
                catch
                {
                    await failed.CancelAsync();
                    throw;
                }
            }

            async Task CompleteOneAsync(DurableOutcomeWriter writer, SupervisedClaim claim)
            {
                try
                {
                    var result = await writer.CompleteAsync(claim.Address, claim.WorkId, claim.LeaseId,
                        new(AllocationOutcomeKind.Succeeded), new(Schema, Json(1)), failed.Token);
                    if (result.Status == OutcomeStatus.Applied)
                    {
                        Interlocked.Increment(ref this.applied);
                    }
                }
                finally
                {
                    Interlocked.Decrement(ref outstanding);
                    released.Release();
                }
            }

            async Task DispatchBatchesAsync()
            {
                await using var scope = fixture.OpenEffectScope();
                var dispatcher = scope.ServiceProvider.GetRequiredService<DurableDispatcher>();
                while (Interlocked.Read(ref this.applied) < expected)
                {
                    int room = slots - Volatile.Read(ref outstanding);
                    if (room <= 0)
                    {
                        await released.WaitAsync(TimeSpan.FromMilliseconds(5), failed.Token);
                        continue;
                    }

                    long epoch = notifier.ReadEpoch(fixture.PhysicalPool);
                    var claims = await dispatcher.GrantBatchAndClaimAsync(fixture.PhysicalPool, this.roles, Lease, Math.Min(room, maxGrant), failed.Token)
                        ?? throw new InvalidOperationException("The batch grant fell back to per-visit grants.");
                    foreach (var claim in claims)
                    {
                        Interlocked.Increment(ref outstanding);
                        queue.Writer.TryWrite(claim);
                    }

                    if (claims.Count != 0)
                    {
                        continue;
                    }

                    Interlocked.Increment(ref this.idlePolls);
                    await notifier.WaitForWakeAsync(fixture.PhysicalPool, epoch, TimeSpan.FromMilliseconds(5), failed.Token);
                }
            }
        }

        // One lease at a time per worker: the supervisor poll's grant-and-claim, then a claim of work that eager admission
        // or a capacity refill already granted, then an immediate success through the outcome writer.
        [Bifrost.Conventions.LockWaitTimingControl]
        private async Task RunVisitWorkerAsync(int expected, CancellationToken cancellationToken)
        {
            await using var scope = fixture.OpenEffectScope();
            var dispatcher = scope.ServiceProvider.GetRequiredService<DurableDispatcher>();
            var writer = scope.ServiceProvider.GetRequiredService<DurableOutcomeWriter>();
            var transactions = scope.ServiceProvider.GetRequiredService<WorkflowTransactions>();
            var allocator = scope.ServiceProvider.GetRequiredService<PostgresAllocator>();
            while (Interlocked.Read(ref this.applied) < expected)
            {
                cancellationToken.ThrowIfCancellationRequested();
                var claim = await dispatcher.GrantAndClaimAsync(fixture.PhysicalPool, this.roles, Lease, cancellationToken)
                    ?? await this.ClaimGrantedAsync(transactions, allocator, cancellationToken);
                if (claim is null)
                {
                    Interlocked.Increment(ref this.idlePolls);
                    await Task.Delay(1, cancellationToken);
                    continue;
                }

                var result = await writer.CompleteAsync(claim.Address, claim.WorkId, claim.LeaseId,
                    new(AllocationOutcomeKind.Succeeded), new(Schema, Json(1)), cancellationToken);
                if (result.Status == OutcomeStatus.Applied)
                {
                    Interlocked.Increment(ref this.applied);
                }
            }
        }

        private async Task<SupervisedClaim?> ClaimGrantedAsync(
            WorkflowTransactions transactions, PostgresAllocator allocator, CancellationToken cancellationToken)
        {
            IReadOnlyList<SupervisionCandidate> candidates;
            await using (var connectionScope = await WorkflowConnectionScope.OpenAsync(fixture.Database, cancellationToken))
            await using (var read = await connectionScope.Connection.BeginTransactionAsync(cancellationToken))
            {
                candidates = await PostgresAllocator.ReadSupervisionCandidatesAsync(read, [fixture.PhysicalPool], Guid.Empty, 8, cancellationToken);
            }

            foreach (var candidate in candidates.OrderBy(_ => Random.Shared.Next()))
            {
                var address = candidate.Address;
                var claim = await transactions.ExecuteScopedAsync<SupervisedClaim?>(ExecutionTransaction.Admit, address.InvocationId, null,
                    new(address.Tenant, address.Scope), async (context, ct) =>
                    {
                        var observed = await allocator.ObserveVisitAsync(context.Transaction, address.Tenant, address.Scope, address.InvocationId, ct);
                        var visit = await context.Documents.LoadAsync<WorkflowVisitDocument>(address.InvocationId, ct);
                        if (observed is null || observed.ActiveGeneration != address.Generation || observed.WorkId != candidate.WorkId ||
                            visit?.Visit.Intent.Address != address || visit.Visit.WorkId != candidate.WorkId ||
                            visit.Visit.Phase != DispatchPhase.AwaitingOutcome)
                        {
                            return null;
                        }

                        var lease = await allocator.ClaimAsync(context.Transaction, address.Tenant, candidate.WorkId, Lease, ct);
                        return lease is null ? null : new SupervisedClaim(address, candidate.WorkId, lease.LeaseId);
                    }, cancellationToken);
                if (claim is not null)
                {
                    return claim;
                }
            }

            return null;
        }
    }

    internal sealed class HostedDrainRequestedAttribute() : SkipAttribute("Set BIFROST_DURABLE_DRAIN_CSV to run the hosted durable drain benchmark.")
    {
        public override Task<bool> ShouldSkip(TestRegisteredContext context) =>
            Task.FromResult(string.IsNullOrWhiteSpace(Environment.GetEnvironmentVariable("BIFROST_DURABLE_DRAIN_CSV")));
    }
}
