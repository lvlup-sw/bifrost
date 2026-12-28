using System.Text.RegularExpressions;
using Bifrost.Contracts;
using Bifrost.Durable.Workflow;
using Bifrost.Execution;
using Bifrost.Postgres;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Npgsql;

namespace Bifrost.Durable.Tests;

/// <summary>
/// The history of a kernel run is derived from the rows that the kernel commits already. The cases read it for each node
/// kind that rests or settles, with the history recorder registered, and check that the read sends no write and names no
/// column that holds workflow state.
/// </summary>
public sealed partial class WorkflowCoordinatorTests
{
    private static readonly Regex HistoryWrite = new(@"\b(INSERT|UPDATE|DELETE)\b", RegexOptions.IgnoreCase | RegexOptions.CultureInvariant);

    private static readonly Regex StateColumn = new(@"state_envelope|loop_iterations|visited_nodes", RegexOptions.IgnoreCase | RegexOptions.CultureInvariant);

    /// <summary>The derived history of one run, and what the reads of it sent to the database.</summary>
    private sealed record DerivedHistoryObservation(
        IReadOnlyList<WorkflowHistoryEntry> Entries,
        WorkflowHistoryPage? ReaderPage,
        long LegacyHistoryRows,
        long Exchanges,
        long Writes,
        long StateReads);

    [Test]
    public async Task TheDerivedHistoryOfASubworkflowRunNamesTheStepsTheChildWaitAndTheSettledChild()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(60));
        var observed = await ReadDerivedHistoryOfSubworkflowRunAsync(timeout.Token);
        await Assert.That(observed.Entries.Select(entry => (entry.Kind, entry.Node))).IsEquivalentTo(
        [
            ("WorkflowStarted", "parent-flow"),
            ("StepDispatched", "parent-prep"),
            ("ChildStarted", "call-child"),
            ("ChildSettled", "call-child"),
            ("StepDispatched", "parent-finish"),
            ("WorkflowSucceeded", "parent-flow"),
        ], TUnit.Assertions.Enums.CollectionOrdering.Matching);
        await AssertDerivedWithoutWriteOrStateReadAsync(observed);
    }

    [Test]
    public async Task TheDerivedHistoryOfAForkRunNamesTheForkEachArmTheJoinAndTheStepAfterIt()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(60));
        var observed = await ReadDerivedHistoryOfForkRunAsync(timeout.Token);
        var kinds = observed.Entries.Select(entry => entry.Kind).ToArray();
        await Assert.That(kinds.Count(kind => kind == "ForkStarted")).IsEqualTo(1);
        await Assert.That(kinds.Count(kind => kind == "ArmSettled")).IsEqualTo(4);
        await Assert.That(kinds.Count(kind => kind == "JoinCompleted")).IsEqualTo(1);
        await Assert.That(kinds[..2]).IsEquivalentTo(["WorkflowStarted", "ForkStarted"], TUnit.Assertions.Enums.CollectionOrdering.Matching);
        await Assert.That(kinds[^3..]).IsEquivalentTo(["JoinCompleted", "StepDispatched", "WorkflowSucceeded"], TUnit.Assertions.Enums.CollectionOrdering.Matching);
        await Assert.That(observed.Entries.Single(entry => entry.Kind == "ForkStarted").Node).IsEqualTo("split-four");
        await Assert.That(observed.Entries.Single(entry => entry.Kind == "JoinCompleted").Node).IsEqualTo("join-four");
        await AssertDerivedWithoutWriteOrStateReadAsync(observed);
    }

    [Test]
    public async Task TheDerivedHistoryOfAnApprovalRunNamesTheOpenedAndTheDecidedGate()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(60));
        var observed = await ReadDerivedHistoryOfApprovalRunAsync(timeout.Token);
        await Assert.That(observed.Entries.Select(entry => (entry.Kind, entry.Node))).IsEquivalentTo(
        [
            ("WorkflowStarted", "fluent-start-at-approval"),
            ("ApprovalOpened", "entry-review"),
            ("ApprovalDecided", "entry-review"),
            ("WorkflowSucceeded", "fluent-start-at-approval"),
        ], TUnit.Assertions.Enums.CollectionOrdering.Matching);
        await Assert.That(observed.Entries[2].Detail).IsEqualTo("Approved");
        await AssertDerivedWithoutWriteOrStateReadAsync(observed);
    }

    /// <summary>
    /// A decision about a live read, so it also runs a broken one: the read that loads the checkpoint state is flagged by
    /// the same check, and so is a write.
    /// </summary>
    [Test]
    public async Task TheStateAndWriteChecksFlagAReadThatLoadsStateAndAHistoryWrite()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        var ct = timeout.Token;
        var observed = await ReadDerivedHistoryOfApprovalRunAsync(ct);
        await Assert.That(observed.StateReads).IsEqualTo(0L);
        await Assert.That(observed.Writes).IsEqualTo(0L);

        string baseConn = Environment.GetEnvironmentVariable(ConnectionVariable)!;
        await using var counted = ExchangeCounter.Open(baseConn);
        await using (var connectionScope = await WorkflowConnectionScope.OpenAsync(counted.DataSource, ct))
        {
            var connection = connectionScope.Connection;
            var stateReading = await EmbeddedWorkflowKernelStore.ReadKernelCheckpointsAsync(
                connection, null, "no-tenant", "no-workflow", 1, "no-scope", 0, 10, ct);
            await Assert.That(stateReading).IsEmpty();
            await using var historyWrite = new NpgsqlCommand(
                "INSERT INTO bifrost_server.workflow_history (run_id, sequence, tenant, scope, generation, kind, node_key, occurred_at, occurrence_id) SELECT $1, 1, 't', 's', 1, 'k', 'n', now(), $1 WHERE false",
                connection);
            PgParamBuilder.For(historyWrite.Parameters).Uuid(Guid.NewGuid());
            await historyWrite.ExecuteNonQueryAsync(ct);
        }

        await Assert.That(counted.CountMatching(StateColumn)).IsGreaterThan(0L);
        await Assert.That(counted.CountMatching(HistoryWrite)).IsGreaterThan(0L);
    }

    /// <summary>
    /// The observer of a kernel host runs before the flush of a transition and after its commit. It sees no write point
    /// between them, because a kernel call is one exchange. A run that the observer faults before the flush commits
    /// nothing, and the next delivery commits it once. An unrelated admission on the host must not take the fault.
    /// </summary>
    [Test]
    public async Task AnObserverRunsBeforeTheFlushAndAfterTheCommitOfAKernelDecision()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(60));
        var ct = timeout.Token;
        string prefix = "kho" + Guid.NewGuid().ToString("N");
        string tenant = "tenant-kho-" + Guid.NewGuid().ToString("N")[..8];
        string poolName = "kho-pool-" + Guid.NewGuid().ToString("N")[..8];
        string baseConn = Environment.GetEnvironmentVariable(ConnectionVariable)!;
        await using var source = BifrostNpgsqlDataSourceDefaults.CreatePooled(baseConn);
        var observer = new RecordingObserver();
        using var host = BuildSignalApprovalHost(
            source, prefix, tenant, poolName, true,
            static (_, value, _, _) => ValueTask.FromResult(value),
            static (_, value, _, _) => ValueTask.FromResult(value),
            services => services.AddSingleton<ITransactionObserver>(observer));
        try
        {
            await host.Services.MigrateBifrostWorkflowStorageAsync(ct);
            await host.StartAsync(ct);
            await using var scope = host.Services.CreateAsyncScope();
            var runs = scope.ServiceProvider.GetRequiredService<IWorkflowRunClient>();
            var inspection = scope.ServiceProvider.GetRequiredService<IWorkflowInspectionSource>();
            var handle = new WorkflowHandle<KernelSignalApprovalOrder>(
                "kernel-signals-approvals-proof", "fluent-start-at-approval", 1, "kernel.sigapp.order.v1");
            var started = (WorkflowStartResult<KernelSignalApprovalOrder>.Accepted)await runs.StartAsync(
                handle, new KernelSignalApprovalOrder(10, DateTimeOffset.UtcNow.AddMinutes(5)), "scope-kho-1", ct);
            var pending = await WaitForPendingApprovalAsync(inspection, tenant, started.Receipt.Scope, ct);
            var grants = new HashSet<string>(StringComparer.Ordinal) { "orders.approve" };
            var decision = Guid.NewGuid();

            observer.FaultBeforeCommitOnce(pending.CursorId);
            var transactions = scope.ServiceProvider.GetRequiredService<WorkflowTransactions>();
            _ = await transactions.ExecuteAsync(ExecutionTransaction.Admit, Guid.NewGuid(), null, static (_, _) => Task.FromResult(true), ct);
            await Assert.ThrowsAsync<FixtureFault>(async () => _ = await inspection.DecideApprovalAsync(pending.CursorId, decision, "manager-user", true, grants, ct));
            await Assert.That(observer.Moments(ExecutionTransaction.Resume)).IsEquivalentTo(
                [TransactionMoment.BeforeBegin, TransactionMoment.BeforeCommit], TUnit.Assertions.Enums.CollectionOrdering.Matching);
            var stillPending = await WaitForPendingApprovalAsync(inspection, tenant, started.Receipt.Scope, ct);
            await Assert.That(stillPending.CursorId).IsEqualTo(pending.CursorId);

            observer.Clear();
            _ = await inspection.DecideApprovalAsync(pending.CursorId, decision, "manager-user", true, grants, ct);
            await started.Run.WaitForCompletionAsync(ct);
            await Assert.That(observer.Moments(ExecutionTransaction.Resume)).IsEquivalentTo(
                [TransactionMoment.BeforeBegin, TransactionMoment.BeforeCommit, TransactionMoment.AfterCommit],
                TUnit.Assertions.Enums.CollectionOrdering.Matching);
            await Assert.That(observer.Moments(ExecutionTransaction.Resume).Contains(TransactionMoment.AfterWrite)).IsFalse();
            await host.StopAsync(ct);
        }
        finally
        {
            await DropMultiPoolRowsAndSchemasAsync(baseConn, prefix, [poolName]);
        }
    }

    private sealed class RecordingObserver : ITransactionObserver
    {
        private readonly System.Collections.Concurrent.ConcurrentQueue<TransactionCheckpoint> seen = new();
        private string? cursorToFault;

        public void FaultBeforeCommitOnce(Guid cursorId) => Volatile.Write(ref this.cursorToFault, cursorId.ToString("N"));

        public void Clear() => this.seen.Clear();

        public IReadOnlyList<TransactionMoment> Moments(ExecutionTransaction transaction) =>
            [.. this.seen.Where(point => point.Transaction == transaction).Select(static point => point.Moment)];

        public ValueTask ReachAsync(TransactionCheckpoint checkpoint, CancellationToken cancellationToken = default)
        {
            this.seen.Enqueue(checkpoint);
            if (checkpoint.Transaction == ExecutionTransaction.Resume &&
                checkpoint.Moment == TransactionMoment.BeforeCommit &&
                string.Equals(Volatile.Read(ref this.cursorToFault), checkpoint.InvocationId, StringComparison.Ordinal) &&
                Interlocked.Exchange(ref this.cursorToFault, null) is not null)
            {
                throw new FixtureFault();
            }

            return ValueTask.CompletedTask;
        }
    }

    /// <summary>A history cursor stays valid when new events commit: the entries that a reader has seen keep their sequence.</summary>
    [Test]
    public async Task APageOfDerivedHistoryResumesAfterItsLastSequence()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(60));
        var observed = await ReadDerivedHistoryOfSubworkflowRunAsync(timeout.Token);
        await Assert.That(observed.Entries.Select(entry => entry.Sequence)).IsEquivalentTo(
            Enumerable.Range(1, observed.Entries.Count).Select(static n => (long)n), TUnit.Assertions.Enums.CollectionOrdering.Matching);
        await Assert.That(observed.ReaderPage!.Entries).IsEquivalentTo(observed.Entries, TUnit.Assertions.Enums.CollectionOrdering.Matching);
    }

    /// <summary>
    /// A watcher reads a cursor of a fork run, the parent is cancelled while its arms run, and the arms settle after the
    /// watcher read the end of the run. The next read after the cursor returns each settled arm once, and no entry that the
    /// watcher saw moves. The broken control is the read-time numbering of the first form of the derived history: the same
    /// three reads with it repeat an entry or skip an arm.
    /// </summary>
    /// <returns>A task that completes when the test ends.</returns>
    [Test]
    public async Task AWatcherSeesALateArmOnceAndTheReadTimeNumberingDoesNot()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(90));
        var ct = timeout.Token;
        var service = CompileKernelFourArmForkJoinService();
        string baseConn = Environment.GetEnvironmentVariable(ConnectionVariable)!;
        string prefix = "khw" + Guid.NewGuid().ToString("N")[..12];
        string tenant = "tenant-" + prefix;
        string poolName = "khw-pool-" + prefix;
        var gate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var allArmsRunning = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        int running = 0;
        await using var source = BifrostNpgsqlDataSourceDefaults.CreatePooled(baseConn);
        using var host = BuildKernelCompositionHost(
            source, service, prefix, tenant, poolName, true, InvokeFourArmForkBindings,
            [
                ("arm-job", async (_, input, _, token) =>
                {
                    if (Interlocked.Increment(ref running) == 4)
                    {
                        allArmsRunning.TrySetResult();
                    }

                    await gate.Task.WaitAsync(token);
                    return input * 10;
                }),
                ("post-join-job", static (_, input, _, _) => ValueTask.FromResult(input + 5)),
            ]);
        try
        {
            await host.Services.MigrateBifrostWorkflowStorageAsync(ct);
            await host.StartAsync(ct);
            await using var scope = host.Services.CreateAsyncScope();
            var runs = scope.ServiceProvider.GetRequiredService<IWorkflowRunClient>();
            var handle = new WorkflowHandle<int>("kernel-forkjoin-proof", "four-arm-flow", 1, Schema);
            var started = (WorkflowStartResult<int>.Accepted)await runs.StartAsync(handle, 0, "khw-deliv-1", ct);
            await allArmsRunning.Task.WaitAsync(ct);
            string runScope = started.Receipt.Scope;
            Guid runId = await ReadRunIdAsync(source, tenant, runScope, ct);
            var reader = host.Services.GetRequiredService<WorkflowHistoryReader>();

            var product = new List<WorkflowHistoryEntry>();
            var broken = new List<(long Sequence, string Kind, Guid Occurrence)>();
            async Task<(IReadOnlyList<WorkflowHistoryEntry> Product, IReadOnlyList<(long Sequence, string Kind, Guid Occurrence)> Broken)> ReadOnceAsync()
            {
                var page = (await reader.ReadAsync(tenant, runScope, runId, product.Count == 0 ? 0 : product[^1].Sequence, 256, ct))!;
                var brokenPage = await ReadWithSqlAsync(source, ReadTimeNumberingHistorySql, runId, broken.Count == 0 ? 0 : broken[^1].Sequence, ct);
                product.AddRange(page.Entries);
                broken.AddRange(brokenPage);
                return (page.Entries, brokenPage);
            }

            var first = await ReadOnceAsync();
            await Assert.That(first.Product.Select(static entry => entry.Kind)).IsEquivalentTo(
                ["WorkflowStarted", "ForkStarted"], TUnit.Assertions.Enums.CollectionOrdering.Matching);

            _ = await started.Run.RequestCancellationAsync(ct);
            var second = await ReadOnceAsync();
            await Assert.That(second.Product.Select(static entry => entry.Kind)).IsEquivalentTo(
                ["CancellationRequested", "WorkflowCancelled"], TUnit.Assertions.Enums.CollectionOrdering.Matching);

            gate.TrySetResult();
            await WaitForKeyedArmsAsync(source, runId, 4, ct);
            var third = await ReadOnceAsync();
            await Assert.That(third.Product.Select(static entry => entry.Kind)).IsEquivalentTo(
                ["ArmSettled", "ArmSettled", "ArmSettled", "ArmSettled"], TUnit.Assertions.Enums.CollectionOrdering.Matching);

            var whole = (await reader.ReadAsync(tenant, runScope, runId, 0, 256, ct))!.Entries;
            await Assert.That(product.Select(static entry => (entry.Sequence, entry.Kind, entry.OccurrenceId))).IsEquivalentTo(
                whole.Select(static entry => (entry.Sequence, entry.Kind, entry.OccurrenceId)), TUnit.Assertions.Enums.CollectionOrdering.Matching);
            await Assert.That(product.Select(static entry => entry.Sequence)).IsEquivalentTo(
                Enumerable.Range(1, whole.Count).Select(static n => (long)n), TUnit.Assertions.Enums.CollectionOrdering.Matching);

            var brokenWhole = await ReadWithSqlAsync(source, ReadTimeNumberingHistorySql, runId, 0, ct);
            bool brokenSeesEachOnce = broken.Select(static entry => (entry.Kind, entry.Occurrence)).Distinct().Count() == broken.Count &&
                broken.Select(static entry => (entry.Kind, entry.Occurrence)).ToHashSet().SetEquals(brokenWhole.Select(static entry => (entry.Kind, entry.Occurrence)));
            await Assert.That(brokenWhole.Count).IsEqualTo(whole.Count);
            await Assert.That(brokenSeesEachOnce).IsFalse();
            await host.StopAsync(ct);
        }
        finally
        {
            gate.TrySetResult();
            await DropMultiPoolRowsAndSchemasAsync(baseConn, prefix, [poolName]);
        }
    }

    /// <summary>
    /// Three signals arrive while the first step runs, so the kernel buffers them under the run lock. The derived history
    /// names each buffered signal after the step that it arrived during, then each wait and the signal that it consumed.
    /// </summary>
    /// <returns>A task that completes when the test ends.</returns>
    [Test]
    public async Task SignalsThatArriveBeforeTheirWaitAreBufferedInTheDerivedHistory()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(60));
        var ct = timeout.Token;
        string prefix = "khb" + Guid.NewGuid().ToString("N");
        string tenant = "tenant-khb-" + Guid.NewGuid().ToString("N")[..8];
        string poolName = "khb-pool-" + Guid.NewGuid().ToString("N")[..8];
        string baseConn = Environment.GetEnvironmentVariable(ConnectionVariable)!;
        var prepareEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var releasePrepare = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        await using var source = BifrostNpgsqlDataSourceDefaults.CreatePooled(baseConn);
        using var host = BuildSignalApprovalHost(
            source, prefix, tenant, poolName, true,
            async (_, value, _, token) =>
            {
                prepareEntered.TrySetResult();
                await releasePrepare.Task.WaitAsync(token);
                return value + 5;
            },
            static (_, value, _, _) => ValueTask.FromResult(value + 100));
        try
        {
            await host.Services.MigrateBifrostWorkflowStorageAsync(ct);
            await host.StartAsync(ct);
            await using var scope = host.Services.CreateAsyncScope();
            var runs = scope.ServiceProvider.GetRequiredService<IWorkflowRunClient>();
            var handle = new WorkflowHandle<KernelSignalApprovalOrder>(
                "kernel-signals-approvals-proof", "fluent-three-signal-fifo", 1, "kernel.sigapp.order.v1");
            var started = (WorkflowStartResult<KernelSignalApprovalOrder>.Accepted)await runs.StartAsync(
                handle, new KernelSignalApprovalOrder(10, DateTimeOffset.UtcNow.AddMinutes(5)), "scope-khb-1", ct);
            await prepareEntered.Task.WaitAsync(ct);
            _ = await started.Run.SignalAsync(KernelSignalsApprovalsCatalog.PaymentStep, 10, "k1", ct);
            _ = await started.Run.SignalAsync(KernelSignalsApprovalsCatalog.PaymentStep, 20, "k2", ct);
            _ = await started.Run.SignalAsync(KernelSignalsApprovalsCatalog.PaymentStep, 30, "k3", ct);
            releasePrepare.TrySetResult();
            _ = await started.Run.WaitForCompletionAsync(ct);

            Guid runId = await ReadRunIdAsync(source, tenant, started.Receipt.Scope, ct);
            var page = (await host.Services.GetRequiredService<WorkflowHistoryReader>().ReadAsync(
                tenant, started.Receipt.Scope, runId, 0, 256, ct))!;
            await Assert.That(page.Entries.Select(static entry => entry.Kind)).IsEquivalentTo(
                [
                    "WorkflowStarted", "StepDispatched", "SignalBuffered", "SignalBuffered", "SignalBuffered",
                    "SignalWaiting", "SignalConsumed", "SignalWaiting", "SignalConsumed", "SignalWaiting", "SignalConsumed",
                    "StepDispatched", "WorkflowSucceeded",
                ],
                TUnit.Assertions.Enums.CollectionOrdering.Matching);
            await Assert.That(page.Entries.Select(static entry => entry.Sequence)).IsEquivalentTo(
                Enumerable.Range(1, page.Entries.Count).Select(static n => (long)n), TUnit.Assertions.Enums.CollectionOrdering.Matching);
            await host.StopAsync(ct);
        }
        finally
        {
            releasePrepare.TrySetResult();
            await DropMultiPoolRowsAndSchemasAsync(baseConn, prefix, [poolName]);
        }
    }

    /// <summary>
    /// The arms of a fork settle while another session holds the parent run. Each arm writes its outcome with no history key,
    /// so a reader does not see it yet. The wake of the parent gives the keys under its run lock, before its join, so the
    /// arms come after the fork and before the join, each once.
    /// </summary>
    /// <returns>A task that completes when the test ends.</returns>
    [Test]
    public async Task ArmsThatSettleWhileTheParentIsHeldGetTheirKeysAtTheWakeOfTheParent()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(90));
        var ct = timeout.Token;
        var service = CompileKernelFourArmForkJoinService();
        string baseConn = Environment.GetEnvironmentVariable(ConnectionVariable)!;
        string prefix = "khp" + Guid.NewGuid().ToString("N")[..12];
        string tenant = "tenant-" + prefix;
        string poolName = "khp-pool-" + prefix;
        var gate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var allArmsRunning = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        int running = 0;
        await using var source = BifrostNpgsqlDataSourceDefaults.CreatePooled(baseConn);
        using var host = BuildKernelCompositionHost(
            source, service, prefix, tenant, poolName, true, InvokeFourArmForkBindings,
            [
                ("arm-job", async (_, input, _, token) =>
                {
                    if (Interlocked.Increment(ref running) == 4)
                    {
                        allArmsRunning.TrySetResult();
                    }

                    await gate.Task.WaitAsync(token);
                    return input * 10;
                }),
                ("post-join-job", static (_, input, _, _) => ValueTask.FromResult(input + 5)),
            ]);
        try
        {
            await host.Services.MigrateBifrostWorkflowStorageAsync(ct);
            await host.StartAsync(ct);
            await using var scope = host.Services.CreateAsyncScope();
            var runs = scope.ServiceProvider.GetRequiredService<IWorkflowRunClient>();
            var handle = new WorkflowHandle<int>("kernel-forkjoin-proof", "four-arm-flow", 1, Schema);
            var started = (WorkflowStartResult<int>.Accepted)await runs.StartAsync(handle, 0, "khp-deliv-1", ct);
            await allArmsRunning.Task.WaitAsync(ct);
            Guid runId = await ReadRunIdAsync(source, tenant, started.Receipt.Scope, ct);

            await using (var holderScope = await WorkflowConnectionScope.OpenAsync(source, ct))
            await using (var holderTx = await holderScope.Connection.BeginTransactionAsync(ct))
            {
                await ProcessForAsync(ct, gate, source, runId, holderScope, holderTx);
            }

            _ = await started.Run.WaitForCompletionAsync(ct);
            var entries = await ReadWithSqlAsync(source, EmbeddedWorkflowKernelStore.KernelHistorySql, runId, 0, ct);
            await Assert.That(entries.Select(static entry => entry.Kind)).IsEquivalentTo(
                [
                    "WorkflowStarted", "ForkStarted", "ArmSettled", "ArmSettled", "ArmSettled", "ArmSettled",
                    "JoinCompleted", "StepDispatched", "Terminal",
                ],
                TUnit.Assertions.Enums.CollectionOrdering.Matching);
            await Assert.That(entries.Select(static entry => (entry.Kind, entry.Occurrence)).Distinct().Count()).IsEqualTo(entries.Count);
            await host.StopAsync(ct);
        }
        finally
        {
            gate.TrySetResult();
            await DropMultiPoolRowsAndSchemasAsync(baseConn, prefix, [poolName]);
        }

        static async ValueTask ProcessForAsync(
            CancellationToken ct,
            TaskCompletionSource gate,
            NpgsqlDataSource source,
            Guid runId,
            WorkflowConnectionScope holderScope,
            NpgsqlTransaction holderTx)
        {
            var holder = holderScope.Connection;
            await using (var hold = new NpgsqlCommand(
                "SELECT 1 FROM bifrost_server.workflow_run WHERE run_id = $1 FOR NO KEY UPDATE", holder, holderTx))
            {
                PgParamBuilder.For(hold.Parameters).Uuid(runId);
                _ = await hold.ExecuteScalarAsync(ct);
            }

            gate.TrySetResult();
            await using var settledScope = await WorkflowConnectionScope.OpenAsync(source, ct);
            var settled = settledScope.Connection;
            await using var count = new NpgsqlCommand(
                """
                SELECT count(*), count(o.history_key)
                FROM bifrost_server.workflow_arm_outcome AS o
                JOIN bifrost_server.workflow_join_barrier AS b ON b.barrier_id = o.barrier_id
                WHERE b.parent_run_id = $1
                """,
                settled);
            PgParamBuilder.For(count.Parameters).Uuid(runId);
            long outcomes = 0;
            long keyed = 0;
            await Bifrost.Tests.Shared.DeterministicLatch.PollUntilAsync(
                async token =>
                {
                    await using var rows = await count.ExecuteReaderAsync(token);
                    _ = await rows.ReadAsync(token);
                    outcomes = rows.GetInt64(0);
                    keyed = rows.GetInt64(1);
                    return outcomes >= 4;
                },
                TimeSpan.FromMinutes(1),
                ct);

            await Assert.That(keyed).IsEqualTo(0L);
            await Assert.That((await ReadWithSqlAsync(source, EmbeddedWorkflowKernelStore.KernelHistorySql, runId, 0, ct))
                .Select(static entry => entry.Kind)).IsEquivalentTo(
                ["WorkflowStarted", "ForkStarted"], TUnit.Assertions.Enums.CollectionOrdering.Matching);
            await holderTx.RollbackAsync(ct);
        }
    }

    /// <summary>
    /// The arms of a fork settle while another session holds the parent run, and the parent never wakes again: it was
    /// cancelled, so no child or join wake stamps them. The arms write their outcomes with no history key. The deadline
    /// sweeper owns such a settlement: one pass takes the parent with its run lock and stamps the arms at its current
    /// revision. A watcher that read the run up to its end then reads each arm once after its cursor, and no entry that it
    /// saw moves. The broken control (<see cref="WorkflowPendingDeadlineSweeper.SettlementsLeftUnstamped"/>) leaves the
    /// arms unstamped: after the same pass the four outcomes exist and the history still hides them, and the case sees it.
    /// The stamp scans the whole database. A private database keeps another host from completing the broken control.
    /// </summary>
    /// <param name="broken">True to run the broken control.</param>
    /// <returns>A task that completes when the test ends.</returns>
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task ArmsThatSettleWhileAnEndedParentIsHeldAppearOnceAfterTheSweeperStampsThem(bool broken)
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(90));
        var ct = timeout.Token;
        var service = CompileKernelFourArmForkJoinService();
        await using var database = await WorkflowTransactionTests.OwnedDatabase.CreateAsync(ct);
        string prefix = "khs" + Guid.NewGuid().ToString("N")[..12];
        string tenant = "tenant-" + prefix;
        string poolName = "khs-pool-" + prefix;
        var gate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var allArmsRunning = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        int running = 0;
        await using var source = BifrostNpgsqlDataSourceDefaults.CreatePooled(database.ConnectionString);
        using var host = BuildKernelCompositionHost(
            source, service, prefix, tenant, poolName, true, InvokeFourArmForkBindings,
            [
                ("arm-job", async (_, input, _, token) =>
                {
                    if (Interlocked.Increment(ref running) == 4)
                    {
                        allArmsRunning.TrySetResult();
                    }

                    await gate.Task.WaitAsync(token);
                    return input * 10;
                }),
                ("post-join-job", static (_, input, _, _) => ValueTask.FromResult(input + 5)),
            ]);
        try
        {
            await host.Services.MigrateBifrostWorkflowStorageAsync(ct);
            var sweeper = host.Services.GetServices<IHostedService>().OfType<WorkflowPendingDeadlineSweeper>().Single();
            sweeper.SettlementsLeftUnstamped = broken;
            await host.StartAsync(ct);
            await using var scope = host.Services.CreateAsyncScope();
            var runs = scope.ServiceProvider.GetRequiredService<IWorkflowRunClient>();
            var handle = new WorkflowHandle<int>("kernel-forkjoin-proof", "four-arm-flow", 1, Schema);
            var started = (WorkflowStartResult<int>.Accepted)await runs.StartAsync(handle, 0, "khs-deliv-1", ct);
            await allArmsRunning.Task.WaitAsync(ct);
            Guid runId = await ReadRunIdAsync(source, tenant, started.Receipt.Scope, ct);
            _ = await started.Run.RequestCancellationAsync(ct);
            var seen = await ReadWithSqlAsync(source, EmbeddedWorkflowKernelStore.KernelHistorySql, runId, 0, ct);
            await Assert.That(seen.Select(static entry => entry.Kind)).IsEquivalentTo(
                ["WorkflowStarted", "ForkStarted", "CancellationRequested", "Terminal"], TUnit.Assertions.Enums.CollectionOrdering.Matching);

            await using (var holderScope = await WorkflowConnectionScope.OpenAsync(source, ct))
            await using (var holderTx = await holderScope.Connection.BeginTransactionAsync(ct))
            {
                await ProcessForAsync(ct, gate, source, runId, holderScope, holderTx);
            }

            await sweeper.SweepOverdueAsync(DurableWorkflowRegistration.DataSource(host.Services), host.Services.GetRequiredService<VisitAndResultStore>(), ct);
            var after = await ReadWithSqlAsync(source, EmbeddedWorkflowKernelStore.KernelHistorySql, runId, seen[^1].Sequence, ct);
            if (broken)
            {
                await Assert.That(after.Count).IsEqualTo(0)
                    .Because("with no owner of the stamp, the four settled arms of an ended parent stay hidden, and the case sees it");
                return;
            }

            await Assert.That(after.Select(static entry => entry.Kind)).IsEquivalentTo(
                ["ArmSettled", "ArmSettled", "ArmSettled", "ArmSettled"], TUnit.Assertions.Enums.CollectionOrdering.Matching);
            var whole = await ReadWithSqlAsync(source, EmbeddedWorkflowKernelStore.KernelHistorySql, runId, 0, ct);
            await Assert.That(seen.Concat(after).Select(static entry => (entry.Sequence, entry.Kind, entry.Occurrence))).IsEquivalentTo(
                whole.Select(static entry => (entry.Sequence, entry.Kind, entry.Occurrence)), TUnit.Assertions.Enums.CollectionOrdering.Matching);
            await Assert.That(whole.Select(static entry => entry.Sequence)).IsEquivalentTo(
                Enumerable.Range(1, whole.Count).Select(static n => (long)n), TUnit.Assertions.Enums.CollectionOrdering.Matching);
        }
        finally
        {
            gate.TrySetResult();
            await host.StopAsync(ct);
        }

        static async ValueTask ProcessForAsync(
            CancellationToken ct,
            TaskCompletionSource gate,
            NpgsqlDataSource source,
            Guid runId,
            WorkflowConnectionScope holderScope,
            NpgsqlTransaction holderTx)
        {
            var holder = holderScope.Connection;
            await using (var hold = new NpgsqlCommand(
                "SELECT 1 FROM bifrost_server.workflow_run WHERE run_id = $1 FOR NO KEY UPDATE", holder, holderTx))
            {
                PgParamBuilder.For(hold.Parameters).Uuid(runId);
                _ = await hold.ExecuteScalarAsync(ct);
            }

            gate.TrySetResult();
            await using var settledScope = await WorkflowConnectionScope.OpenAsync(source, ct);
            var settled = settledScope.Connection;
            await using var count = new NpgsqlCommand(
                """
                SELECT count(*), count(o.history_key)
                FROM bifrost_server.workflow_arm_outcome AS o
                JOIN bifrost_server.workflow_join_barrier AS b ON b.barrier_id = o.barrier_id
                WHERE b.parent_run_id = $1
                """,
                settled);
            PgParamBuilder.For(count.Parameters).Uuid(runId);
            long outcomes = 0;
            long keyed = 0;
            await Bifrost.Tests.Shared.DeterministicLatch.PollUntilAsync(
                async token =>
                {
                    await using var rows = await count.ExecuteReaderAsync(token);
                    _ = await rows.ReadAsync(token);
                    outcomes = rows.GetInt64(0);
                    keyed = rows.GetInt64(1);
                    return outcomes >= 4;
                },
                TimeSpan.FromMinutes(1),
                ct);

            await Assert.That(keyed).IsEqualTo(0L).Because("each arm found its parent held, so it has no key yet");
            await holderTx.RollbackAsync(ct);
        }
    }

    /// <summary>
    /// A host dies inside the one transaction of an approval decision. A kernel decision is one call that writes and
    /// commits, so the cut is inside the call: after the decision and the run row are written and before the checkpoint
    /// (the call waits for a checkpoint row of the same revision that the test holds), or after every write of the call
    /// (the call waits for the queue row of the run, which the test holds). The test ends the session of the host and drops
    /// the host. Nothing of the decision commits, the derived history does not change, and a fresh host decides once.
    /// </summary>
    /// <param name="cut">Where the host dies.</param>
    /// <returns>A task that completes when the test ends.</returns>
    [Test]
    [Arguments("before-checkpoint")]
    [Arguments("after-checkpoint")]
    public async Task AHostKilledInsideADecisionCommitsNothingAndAFreshHostDecidesOnce(string cut)
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(120));
        var ct = timeout.Token;
        string prefix = "khk" + Guid.NewGuid().ToString("N");
        string tenant = "tenant-khk-" + Guid.NewGuid().ToString("N")[..8];
        string poolName = "khk-pool-" + Guid.NewGuid().ToString("N")[..8];
        string baseConn = Environment.GetEnvironmentVariable(ConnectionVariable)!;
        await using var source = BifrostNpgsqlDataSourceDefaults.CreatePooled(baseConn);
        var handle = new WorkflowHandle<KernelSignalApprovalOrder>(
            "kernel-signals-approvals-proof", "fluent-start-at-approval", 1, "kernel.sigapp.order.v1");
        var grants = new HashSet<string>(StringComparer.Ordinal) { "orders.approve" };
        try
        {
            await BuildSignalApprovalHostAsync(cut, ct, prefix, tenant, poolName, source, handle, grants);
        }
        finally
        {
            await DropMultiPoolRowsAndSchemasAsync(baseConn, prefix, [poolName]);
        }

        static async ValueTask BuildSignalApprovalHostAsync(
            string cut,
            CancellationToken ct,
            string prefix,
            string tenant,
            string poolName,
            NpgsqlDataSource source,
            WorkflowHandle<KernelSignalApprovalOrder> handle,
            HashSet<string> grants)
        {
            WorkflowRunId id;
            string runScope;
            Guid runId;
            int revisionBefore;
            Guid cursorId;
            var dying = BuildSignalApprovalHost(
                source, prefix, tenant, poolName, true,
                static (_, value, _, _) => ValueTask.FromResult(value),
                static (_, value, _, _) => ValueTask.FromResult(value));
            try
            {
                await dying.Services.MigrateBifrostWorkflowStorageAsync(ct);
                await dying.StartAsync(ct);
                await using var scope = dying.Services.CreateAsyncScope();
                var runs = scope.ServiceProvider.GetRequiredService<IWorkflowRunClient>();
                var inspection = scope.ServiceProvider.GetRequiredService<IWorkflowInspectionSource>();
                var started = (WorkflowStartResult<KernelSignalApprovalOrder>.Accepted)await runs.StartAsync(
                    handle, new KernelSignalApprovalOrder(10, DateTimeOffset.UtcNow.AddMinutes(5)), "scope-khk-" + cut, ct);
                id = started.Run.Id;
                runScope = started.Receipt.Scope;
                var pending = await WaitForPendingApprovalAsync(inspection, tenant, runScope, ct);
                cursorId = pending.CursorId;
                runId = await ReadRunIdAsync(source, tenant, runScope, ct);
                revisionBefore = await ReadRunRevisionAsync(source, runId, ct);

                await using var blockerScope = await WorkflowConnectionScope.OpenAsync(source, ct);
                var blocker = blockerScope.Connection;
                if (cut == "after-checkpoint")
                {
                    await using var queued = new NpgsqlCommand(
                        """
                        INSERT INTO bifrost_server.workflow_queue
                            (pool, tenant, workflow_name, workflow_version, scope, invocation_id, queued_at, not_before, queue_kind)
                        SELECT $3, wr.tenant, wr.workflow_name, wr.workflow_version, wr.scope, gen_random_uuid(), now(),
                               now() + interval '1 hour', 5
                        FROM bifrost_server.workflow_run AS wr
                        WHERE wr.tenant = $1 AND wr.scope = $2
                        """,
                        blocker);
                    PgParamBuilder.For(queued.Parameters)
                        .Text(tenant)
                        .Text(runScope)
                        .Text(poolName);
                    await Assert.That(await queued.ExecuteNonQueryAsync(ct)).IsEqualTo(1);
                }

                await using var blockerTx = await blocker.BeginTransactionAsync(ct);
                await using (var hold = new NpgsqlCommand(
                    cut == "after-checkpoint"
                        ? "SELECT count(*) FROM (SELECT 1 FROM bifrost_server.workflow_queue WHERE tenant = $1 AND scope = $2 FOR UPDATE) AS q"
                        : """
                          WITH held AS (
                              INSERT INTO bifrost_server.workflow_checkpoint
                                  (run_id, revision, generation, node_key, effect_scope, state_envelope, loop_iterations, staged_dispatch, recorded_at)
                              SELECT wr.run_id, wr.revision + 1, wr.generation, NULL, NULL, '{}'::jsonb, '{}'::jsonb, NULL, now()
                              FROM bifrost_server.workflow_run AS wr
                              WHERE wr.tenant = $1 AND wr.scope = $2
                              RETURNING 1)
                          SELECT count(*) FROM held
                          """,
                    blocker,
                    blockerTx))
                {
                    PgParamBuilder.For(hold.Parameters)
                        .Text(tenant)
                        .Text(runScope);
                    await Assert.That((long)(await hold.ExecuteScalarAsync(ct))!).IsEqualTo(1L);
                }

                var decide = inspection.DecideApprovalAsync(cursorId, Guid.NewGuid(), "manager-user", true, grants, ct).AsTask();
                var (hostPid, hostQuery) = await WaitForBlockedBackendAsync(source, blocker.ProcessID, ct);
                await Assert.That(hostQuery).Contains("apply_wait_inputs_v1");

                await using (var controlScope = await WorkflowConnectionScope.OpenAsync(source, ct))
                await using (var kill = new NpgsqlCommand("SELECT pg_terminate_backend($1, 5000)", controlScope.Connection))
                {
                    PgParamBuilder.For(kill.Parameters).Int(hostPid);
                    await Assert.That(await kill.ExecuteScalarAsync(ct) is true).IsTrue();
                }

                await blockerTx.RollbackAsync(ct);
                Exception? failure = null;
                try
                {
                    _ = await decide;
                }
                catch (Exception ex)
                {
                    failure = ex;
                }

                await Assert.That(failure).IsNotNull();
            }
            finally
            {
                using var stop = new CancellationTokenSource(TimeSpan.FromSeconds(10));
                try
                {
                    await dying.StopAsync(stop.Token);
                }
                catch (OperationCanceledException)
                {
                }

                dying.Dispose();
            }

            await Assert.That(await ReadRunRevisionAsync(source, runId, ct)).IsEqualTo(revisionBefore);
            await Assert.That((await ReadWithSqlAsync(source, EmbeddedWorkflowKernelStore.KernelHistorySql, runId, 0, ct))
                .Select(static entry => entry.Kind)).IsEquivalentTo(
                ["WorkflowStarted", "ApprovalOpened"], TUnit.Assertions.Enums.CollectionOrdering.Matching);

            using var fresh = BuildSignalApprovalHost(
                source, prefix, tenant, poolName, true,
                static (_, value, _, _) => ValueTask.FromResult(value),
                static (_, value, _, _) => ValueTask.FromResult(value));
            await fresh.StartAsync(ct);
            await using (var scope = fresh.Services.CreateAsyncScope())
            {
                var runs = scope.ServiceProvider.GetRequiredService<IWorkflowRunClient>();
                var inspection = scope.ServiceProvider.GetRequiredService<IWorkflowInspectionSource>();
                var stillPending = await WaitForPendingApprovalAsync(inspection, tenant, runScope, ct);
                await Assert.That(stillPending.CursorId).IsEqualTo(cursorId);
                _ = await inspection.DecideApprovalAsync(cursorId, Guid.NewGuid(), "manager-user", true, grants, ct);
                var run = (await runs.GetRunAsync(handle, id, ct))!;
                _ = await run.WaitForCompletionAsync(ct);
            }

            await Assert.That((await ReadWithSqlAsync(source, EmbeddedWorkflowKernelStore.KernelHistorySql, runId, 0, ct))
                .Select(static entry => entry.Kind)).IsEquivalentTo(
                ["WorkflowStarted", "ApprovalOpened", "ApprovalDecided", "Terminal"], TUnit.Assertions.Enums.CollectionOrdering.Matching);
            await fresh.StopAsync(ct);
        }
    }

    private static async Task<Guid> ReadRunIdAsync(NpgsqlDataSource source, string tenant, string scope, CancellationToken ct)
    {
        await using var connectionScope = await WorkflowConnectionScope.OpenAsync(source, ct);
        var connection = connectionScope.Connection;
        await using var lookup = new NpgsqlCommand(
            "SELECT run_id FROM bifrost_server.workflow_run WHERE tenant = $1 AND scope = $2", connection);
        PgParamBuilder.For(lookup.Parameters)
            .Text(tenant)
            .Text(scope);
        return (Guid)(await lookup.ExecuteScalarAsync(ct))!;
    }

    private static async Task<int> ReadRunRevisionAsync(NpgsqlDataSource source, Guid runId, CancellationToken ct)
    {
        await using var connectionScope = await WorkflowConnectionScope.OpenAsync(source, ct);
        var connection = connectionScope.Connection;
        await using var lookup = new NpgsqlCommand("SELECT revision FROM bifrost_server.workflow_run WHERE run_id = $1", connection);
        PgParamBuilder.For(lookup.Parameters).Uuid(runId);
        return (int)(await lookup.ExecuteScalarAsync(ct))!;
    }

    private static async Task<IReadOnlyList<(long Sequence, string Kind, Guid Occurrence)>> ReadWithSqlAsync(
        NpgsqlDataSource source, string sql, Guid runId, long after, CancellationToken ct)
    {
        var entries = new List<(long, string, Guid)>();
        await using var connectionScope = await WorkflowConnectionScope.OpenAsync(source, ct);
        var connection = connectionScope.Connection;
        await using var read = new NpgsqlCommand(sql, connection);
        PgParamBuilder.For(read.Parameters)
            .Uuid(runId)
            .BigInt(after)
            .Int(256);
        await using var rows = await read.ExecuteReaderAsync(ct);
        while (await rows.ReadAsync(ct))
        {
            entries.Add((rows.GetInt64(0), rows.GetString(2), rows.GetGuid(5)));
        }

        return entries;
    }

    private static async Task WaitForKeyedArmsAsync(NpgsqlDataSource source, Guid parentRunId, long arms, CancellationToken ct)
    {
        await using var connectionScope = await WorkflowConnectionScope.OpenAsync(source, ct);
        var connection = connectionScope.Connection;
        await using var count = new NpgsqlCommand(
            """
            SELECT count(*)
            FROM bifrost_server.workflow_arm_outcome AS o
            JOIN bifrost_server.workflow_join_barrier AS b ON b.barrier_id = o.barrier_id
            WHERE b.parent_run_id = $1 AND o.history_key IS NOT NULL
            """,
            connection);
        PgParamBuilder.For(count.Parameters).Uuid(parentRunId);
        await Bifrost.Tests.Shared.DeterministicLatch.PollUntilAsync(
            async token => (long)(await count.ExecuteScalarAsync(token))! >= arms,
            TimeSpan.FromMinutes(1),
            ct);
    }

    private static async Task<(int Pid, string Query)> WaitForBlockedBackendAsync(
        NpgsqlDataSource source, int blockerPid, CancellationToken ct)
    {
        await using var connectionScope = await WorkflowConnectionScope.OpenAsync(source, ct);
        var connection = connectionScope.Connection;
        await using var find = new NpgsqlCommand(
            "SELECT pid, query FROM pg_stat_activity WHERE $1 = ANY(pg_blocking_pids(pid))", connection);
        PgParamBuilder.For(find.Parameters).Int(blockerPid);
        (int Pid, string Query) found = default;
        await Bifrost.Tests.Shared.DeterministicLatch.PollUntilAsync(
            async token =>
            {
                await using var rows = await find.ExecuteReaderAsync(token);
                if (!(await rows.ReadAsync(token)))
                {
                    return false;
                }

                found = (rows.GetInt32(0), rows.GetString(1));
                return true;
            },
            TimeSpan.FromMinutes(1),
            ct);
        return found;
    }

    private static async Task AssertDerivedWithoutWriteOrStateReadAsync(DerivedHistoryObservation observed)
    {
        await Assert.That(observed.Entries).IsNotEmpty();
        await Assert.That(observed.LegacyHistoryRows).IsEqualTo(0L);
        await Assert.That(observed.Exchanges).IsGreaterThan(0L);
        await Assert.That(observed.Writes).IsEqualTo(0L);
        await Assert.That(observed.StateReads).IsEqualTo(0L);
        await Assert.That(observed.ReaderPage).IsNotNull();
        await Assert.That(observed.ReaderPage!.Entries).IsEquivalentTo(observed.Entries, TUnit.Assertions.Enums.CollectionOrdering.Matching);
    }

    private static async Task<DerivedHistoryObservation> ObserveDerivedHistoryAsync(
        IHost host, NpgsqlDataSource source, string prefix, string tenant, string scope, CancellationToken ct)
    {
        string baseConn = Environment.GetEnvironmentVariable(ConnectionVariable)!;
        Guid runId;
        await using (var lookupConnScope = await WorkflowConnectionScope.OpenAsync(source, ct))
        await using (var lookup = new NpgsqlCommand(
            "SELECT run_id FROM bifrost_server.workflow_run WHERE tenant = $1 AND scope = $2", lookupConnScope.Connection))
        {
            PgParamBuilder.For(lookup.Parameters)
                .Text(tenant)
                .Text(scope);
            runId = (Guid)(await lookup.ExecuteScalarAsync(ct))!;
        }

        long legacy;
        await using (var countConnScope = await WorkflowConnectionScope.OpenAsync(source, ct))
        await using (var count = new NpgsqlCommand(
            "SELECT count(*) FROM bifrost_server.workflow_history WHERE run_id = $1", countConnScope.Connection))
        {
            PgParamBuilder.For(count.Parameters).Uuid(runId);
            legacy = (long)(await count.ExecuteScalarAsync(ct))!;
        }

        await using var counted = ExchangeCounter.Open(baseConn);
        IReadOnlyList<WorkflowHistoryEntry> entries;
        await using (var connectionScope = await WorkflowConnectionScope.OpenAsync(counted.DataSource, ct))
        await using (var transaction = await connectionScope.Connection.BeginTransactionAsync(System.Data.IsolationLevel.RepeatableRead, ct))
        {
            var connection = connectionScope.Connection;
            var page = await EmbeddedWorkflowKernelStore.ReadDerivedKernelHistoryAsync(
                connection, transaction, prefix + "doc", tenant, scope, runId, 0, 256, ct);
            entries = page!.Entries;
        }

        var reader = host.Services.GetRequiredService<WorkflowHistoryReader>();
        var readerPage = await reader.ReadAsync(tenant, scope, runId, 0, 256, ct);
        return new DerivedHistoryObservation(
            entries,
            readerPage,
            legacy,
            counted.Exchanges,
            counted.CountMatching(HistoryWrite),
            counted.CountMatching(StateColumn));
    }

    private static async Task<DerivedHistoryObservation> ReadDerivedHistoryOfSubworkflowRunAsync(CancellationToken ct)
    {
        var service = CompileKernelSubworkflowParityService();
        string baseConn = Environment.GetEnvironmentVariable(ConnectionVariable)!;
        string prefix = "khs" + Guid.NewGuid().ToString("N")[..12];
        string tenant = "tenant-" + prefix;
        string poolName = "khs-pool-" + prefix;
        await using var source = BifrostNpgsqlDataSourceDefaults.CreatePooled(baseConn);
        using var host = BuildKernelCompositionHost(
            source, service, prefix, tenant, poolName, true, InvokeSubworkflowParityBindings,
            [
                ("parent-job", static (_, input, _, _) => ValueTask.FromResult(input + 5)),
                ("child-job", static (_, input, _, _) => ValueTask.FromResult(input + 50)),
            ]);
        try
        {
            await host.Services.MigrateBifrostWorkflowStorageAsync(ct);
            await host.StartAsync(ct);
            await using var scope = host.Services.CreateAsyncScope();
            var runs = scope.ServiceProvider.GetRequiredService<IWorkflowRunClient>();
            var handle = new WorkflowHandle<int>("kernel-subworkflow-proof", "parent-flow", 1, Schema);
            var started = (WorkflowStartResult<int>.Accepted)await runs.StartAsync(handle, 10, "khs-deliv-1", ct);
            await started.Run.WaitForCompletionAsync(ct);
            var observed = await ObserveDerivedHistoryAsync(host, source, prefix, tenant, started.Receipt.Scope, ct);
            await host.StopAsync(ct);
            return observed;
        }
        finally
        {
            await DropMultiPoolRowsAndSchemasAsync(baseConn, prefix, [poolName]);
        }
    }

    private static async Task<DerivedHistoryObservation> ReadDerivedHistoryOfForkRunAsync(CancellationToken ct)
    {
        var service = CompileKernelFourArmForkJoinService();
        string baseConn = Environment.GetEnvironmentVariable(ConnectionVariable)!;
        string prefix = "khf" + Guid.NewGuid().ToString("N")[..12];
        string tenant = "tenant-" + prefix;
        string poolName = "khf-pool-" + prefix;
        await using var source = BifrostNpgsqlDataSourceDefaults.CreatePooled(baseConn);
        using var host = BuildKernelCompositionHost(
            source, service, prefix, tenant, poolName, true, InvokeFourArmForkBindings,
            [
                ("arm-job", static (_, input, _, _) => ValueTask.FromResult((input * 10) + (input % 10))),
                ("post-join-job", static (_, input, _, _) => ValueTask.FromResult(input + 5)),
            ]);
        try
        {
            await host.Services.MigrateBifrostWorkflowStorageAsync(ct);
            await host.StartAsync(ct);
            await using var scope = host.Services.CreateAsyncScope();
            var runs = scope.ServiceProvider.GetRequiredService<IWorkflowRunClient>();
            var handle = new WorkflowHandle<int>("kernel-forkjoin-proof", "four-arm-flow", 1, Schema);
            var started = (WorkflowStartResult<int>.Accepted)await runs.StartAsync(handle, 0, "khf-deliv-1", ct);
            await started.Run.WaitForCompletionAsync(ct);
            var observed = await ObserveDerivedHistoryAsync(host, source, prefix, tenant, started.Receipt.Scope, ct);
            await host.StopAsync(ct);
            return observed;
        }
        finally
        {
            await DropMultiPoolRowsAndSchemasAsync(baseConn, prefix, [poolName]);
        }
    }

    private static async Task<DerivedHistoryObservation> ReadDerivedHistoryOfApprovalRunAsync(CancellationToken ct)
    {
        string prefix = "kha" + Guid.NewGuid().ToString("N");
        string tenant = "tenant-kha-" + Guid.NewGuid().ToString("N")[..8];
        string scopeKey = "scope-kha-1";
        string poolName = "kha-pool-" + Guid.NewGuid().ToString("N")[..8];
        string baseConn = Environment.GetEnvironmentVariable(ConnectionVariable)!;
        await using var source = BifrostNpgsqlDataSourceDefaults.CreatePooled(baseConn);
        using var host = BuildSignalApprovalHost(
            source, prefix, tenant, poolName, true,
            static (_, value, _, _) => ValueTask.FromResult(value),
            static (_, value, _, _) => ValueTask.FromResult(value));
        try
        {
            await host.Services.MigrateBifrostWorkflowStorageAsync(ct);
            await host.StartAsync(ct);
            await using var scope = host.Services.CreateAsyncScope();
            var runs = scope.ServiceProvider.GetRequiredService<IWorkflowRunClient>();
            var inspection = scope.ServiceProvider.GetRequiredService<IWorkflowInspectionSource>();
            var handle = new WorkflowHandle<KernelSignalApprovalOrder>(
                "kernel-signals-approvals-proof", "fluent-start-at-approval", 1, "kernel.sigapp.order.v1");
            var started = (WorkflowStartResult<KernelSignalApprovalOrder>.Accepted)await runs.StartAsync(
                handle, new KernelSignalApprovalOrder(10, DateTimeOffset.UtcNow.AddMinutes(5)), scopeKey, ct);
            var pending = await WaitForPendingApprovalAsync(inspection, tenant, started.Receipt.Scope, ct);
            _ = await inspection.DecideApprovalAsync(
                pending.CursorId,
                Guid.NewGuid(),
                "manager-user",
                approved: true,
                new HashSet<string>(StringComparer.Ordinal) { "orders.approve" },
                ct);
            await started.Run.WaitForCompletionAsync(ct);
            var observed = await ObserveDerivedHistoryAsync(host, source, prefix, tenant, started.Receipt.Scope, ct);
            await host.StopAsync(ct);
            return observed;
        }
        finally
        {
            await DropMultiPoolRowsAndSchemasAsync(baseConn, prefix, [poolName]);
        }
    }

    private const string ReadTimeNumberingHistorySql = """
        WITH r AS (
            SELECT wr.run_id, wr.service_schema, wr.tenant, wr.workflow_name, wr.workflow_version, wr.scope,
                   wr.started_at, wr.run_origin->>'d' AS delivery
            FROM bifrost_server.workflow_run AS wr
            WHERE wr.run_id = $1),
        events AS (
            SELECT 0 AS rev, 0 AS phase, r.started_at AS at, 0::bigint AS tie, 'WorkflowStarted' AS kind,
                   r.workflow_name AS node,
                   CASE WHEN r.delivery ~ '^[0-9a-fA-F]{8}-?([0-9a-fA-F]{4}-?){3}[0-9a-fA-F]{12}$' THEN r.delivery::uuid ELSE r.run_id END AS occ,
                   NULL::integer AS attempt, NULL::text AS detail
            FROM r

            UNION ALL
            SELECT wc.revision AS rev, 1 AS phase, wc.recorded_at AS at, 0::bigint AS tie,
                   CASE WHEN wc.node_key IS NULL THEN 'Terminal'
                        WHEN ap.approval_id IS NOT NULL THEN 'ApprovalOpened'
                        WHEN sc.cursor_id IS NOT NULL THEN 'SignalWaiting'
                        WHEN cw.wait_id IS NOT NULL THEN 'ChildWaitOpened'
                        WHEN cl.call_id IS NOT NULL THEN 'ChildStarted'
                        WHEN jb.barrier_id IS NOT NULL THEN 'ForkStarted'
                        WHEN tm.timer_id IS NOT NULL THEN 'SleepScheduled'
                        ELSE 'StepDispatched' END AS kind,
                   COALESCE(wc.node_key, r.workflow_name) AS node,
                   COALESCE(ap.approval_id, sc.cursor_id, cw.wait_id, cl.call_id, jb.barrier_id, tm.timer_id,
                            CASE WHEN wc.effect_scope ~ '^[0-9a-f]{32}$' THEN wc.effect_scope::uuid END,
                            '00000000-0000-0000-0000-000000000000'::uuid) AS occ,
                   CASE WHEN wc.node_key IS NOT NULL
                         AND ap.approval_id IS NULL AND sc.cursor_id IS NULL AND cw.wait_id IS NULL
                         AND cl.call_id IS NULL AND jb.barrier_id IS NULL AND tm.timer_id IS NULL THEN 1 END AS attempt,
                   CASE WHEN wc.node_key IS NULL THEN wc.staged_dispatch->>'ts'
                        WHEN ap.approval_id IS NULL AND sc.cursor_id IS NULL AND cw.wait_id IS NULL
                         AND cl.call_id IS NULL AND jb.barrier_id IS NULL AND tm.timer_id IS NULL THEN wc.effect_scope
                        WHEN sc.cursor_id IS NOT NULL THEN sc.signal_name END AS detail
            FROM r
            JOIN bifrost_server.workflow_checkpoint AS wc ON wc.run_id = r.run_id AND wc.revision >= 1
            LEFT JOIN LATERAL (
                SELECT a.approval_id FROM bifrost_server.workflow_approval AS a
                WHERE a.tenant = r.tenant AND a.workflow_name = r.workflow_name AND a.workflow_version = r.workflow_version
                  AND a.scope = r.scope AND a.generation = wc.generation AND a.revision = wc.revision
                LIMIT 1) AS ap ON true
            LEFT JOIN LATERAL (
                SELECT s.cursor_id, s.signal_name FROM bifrost_server.workflow_signal_cursor AS s
                WHERE s.tenant = r.tenant AND s.workflow_name = r.workflow_name AND s.workflow_version = r.workflow_version
                  AND s.scope = r.scope AND s.generation = wc.generation AND s.revision = wc.revision
                LIMIT 1) AS sc ON true
            LEFT JOIN LATERAL (
                SELECT w.wait_id FROM bifrost_server.workflow_child_wait AS w
                WHERE w.parent_run_id = r.run_id AND w.parent_revision = wc.revision
                LIMIT 1) AS cw ON true
            LEFT JOIN LATERAL (
                SELECT l.call_id FROM bifrost_server.workflow_child_link AS l
                WHERE l.parent_run_id = r.run_id AND l.parent_revision = wc.revision
                ORDER BY l.call_id
                LIMIT 1) AS cl ON true
            LEFT JOIN LATERAL (
                SELECT b.barrier_id FROM bifrost_server.workflow_join_barrier AS b
                WHERE b.parent_run_id = r.run_id AND b.parent_revision = wc.revision
                LIMIT 1) AS jb ON true
            LEFT JOIN LATERAL (
                SELECT t.timer_id FROM bifrost_server.workflow_timer AS t
                WHERE t.tenant = r.tenant AND t.workflow_name = r.workflow_name AND t.workflow_version = r.workflow_version
                  AND t.scope = r.scope AND t.generation = wc.generation AND t.revision = wc.revision
                LIMIT 1) AS tm ON true

            UNION ALL
            SELECT e.revision, 0, e.recorded_at, e.event_id,
                   CASE e.action WHEN 'Cancel' THEN 'CancellationRequested'
                                 WHEN 'Rollback' THEN 'OperatorRollbackStarted'
                                 ELSE 'Operator' || e.action END,
                   COALESCE(e.target_node, r.workflow_name),
                   ('00000000-0000-0000-0000-' || lpad(to_hex(e.event_id), 12, '0'))::uuid, NULL::integer, e.reason
            FROM r JOIN bifrost_server.workflow_operator_event AS e
              ON e.tenant = r.tenant AND e.workflow_name = r.workflow_name AND e.workflow_version = r.workflow_version AND e.scope = r.scope

            UNION ALL
            SELECT a.revision, 2, a.decided_at, 0::bigint, 'ApprovalDecided', a.node_key, a.approval_id, NULL::integer, a.status
            FROM r JOIN bifrost_server.workflow_approval AS a
              ON a.tenant = r.tenant AND a.workflow_name = r.workflow_name AND a.workflow_version = r.workflow_version AND a.scope = r.scope
            WHERE a.decided_at IS NOT NULL

            UNION ALL
            SELECT s.revision, 2, s.resolved_at, 0,
                   CASE WHEN s.status = 'Signaled' THEN 'SignalConsumed' ELSE 'SignalTimedOut' END,
                   s.node_key, s.cursor_id, NULL::integer, s.signal_name
            FROM r JOIN bifrost_server.workflow_signal_cursor AS s
              ON s.tenant = r.tenant AND s.workflow_name = r.workflow_name AND s.workflow_version = r.workflow_version AND s.scope = r.scope
            WHERE s.resolved_at IS NOT NULL

            UNION ALL
            SELECT t.revision, 2, t.resolved_at, 0,
                   CASE WHEN t.status = 'Pending' THEN 'SleepCompleted' ELSE 'Sleep' || t.status END,
                   t.node_key, t.timer_id, NULL::integer, NULL
            FROM r JOIN bifrost_server.workflow_timer AS t
              ON t.tenant = r.tenant AND t.workflow_name = r.workflow_name AND t.workflow_version = r.workflow_version AND t.scope = r.scope
            WHERE t.resolved_at IS NOT NULL

            UNION ALL
            SELECT l.parent_revision, 2, l.completed_at, l.terminal_sequence, 'ChildSettled', l.parent_node, l.call_id, NULL::integer, l.terminal_outcome
            FROM r JOIN bifrost_server.workflow_child_link AS l ON l.parent_run_id = r.run_id
            WHERE l.completed_at IS NOT NULL

            UNION ALL
            SELECT b.parent_revision, 2, o.settled_at, o.arm_index, 'ArmSettled', b.fork_node, o.run_id, NULL::integer, o.outcome
            FROM r JOIN bifrost_server.workflow_join_barrier AS b ON b.parent_run_id = r.run_id
            JOIN bifrost_server.workflow_arm_outcome AS o ON o.barrier_id = b.barrier_id

            UNION ALL
            SELECT b.parent_revision, 3, b.joined_at, 0, 'JoinCompleted', b.join_node, b.barrier_id, NULL::integer, NULL
            FROM r JOIN bifrost_server.workflow_join_barrier AS b ON b.parent_run_id = r.run_id
            WHERE b.joined AND b.joined_at IS NOT NULL

            UNION ALL
            SELECT e.revision::integer, 3, e.recorded_at, 0, 'TerminalEmitted', e.end_node, e.emission_id, NULL::integer, e.message_schema
            FROM r JOIN bifrost_server.workflow_emission_receipt AS e
              ON e.service_schema = r.service_schema AND e.tenant = r.tenant AND e.scope = r.scope
             AND e.workflow_name = r.workflow_name AND e.workflow_version = r.workflow_version),
        numbered AS (
            SELECT row_number() OVER (ORDER BY rev, phase, at, tie, occ) AS seq, rev, kind, node, at, occ, attempt, detail
            FROM events)
        SELECT seq, rev, kind, node, at, occ, attempt, detail
        FROM numbered
        WHERE seq > $2
        ORDER BY seq
        LIMIT $3
        """;
}
