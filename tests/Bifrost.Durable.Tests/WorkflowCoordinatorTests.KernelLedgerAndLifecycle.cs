// =============================================================================
// <copyright file="WorkflowCoordinatorTests.KernelLedgerAndLifecycle.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Collections.Immutable;
using System.Data;
using System.Text.Json;
using Bifrost.Contracts;
using Bifrost.Durable.Workflow;
using Bifrost.Execution;
using Bifrost.Execution.Continuation;
using Bifrost.Postgres;
using Bifrost.Services;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Npgsql;

namespace Bifrost.Durable.Tests;

/// <summary>
/// Task 3.6, the rest of the embedded host: the ledger entry as a side record (defect B-10), the bindings of composition
/// with no kernel transaction open, and the lifecycle clause.
/// </summary>
public sealed partial class WorkflowCoordinatorTests
{
    /// <summary>
    /// Defect B-10. The ledger entry of a compensable job commits with the transition of that job, under its lease check:
    /// a job that leads to a child commits its entry with the start of the child, in one clock sample, and a job of a fork
    /// arm commits its entry on the run of the arm. When the run fails after the join, the rollback finds the entries of
    /// the arms and compensates each one.
    /// </summary>
    /// <remarks>
    /// Control: the reader of the rollback from before this change read only the run of the parent. That query finds no
    /// entry of the arms, so such a rollback would compensate nothing.
    /// </remarks>
    [Test]
    public async Task ALedgerEntryCommitsWithItsJobAndTheRollbackFindsTheEntriesOfTheArms()
    {
        await using var bench = await CompositionBench.StartAsync(this);
        var ct = bench.Token;
        var child = await bench.StartAsync("compensable-then-child", 1, ct);
        var fork = await bench.StartAsync("compensable-fork", 1, ct);

        await Assert.That(await bench.FinalStateAsync(child.Receipt.Scope, ct)).IsEqualTo(2 + (4 * 1000));
        await Assert.That(await bench.CountAsync(
            $"""
            SELECT count(*)
            FROM bifrost_server.workflow_compensation_ledger AS l
            JOIN bifrost_server.workflow_run AS wr ON wr.run_id = l.run_id
            JOIN bifrost_server.workflow_child_link AS k ON k.parent_run_id = wr.run_id
            WHERE wr.tenant = $1 AND wr.scope = '{child.Receipt.Scope}'
              AND l.node_key = 'prep' AND l.outcome_revision = 1 AND l.recorded_at = k.created_at
            """,
            ct)).IsEqualTo(1L);

        await WaitForKernelRunStatusAsync(bench.Source, bench.Documents, bench.Tenant, fork.Receipt.Scope, "Failed", ct);
        string armEntries =
            $"""
            SELECT count(*)
            FROM bifrost_server.workflow_compensation_ledger AS l
            JOIN bifrost_server.workflow_arm_outcome AS a ON a.run_id = l.run_id
            JOIN bifrost_server.workflow_join_barrier AS b ON b.barrier_id = a.barrier_id AND l.fork_id = b.barrier_id AND l.arm_index = a.arm_index
            JOIN bifrost_server.workflow_run AS parent ON parent.run_id = b.parent_run_id
            WHERE parent.tenant = $1 AND parent.scope = '{fork.Receipt.Scope}'
            """;
        await Assert.That(await bench.CountAsync(armEntries, ct)).IsEqualTo(2L);
        await Assert.That(await bench.CountAsync(armEntries + " AND l.rolled_back", ct)).IsEqualTo(2L);
        await Assert.That(await bench.CountAsync(
            $"""
            SELECT count(*)
            FROM bifrost_server.workflow_rollback AS rb
            JOIN bifrost_server.workflow_run AS wr ON wr.run_id = rb.run_id
            WHERE wr.tenant = $1 AND wr.scope = '{fork.Receipt.Scope}' AND rb.completed
            """,
            ct)).IsEqualTo(1L);

        await Assert.That(await bench.CountAsync(
            $"""
            SELECT count(*)
            FROM bifrost_server.workflow_compensation_ledger AS l
            JOIN bifrost_server.workflow_run AS wr ON wr.run_id = l.run_id
            WHERE wr.tenant = $1 AND wr.scope = '{fork.Receipt.Scope}'
            """,
            ct)).IsEqualTo(0L);
    }

    /// <summary>
    /// The binding clause for composition and compensation: the child input, the selection of a child set, the completion
    /// fold, the join merge, the evidence of a ledger entry, and the compensation functions of two rollbacks run while no
    /// session of the host holds a kernel transaction with a lock on a run. One rollback begins when a step fails with
    /// entries on two fork arms; the other begins at the wake of a parent whose child failed.
    /// </summary>
    /// <remarks>
    /// Control: a session that holds a run row in an open transaction is counted as one. Kill probe: with the compensation
    /// function run inside a transaction that holds the run, as the store transaction of the old rollback route did,
    /// <c>kcp.undo (open)</c> is seen and the test fails.
    /// </remarks>
    [Test]
    public async Task CompositionBindingsSeeNoOpenKernelTransaction()
    {
        string application = "kcp-bind-" + Guid.NewGuid().ToString("N")[..12];
        string baseConnection = Environment.GetEnvironmentVariable(ConnectionVariable)!;
        await using var observer = BifrostNpgsqlDataSourceDefaults.CreatePooled(baseConnection + ";Application Name=observer-" + application);
        long openSeen = 0;
        var seen = new System.Collections.Concurrent.ConcurrentDictionary<string, byte>(StringComparer.Ordinal);

        long CountOpenKernelTransactions()
        {
            using var command = observer.CreateCommand(OpenKernelTransactionSql);
            PgParamBuilder.For(command.Parameters).Text(application);
            return (long)command.ExecuteScalar()!;
        }

        JsonElement Observed(BindingReference binding, ImmutableArray<JsonElement> args, WorkflowActivationContext context)
        {
            long open = CountOpenKernelTransactions();
            seen.TryAdd(open == 0 ? binding.Id : binding.Id + " (open)", 0);
            if (open > Interlocked.Read(ref openSeen))
            {
                Interlocked.Exchange(ref openSeen, open);
            }

            return InvokeCompositionProtocolBindings(binding, args, context);
        }

        await using var bench = await CompositionBench.StartAsync(this, Observed, application);
        var ct = bench.Token;
        var afterStep = await bench.StartAsync("step-then-empty", 1, ct);
        await Assert.That(await bench.FinalStateAsync(afterStep.Receipt.Scope, ct)).IsEqualTo(10002);
        foreach (var (workflow, input) in new[] { ("mixed-fork", 1), ("set-parent", 0), ("compensable-then-child", 1) })
        {
            var started = await bench.StartAsync(workflow, input, ct);
            _ = await bench.FinalStateAsync(started.Receipt.Scope, ct);
        }

        foreach (string workflow in new[] { "compensable-fork", "compensable-then-failing-child" })
        {
            var started = await bench.StartAsync(workflow, 1, ct);
            await WaitForKernelRunStatusAsync(bench.Source, bench.Documents, bench.Tenant, started.Receipt.Scope, "Failed", ct);
            await Assert.That(await bench.CountAsync(
                $"SELECT count(*) FROM bifrost_server.workflow_rollback AS rb JOIN bifrost_server.workflow_run AS wr ON wr.run_id = rb.run_id WHERE wr.tenant = $1 AND wr.scope = '{started.Receipt.Scope}' AND rb.completed",
                ct)).IsEqualTo(1L);
        }

        await Assert.That(seen.Keys.Order(StringComparer.Ordinal).ToArray())
            .Contains("kcp.child.in").And.Contains("kcp.child.out").And.Contains("kcp.merge.mixed")
            .And.Contains("kcp.select").And.Contains("kcp.fold").And.Contains("kcp.undo");
        await Assert.That(seen.Keys.Where(static key => key.EndsWith(" (open)", StringComparison.Ordinal)).ToArray()).IsEmpty();
        await Assert.That(Interlocked.Read(ref openSeen)).IsEqualTo(0L);

        await using var holderSource = BifrostNpgsqlDataSourceDefaults.CreatePooled(baseConnection + ";Application Name=" + application);
        await using var holderScope = await WorkflowConnectionScope.OpenAsync(holderSource, ct);
        var holder = holderScope.Connection;
        await using var held = await holder.BeginTransactionAsync(IsolationLevel.ReadCommitted, ct);
        await using (var lockRun = new NpgsqlCommand(
            "SELECT 1 FROM bifrost_server.workflow_run WHERE tenant = $1 AND scope = $2 FOR UPDATE", holder, held))
        {
            PgParamBuilder.For(lockRun.Parameters)
                .Text(bench.Tenant)
                .Text(afterStep.Receipt.Scope);
            await Assert.That(await lockRun.ExecuteScalarAsync(ct)).IsEqualTo(1);
        }

        await Assert.That(CountOpenKernelTransactions()).IsEqualTo(1L);
        await held.RollbackAsync(ct);
    }

    /// <summary>
    /// The lifecycle clause. A host stops while its finish lane retries a busy run. The stop cancels the retry, so the
    /// old host commits nothing after its stop, and the host that replaces it runs the step again and finishes the run.
    /// A wake callback of the stopped generation starts no sweep, while the same callback of the live generation does.
    /// </summary>
    /// <remarks>
    /// The test waits on observed events only: the handler that starts, the busy retry that the lane counts, the expiry
    /// of the lease that the stopped host sends and that waits on the held row, and the end of the run. Without the owner
    /// of the retries, the stop waits for the retry, which repeats while the row is held, and the old host never sends the
    /// expiry. When the row is released, that retry commits the result of the old host, 2. The replacing host gives 101.
    /// Control: the timed sweep of the live generation starts, and the same call with the stopped generation does not.
    /// The generation cancels callbacks in reverse order. Register a gate after the lease has linked its token and before
    /// the retry registers. This lets the retry see shutdown while the linked token still appears live.
    /// </remarks>
    [Test]
    [RecoveryCase(RecoveryCases.StaleCallback, CountHost.Embedded)]
    public async Task AStoppedHostLeavesNoCallbackThatActsOnTheHostThatReplacesIt()
    {
        string connection = Environment.GetEnvironmentVariable(ConnectionVariable)!;
        string prefix = "klc" + Guid.NewGuid().ToString("N")[..12];
        string tenant = "tenant-" + prefix;
        string pool = "klc-pool-" + prefix;
        string firstApplication = "klc-first-" + prefix;
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(90));
        var ct = timeout.Token;
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        using var release = new SemaphoreSlim(0, 1);
        await using var observer = BifrostNpgsqlDataSourceDefaults.CreatePooled(connection);

        try
        {
            await using var firstSource = BifrostNpgsqlDataSourceDefaults.CreatePooled(connection + ";Application Name=" + firstApplication);
            using var first = BuildKernelCompositionHost(
                firstSource,
                CompileCompositionProtocolService(),
                prefix,
                tenant,
                pool,
                useWorkflowKernel: true,
                InvokeCompositionProtocolBindings,
                [
                    ("work", async (_, input, _, _) =>
                    {
                        entered.TrySetResult();
                        await release.WaitAsync(CancellationToken.None);
                        return input + 1;
                    }),
                    ("fail", static (_, _, _, _) => throw new NonRetryableJobException("klc-boom")),
                ],
                kernelLeaseDuration: TimeSpan.FromSeconds(2));
            await first.Services.MigrateBifrostWorkflowStorageAsync(ct);
            await first.StartAsync(ct);
            var firstKernel = first.Services.GetRequiredService<EmbeddedWorkflowKernelService>();
            var oldGeneration = firstKernel.CurrentGeneration!;
            await Assert.That(firstKernel.TryGetPoolKernel(pool, out var oldPool)).IsTrue();

            string scope;
            await using (var scopeServices = first.Services.CreateAsyncScope())
            {
                var runs = scopeServices.ServiceProvider.GetRequiredService<IWorkflowRunClient>();
                var handle = new WorkflowHandle<int>(CompositionProtocolService, "leaf", 1, Schema);
                var accepted = (WorkflowStartResult<int>.Accepted)await runs.StartAsync(handle, 1, "lifecycle-" + prefix, ct);
                scope = accepted.Receipt.Scope;
            }

            await entered.Task.WaitAsync(ct);
            await using var holderScope = await WorkflowConnectionScope.OpenAsync(observer, ct);
            var holder = holderScope.Connection;
            await using var held = await holder.BeginTransactionAsync(IsolationLevel.ReadCommitted, ct);
            await using (var lockRun = new NpgsqlCommand(
                "SELECT 1 FROM bifrost_server.workflow_run WHERE tenant = $1 AND scope = $2 FOR UPDATE", holder, held))
            {
                PgParamBuilder.For(lockRun.Parameters)
                    .Text(tenant)
                    .Text(scope);
                await Assert.That(await lockRun.ExecuteScalarAsync(ct)).IsEqualTo(1);
            }

            long retriesBefore = oldPool!.BusyRetryCount;
            using var allowLeaseCancellation = new ManualResetEventSlim();
            using var gate = oldGeneration.Token.Register(() => allowLeaseCancellation.Wait(ct));
            release.Release();
            await Bifrost.Tests.Shared.DeterministicLatch.PollUntilAsync(
                _ => Task.FromResult(oldPool.BusyRetryCount != retriesBefore),
                TimeSpan.FromSeconds(30),
                ct);

            var stopping = first.StopAsync(CancellationToken.None);
            try
            {
                await ProcessDeterministicLatchAsync(firstApplication, ct, observer);

                await Assert.That(oldGeneration.Token.IsCancellationRequested).IsTrue();
            }
            finally
            {
                allowLeaseCancellation.Set();
            }

            await held.RollbackAsync(ct);
            await stopping.WaitAsync(ct);

            await Assert.That(oldGeneration.DetachedCount).IsEqualTo(0);
            await Assert.That(await ReadRunStatusAsync(observer, tenant, scope, ct)).IsEqualTo("Running");
            await Assert.That(firstKernel.TriggerTimedPoolSweep(pool, oldGeneration)).IsFalse();

            await using var secondSource = BifrostNpgsqlDataSourceDefaults.CreatePooled(connection);
            using var second = BuildKernelCompositionHost(
                secondSource,
                CompileCompositionProtocolService(),
                prefix,
                tenant,
                pool,
                useWorkflowKernel: true,
                InvokeCompositionProtocolBindings,
                [
                    ("work", static (_, input, _, _) => ValueTask.FromResult(input + 100)),
                    ("fail", static (_, _, _, _) => throw new NonRetryableJobException("klc-boom")),
                ],
                kernelLeaseDuration: TimeSpan.FromSeconds(2));
            await second.StartAsync(ct);
            var secondKernel = second.Services.GetRequiredService<EmbeddedWorkflowKernelService>();
            await Assert.That(secondKernel.TriggerTimedPoolSweep(pool, oldGeneration)).IsFalse();
            await Assert.That(secondKernel.TriggerTimedPoolSweep(pool, secondKernel.CurrentGeneration)).IsTrue();

            await WaitForKernelRunStatusAsync(observer, prefix + "doc", tenant, scope, "Succeeded", ct);
            await Assert.That(await ReadFinalStateAsync(observer, tenant, scope, ct)).IsEqualTo(101);
            await second.StopAsync(CancellationToken.None);
        }
        finally
        {
            if (release.CurrentCount == 0)
            {
                release.Release();
            }

            await DropMultiPoolRowsAndSchemasAsync(connection, prefix, [pool]);
        }

        static async ValueTask ProcessDeterministicLatchAsync(
            string firstApplication,
            CancellationToken ct,
            NpgsqlDataSource? observer)
        {
            await Bifrost.Tests.Shared.DeterministicLatch.PollUntilAsync(
                async token => await CountWaitingSessionsAsync(observer, firstApplication, token) > 0,
                TimeSpan.FromSeconds(30),
                ct);
        }
    }

    /// <summary>
    /// A child set whose selection completes while another member is still owned is a decision failure, not a hang. The
    /// selection rules refuse that plan, so the parent wake moves the parent to review with the evidence of the failure,
    /// in the commit of the wake. The run-ready row of the parent is gone, and the other member still runs to its end.
    /// </summary>
    /// <remarks>
    /// Kill probe: without the review of a failed wake plan, the plan throws on every serve of the run-ready row, and the
    /// parent stays <c>Waiting</c> at the set with its row of kind 6 queued: the wait for <c>ReviewRequired</c> times out.
    /// </remarks>
    [Test]
    public async Task AChildSetThatCompletesWhileAMemberIsOwnedGoesToReviewAndKeepsNoWake()
    {
        await using var bench = await CompositionBench.StartAsync(this);
        var ct = bench.Token;
        var parent = await bench.StartAsync("set-pair", 0, ct);

        await WaitForKernelRunStatusAsync(bench.Source, bench.Documents, bench.Tenant, parent.Receipt.Scope, "ReviewRequired", ct);
        await Assert.That(await bench.CountAsync(
            $"""
            SELECT count(*)
            FROM bifrost_server.workflow_decision_failure AS f
            JOIN bifrost_server.workflow_run AS wr ON wr.run_id = f.run_id
            WHERE wr.tenant = $1 AND wr.scope = '{parent.Receipt.Scope}' AND f.input_kind = 4 AND f.node_key = 'collect'
            """,
            ct)).IsEqualTo(1L);
        await Assert.That(await bench.CountAsync(
            $"SELECT count(*) FROM bifrost_server.workflow_queue WHERE tenant = $1 AND scope = '{parent.Receipt.Scope}'",
            ct)).IsEqualTo(0L);
        string members =
            $"""
            SELECT count(*)
            FROM bifrost_server.workflow_child_link AS l
            JOIN bifrost_server.workflow_run AS wr ON wr.run_id = l.parent_run_id
            WHERE wr.tenant = $1 AND wr.scope = '{parent.Receipt.Scope}' AND l.terminal_outcome = 'Completed'
            """;
        await Bifrost.Tests.Shared.DeterministicLatch.PollUntilAsync(
            async token => await bench.CountAsync(members, token) >= 2,
            TimeSpan.FromMinutes(1),
            ct);

        await Assert.That(await ReadRunStatusAsync(bench.Source, bench.Tenant, parent.Receipt.Scope, ct)).IsEqualTo("ReviewRequired");
    }

    private static async Task<long> CountWaitingSessionsAsync(NpgsqlDataSource source, string application, CancellationToken ct)
    {
        await using var cmd = source.CreateCommand(
            "SELECT count(*) FROM pg_stat_activity WHERE datname = current_database() AND application_name = $1 AND wait_event_type = 'Lock'");
        PgParamBuilder.For(cmd.Parameters).Text(application);
        return (long)(await cmd.ExecuteScalarAsync(ct))!;
    }

    private static async Task<string?> ReadRunStatusAsync(NpgsqlDataSource source, string tenant, string scope, CancellationToken ct)
    {
        await using var cmd = source.CreateCommand("SELECT status FROM bifrost_server.workflow_run WHERE tenant = $1 AND scope = $2");
        PgParamBuilder.For(cmd.Parameters)
            .Text(tenant)
            .Text(scope);
        return await cmd.ExecuteScalarAsync(ct) as string;
    }

    private static async Task<int> ReadFinalStateAsync(NpgsqlDataSource source, string tenant, string scope, CancellationToken ct)
    {
        await using var cmd = source.CreateCommand(
            """
            SELECT c.state_envelope::text
            FROM bifrost_server.workflow_run AS wr
            JOIN bifrost_server.workflow_checkpoint AS c ON c.run_id = wr.run_id AND c.revision = wr.revision
            WHERE wr.tenant = $1 AND wr.scope = $2
            """);
        PgParamBuilder.For(cmd.Parameters)
            .Text(tenant)
            .Text(scope);
        return int.Parse((string)(await cmd.ExecuteScalarAsync(ct))!, System.Globalization.CultureInfo.InvariantCulture);
    }
}
