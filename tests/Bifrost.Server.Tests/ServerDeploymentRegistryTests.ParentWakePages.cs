// =============================================================================
// <copyright file="ServerDeploymentRegistryTests.ParentWakePages.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Text.Json;
using Bifrost.Durable.Workflow.Registry;
using Bifrost.Postgres;
using Bifrost.Tests.Shared;
using Microsoft.Extensions.DependencyInjection;
using Npgsql;

namespace Bifrost.Server.Tests;

/// <summary>
/// The parents of children and forks that are ready at the same time wake as a page on the server: one read gives their
/// snapshots, one commit applies their inputs, and no parent of the page can stop another.
/// </summary>
public sealed partial class ServerDeploymentRegistryTests
{
    private const string ReadyParents = "SELECT count(*) FROM bifrost_server.workflow_queue WHERE tenant = $1 AND queue_kind = 6 AND not_before > clock_timestamp()";

    /// <summary>
    /// Eight parents are ready: four after a child, which then dispatch, and four after a join, which then end. One exchange
    /// reads them and one exchange applies them.
    /// </summary>
    /// <remarks>Without the page each parent takes two exchanges, so the test reads 8 and 8 in place of 1 and 1.</remarks>
    [Test]
    public async Task ParentsThatWakeTogetherShareOneExchangeOnTheServer()
    {
        await using var db = await PrivateDatabase.CreateAsync(RequireDatabase());
        await using var worker = await StartCompositionWorkerAsync(static (_, _) => ValueTask.CompletedTask);
        await using (await StartRetryHostAsync(db.ConnectionString, worker, ForkFlow(2, asEntry: true) + "," + SubworkflowFlow(asEntry: true)))
        {
        }

        var counter = new ExchangeCounter();
        await using var server = await StartPortableHostAsync(db.ConnectionString, counter);
        var runtime = server.App.Services.GetRequiredService<ServerWorkflowRuntime>();
        await HoldReadyParentsAsync(db.ConnectionString);
        (string Workflow, string Scope, int Count)[] runs =
            [.. Enumerable.Range(0, 8).Select(static index => (index % 2 == 0 ? "parent-flow" : "fork-flow", $"run-{index}", index % 2 == 0 ? 7 : 12))];
        foreach (var (workflow, scope, _) in runs)
        {
            await runtime.StartWorkflowAsync(PortableTenant, PortableStart(workflow, scope, count: 5));
        }

        await WaitForCountAsync(db.ConnectionString, ReadyParents, 8);
        long reads = counter.Count("read_workflow_snapshots_v1(");
        long applies = counter.Count("apply_wait_inputs_v1(");
        await ReleaseReadyParentsAsync(db.ConnectionString, 8);
        await runtime.DrainDueTimedWaitsAsync(CancellationToken.None);

        foreach (var (workflow, scope, count) in runs)
        {
            var finished = await AttachAsync(runtime, workflow, scope);
            await Assert.That(finished.Status).IsEqualTo(ServerWorkflowRunStatus.Succeeded).Because(scope);
            await Assert.That(StateCount(finished)).IsEqualTo(count).Because(scope);
        }

        await Assert.That(counter.Count("read_workflow_snapshots_v1(") - reads).IsEqualTo(1L);
        await Assert.That(counter.Count("apply_wait_inputs_v1(") - applies).IsEqualTo(1L);
        await AssertNothingIsHeldAsync(db.ConnectionString);
    }

    /// <summary>
    /// Parents move to another program after the claim of their run-ready rows and before the server reads them. Each parent
    /// goes on with the program that it has now, in a page of two and alone.
    /// </summary>
    /// <remarks>The trigger moves the runs in the claim, which returns the program that each run had before it.</remarks>
    [Test]
    [Arguments(1)]
    [Arguments(2)]
    public async Task AParentThatMovesAfterItsClaimGoesOnWithItsNewProgram(int parents)
    {
        await using var db = await PrivateDatabase.CreateAsync(RequireDatabase());
        await using var worker = await StartCompositionWorkerAsync(static (_, _) => ValueTask.CompletedTask);
        string flow = SubworkflowFlow(asEntry: true);
        string after = Dispatch("after", "finish", "finish", Result());
        var target = PortableProgram(flow.Replace(after, Dispatch("after", "finish", "finish", SetCount(Integer(99))), StringComparison.Ordinal));
        await using var server = await StartRetryHostAsync(db.ConnectionString, worker, flow);
        await PublishAsync(server.BaseUri, target);
        var runtime = server.App.Services.GetRequiredService<ServerWorkflowRuntime>();
        await HoldReadyParentsAsync(db.ConnectionString);
        string[] scopes = [.. Enumerable.Range(0, parents).Select(static index => $"moved-{index}")];
        foreach (string scope in scopes)
        {
            await runtime.StartWorkflowAsync(PortableTenant, PortableStart("parent-flow", scope, count: 5));
        }

        await WaitForCountAsync(db.ConnectionString, ReadyParents, parents);
        await DropReadyHoldAsync(db.ConnectionString);
        await ExecuteCommandAsync(db.ConnectionString, $$"""
            CREATE FUNCTION public.move_claimed_parent() RETURNS trigger LANGUAGE plpgsql AS $move$
            BEGIN
                UPDATE bifrost_server.workflow_run
                SET deployment_id = '{{ServerProgramPlanner.DeploymentOf(target.Digest)}}', graph_digest = '{{target.Digest}}'
                WHERE tenant = NEW.tenant AND workflow_name = NEW.workflow_name AND scope = NEW.scope;
                RETURN NULL;
            END $move$;
            UPDATE bifrost_server.workflow_queue SET not_before = clock_timestamp() - interval '1 second' WHERE queue_kind = 6;
            CREATE TRIGGER move_claimed_parent AFTER UPDATE ON bifrost_server.workflow_queue FOR EACH ROW
                WHEN (NEW.queue_kind = 6 AND NEW.not_before > OLD.not_before) EXECUTE FUNCTION public.move_claimed_parent();
            """);
        await runtime.DrainDueTimedWaitsAsync(CancellationToken.None);

        foreach (string scope in scopes)
        {
            var finished = await AttachAsync(runtime, "parent-flow", scope);
            await Assert.That(finished.GraphDigest).IsEqualTo(target.Digest).Because("the claim moved the run");
            await Assert.That(finished.Status).IsEqualTo(ServerWorkflowRunStatus.Succeeded).Because(await DecisionFailuresAsync(db.ConnectionString));
            await Assert.That(StateCount(finished)).IsEqualTo(99).Because(scope);
        }

        await AssertNothingIsHeldAsync(db.ConnectionString);
    }

    /// <summary>
    /// One page has a parent that the database refuses, a parent whose merge fails, a parent that starts the next child and
    /// three parents that only go on. The three and the parent with a next child end, the merge moves to review, and the
    /// refused parent stays for a later claim, which serves it.
    /// </summary>
    [Test]
    public async Task AParentThatCannotGoOnDoesNotStopItsPageOnTheServer()
    {
        await using var db = await PrivateDatabase.CreateAsync(RequireDatabase());
        await using var worker = await StartCompositionWorkerAsync(static (_, _) => ValueTask.CompletedTask);
        string broken = ForkNodes(2, "finish");
        int merge = broken.IndexOf("\"merge\":", StringComparison.Ordinal);
        broken = string.Concat(
            broken.AsSpan(0, merge),
            "\"merge\":{\"kind\":\"member\",\"operand\":{\"kind\":\"binary\",\"op\":\"index\",\"left\":{\"kind\":\"field\",\"input\":\"arms\",\"path\":[]},\"right\":" + Integer(9) + "},\"path\":[\"state\"]}",
            broken.AsSpan(broken.IndexOf(",\"routes\"", merge, StringComparison.Ordinal)));
        string twice = Flow("twice-flow", "call", Call("call", "child-flow", "again"), Call("again", "child-flow", "finish"));
        await using var server = await StartRetryHostAsync(
            db.ConnectionString, worker, SubworkflowFlow(asEntry: true) + "," + Flow("broken-flow", "split", broken) + "," + twice);
        var runtime = server.App.Services.GetRequiredService<ServerWorkflowRuntime>();
        await HoldReadyParentsAsync(db.ConnectionString);
        await ExecuteCommandAsync(db.ConnectionString, """
            CREATE FUNCTION public.refuse_parent() RETURNS trigger LANGUAGE plpgsql AS $fault$
            BEGIN RAISE EXCEPTION 'refused parent' USING ERRCODE = 'XX000'; END $fault$;
            CREATE TRIGGER refuse_parent BEFORE UPDATE ON bifrost_server.workflow_run FOR EACH ROW
                WHEN (OLD.scope = 'refused' AND OLD.status = 'Waiting' AND NEW.revision > OLD.revision) EXECUTE FUNCTION public.refuse_parent();
            """);
        string[] plain = ["plain-1", "plain-2", "plain-3"];
        foreach (var (workflow, scope) in new[] { ("parent-flow", "refused"), ("broken-flow", "broken"), ("twice-flow", "twice") }
            .Concat(plain.Select(static scope => ("parent-flow", scope))))
        {
            await runtime.StartWorkflowAsync(PortableTenant, PortableStart(workflow, scope, count: 5));
        }

        await WaitForCountAsync(db.ConnectionString, ReadyParents, 6);
        await DropReadyHoldAsync(db.ConnectionString);
        await ReleaseReadyParentsAsync(db.ConnectionString, 6);
        await SweepAsync();

        foreach (string scope in plain)
        {
            var finished = await AttachAsync(runtime, "parent-flow", scope);
            await Assert.That(finished.Status).IsEqualTo(ServerWorkflowRunStatus.Succeeded).Because(scope);
            await Assert.That(StateCount(finished)).IsEqualTo(7).Because(scope);
        }

        await Assert.That((await AttachAsync(runtime, "broken-flow", "broken")).Status).IsEqualTo(ServerWorkflowRunStatus.ReviewRequired);
        var second = await AttachAsync(runtime, "twice-flow", "twice");
        await Assert.That(second.Status).IsEqualTo(ServerWorkflowRunStatus.Succeeded);
        await Assert.That(StateCount(second)).IsEqualTo(7);
        await Assert.That((await runtime.QueryWorkflowStateAsync(PortableTenant, "parent-flow", 1, "refused"))!.Status).IsEqualTo(ServerWorkflowRunStatus.Waiting);
        await WaitForCountAsync(db.ConnectionString, HeldPlaces, 0);

        await ExecuteCommandAsync(db.ConnectionString, "DROP TRIGGER refuse_parent ON bifrost_server.workflow_run");
        await ReleaseReadyParentsAsync(db.ConnectionString, 1);
        await SweepAsync();
        var served = await AttachAsync(runtime, "parent-flow", "refused");
        await Assert.That(served.Status).IsEqualTo(ServerWorkflowRunStatus.Succeeded);
        await Assert.That(StateCount(served)).IsEqualTo(7);
        await AssertNothingIsHeldAsync(db.ConnectionString);

        async Task SweepAsync()
        {
            try
            {
                await runtime.DrainDueTimedWaitsAsync(CancellationToken.None);
            }
            catch (ServerWorkflowRuntime.DueWaitNotServedException refused)
            {
                await Assert.That(refused.InnerException!.Message).Contains("refused parent");
            }
        }
    }

    /// <summary>
    /// Another session holds one parent of a page. The other parents end, the server tries the held parent longer than the few
    /// calls of a busy input, and that parent ends soon after its row is free.
    /// </summary>
    /// <remarks>
    /// A server that gives up after the calls of a busy input makes 9 calls, and the parent then waits about 30 seconds for the
    /// end of its claim.
    /// </remarks>
    [Test]
    public async Task AParentThatAnotherSessionHoldsEndsSoonAfterItsRowIsFreeOnTheServer()
    {
        await using var db = await PrivateDatabase.CreateAsync(RequireDatabase());
        await using var worker = await StartCompositionWorkerAsync(static (_, _) => ValueTask.CompletedTask);
        await using (await StartRetryHostAsync(db.ConnectionString, worker, SubworkflowFlow(asEntry: true)))
        {
        }

        var counter = new ExchangeCounter();
        await using var server = await StartPortableHostAsync(db.ConnectionString, counter);
        var runtime = server.App.Services.GetRequiredService<ServerWorkflowRuntime>();
        await HoldReadyParentsAsync(db.ConnectionString);
        string[] scopes = ["free-1", "free-2", "held"];
        foreach (string scope in scopes)
        {
            await runtime.StartWorkflowAsync(PortableTenant, PortableStart("parent-flow", scope, count: 5));
        }

        await WaitForCountAsync(db.ConnectionString, ReadyParents, 3);
        long applies = counter.Count("apply_wait_inputs_v1(");
        Task sweep;
        await using (var holderScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(db.ConnectionString))
        {
            var holder = holderScope.Connection;
            await using var hold = await holder.BeginTransactionAsync();
            await using (var lockRun = new NpgsqlCommand("SELECT 1 FROM bifrost_server.workflow_run WHERE scope = 'held' FOR NO KEY UPDATE", holder, hold))
            {
                await Assert.That(await lockRun.ExecuteScalarAsync()).IsEqualTo(1);
            }

            await ReleaseReadyParentsAsync(db.ConnectionString, 3);
            sweep = runtime.DrainDueTimedWaitsAsync(CancellationToken.None);
            foreach (string scope in scopes[..2])
            {
                await Assert.That((await AttachAsync(runtime, "parent-flow", scope, seconds: 10)).Status).IsEqualTo(ServerWorkflowRunStatus.Succeeded);
            }

            await DeterministicLatch.PollUntilAsync(
                _ => Task.FromResult(counter.Count("apply_wait_inputs_v1(") - applies > 9 + 8), TimeSpan.FromSeconds(10));
            await hold.RollbackAsync();
        }

        var finished = await AttachAsync(runtime, "parent-flow", "held", seconds: 10);
        await Assert.That(finished.Status).IsEqualTo(ServerWorkflowRunStatus.Succeeded);
        await Assert.That(StateCount(finished)).IsEqualTo(7);
        await sweep;
        await AssertNothingIsHeldAsync(db.ConnectionString);
    }

    /// <summary>
    /// Another session holds the row of the default pool, and a fork of that pool waits for it. A fork of the other pool of
    /// the same server starts its arms and ends before the row is free.
    /// </summary>
    /// <remarks>Without a children lane for each pool the second fork waits behind the first one, and the attach ends with its time limit.</remarks>
    [Test]
    public async Task AHeldPoolRowDelaysNoForkOfAnotherPoolOnTheServer()
    {
        await using var db = await PrivateDatabase.CreateAsync(RequireDatabase());
        var gate = new PoolGate();
        await using var worker = await StartSdkWorkerAsync("fork-pool-worker", builder =>
        {
            foreach (string job in new[] { "first", "second", "add" })
            {
                builder.AddJobContract(PoolContract(job));
            }

            builder
                .AddRawJobHandler("first", 1, (_, input, ct) => gate.RunAsync("first", input, ct), PortableSchema, PortableSchema)
                .AddRawJobHandler("second", 1, (_, input, ct) => gate.RunAsync("second", input, ct), PortableSchema, PortableSchema)
                .AddRawJobHandler("add", 1, static (_, input, _) => ValueTask.FromResult(Bump(input, 1)), PortableSchema, PortableSchema);
        });
        await using var server = await StartPortableHostAsync(db.ConnectionString, counter: null, configure: static opts => opts.AddPool("narrow", 4));
        var runtime = server.App.Services.GetRequiredService<ServerWorkflowRuntime>();
        await server.App.Services.GetRequiredService<ServerDeploymentRegistry>().RegisterDeploymentAsync(
            PortableTenant, new ServerRegisterDeploymentRequest { DeploymentId = "dep-fork-pool", BaseUri = worker.BaseUri });
        await PublishAndActivateAsync(server.BaseUri, PoolProgram(
            [ForkAfter("wide-fork", "first"), ForkAfter("narrow-fork", "second")], ("first", "default"), ("second", "narrow"), ("add", "narrow")));

        await runtime.StartWorkflowAsync(PortableTenant, PortableStart("wide-fork", "wide", count: 5));
        await runtime.StartWorkflowAsync(PortableTenant, PortableStart("narrow-fork", "narrow", count: 5));
        await gate.WaitForInFlightAsync("first", 1);
        await gate.WaitForInFlightAsync("second", 1);

        await using (var holderScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(db.ConnectionString))
        {
            var holder = holderScope.Connection;
            await using var hold = await holder.BeginTransactionAsync();
            await using (var lockPool = new NpgsqlCommand("SELECT 1 FROM bifrost_allocation.pool WHERE pool = 'default' FOR NO KEY UPDATE", holder, hold))
            {
                await Assert.That(await lockPool.ExecuteScalarAsync()).IsEqualTo(1);
            }

            gate.Release("first");
            await WaitForCountAsync(
                db.ConnectionString, "SELECT count(*) FROM pg_stat_activity WHERE cardinality(pg_blocking_pids(pid)) > 0 AND query LIKE '%start_children%' AND $1 <> ''", 1);
            gate.Release("second");
            var finished = await AttachAsync(runtime, "narrow-fork", "narrow", seconds: 10);
            await Assert.That(finished.Status).IsEqualTo(ServerWorkflowRunStatus.Succeeded);
            await Assert.That(StateCount(finished)).IsEqualTo(12);
            await hold.RollbackAsync();
        }

        var last = await AttachAsync(runtime, "wide-fork", "wide");
        await Assert.That(last.Status).IsEqualTo(ServerWorkflowRunStatus.Succeeded);
        await Assert.That(StateCount(last)).IsEqualTo(12);
        await AssertNothingIsHeldAsync(db.ConnectionString);

        static string ForkAfter(string name, string job) => Flow(name, "before", JobDispatch("before", job, "split"), ForkNodes(2, "finish"));
    }

    /// <summary>Gives each new run-ready row a time in the future, so that the parents wait until a test releases them together.</summary>
    private static Task HoldReadyParentsAsync(string connectionString) => ExecuteCommandAsync(connectionString, """
        CREATE FUNCTION public.hold_ready_parent() RETURNS trigger LANGUAGE plpgsql AS $hold$
        BEGIN NEW.not_before := clock_timestamp() + interval '1 hour'; RETURN NEW; END $hold$;
        CREATE TRIGGER hold_ready_parent BEFORE INSERT ON bifrost_server.workflow_queue FOR EACH ROW
            WHEN (NEW.queue_kind = 6) EXECUTE FUNCTION public.hold_ready_parent();
        """);

    private static Task DropReadyHoldAsync(string connectionString) =>
        ExecuteCommandAsync(connectionString, "DROP TRIGGER hold_ready_parent ON bifrost_server.workflow_queue");

    /// <summary>Makes the parents due in one statement, so one claim takes all of them.</summary>
    private static async Task ReleaseReadyParentsAsync(string connectionString, int expected) =>
        await Assert.That(await ExecuteCommandAsync(
            connectionString, "UPDATE bifrost_server.workflow_queue SET not_before = clock_timestamp() - interval '1 second' WHERE queue_kind = 6")).IsEqualTo(expected);

    private static async Task<int> ExecuteCommandAsync(string connectionString, string sql)
    {
        await using var connectionScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(connectionString);
        var connection = connectionScope.Connection;
        await using var command = new NpgsqlCommand(sql, connection);
        return await command.ExecuteNonQueryAsync();
    }
}
