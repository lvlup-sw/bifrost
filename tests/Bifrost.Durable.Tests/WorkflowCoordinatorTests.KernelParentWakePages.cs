// =============================================================================
// <copyright file="WorkflowCoordinatorTests.KernelParentWakePages.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Collections.Concurrent;
using System.Collections.Immutable;
using System.Text.Json;
using Bifrost.Durable.Workflow;
using Bifrost.Durable.Workflow.Kernel;
using Bifrost.Execution;
using Bifrost.Execution.Continuation;
using Bifrost.Services;
using Npgsql;

namespace Bifrost.Durable.Tests;

/// <summary>
/// The run-ready rows of waiting parents go as pages: one read gives the snapshots, and the parents that go on share one
/// commit. A parent that fails, that another session holds, or that needs more than one input does not delay the others.
/// </summary>
public sealed partial class WorkflowCoordinatorTests
{
    /// <summary>The input of the work of a child that fails.</summary>
    private const int FailingWork = -13;

    /// <summary>The input of the work of an arm, which waits until the test lets the arms end.</summary>
    private const int ArmWork = -21;

    /// <summary>
    /// Ten parents whose children or arms ended take two commits, because a page has at most eight parents. Each parent then
    /// works one time. Without the page there are ten commits.
    /// </summary>
    /// <returns>A task that completes when the test ends.</returns>
    [Test]
    public async Task ParentsThatWakeTogetherShareTheCommitOfTheirPage()
    {
        await using var page = await TimedPage.StartAsync();
        var parents = await page.ParkParentsAsync(5, "join-then-work", "child-then-work");
        var ready = await page.EndChildrenAndClaimParentsAsync(parents);
        var failures = new ConcurrentQueue<Exception>();

        await page.ApplyAsync(ready, failures.Enqueue, CancellationToken.None);

        await page.WaitForEndAsync(parents);
        await Assert.That(failures).IsEmpty();
        await Assert.That(await page.CommitsOfWakesAsync(parents)).IsEqualTo(2L);
        await page.AssertEachRunWorkedOnceAsync(parents);
    }

    /// <summary>
    /// A join that throws moves its own parent to review, a parent that another session holds waits alone, and a parent whose
    /// successor starts a child, one whose child set refills and one that rolls back keep their own paths. The parents that go
    /// on share one commit before the held parent is free, and no local place is lost.
    /// </summary>
    /// <returns>A task that completes when the test ends.</returns>
    [Test]
    public async Task AParentThatCannotShareTheCommitDoesNotDelayItsPage()
    {
        await using var page = await TimedPage.StartAsync();
        var parents = await page.ParkParentsAsync(
            1, "join-breaks", "work-then-failing-child", "join-then-work", "join-then-child", "child-set", "child-then-work", "held-join", "join-then-work");
        var ready = await page.EndChildrenAndClaimParentsAsync(parents);
        var byName = parents.ToLookup(static run => run.Workflow.Name, StringComparer.Ordinal);
        WorkflowRunIdentity held = byName["held-join"].Single();
        WorkflowRunIdentity[] shared = [.. byName["join-then-work"], .. byName["child-then-work"]];
        var failures = new ConcurrentQueue<Exception>();
        Task apply;
        await using (var holder = await page.Host.Database.OpenConnectionAsync())
        await using (var hold = await holder.BeginTransactionAsync())
        {
            await using var row = new NpgsqlCommand(
                "SELECT 1 FROM bifrost_server.workflow_run WHERE tenant = $1 AND scope = $2 FOR NO KEY UPDATE", holder, hold);
            row.Parameters.AddWithValue(page.Tenant);
            row.Parameters.AddWithValue(held.Scope);
            await Assert.That(await row.ExecuteScalarAsync()).IsEqualTo(1);

            apply = page.ApplyAsync(ready, failures.Enqueue, CancellationToken.None);
            await page.WaitForEndAsync(shared);
        }

        await apply;

        await page.WaitForStatusAsync(held, "Succeeded");
        await page.WaitForStatusAsync(byName["join-breaks"].Single(), "ReviewRequired");
        await page.WaitForStatusAsync(byName["work-then-failing-child"].Single(), "Failed");
        await Assert.That(await page.CommitsOfWakesAsync(shared)).IsEqualTo(1L);
        await Assert.That(failures).IsEmpty();
        await Assert.That((long)(await page.Host.ExecuteEffectFixtureSqlAsync(
            "SELECT count(*) FROM bifrost_server.workflow_rollback AS rb JOIN bifrost_server.workflow_run AS wr ON wr.run_id = rb.run_id WHERE wr.tenant = $1 AND rb.completed",
            page.Tenant))!).IsEqualTo(1L);

        await page.EndTimersUntilEndAsync([byName["join-then-child"].Single(), byName["child-set"].Single()]);
        await page.AssertNoPlaceIsHeldAsync();
    }

    /// <summary>
    /// A parent that the database refuses each time rolls the call of its page back. The parents of the page then go one at a
    /// time, so only that parent keeps its row for a later sweep.
    /// </summary>
    /// <returns>A task that completes when the test ends.</returns>
    [Test]
    public async Task AParentThatTheDatabaseRefusesDoesNotBlockItsPage()
    {
        await using var page = await TimedPage.StartAsync(ownDatabase: true);
        var parents = await page.ParkParentsAsync(4, "join-then-work");
        var ready = await page.EndChildrenAndClaimParentsAsync(parents);
        await page.RefuseRunAsync(parents[1]);
        var failures = new ConcurrentQueue<Exception>();

        await page.ApplyAsync(ready, failures.Enqueue, CancellationToken.None);

        await page.WaitForEndAsync([parents[0], parents[2], parents[3]]);
        await page.WaitForStatusAsync(parents[1], "Waiting");
        await Assert.That(failures.Count).IsEqualTo(2);
        await page.AssertNoPlaceIsHeldAsync();
    }

    private static JsonElement ParentWakePageBinding(BindingReference binding, ImmutableArray<JsonElement> args, WorkflowActivationContext context) =>
        binding.Id switch
        {
            "page.merge" or "page.step" or "page.child.in" or "page.child.out" or "page.fold" => args[0],
            "page.merge.broken" => throw new InvalidOperationException("The merge of this join always fails."),
            "page.child.fails" => JsonSerializer.SerializeToElement(FailingWork),
            "page.arm" => JsonSerializer.SerializeToElement(ArmWork),
            "page.undo" => args[0],
            "page.select" => JsonSerializer.SerializeToElement(PageSelect(args[0].GetInt32())),
            "page.fold.count" => JsonSerializer.SerializeToElement(args[0].GetInt32() + 1),
            _ => WaitProtocolBinding(binding, args, context),
        };

    private static int PageMerge(int seed, ImmutableArray<JoinedWorkflowArm<int>> arms) => seed;

    private static int PageChildIn(int state) => state;

    private static int PageChildOut(int parent, int child) => parent;

    private static int PageUndo(int state, CompensationContext context) => state;

    /// <summary>Gives one child, then a second one after the first fold, and then the end of the set. The input of a parent is 7.</summary>
    private static ChildSelection<int> PageSelect(int state) => state switch
    {
        7 => new([new("A", 1)], ["A"]),
        8 => new([new("B", 1)], ["B"]),
        _ => new([], [], true),
    };

    private static int PageFold(int state, ChildCompletion<int> completion) => state + 1;

    /// <summary>
    /// Adds the parents of the page cases. Each child sleeps first and each arm works until the test lets it end, so a parent
    /// waits until the test says so.
    /// </summary>
    private static void AddParentWakeWorkflows(
        ServiceBuilder builder, Schema<int> number, JobBuilder<int, int> job, TimeSpan nap, Action<DispatchBuilder<int, int, int>> work)
    {
        var leaf = builder.Workflow("nap-leaf", 1, number).Sleep("nap", nap, "leaf-done").End("leaf-done");
        var failing = builder.Workflow("nap-then-fail", 1, number).Sleep("nap", nap, "work").Dispatch("work", job, work);
        foreach (var (name, merge, next) in new[]
        {
            ("join-then-work", "page.merge", "work"), ("held-join", "page.merge", "work"), ("join-breaks", "page.merge.broken", "work"),
        })
        {
            builder.Workflow(name, 1, number)
                .Fork("split", "a", "b")
                .Step("a", "page.step", PageChildIn, "join")
                .Dispatch("b", job, Arm)
                .JoinAll("join", next, merge, PageMerge, "a", "b")
                .Dispatch("work", job, work);
        }

        builder.Workflow("join-then-child", 1, number)
            .Fork("split", "a", "b")
            .Step("a", "page.step", PageChildIn, "join")
            .Dispatch("b", job, Arm)
            .JoinAll("join", "call", "page.merge", PageMerge, "a", "b")
            .Subworkflow("call", leaf, "page.child.in", PageChildIn, "page.child.out", PageChildOut, next: "done")
            .End("done");
        builder.Workflow("child-then-work", 1, number)
            .Subworkflow("call", leaf, "page.child.in", PageChildIn, "page.child.out", PageChildOut, next: "work")
            .Dispatch("work", job, work);
        builder.Workflow("child-set", 1, number)
            .AwaitFirstChild("collect", leaf, 1, "page.select", PageSelect, "page.fold.count", PageFold, "done")
            .End("done");
        builder.Workflow("work-then-failing-child", 1, number)
            .Dispatch(
                "prep",
                job,
                static dispatch => dispatch.Request("durable.request", Project).Deadline("durable.deadline", Deadline).OnSuccess("page.fold", Reduce, "call"),
                static policy => policy.Compensate("undo-prep", "page.undo", PageUndo))
            .Subworkflow("call", failing, "page.child.fails", PageChildIn, "page.child.out", PageChildOut, next: "done")
            .End("done");

        static void Arm(DispatchBuilder<int, int, int> dispatch) =>
            dispatch.Request("page.arm", PageChildIn).Deadline("durable.deadline", Deadline).OnSuccess("page.fold", Reduce, "join");
    }

    private sealed partial class TimedPage
    {
        private readonly TaskCompletionSource armsMayEnd = new(TaskCreationOptions.RunContinuationsAsynchronously);

        /// <summary>
        /// Starts <paramref name="count"/> parents of each workflow and waits until each one waits for its children and each
        /// child has its timer, which comes after the start of the child. The run-ready row of a parent then goes to a pool that
        /// no host serves, so no sweep of the host can take it.
        /// </summary>
        public async Task<List<WorkflowRunIdentity>> ParkParentsAsync(int count, params string[] workflows)
        {
            var parents = await this.ParkAsync(count, workflows);
            foreach (var parent in parents)
            {
                await this.WaitForStatusAsync(parent, "Waiting");
            }

            _ = await this.Host.WaitForAsync("the timers of the children", async () => (long)(await this.Host.ExecuteEffectFixtureSqlAsync(
                "SELECT count(*) FROM bifrost_server.workflow_run WHERE tenant = $1 AND workflow_name LIKE 'nap-%' AND status <> 'Waiting'", this.Tenant))! == 0
                ? Guid.NewGuid()
                : null);
            await this.MoveParentWakesAsync(this.Aside);
            return parents;
        }

        /// <summary>Lets the children of the parents end, and claims the run-ready rows of the parents for the test in one page.</summary>
        public async Task<List<WorkflowKernel.DueSleepCursor>> EndChildrenAndClaimParentsAsync(IReadOnlyList<WorkflowRunIdentity> parents)
        {
            this.armsMayEnd.TrySetResult();
            await this.MakeDueAsync();
            await this.SweepAsync();
            _ = await this.Host.WaitForAsync("the wakes of the parents", async () => (long)(await this.Host.ExecuteEffectFixtureSqlAsync(
                "SELECT count(*) FROM bifrost_server.workflow_queue WHERE tenant = $1 AND pool = $2 AND queue_kind = 6", this.Tenant, this.Aside))! == parents.Count
                ? Guid.NewGuid()
                : null);
            var ready = await this.Kernel().ClaimDueWaitsAsync(this.Aside, 64, CancellationToken.None);
            await Assert.That(ready.Count).IsEqualTo(parents.Count);
            await this.MoveParentWakesAsync(this.Host.PhysicalPool);
            return ready;
        }

        /// <summary>Makes the open timers due again and again until each run ended.</summary>
        public async Task EndTimersUntilEndAsync(IReadOnlyList<WorkflowRunIdentity> runs)
        {
            foreach (var run in runs)
            {
                _ = await this.Host.WaitForAsync("the end of " + run.Scope, async () =>
                {
                    await this.MakeDueAsync();
                    await this.SweepAsync();
                    return await this.StatusAsync(run) == "Succeeded" ? Guid.NewGuid() : null;
                });
            }
        }

        public async Task WaitForStatusAsync(WorkflowRunIdentity run, string status) =>
            _ = await this.Host.WaitForAsync(run.Scope + " is " + status, async () => await this.StatusAsync(run) == status ? Guid.NewGuid() : null);

        /// <summary>Counts the commits that woke the parents: each call of the kernel reads its clock one time and writes it to the checkpoints.</summary>
        public async Task<long> CommitsOfWakesAsync(IReadOnlyList<WorkflowRunIdentity> parents) => (long)(await this.Host.ExecuteEffectFixtureSqlAsync(
            """
            SELECT count(DISTINCT cp.recorded_at)
            FROM bifrost_server.workflow_checkpoint AS cp
            JOIN bifrost_server.workflow_run AS wr ON wr.run_id = cp.run_id
            WHERE wr.tenant = $1 AND wr.scope = ANY($2) AND cp.node_key = 'work'
            """,
            this.Tenant,
            parents.Select(static parent => parent.Scope).ToArray()))!;

        /// <summary>Makes the database refuse each change of one run. The host is already up, and the database is its own.</summary>
        public Task RefuseRunAsync(WorkflowRunIdentity run) => this.database is null
            ? throw new InvalidOperationException("A fault of the database needs a page with its own database.")
            : this.Host.ExecuteEffectFixtureSqlAsync(
            $"""
            CREATE SCHEMA IF NOT EXISTS {this.schema}doc;
            CREATE FUNCTION {this.schema}doc.refuse_run() RETURNS trigger LANGUAGE plpgsql AS $fault$
            BEGIN
                RAISE EXCEPTION 'This run is refused.' USING ERRCODE = '40P01';
            END $fault$;
            CREATE TRIGGER {this.schema}_refuse BEFORE UPDATE ON bifrost_server.workflow_run FOR EACH ROW
                WHEN (NEW.tenant = '{this.Tenant}' AND NEW.scope = '{run.Scope}') EXECUTE FUNCTION {this.schema}doc.refuse_run();
            """);

        private string Aside => this.Host.PhysicalPool + "-aside";

        private async Task<string?> StatusAsync(WorkflowRunIdentity run) => (string?)await this.Host.ExecuteEffectFixtureSqlAsync(
            "SELECT status FROM bifrost_server.workflow_run WHERE tenant = $1 AND workflow_name = $2 AND scope = $3", this.Tenant, run.Workflow.Name, run.Scope);

        private Task MoveParentWakesAsync(string pool) => this.Host.ExecuteEffectFixtureSqlAsync(
            """
            WITH barriers AS (UPDATE bifrost_server.workflow_join_barrier SET pool = $2 WHERE tenant = $1),
            waits AS (UPDATE bifrost_server.workflow_child_wait SET pool = $2 WHERE parent_tenant = $1),
            links AS (UPDATE bifrost_server.workflow_child_link SET parent_pool = $2 WHERE parent_tenant = $1)
            UPDATE bifrost_server.workflow_queue SET pool = $2 WHERE tenant = $1 AND queue_kind = 6
            """,
            this.Tenant,
            pool);
    }
}
