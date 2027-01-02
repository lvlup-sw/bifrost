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
using Bifrost.Postgres;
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

    /// <summary>The input of a child in a set that sleeps and then ends.</summary>
    private const int NapChild = 1;

    /// <summary>The input of a child in a set that waits for a child of its own and then ends.</summary>
    private const int CallChild = 2;

    /// <summary>The input of the work of a child in a set, which waits until the test lets it end.</summary>
    private const int HeldWork = -31;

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
    /// The claims of a page name a deployment and a generation that the parents do not have now, as when an operator moved
    /// them after the claim. Each parent goes on with the pins of its snapshot, also a parent that is served alone.
    /// </summary>
    /// <returns>A task that completes when the test ends.</returns>
    [Test]
    public async Task ParentsThatMovedAfterTheirClaimGoOnWithTheirStoredPins()
    {
        await using var page = await TimedPage.StartAsync();
        var parents = await page.ParkParentsAsync(1, "join-then-work", "child-then-work", "join-then-child");
        var ready = await page.EndChildrenAndClaimParentsAsync(parents);
        var stale = ready.ConvertAll(static due => due with
        {
            Run = due.Run with { DeploymentId = "earlier-deployment", GraphDigest = "earlier-graph", Generation = due.Run.Generation + 5 },
        });
        var failures = new ConcurrentQueue<Exception>();

        await page.ApplyAsync(stale, failures.Enqueue, CancellationToken.None);

        await page.WaitForEndAsync([.. parents.Where(static run => run.Workflow.Name != "join-then-child")]);
        await page.EndTimersUntilEndAsync([parents.Single(static run => run.Workflow.Name == "join-then-child")]);
        await Assert.That(failures).IsEmpty();
        await page.AssertNoPlaceIsHeldAsync();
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
        await using (var holderScope = await WorkflowConnectionScope.OpenAsync(page.Host.Database))
        await using (var hold = await holderScope.Connection.BeginTransactionAsync())
        {
            var holder = holderScope.Connection;
            await using var row = new NpgsqlCommand(
                "SELECT 1 FROM bifrost_server.workflow_run WHERE tenant = $1 AND scope = $2 FOR NO KEY UPDATE", holder, hold);
            PgParamBuilder.For(row.Parameters)
                .Text(page.Tenant)
                .Text(held.Scope);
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

    /// <summary>
    /// One page has a run whose next step has a reserved place and a child that ends in a set. A sibling of that child ends its
    /// step at the same time. The step commits one time, so its handler does not run again.
    /// </summary>
    /// <remarks>
    /// The step locks the queue row of the parent and then the pool. When one call takes a place and settles the child, it takes
    /// these locks in the other order, and PostgreSQL stops the commit of the step. The test holds the pool row until both wait.
    /// A concurrent poll can reserve up to 128 local slots. Leave two more for the held sibling and the wake so the latter
    /// takes the pool lock in the wait input, even while the poll is running.
    /// </remarks>
    /// <param name="waker">The workflow of the run that goes on with a reserved place.</param>
    /// <param name="set">The workflow whose child ends in the page.</param>
    /// <returns>A task that completes when the test ends.</returns>
    [Test]
    [Arguments("nap-then-work", "nap-set")]
    [Arguments("child-then-work", "call-set")]
    public async Task AChildThatEndsInAPageDoesNotStopTheStepOfItsSibling(string waker, string set)
    {
        const int places = 128 + 2;
        await using var page = await TimedPage.StartAsync(places, ownDatabase: true, maxOwned: places);
        await Assert.That(page.Kernel().SlotTracker.MaxInFlight).IsEqualTo(places);
        var runs = await page.ParkAsync(1, waker, set);
        await page.WaitForOpenSetsAsync(timers: 2, sets: 1);
        List<WorkflowKernel.DueSleepCursor> due;
        if (set == "nap-set")
        {
            due = await page.MakeDueAndClaimAsync();
        }
        else
        {
            await page.MoveParentWakesAsync(page.Aside);
            due = await page.EndChildrenAndClaimParentsAsync(runs);
        }

        await Assert.That(due.Count).IsEqualTo(2);
        var failures = new ConcurrentQueue<Exception>();
        Task apply;
        await using (var holderScope = await WorkflowConnectionScope.OpenAsync(page.Host.Database))
        await using (var hold = await holderScope.Connection.BeginTransactionAsync())
        {
            var holder = holderScope.Connection;
            await using var row = new NpgsqlCommand("SELECT 1 FROM bifrost_allocation.pool WHERE pool = $1 FOR NO KEY UPDATE", holder, hold);
            PgParamBuilder.For(row.Parameters).Text(page.Host.PhysicalPool);
            await Assert.That(await row.ExecuteScalarAsync()).IsEqualTo(1);

            apply = page.ApplyAsync(due, failures.Enqueue, CancellationToken.None);
            await page.WaitForBlockedAsync("apply_wait_inputs_v1");
            page.EndHeldWork();
            await page.WaitForBlockedAsync("advance_leases_v2");
        }

        await apply;

        foreach (var run in runs)
        {
            await page.WaitForStatusAsync(run, "Succeeded");
        }

        await Assert.That(page.HeldWorks).IsEqualTo(1);
        await Assert.That(failures).IsEmpty();
        await page.AssertNoPlaceIsHeldAsync();
    }

    /// <summary>
    /// Two hosts have a page at the same time, and each page ends a child of the same two sets. The pages come to the sets in
    /// opposite orders. Each child ends in its own commit, so no page waits for the other with a set in its hand.
    /// </summary>
    /// <returns>A task that completes when the test ends.</returns>
    [Test]
    public async Task ChildrenOfTheSameSetsEndInTwoPagesWithoutADeadlock()
    {
        await using var page = await TimedPage.StartAsync(ownDatabase: true);
        var sets = await page.ParkAsync(8, "naps-set");
        await page.WaitForOpenSetsAsync(timers: 16, sets: 0);
        var due = (await page.MakeDueAndClaimAsync()).OrderBy(static item => item.Run.Scope, StringComparer.Ordinal).ToList();
        var parents = await page.ParentsOfAsync(due);
        var (first, second) = (
            from a in due
            from b in due
            where StringComparer.Ordinal.Compare(a.Run.Scope, b.Run.Scope) < 0 && parents[a.Run.Scope] != parents[b.Run.Scope]
            from c in due.Except([a, b])
            from d in due.Except([a, b, c])
            where StringComparer.Ordinal.Compare(c.Run.Scope, d.Run.Scope) < 0
                && parents[c.Run.Scope] == parents[b.Run.Scope] && parents[d.Run.Scope] == parents[a.Run.Scope]
            select (new[] { a, b }, new[] { c, d })).First();
        await page.PauseAfterEachWakeOfAParentAsync();
        var failures = new ConcurrentQueue<Exception>();

        await Task.WhenAll(
            page.ApplyAsync(first, failures.Enqueue, CancellationToken.None),
            page.ApplyAsync(second, failures.Enqueue, CancellationToken.None));

        await Assert.That(failures).IsEmpty();
        await page.ApplyAsync([.. due.Except(first).Except(second)], failures.Enqueue, CancellationToken.None);
        foreach (var set in sets)
        {
            await page.WaitForStatusAsync(set, "Succeeded");
        }

        await Assert.That(failures).IsEmpty();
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
            "page.select.nap" => JsonSerializer.SerializeToElement(SelectTwo(args[0].GetInt32(), NapChild, HeldWork)),
            "page.select.call" => JsonSerializer.SerializeToElement(SelectTwo(args[0].GetInt32(), CallChild, HeldWork)),
            "page.select.naps" => JsonSerializer.SerializeToElement(SelectTwo(args[0].GetInt32(), NapChild, NapChild)),
            "page.fold.key" => JsonSerializer.SerializeToElement(args[0].GetInt32() + (args[1].GetProperty("key").GetString() == "A" ? 10 : 20)),
            "page.is.nap" => JsonSerializer.SerializeToElement(IsNap(args[0].GetInt32())),
            "page.is.call" => JsonSerializer.SerializeToElement(IsCall(args[0].GetInt32())),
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

    /// <summary>Gives two children at the same time, and ends the set after the second fold. Each fold adds 10 for A and 20 for B.</summary>
    private static ChildSelection<int> SelectTwo(int state, int a, int b) => state switch
    {
        7 => new([new("A", a), new("B", b)], ["A", "B"]),
        17 => new([], ["B"]),
        27 => new([], ["A"]),
        _ => new([], [], true),
    };

    private static ChildSelection<int> PageSelectNap(int state) => SelectTwo(state, NapChild, HeldWork);

    private static ChildSelection<int> PageSelectCall(int state) => SelectTwo(state, CallChild, HeldWork);

    private static ChildSelection<int> PageSelectNaps(int state) => SelectTwo(state, NapChild, NapChild);

    private static int PageFoldKey(int state, ChildCompletion<int> completion) => state + (completion.Key == "A" ? 10 : 20);

    private static bool IsNap(int state) => state == NapChild;

    private static bool IsCall(int state) => state == CallChild;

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
        var member = builder.Workflow("set-member", 1, number)
            .Branch("kind", static branch => branch.When("nap", "page.is.nap", IsNap, "nap").When("call", "page.is.call", IsCall, "call").Otherwise("work"))
            .Sleep("nap", nap, "member-done")
            .Subworkflow("call", leaf, "page.child.in", PageChildIn, "page.child.out", PageChildOut, next: "member-done")
            .End("member-done")
            .Dispatch("work", job, work);
        foreach (var (name, binding, select) in new (string, string, Func<int, ChildSelection<int>>)[]
        {
            ("nap-set", "page.select.nap", PageSelectNap), ("call-set", "page.select.call", PageSelectCall), ("naps-set", "page.select.naps", PageSelectNaps),
        })
        {
            builder.Workflow(name, 1, number)
                .AwaitFirstChild("collect", member, 2, binding, select, "page.fold.key", PageFoldKey, "done")
                .End("done");
        }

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
        private readonly TaskCompletionSource heldWorkMayEnd = new(TaskCreationOptions.RunContinuationsAsynchronously);
        private int heldWorks;

        /// <summary>Gets the number of times that a handler got the work of a child in a set.</summary>
        public int HeldWorks => Volatile.Read(ref this.heldWorks);

        public string Aside => this.Host.PhysicalPool + "-aside";

        /// <summary>Lets the work of each child in a set end.</summary>
        public void EndHeldWork() => this.heldWorkMayEnd.TrySetResult();

        /// <summary>Waits until <paramref name="timers"/> runs sleep and <paramref name="sets"/> sets have a child whose work has started.</summary>
        public async Task WaitForOpenSetsAsync(int timers, int sets) =>
            _ = await this.Host.WaitForAsync("the open children of the sets", async () =>
                this.HeldWorks == sets && await this.CountTimersAsync("Pending") == timers ? Guid.NewGuid() : null);

        /// <summary>Waits until a session of the database waits for a lock in a call of <paramref name="function"/>.</summary>
        public async Task WaitForBlockedAsync(string function) =>
            _ = await this.Host.WaitForAsync("a blocked call of " + function, async () => (long)(await this.Host.ExecuteEffectFixtureSqlAsync(
                """
                SELECT count(*) FROM pg_stat_activity
                WHERE datname = current_database() AND pid <> pg_backend_pid() AND wait_event_type = 'Lock' AND query LIKE '%' || $1 || '(%'
                """,
                function))! > 0
                ? Guid.NewGuid()
                : null);

        /// <summary>Gives the scope of the parent of each child.</summary>
        public async Task<Dictionary<string, string>> ParentsOfAsync(IReadOnlyList<WorkflowKernel.DueSleepCursor> children)
        {
            var parents = new Dictionary<string, string>(StringComparer.Ordinal);
            foreach (var child in children)
            {
                parents[child.Run.Scope] = (string)(await this.Host.ExecuteEffectFixtureSqlAsync(
                    "SELECT parent_scope FROM bifrost_server.workflow_child_link WHERE parent_tenant = $1 AND child_scope = $2", this.Tenant, child.Run.Scope))!;
            }

            return parents;
        }

        /// <summary>Makes each transaction wait after it wrote the run-ready row of a parent, so that two transactions hold one row each.</summary>
        public Task PauseAfterEachWakeOfAParentAsync() => this.database is null
            ? throw new InvalidOperationException("A pause in the database needs a page with its own database.")
            : this.Host.ExecuteEffectFixtureSqlAsync(
            $"""
            CREATE SCHEMA IF NOT EXISTS {this.schema}doc;
            CREATE FUNCTION {this.schema}doc.pause_wake() RETURNS trigger LANGUAGE plpgsql AS $pause$
            BEGIN PERFORM pg_sleep(0.3); RETURN NULL; END $pause$;
            CREATE TRIGGER {this.schema}_pause AFTER INSERT OR UPDATE ON bifrost_server.workflow_queue FOR EACH ROW
                WHEN (NEW.tenant = '{this.Tenant}' AND NEW.queue_kind = 6) EXECUTE FUNCTION {this.schema}doc.pause_wake();
            """);

        private async Task<int> RunHeldWorkAsync(int value, CancellationToken token)
        {
            Interlocked.Increment(ref this.heldWorks);
            await this.heldWorkMayEnd.Task.WaitAsync(token);
            return value;
        }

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
            var ready = (await this.Kernel().ClaimDueWaitsWithHorizonAsync(this.Aside, 64, [], [], CancellationToken.None)).Items;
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

        private async Task<string?> StatusAsync(WorkflowRunIdentity run) => (string?)await this.Host.ExecuteEffectFixtureSqlAsync(
            "SELECT status FROM bifrost_server.workflow_run WHERE tenant = $1 AND workflow_name = $2 AND scope = $3", this.Tenant, run.Workflow.Name, run.Scope);

        /// <summary>
        /// Moves each row that can wake a parent of the tenant to <paramref name="pool"/>, in one commit. The write holds the run
        /// rows first and writes the queue rows last, as the kernel does.
        /// </summary>
        public async Task MoveParentWakesAsync(string pool)
        {
            Action<PgParamBuilder> toPool = bind => bind.Text("pool", pool);
            await using var connectionScope = await WorkflowConnectionScope.OpenAsync(this.Host.Database);
            _ = await RunGatedFixtureWrite.RunAsync(
                connectionScope.Connection,
                this.Tenant,
                scope: null,
                [
                    new(
                        RunGatedTable.ChildLink,
                        $"""
                        UPDATE bifrost_server.workflow_child_link AS l SET parent_pool = @pool
                        FROM {RunGatedFixtureWrite.Held}
                        WHERE (l.parent_tenant, l.parent_workflow_name, l.parent_workflow_version, l.parent_scope)
                            = (@tenant, held.workflow_name, held.workflow_version, held.scope)
                        """,
                        toPool),
                    new(
                        RunGatedTable.ChildWait,
                        $"""
                        UPDATE bifrost_server.workflow_child_wait AS w SET pool = @pool
                        FROM {RunGatedFixtureWrite.Held}
                        WHERE (w.parent_tenant, w.parent_workflow_name, w.parent_workflow_version, w.parent_scope)
                            = (@tenant, held.workflow_name, held.workflow_version, held.scope)
                        """,
                        toPool),
                    new(
                        RunGatedTable.JoinBarrier,
                        $"""
                        UPDATE bifrost_server.workflow_join_barrier AS b SET pool = @pool
                        FROM {RunGatedFixtureWrite.Held}
                        WHERE (b.tenant, b.workflow_name, b.workflow_version, b.scope) = (@tenant, held.workflow_name, held.workflow_version, held.scope)
                        """,
                        toPool),
                    new(
                        RunGatedTable.Queue,
                        $"""
                        UPDATE bifrost_server.workflow_queue AS q SET pool = @pool
                        FROM {RunGatedFixtureWrite.Held}
                        WHERE (q.tenant, q.workflow_name, q.workflow_version, q.scope) = (@tenant, held.workflow_name, held.workflow_version, held.scope)
                          AND q.queue_kind = 6
                        """,
                        toPool),
                ]);
        }
    }
}
