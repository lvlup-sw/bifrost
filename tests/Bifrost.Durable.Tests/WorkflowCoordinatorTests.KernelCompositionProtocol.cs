// =============================================================================
// <copyright file="WorkflowCoordinatorTests.KernelCompositionProtocol.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Collections.Immutable;
using System.Reflection;
using System.Text.Json;
using Bifrost.Builders;
using Bifrost.Contracts;
using Bifrost.Durable.Workflow;
using Bifrost.Durable.Workflow.Kernel;
using Bifrost.Durable.Workflow.Scheduling;
using Bifrost.Execution;
using Bifrost.Execution.Continuation;
using Bifrost.Postgres;
using Bifrost.Services;
using Bifrost.Services.Compilation;
using Bifrost.Services.Scheduling;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Npgsql;

namespace Bifrost.Durable.Tests;

public sealed partial class WorkflowCoordinatorTests
{
    private const string CompositionProtocolService = "kernel-composition-protocol";

    /// <summary>A job result that the fixture result reader refuses, so the step has a result that does not fit its schema.</summary>
    private const int UnfitResult = int.MinValue;

    /// <summary>
    /// Children start through the composition command of the kernel on each way into a composition: after a step,
    /// at the start of a run, and after a wait input. Each link has the pool of its parent, which only that command
    /// writes, and the old routes are gone from the assembly.
    /// </summary>
    /// <remarks>
    /// Control: a link with no parent pool, which is the row of the old route, is counted as a link that did not go
    /// through the command.
    /// </remarks>
    [Test]
    public async Task ChildrenStartThroughTheKernelCommandAfterAStepAtAStartAndAfterAWaitInput()
    {
        await using var bench = await CompositionBench.StartAsync(this);
        var ct = bench.Token;
        var afterStep = await bench.StartAsync("step-then-empty", 1, ct);
        var atStart = await bench.StartAsync("start-at-child", 1, ct);
        var afterInput = await bench.StartAsync("signal-then-child", 1, ct);
        await WaitForKernelRunStatusAsync(bench.Source, bench.Documents, bench.Tenant, afterInput.Receipt.Scope, "Waiting", ct);
        await Assert.That(await afterInput.Run.SignalAsync(new WorkflowSignal<int>("saga.resume", new(Schema, 1)), 5, "go-1", ct))
            .IsEqualTo(WorkflowSignalDisposition.Consumed);

        await Assert.That(await bench.FinalStateAsync(afterStep.Receipt.Scope, ct)).IsEqualTo(10002);
        await Assert.That(await bench.FinalStateAsync(atStart.Receipt.Scope, ct)).IsEqualTo(3001);
        await Assert.That(await bench.FinalStateAsync(afterInput.Receipt.Scope, ct)).IsEqualTo(8006);

        const string outsideCommand =
            "SELECT count(*) FROM bifrost_server.workflow_child_link WHERE parent_tenant = $1 AND (parent_pool = '' OR final_revision IS NULL)";
        await Assert.That(await bench.CountAsync("SELECT count(*) FROM bifrost_server.workflow_child_link WHERE parent_tenant = $1", ct)).IsEqualTo(3L);
        await Assert.That(await bench.CountAsync(outsideCommand, ct)).IsEqualTo(0L);
        await using (var oldRow = bench.Source.CreateCommand(
            """
            INSERT INTO bifrost_server.workflow_child_link
                (call_id, service_schema, parent_run_id, parent_tenant, parent_workflow_name, parent_workflow_version, parent_scope,
                 parent_generation, parent_revision, parent_node, child_workflow_name, child_workflow_version, child_scope, child_generation,
                 child_state_schema, created_at)
            VALUES (gen_random_uuid(), $2, gen_random_uuid(), $1, 'old', 1, 'old', 1, 1, 'call', 'leaf', 1, 'old-child', 1, '', clock_timestamp())
            """))
        {
            PgParamBuilder.For(oldRow.Parameters)
                .Text(bench.Tenant)
                .Text(bench.Documents);
            await oldRow.ExecuteNonQueryAsync(ct);
        }

        await Assert.That(await bench.CountAsync(outsideCommand, ct)).IsEqualTo(1L);

        string[] oldRoutes =
        [
            "EnterKernelSubworkflowInTxAsync", "RegisterKernelFirstChildSetInTxAsync", "SpawnKernelChildRunInTxAsync", "EnterKernelForkInTxAsync",
            "OnKernelChildOrForkArmSettledAsync", "CascadeTerminalChildOrForkArmInTxAsync", "CascadeTerminalChildInTxAsync",
            "CascadeTerminalForkArmInTxAsync", "TryAdvanceKernelFirstChildSetInTxAsync", "ApplyInputThenComposeAsync",
        ];
        var names = typeof(EmbeddedWorkflowKernelStore)
            .GetMethods(BindingFlags.Static | BindingFlags.NonPublic | BindingFlags.Public | BindingFlags.DeclaredOnly)
            .Select(static method => method.Name)
            .ToHashSet(StringComparer.Ordinal);
        await Assert.That(names.Contains(nameof(EmbeddedWorkflowKernelStore.StartKernelChildrenAsync))).IsTrue();
        await Assert.That(oldRoutes.Where(names.Contains).ToArray()).IsEmpty();
    }

    /// <summary>
    /// Decision (b) of DR-8. A child whose first position is not a dispatch is inserted with no staged dispatch. The
    /// pool that claims its start row plans that position under the lease and commits it as the first transition of the
    /// child: a child that starts at a subworkflow node starts its own child, and a child that ends at entry ends and
    /// settles.
    /// </summary>
    /// <remarks>
    /// Control: a copy of such a child whose start row is in a pool that no host serves stays <c>Running</c> at its first
    /// node. That is the state in which every such child stayed before the decision.
    /// </remarks>
    [Test]
    public async Task AChildWhoseFirstPositionIsNotADispatchIsPlannedByThePoolThatClaimsIt()
    {
        await using var bench = await CompositionBench.StartAsync(this);
        var ct = bench.Token;
        var nested = await bench.StartAsync("step-then-outer", 1, ct);
        var ended = await bench.StartAsync("step-then-empty", 1, ct);

        await Assert.That(await bench.FinalStateAsync(nested.Receipt.Scope, ct)).IsEqualTo(5003002);
        await Assert.That(await bench.FinalStateAsync(ended.Receipt.Scope, ct)).IsEqualTo(10002);
        await Assert.That(await bench.TextAsync(
            """
            SELECT string_agg(wr.workflow_name || ':' || COALESCE(first.node_key, '-') || ':' || (first.staged_dispatch IS NULL)::text || ':' || wr.status,
                              ',' ORDER BY wr.workflow_name)
            FROM bifrost_server.workflow_run AS wr
            JOIN bifrost_server.workflow_checkpoint AS first ON first.run_id = wr.run_id AND first.revision = 1
            WHERE wr.tenant = $1 AND wr.workflow_name IN ('outer', 'empty')
            """,
            ct)).IsEqualTo("empty:-:true:Succeeded,outer:inner-call:true:Succeeded");

        await using (var copy = bench.Source.CreateCommand(
            """
            WITH source AS (
                SELECT wr.* FROM bifrost_server.workflow_run AS wr WHERE wr.tenant = $1 AND wr.workflow_name = 'outer'
            ),
            run AS (
                INSERT INTO bifrost_server.workflow_run
                    (tenant, workflow_name, workflow_version, scope, run_id, deployment_id, graph_digest, generation, revision, status, current_node,
                     started_at, updated_at, service_schema, run_origin, format)
                SELECT s.tenant, s.workflow_name, s.workflow_version, 'bifrost-child:' || replace(gen_random_uuid()::text, '-', ''), gen_random_uuid(),
                       s.deployment_id, s.graph_digest, 1, 1, 'Running', 'inner-call', clock_timestamp(), clock_timestamp(), s.service_schema, s.run_origin, s.format
                FROM source AS s
                RETURNING run_id, tenant, workflow_name, workflow_version, scope
            ),
            generation AS (
                INSERT INTO bifrost_allocation.generation (tenant, scope, generation) SELECT r.tenant, r.scope, 1 FROM run AS r
            ),
            checkpoint AS (
                INSERT INTO bifrost_server.workflow_checkpoint (run_id, revision, generation, node_key, state_envelope, loop_iterations, recorded_at)
                SELECT r.run_id, 1, 1, 'inner-call', '3'::jsonb, '{}'::jsonb, clock_timestamp() FROM run AS r
            )
            INSERT INTO bifrost_server.workflow_queue (pool, tenant, workflow_name, workflow_version, scope, invocation_id, queued_at, not_before, queue_kind)
            SELECT $2, r.tenant, r.workflow_name, r.workflow_version, r.scope, gen_random_uuid(), clock_timestamp(), NULL, 0 FROM run AS r
            """))
        {
            PgParamBuilder.For(copy.Parameters)
                .Text(bench.Tenant)
                .Text("nobody-" + bench.Pool);
            await Assert.That(await copy.ExecuteNonQueryAsync(ct)).IsEqualTo(1);
        }

        await bench.Kernel.SweepPoolAsync(bench.Pool, reclaimExpired: true, ct, checkTimedHorizon: true);
        await Assert.That(await bench.TextAsync(
            """
            SELECT string_agg(wr.status || '/' || wr.revision, ',' ORDER BY wr.revision)
            FROM bifrost_server.workflow_run AS wr
            WHERE wr.tenant = $1 AND wr.workflow_name = 'outer'
            """,
            ct)).IsEqualTo("Running/1,Succeeded/3");
    }

    /// <summary>
    /// Decision (c) of DR-8. A fork arm that ends at its entry is not a run, and the barrier counts only the arms that
    /// are runs. The join plans such an arm again from the state of the fork checkpoint and merges it with the settled
    /// arms of the same snapshot.
    /// </summary>
    /// <remarks>
    /// Control: the same snapshot planned by a join that does not plan the entry arm again does not give that state:
    /// its merge has one arm. So the result of the run depends on that step.
    /// </remarks>
    [Test]
    public async Task AnArmThatEndsAtEntryIsNoRunAndTheJoinPlansItAgain()
    {
        await using var bench = await CompositionBench.StartAsync(this);
        var ct = bench.Token;
        var run = await bench.StartAsync("mixed-fork", 2, ct);

        await Assert.That(await bench.FinalStateAsync(run.Receipt.Scope, ct)).IsEqualTo(1203);
        await Assert.That(await bench.TextAsync(
            """
            SELECT (SELECT b.total_arms || '/' || b.remaining_arms || '/' || b.joined::text FROM bifrost_server.workflow_join_barrier AS b WHERE b.tenant = $1)
                || ' arms=' || (SELECT count(*) FROM bifrost_server.workflow_run AS wr WHERE wr.tenant = $1 AND wr.scope LIKE '%fork:%')
                || ' outcomes=' || (SELECT string_agg(a.arm_index || '=' || a.outcome, ',') FROM bifrost_server.workflow_arm_outcome AS a
                                    JOIN bifrost_server.workflow_join_barrier AS b ON b.barrier_id = a.barrier_id WHERE b.tenant = $1)
            """,
            ct)).IsEqualTo("1/0/true arms=1 outcomes=1=Completed");

        var (host, identity) = await bench.WaitHostAsync("mixed-fork", run.Receipt.Scope, ct);
        var barrier = WorkflowKernel.VisitId.From(Guid.CreateVersion7());
        var view = ForkSnapshot(identity, "split", "2", barrier, [new WorkflowKernel.SettledArm(barrier, 1, Guid.CreateVersion7(), "Completed", "3")]);

        var planned = EmbeddedWorkflowKernelStore.PlanKernelParentWake(host, identity, view);
        string? broken;
        try
        {
            broken = EmbeddedWorkflowKernelStore.PlanKernelParentWake(host, identity, view, deriveEntryArms: false)
                is EmbeddedWorkflowKernelStore.KernelParentWake.Input wrong ? wrong.Transition.StateJson : null;
        }
        catch (IndexOutOfRangeException)
        {
            broken = "the merge had one arm";
        }

        await Assert.That(planned is EmbeddedWorkflowKernelStore.KernelParentWake.Input).IsTrue();
        await Assert.That(((EmbeddedWorkflowKernelStore.KernelParentWake.Input)planned).Transition.StateJson).IsEqualTo("1203");
        await Assert.That(broken).IsNotEqualTo("1203");
    }

    /// <summary>
    /// The parent wake. 32 arms that settle wake the parent one time, and the join is one transition that the planner
    /// makes from one snapshot: the run has one checkpoint after the checkpoint of the fork.
    /// </summary>
    /// <remarks>
    /// Control: a snapshot that lacks one arm gives no join. The planner sends a wake with no proposal, and the function
    /// then computes the queue row again.
    /// </remarks>
    [Test]
    public async Task ThirtyTwoArmsThatSettleJoinTheParentOnceFromOneSnapshot()
    {
        await using var bench = await CompositionBench.StartAsync(this);
        var ct = bench.Token;
        var run = await bench.StartAsync("wide-fork", 1, ct);

        await Assert.That(await bench.FinalStateAsync(run.Receipt.Scope, ct)).IsEqualTo(65);
        await Assert.That(await bench.TextAsync(
            """
            SELECT (SELECT b.total_arms || '/' || b.remaining_arms || '/' || b.joined::text || '/' || (b.pool <> '')::text
                    FROM bifrost_server.workflow_join_barrier AS b WHERE b.tenant = $1)
                || ' outcomes=' || (SELECT count(*) FROM bifrost_server.workflow_arm_outcome AS a
                                    JOIN bifrost_server.workflow_join_barrier AS b ON b.barrier_id = a.barrier_id WHERE b.tenant = $1)
                || ' parent=' || (SELECT string_agg(c.revision || ':' || COALESCE(c.node_key, '-'), ',' ORDER BY c.revision)
                                  FROM bifrost_server.workflow_checkpoint AS c JOIN bifrost_server.workflow_run AS wr ON wr.run_id = c.run_id
                                  WHERE wr.tenant = $1 AND wr.scope NOT LIKE '%fork:%')
            """,
            ct)).IsEqualTo("32/0/true/true outcomes=32 parent=0:-,1:split,2:-");

        var (host, identity) = await bench.WaitHostAsync("wide-fork", run.Receipt.Scope, ct);
        var barrier = WorkflowKernel.VisitId.From(Guid.CreateVersion7());
        WorkflowKernel.SettledArm[] arms = [.. Enumerable.Range(0, 32).Select(index => new WorkflowKernel.SettledArm(barrier, index, Guid.CreateVersion7(), "Completed", "2"))];

        var joined = EmbeddedWorkflowKernelStore.PlanKernelParentWake(host, identity, ForkSnapshot(identity, "split", "1", barrier, arms));
        var incomplete = EmbeddedWorkflowKernelStore.PlanKernelParentWake(host, identity, ForkSnapshot(identity, "split", "1", barrier, arms[..31]));

        await Assert.That(joined is EmbeddedWorkflowKernelStore.KernelParentWake.Input { Transition.StateJson: "65", Transition.NextNode: null }).IsTrue();
        await Assert.That(incomplete is EmbeddedWorkflowKernelStore.KernelParentWake.Probe).IsTrue();
    }

    /// <summary>
    /// Task 3.8 (DR-5, defect B-8). A function of the program that always throws at a decision leaves one execution of
    /// the handler, the stored evidence of the failure, no held slot or lease, and a run in <c>ReviewRequired</c>. This
    /// holds for each kind of input: the result of a job, an approval decision, a signal, a timer, a settled child, the
    /// settled arms of a fork, and the first position of a resting child (a child that starts at a subworkflow node and
    /// whose input function throws). A second sweep that reclaims expired leases changes nothing, so no host runs the job
    /// or plans the input again. The signal arrives while the job runs: the check at ingestion runs the reducer on the
    /// state of that moment, which it accepts, and the reducer refuses the state at the wait. The signal stays stored.
    /// </summary>
    /// <remarks>
    /// Control: the planner of a parent wake without the review guard throws on the same snapshot, so without the
    /// guard the run-ready row would be served again after each lease and the run would never end.
    /// </remarks>
    /// <param name="kind">The kind of the input whose decision fails.</param>
    [Test]
    [Arguments("job")]
    [Arguments("approval")]
    [Arguments("signal")]
    [Arguments("timer")]
    [Arguments("child")]
    [Arguments("arm")]
    [Arguments("resting")]
    public async Task AReducerThatAlwaysFailsEndsReviewRequiredAfterOneHandlerExecution(string kind)
    {
        int executions = 0;
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        if (kind != "signal")
        {
            release.SetResult();
        }

        await using var bench = await CompositionBench.StartAsync(
            this,
            bindings: (binding, args, context) => binding.Id == "kdf.signal" && args[0].GetInt32() < 2
                ? Json(KcpSignal(args[0].GetInt32(), args[1].GetInt32()))
                : InvokeCompositionProtocolBindings(binding, args, context),
            work: async (_, input, _, token) =>
            {
                Interlocked.Increment(ref executions);
                entered.TrySetResult();
                await release.Task.WaitAsync(token);
                return input + 1;
            });
        var ct = bench.Token;
        var run = await bench.StartAsync("df-" + kind, 1, ct);
        string scope = run.Receipt.Scope;
        WorkflowSignalDisposition? signalDisposition = null;
        if (kind == "signal")
        {
            await entered.Task.WaitAsync(ct);
            signalDisposition = await run.Run.SignalAsync(new WorkflowSignal<int>("saga.resume", new(Schema, 1)), 5, "df-1", ct);
            release.SetResult();
        }
        else if (kind == "approval")
        {
            var inspection = bench.Services.GetRequiredService<IWorkflowInspectionSource>();
            var pending = await WaitForPendingApprovalAsync(inspection, bench.Tenant, scope, ct);
            _ = await inspection.DecideApprovalAsync(
                pending.CursorId, Guid.NewGuid(), "manager-user", approved: true, new HashSet<string>(StringComparer.Ordinal) { "orders.approve" }, ct);
        }

        if (kind == "resting")
        {
            scope = await WaitForChildScopeAsync(bench, "df-resting-child", ct);
        }

        await WaitForKernelRunStatusAsync(bench.Source, bench.Documents, bench.Tenant, scope, "ReviewRequired", ct);
        string expectedKind = kind switch
        {
            "job" => "0",
            "approval" => "1",
            "signal" => "2",
            "timer" => "3",
            "child" => "4",
            "arm" => "5",
            _ => "6",
        };
        const string Facts =
            """
            SELECT (SELECT string_agg(f.input_kind || ':' || f.node_key || ':' || (f.reason LIKE 'DecisionFailed: InvalidOperationException: kdf.%')::text
                                      || ':' || COALESCE(f.evidence->>'result', '-'), ',')
                    FROM bifrost_server.workflow_decision_failure AS f WHERE f.tenant = $1 AND f.scope = $2)
                || ' slots=' || (SELECT count(*) FROM bifrost_server.workflow_slot AS s WHERE s.tenant = $1)
                || ' leases=' || (SELECT count(*) FROM bifrost_server.workflow_run AS wr WHERE wr.tenant = $1 AND wr.lease_id IS NOT NULL)
                || ' signals=' || (SELECT count(*) FROM bifrost_server.workflow_signal AS sg WHERE sg.tenant = $1 AND NOT sg.consumed)
            """;
        string node = kind switch
        {
            "job" => "prep",
            "child" => "call",
            "arm" => "split",
            "resting" => "inner-call",
            _ => "gate",
        };
        node = kind == "timer" ? "nap" : node;
        string result = kind == "job" ? "2" : "-";
        string signals = kind == "signal" ? "1" : "0";
        string expected = $"{expectedKind}:{node}:true:{result} slots=0 leases=0 signals={signals}";
        await Assert.That(await DecisionFactsAsync(bench, scope, Facts, ct)).IsEqualTo(expected).Because(kind);
        await Assert.That(Volatile.Read(ref executions)).IsEqualTo(1).Because(kind);
        if (signalDisposition is { } disposition)
        {
            await Assert.That(disposition).IsEqualTo(WorkflowSignalDisposition.Buffered);
        }

        await bench.Kernel.SweepPoolAsync(bench.Pool, reclaimExpired: true, ct, checkTimedHorizon: true);
        await Assert.That(await DecisionFactsAsync(bench, scope, Facts, ct)).IsEqualTo(expected).Because(kind + " after a sweep");
        await Assert.That(Volatile.Read(ref executions)).IsEqualTo(1);
        await Assert.That(await bench.TextAsync(
            "SELECT string_agg(DISTINCT status, ',') FROM bifrost_server.workflow_run WHERE tenant = $1 AND status = 'ReviewRequired'", ct))
            .IsEqualTo("ReviewRequired");

        if (kind != "arm")
        {
            return;
        }

        var (host, identity) = await bench.WaitHostAsync("df-arm", run.Receipt.Scope, ct);
        var barrier = WorkflowKernel.VisitId.From(Guid.CreateVersion7());
        var view = ForkSnapshot(identity, "split", "1", barrier,
        [
            new WorkflowKernel.SettledArm(barrier, 0, Guid.CreateVersion7(), "Completed", "2"),
            new WorkflowKernel.SettledArm(barrier, 1, Guid.CreateVersion7(), "Completed", "3"),
        ]);
        await Assert.That(EmbeddedWorkflowKernelStore.PlanKernelParentWakeOrReview(host, identity, view) is EmbeddedWorkflowKernelStore.KernelParentWake.Review)
            .IsTrue();
        await Assert.That(() => EmbeddedWorkflowKernelStore.PlanKernelParentWake(host, identity, view)).Throws<InvalidOperationException>();
    }

    /// <summary>
    /// Task 3.8. A job result that does not fit its schema is a final failure of the step: the handler runs one time even
    /// though the step authors three attempts, the result is stored as the evidence of the failure, and the run takes
    /// its failure route with no lease or slot left.
    /// </summary>
    /// <remarks>
    /// Control: the same step whose handler fails with a retryable fault runs three times, so the attempts of the step
    /// are live and the single run of the unfit result is not a missing retry policy.
    /// </remarks>
    [Test]
    public async Task AnInvalidResultRunsOnceEvenWithThreeAuthoredAttempts()
    {
        int executions = 0;
        bool unfit = true;
        await using var bench = await CompositionBench.StartAsync(this, work: (_, _, _, _) =>
        {
            Interlocked.Increment(ref executions);
            return Volatile.Read(ref unfit)
                ? ValueTask.FromResult(UnfitResult)
                : throw new InvalidOperationException("retryable");
        });
        var ct = bench.Token;
        var run = await bench.StartAsync("df-invalid", 1, ct);
        await WaitForKernelRunStatusAsync(bench.Source, bench.Documents, bench.Tenant, run.Receipt.Scope, "Failed", ct);
        await bench.Kernel.SweepPoolAsync(bench.Pool, reclaimExpired: true, ct, checkTimedHorizon: true);

        await Assert.That(Volatile.Read(ref executions)).IsEqualTo(1);
        await Assert.That(await DecisionFactsAsync(
            bench,
            run.Receipt.Scope,
            """
            SELECT (SELECT string_agg(f.input_kind || ':' || f.node_key || ':' || f.reason || ':' || COALESCE(f.evidence->>'result', '-'), ',')
                    FROM bifrost_server.workflow_decision_failure AS f WHERE f.tenant = $1 AND f.scope = $2)
                || ' slots=' || (SELECT count(*) FROM bifrost_server.workflow_slot AS s WHERE s.tenant = $1)
                || ' leases=' || (SELECT count(*) FROM bifrost_server.workflow_run AS wr WHERE wr.tenant = $1 AND wr.lease_id IS NOT NULL)
            """,
            ct)).IsEqualTo($"0:prep:InvalidStepResult:{UnfitResult} slots=0 leases=0");

        Volatile.Write(ref unfit, false);
        var control = await bench.StartAsync("df-invalid", 1, ct);
        await WaitForKernelRunStatusAsync(bench.Source, bench.Documents, bench.Tenant, control.Receipt.Scope, "Failed", ct);
        await Assert.That(Volatile.Read(ref executions)).IsEqualTo(4);
    }

    /// <summary>
    /// Task 3.8. The input projection of a workflow schedule that throws is a fault before a run exists (DR-5). The
    /// delivery settles the occurrence as rejected with the evidence as its reason and writes no run, and the
    /// projection is not offered again.
    /// </summary>
    /// <remarks>Control: the projection itself throws when it is called directly, so the delivery is what contains it.</remarks>
    [Test]
    public async Task AFailedScheduleInputSettlesItsOccurrence()
    {
        using var timeout = new CancellationTokenSource(TestTiming.Deadline(TimeSpan.FromSeconds(45)));
        var ct = timeout.Token;
        var service = Service.Create("scheduled-fault-" + Guid.NewGuid().ToString("N"));
        var number = new Schema<int>(Schema);
        var job = service.Job("execute", 1, number, number).In(service.Pool("logical")).Handler("durable.execute");
        var flow = service.Workflow("flow", 1, number);
        flow.Dispatch("first", job, dispatch => dispatch.Request("scheduled.request", KCompIdentity).Deadline("scheduled.deadline", KCompMaxDeadline)
                .OnSuccess("scheduled.reduce", KCompReplace, "done"))
            .End("done");
        service.Schedule("nightly", 1, flow, CadenceDefinition.Every(TimeSpan.FromDays(1))).Input("flow.seed", FaultySeed);
        var compiler = ServiceCompiler.Compile(service.Build());
        var compiled = compiler.Service ?? throw new InvalidOperationException(string.Join(Environment.NewLine, compiler.Diagnostics));
        var declared = compiled.Dispatcher.Schedules.Single();
        var projection = ScheduleProjection.Create("flow.seed", number, FixtureFairnessJson.Default.Int32, FaultySeed);
        var bindings = new PostgresScheduleBindings(compiled.Dispatcher, compiled.Digest, [projection], []);
        await using var db = BifrostNpgsqlDataSourceDefaults.CreatePooled(Environment.GetEnvironmentVariable(ConnectionVariable)!);
        await new PostgresWorkflowScheduleJournal(db).InitializeAsync(ct);
        await using var fixture = await Fixture.StartAsync(service: compiled, configureProducer: services =>
        {
            services.AddSingleton<IDurableWorkflowStartPolicy>(new ProducerPolicy { Allowed = false });
            services.AddBifrostPostgresSchedules();
            services.AddBifrostPostgresScheduleDelivery([bindings], options =>
            {
                options.Service = compiled.Dispatcher.Header.ServiceKey;
                options.PollInterval = TimeSpan.FromHours(1);
            });
        });
        await using var scope = fixture.OpenEffectScope();
        var journal = scope.ServiceProvider.GetRequiredService<PostgresWorkflowScheduleJournal>();
        string tenant = "scheduled-fault-" + Guid.NewGuid().ToString("N");
        var schedule = new ScheduleScope(compiled.Dispatcher.Header.ServiceKey, tenant, "nightly");
        await journal.RegisterAsync(new WorkflowSchedule(schedule, declared, compiled.Digest, DateTimeOffset.UtcNow,
            TimeSpan.FromMinutes(1), TimeSpan.FromMinutes(5)), ct);
        var state = (await journal.ReadScheduleAsync(schedule, ct))!;
        var trigger = await journal.TriggerAsync(schedule, new(1, state.Revision), "request-a", DateTimeOffset.UtcNow, ct);
        var claim = (await journal.ClaimCompatibleAsync(schedule.Service, [compiled.Digest], DateTimeOffset.UtcNow, TimeSpan.FromMinutes(1), ct))!;

        await Assert.That(await bindings.DeliverAsync(journal, claim, DateTimeOffset.UtcNow, TimeSpan.FromSeconds(1), ct)).IsNull();

        var settled = (await journal.ReadOccurrenceAsync(schedule, trigger.OccurrenceId!, ct))!;
        await Assert.That(settled.Status).IsEqualTo(WorkflowOccurrenceStatus.Rejected);
        await Assert.That(settled.WorkId).IsNull();
        await Assert.That(await journal.ClaimCompatibleAsync(schedule.Service, [compiled.Digest], DateTimeOffset.UtcNow, TimeSpan.FromMinutes(1), ct)).IsNull();
        await using (var runs = db.CreateCommand("SELECT count(*) FROM bifrost_server.workflow_run WHERE tenant = $1"))
        {
            PgParamBuilder.For(runs.Parameters).Text(tenant);
            await Assert.That((long)(await runs.ExecuteScalarAsync(ct))!).IsEqualTo(0L);
        }

        await Assert.That(() => projection.Materialize(claim.Occurrence)).Throws<InvalidOperationException>();
    }

    private static int FaultySeed(ScheduleOccurrence occurrence) => throw new InvalidOperationException("seed fault");

    private static async Task<string?> DecisionFactsAsync(CompositionBench bench, string scope, string sql, CancellationToken cancellationToken)
    {
        await using var cmd = bench.Source.CreateCommand(sql);
        PgParamBuilder.For(cmd.Parameters)
            .Text(bench.Tenant)
            .Text(scope);
        return await cmd.ExecuteScalarAsync(cancellationToken) as string;
    }

    private static async Task<string> WaitForChildScopeAsync(CompositionBench bench, string workflow, CancellationToken cancellationToken)
    {
        string? found = null;
        await Bifrost.Tests.Shared.DeterministicLatch.PollUntilAsync(
            async ct =>
            {
                await using var cmd = bench.Source.CreateCommand("SELECT scope FROM bifrost_server.workflow_run WHERE tenant = $1 AND workflow_name = $2");
                PgParamBuilder.For(cmd.Parameters)
                    .Text(bench.Tenant)
                    .Text(workflow);
                if (await cmd.ExecuteScalarAsync(ct) is not string scope)
                {
                    return false;
                }

                found = scope;
                return true;
            },
            TimeSpan.FromMinutes(1),
            cancellationToken);
        return TestValue.Required(found);
    }

    private static WorkflowKernel.RunSnapshot ForkSnapshot(
        WorkflowRunIdentity identity, string forkNode, string stateJson, WorkflowKernel.VisitId barrier, IReadOnlyList<WorkflowKernel.SettledArm> arms) =>
        new(
            WorkflowKernel.RunGeneration.From(identity.Generation),
            1,
            "Waiting",
            forkNode,
            null,
            identity.ActivationId ?? throw new InvalidOperationException("Expected non-null value."),
            identity.GraphDigest,
            0,
            stateJson,
            "{}",
            null,
            WorkflowKernel.WaitKindFork,
            barrier.Value,
            "Ready",
            null,
            null,
            "join",
            null,
            null,
            DateTimeOffset.UtcNow,
            DateTimeOffset.UtcNow)
        {
            Arms = arms,
        };

    private static CompiledService CompileCompositionProtocolService()
    {
        var definition = Service.Create(CompositionProtocolService);
        var number = new Schema<int>(Schema);
        var pool = definition.Pool("logical");
        var work = definition.Job("work", 1, number, number).In(pool).Recovery(JobRecovery.Idempotent).Handler("kcp.work.handler");

        var leaf = definition.Workflow("leaf", 1, number)
            .Dispatch("leaf-step", work, d => d.Request("kcp.id", KCompIdentity).Deadline("kcp.dl", KCompMaxDeadline).OnSuccess("kcp.rep", KCompReplace, "leaf-done"))
            .End("leaf-done");
        var empty = definition.Workflow("empty", 1, number)
            .Step("bump", "kcp.bump", KcpBump, "empty-done")
            .End("empty-done");
        var outer = definition.Workflow("outer", 1, number)
            .Subworkflow("inner-call", leaf, "kcp.child.in", KcpChildIn, "kcp.child.out", KcpChildOut, next: "outer-done")
            .End("outer-done");

        definition.Workflow("start-at-child", 1, number)
            .Subworkflow("call", leaf, "kcp.child.in", KcpChildIn, "kcp.child.out", KcpChildOut, next: "done")
            .End("done");
        definition.Workflow("signal-then-child", 1, number)
            .Signal("gate", "saga.resume", number, "kcp.sig", KcpSignal, signaled: "call")
            .Subworkflow("call", leaf, "kcp.child.in", KcpChildIn, "kcp.child.out", KcpChildOut, next: "done")
            .End("done");
        definition.Workflow("step-then-outer", 1, number)
            .Dispatch("prep", work, d => d.Request("kcp.id", KCompIdentity).Deadline("kcp.dl", KCompMaxDeadline).OnSuccess("kcp.rep", KCompReplace, "call"))
            .Subworkflow("call", outer, "kcp.child.in", KcpChildIn, "kcp.child.out", KcpChildOut, next: "done")
            .End("done");
        definition.Workflow("step-then-empty", 1, number)
            .Dispatch("prep", work, d => d.Request("kcp.id", KCompIdentity).Deadline("kcp.dl", KCompMaxDeadline).OnSuccess("kcp.rep", KCompReplace, "call"))
            .Subworkflow("call", empty, "kcp.child.in", KcpChildIn, "kcp.child.out", KcpChildOut, next: "done")
            .End("done");
        definition.Workflow("mixed-fork", 1, number)
            .Fork("split", "z-arm", "a-arm")
            .Step("z-arm", "kcp.z", ForkZ, "join")
            .Dispatch("a-arm", work, d => d.Request("kcp.id", KCompIdentity).Deadline("kcp.dl", KCompMaxDeadline).OnSuccess("kcp.rep", KCompReplace, "join"))
            .JoinAll("join", "done", "kcp.merge.mixed", Merge, "z-arm", "a-arm")
            .End("done");

        var fail = definition.Job("fail", 1, number, number).In(pool).Recovery(JobRecovery.Idempotent).Handler("kcp.fail.handler");
        definition.Workflow("compensable-then-child", 1, number)
            .Dispatch(
                "prep",
                work,
                d => d.Request("kcp.id", KCompIdentity).Deadline("kcp.dl", KCompMaxDeadline).OnSuccess("kcp.rep", KCompReplace, "call"),
                p => p.Compensate("undo-prep", "kcp.undo", KcpUndo))
            .Subworkflow("call", leaf, "kcp.child.in", KcpChildIn, "kcp.child.out", KcpChildOut, next: "done")
            .End("done");
        var failLeaf = definition.Workflow("fail-leaf", 1, number)
            .Dispatch("leaf-fail", fail, d => d.Request("kcp.id", KCompIdentity).Deadline("kcp.dl", KCompMaxDeadline).OnSuccess("kcp.rep", KCompReplace, "fail-done"))
            .End("fail-done");
        definition.Workflow("compensable-then-failing-child", 1, number)
            .Dispatch(
                "prep",
                work,
                d => d.Request("kcp.id", KCompIdentity).Deadline("kcp.dl", KCompMaxDeadline).OnSuccess("kcp.rep", KCompReplace, "call"),
                p => p.Compensate("undo-prep", "kcp.undo", KcpUndo))
            .Subworkflow("call", failLeaf, "kcp.child.in", KcpChildIn, "kcp.child.out", KcpChildOut, next: "done")
            .End("done");
        definition.Workflow("compensable-fork", 1, number)
            .Fork("split", "a-arm", "b-arm")
            .Dispatch(
                "a-arm",
                work,
                d => d.Request("kcp.id", KCompIdentity).Deadline("kcp.dl", KCompMaxDeadline).OnSuccess("kcp.rep", KCompReplace, "join"),
                p => p.Compensate("undo-a", "kcp.undo", KcpUndo))
            .Dispatch(
                "b-arm",
                work,
                d => d.Request("kcp.id", KCompIdentity).Deadline("kcp.dl", KCompMaxDeadline).OnSuccess("kcp.rep", KCompReplace, "join"),
                p => p.Compensate("undo-b", "kcp.undo", KcpUndo))
            .JoinAll("join", "boom", "kcp.merge.mixed", Merge, "a-arm", "b-arm")
            .Dispatch("boom", fail, d => d.Request("kcp.id", KCompIdentity).Deadline("kcp.dl", KCompMaxDeadline).OnSuccess("kcp.rep", KCompReplace, "done"))
            .End("done");
        definition.Workflow("set-parent", 1, number)
            .AwaitFirstChild("collect", leaf, 2, "kcp.select", KcpSelect, "kcp.fold", KcpFold, "done")
            .End("done");
        definition.Workflow("set-pair", 1, number)
            .AwaitFirstChild("collect", leaf, 2, "kcp.select.pair", KcpSelectPair, "kcp.fold", KcpFold, "done")
            .End("done");
        definition.Workflow("step-then-set", 1, number)
            .Dispatch("prep", work, d => d.Request("kcp.id", KCompIdentity).Deadline("kcp.dl", KCompMaxDeadline).OnSuccess("kcp.rep", KCompReplace, "collect"))
            .AwaitFirstChild("collect", leaf, 2, "kcp.select", KcpSelect, "kcp.fold", KcpFold, "done")
            .End("done");

        definition.Workflow("df-job", 1, number)
            .Dispatch("prep", work, d => d.Request("kcp.id", KCompIdentity).Deadline("kcp.dl", KCompMaxDeadline).OnSuccess("kdf.job", KCompReplace, "done"))
            .End("done");
        definition.Workflow("df-approval", 1, number)
            .Dispatch("prep", work, d => d.Request("kcp.id", KCompIdentity).Deadline("kcp.dl", KCompMaxDeadline).OnSuccess("kcp.rep", KCompReplace, "gate"))
            .Approval("gate", "orders.approve", "after", "done")
            .Step("after", "kdf.approval", KcpBump, "done")
            .End("done");
        definition.Workflow("df-signal", 1, number)
            .Dispatch("prep", work, d => d.Request("kcp.id", KCompIdentity).Deadline("kcp.dl", KCompMaxDeadline).OnSuccess("kcp.rep", KCompReplace, "gate"))
            .Signal("gate", "saga.resume", number, "kdf.signal", KcpSignal, signaled: "done")
            .End("done");
        definition.Workflow("df-timer", 1, number)
            .Dispatch("prep", work, d => d.Request("kcp.id", KCompIdentity).Deadline("kcp.dl", KCompMaxDeadline).OnSuccess("kcp.rep", KCompReplace, "nap"))
            .Sleep("nap", TimeSpan.FromMilliseconds(50), "after")
            .Step("after", "kdf.timer", KcpBump, "done")
            .End("done");
        definition.Workflow("df-child", 1, number)
            .Subworkflow("call", leaf, "kcp.child.in", KcpChildIn, "kdf.child", KcpChildOut, next: "done")
            .End("done");
        definition.Workflow("df-arm", 1, number)
            .Fork("split", "z-arm", "a-arm")
            .Step("z-arm", "kcp.z", ForkZ, "join")
            .Dispatch("a-arm", work, d => d.Request("kcp.id", KCompIdentity).Deadline("kcp.dl", KCompMaxDeadline).OnSuccess("kcp.rep", KCompReplace, "join"))
            .JoinAll("join", "done", "kdf.merge", Merge, "z-arm", "a-arm")
            .End("done");
        definition.Workflow("df-review-arm", 1, number)
            .Fork("split", "z-arm", "r-arm")
            .Step("z-arm", "kcp.z", ForkZ, "join")
            .Dispatch("r-arm", work, d => d.Request("kcp.id", KCompIdentity).Deadline("kcp.dl", KCompMaxDeadline).OnSuccess("kdf.arm.review", KCompReplace, "join"))
            .JoinAll("join", "done", "kcp.merge.mixed", Merge, "z-arm", "r-arm")
            .End("done");
        var restingFail = definition.Workflow("df-resting-child", 1, number)
            .Subworkflow("inner-call", leaf, "kdf.resting", KcpChildIn, "kcp.child.out", KcpChildOut, next: "child-done")
            .End("child-done");
        definition.Workflow("df-resting", 1, number)
            .Dispatch("prep", work, d => d.Request("kcp.id", KCompIdentity).Deadline("kcp.dl", KCompMaxDeadline).OnSuccess("kcp.rep", KCompReplace, "call"))
            .Subworkflow("call", restingFail, "kcp.child.in", KcpChildIn, "kcp.child.out", KcpChildOut, next: "done")
            .End("done");
        definition.Workflow("df-invalid", 1, number)
            .Dispatch(
                "prep",
                work,
                d => d.Request("kcp.id", KCompIdentity).Deadline("kcp.dl", KCompMaxDeadline).OnSuccess("kcp.rep", KCompReplace, "done"),
                p => p.Retry(3, TimeSpan.Zero))
            .End("done");

        AddFork(4);
        AddFork(8);
        AddFork(32);

        void AddFork(int width)
        {
            var name = width == 32 ? "wide-fork" : $"inline-fork-{width}";
            string[] wideArms = [.. Enumerable.Range(0, width).Select(static index => $"arm-{index:D2}")];
            var wide = definition.Workflow(name, 1, number).Fork("split", wideArms);
            foreach (string arm in wideArms)
            {
                wide.Dispatch(arm, work, d => d.Request("kcp.id", KCompIdentity).Deadline("kcp.dl", KCompMaxDeadline).OnSuccess("kcp.rep", KCompReplace, "join"));
            }

            wide.JoinAll("join", "done", "kcp.merge.sum", KcpSum, wideArms).End("done");
        }

        var compiled = ServiceCompiler.Compile(definition.Build());
        return compiled.Service ?? throw new InvalidOperationException(string.Join(Environment.NewLine, compiled.Diagnostics));
    }

    private static int KcpBump(int state) => state + 7;

    private static int KcpUndo(int state, CompensationContext context) => (state * 10) + 3;

    private static ChildSelection<int> KcpSelect(int history) => history switch
    {
        0 or 1 => new([new("A", 1)], ["A"]),
        _ => new([], [], true),
    };

    /// <summary>Starts two members and then completes while the other member is still owned, which the selection rules refuse.</summary>
    private static ChildSelection<int> KcpSelectPair(int history) => history == 0
        ? new([new("A", 1), new("B", 2)], ["A", "B"])
        : new([], [], true);

    private static int KcpFold(int acc, ChildCompletion<int> completion) => (acc * 10) + completion.State;

    private static int KcpChildIn(int state) => state + 1;

    private static int KcpChildOut(int parent, int child) => parent + (child * 1000);

    private static int KcpSignal(int state, int payload) => state + payload;

    private static int KcpSum(int seed, ImmutableArray<JoinedWorkflowArm<int>> arms) => seed + arms.Sum(static arm => arm.State);

    private static JsonElement InvokeCompositionProtocolBindings(
        BindingReference binding, ImmutableArray<JsonElement> args, WorkflowActivationContext context) =>
        binding.Id switch
        {
            "kcp.id" => args[0],
            "kcp.dl" => JsonSerializer.SerializeToElement(DateTimeOffset.UtcNow.AddMinutes(5)),
            "kcp.rep" => args[1],
            "kcp.bump" => Json(KcpBump(args[0].GetInt32())),
            "kcp.child.in" => Json(KcpChildIn(args[0].GetInt32())),
            "kcp.child.out" => Json(KcpChildOut(args[0].GetInt32(), args[1].GetInt32())),
            "kcp.sig" => Json(KcpSignal(args[0].GetInt32(), args[1].GetInt32())),
            "kcp.z" => Json(ForkZ(args[0].GetInt32())),
            "kcp.merge.mixed" => Json(Merge(args[0].GetInt32(), JoinedArms(args[1]))),
            "kcp.merge.sum" => Json(KcpSum(args[0].GetInt32(), JoinedArms(args[1]))),
            "kcp.undo" => Json(KcpUndo(args[0].GetInt32(), args[1].Deserialize<CompensationContext>(JsonSerializerOptions.Web) ?? throw new InvalidOperationException("Expected non-null value."))),
            "kcp.select" => JsonSerializer.SerializeToElement(KcpSelect(args[0].GetInt32())),
            "kcp.select.pair" => JsonSerializer.SerializeToElement(KcpSelectPair(args[0].GetInt32())),
            "kcp.fold" => Json(KcpFold(args[0].GetInt32(), args[1].Deserialize<ChildCompletion<int>>() ?? throw new InvalidOperationException("Expected non-null value."))),
            _ => throw new InvalidOperationException(binding.Id),
        };

    private static ImmutableArray<JoinedWorkflowArm<int>> JoinedArms(JsonElement arms) =>
    [
        .. arms.EnumerateArray().Select(static item => new JoinedWorkflowArm<int>(
            item.GetProperty("arm").GetString()!, item.GetProperty("outcome").GetString()!, item.GetProperty("state").GetInt32())),
    ];

    /// <summary>One embedded kernel host over the composition protocol service, with its own tenant, pool and schemas.</summary>
    private sealed class CompositionBench : IAsyncDisposable
    {
        private readonly CancellationTokenSource timeout = new(TimeSpan.FromSeconds(90));
        private readonly string connection;
        private readonly string prefix;
        private readonly IHost host;
        private readonly AsyncServiceScope scope;

        private CompositionBench(string connection, string prefix, NpgsqlDataSource source, IHost host)
        {
            this.connection = connection;
            this.prefix = prefix;
            this.Source = source;
            this.host = host;
            this.scope = host.Services.CreateAsyncScope();
        }

        public CancellationToken Token => this.timeout.Token;

        public NpgsqlDataSource Source { get; }

        public string Tenant => "tenant-" + this.prefix;

        public string Pool => "kcp-pool-" + this.prefix;

        public string Documents => this.prefix + "doc";

        public EmbeddedWorkflowKernelService Kernel => this.host.Services.GetRequiredService<EmbeddedWorkflowKernelService>();

        public IServiceProvider Services => this.scope.ServiceProvider;

        public static async Task<CompositionBench> StartAsync(
            WorkflowCoordinatorTests owner,
            Func<BindingReference, ImmutableArray<JsonElement>, WorkflowActivationContext, JsonElement>? bindings = null,
            string? applicationName = null,
            Func<IServiceProvider, int, JobAttemptContext, CancellationToken, ValueTask<int>>? work = null)
        {
            _ = owner;
            string connection = Environment.GetEnvironmentVariable(ConnectionVariable)!;
            string prefix = "kcp" + Guid.NewGuid().ToString("N")[..12];
            var source = BifrostNpgsqlDataSourceDefaults.CreatePooled(applicationName is null ? connection : connection + ";Application Name=" + applicationName);
            IHost host;
            try
            {
                host = BuildKernelCompositionHost(
                    source,
                    CompileCompositionProtocolService(),
                    prefix,
                    "tenant-" + prefix,
                    "kcp-pool-" + prefix,
                    useWorkflowKernel: true,
                    bindings ?? InvokeCompositionProtocolBindings,
                    [
                        ("work", work ?? (static (_, input, _, _) => ValueTask.FromResult(input + 1))),
                        ("fail", static (_, _, _, _) => throw new NonRetryableJobException("kcp-boom")),
                    ],
                    proveAllCompensableVisits: true);
            }
            catch
            {
                await source.DisposeAsync();
                throw;
            }

            var bench = new CompositionBench(connection, prefix, source, host);
            try
            {
                await EnsureWorkflowStorageAsync(host.Services, connection, bench.Token);
                await host.StartAsync(bench.Token);
                return bench;
            }
            catch
            {
                await bench.DisposeAsync();
                throw;
            }
        }

        public async Task<WorkflowStartResult<int>.Accepted> StartAsync(string workflow, int input, CancellationToken cancellationToken)
        {
            var runs = this.scope.ServiceProvider.GetRequiredService<IWorkflowRunClient>();
            var handle = new WorkflowHandle<int>(CompositionProtocolService, workflow, 1, Schema);
            return (WorkflowStartResult<int>.Accepted)await runs.StartAsync(handle, input, workflow + "-" + Guid.NewGuid().ToString("N")[..8], cancellationToken);
        }

        public async Task<int> FinalStateAsync(string runScope, CancellationToken cancellationToken)
        {
            await WaitForKernelRunStatusAsync(this.Source, this.Documents, this.Tenant, runScope, "Succeeded", cancellationToken);
            await using var cmd = this.Source.CreateCommand(
                """
                SELECT c.state_envelope::text
                FROM bifrost_server.workflow_run AS wr
                JOIN bifrost_server.workflow_checkpoint AS c ON c.run_id = wr.run_id AND c.revision = wr.revision
                WHERE wr.tenant = $1 AND wr.scope = $2
                """);
            PgParamBuilder.For(cmd.Parameters)
                .Text(this.Tenant)
                .Text(runScope);
            return int.Parse((string)(await cmd.ExecuteScalarAsync(cancellationToken))!, System.Globalization.CultureInfo.InvariantCulture);
        }

        public async Task<long> CountAsync(string sql, CancellationToken cancellationToken)
        {
            await using var cmd = this.Source.CreateCommand(sql);
            PgParamBuilder.For(cmd.Parameters).Text(this.Tenant);
            return (long)(await cmd.ExecuteScalarAsync(cancellationToken))!;
        }

        public async Task<string?> TextAsync(string sql, CancellationToken cancellationToken)
        {
            await using var cmd = this.Source.CreateCommand(sql);
            PgParamBuilder.For(cmd.Parameters).Text(this.Tenant);
            return await cmd.ExecuteScalarAsync(cancellationToken) as string;
        }

        public async Task<string> WaitForTextAsync(
            string description,
            string sql,
            Func<string?, bool> predicate,
            CancellationToken cancellationToken)
        {
            using var window = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
            window.CancelAfter(TimeSpan.FromSeconds(15));
            using var timer = new PeriodicTimer(TimeSpan.FromMilliseconds(15));
            while (true)
            {
                string? current = await this.TextAsync(sql, window.Token);
                if (predicate(current))
                {
                    return current ?? string.Empty;
                }

                if (!await timer.WaitForNextTickAsync(window.Token))
                {
                    throw new TimeoutException($"Timed out waiting for {description}.");
                }
            }
        }

        /// <summary>Gives the wait host of the pool and the identity of a run, for a plan that the test makes from a snapshot.</summary>
        public async Task<(EmbeddedWorkflowKernelStore.KernelWaitHost Host, WorkflowRunIdentity Identity)> WaitHostAsync(
            string workflow, string runScope, CancellationToken cancellationToken)
        {
            await using var cmd = this.Source.CreateCommand(
                "SELECT deployment_id, graph_digest, generation FROM bifrost_server.workflow_run WHERE tenant = $1 AND scope = $2");
            PgParamBuilder.For(cmd.Parameters)
                .Text(this.Tenant)
                .Text(runScope);
            await using var reader = await cmd.ExecuteReaderAsync(cancellationToken);
            await reader.ReadAsync(cancellationToken);
            var identity = new WorkflowRunIdentity(this.Tenant, runScope, reader.GetInt64(2), new VersionedKey(workflow, 1), reader.GetString(1))
            {
                ActivationId = reader.GetString(0),
            };
            if (!this.Kernel.TryGetPoolKernel(this.Pool, out var poolKernel))
            {
                throw new InvalidOperationException("The host runs no kernel for the pool of the test.");
            }

            return (this.Kernel.CreateWaitHost(poolKernel), identity);
        }

        public async ValueTask DisposeAsync()
        {
            try
            {
                await this.scope.DisposeAsync();
                await this.host.StopAsync(CancellationToken.None);
            }
            finally
            {
                this.host.Dispose();
                await this.Source.DisposeAsync();
                await DropMultiPoolRowsAndSchemasAsync(this.connection, this.prefix, [this.Pool]);
                this.timeout.Dispose();
            }
        }
    }

    /// <summary>
    /// Defect B-2. A child commits its outcome, and the host stops before the parent advances. A fresh host must still
    /// finish the parent, because the outcome of the child and the wake of the parent are one commit.
    /// </summary>
    /// <remarks>
    /// The test holds the rows of two parents, so no host can advance them, and lets their children end. It then reads
    /// the outcome on each link and the run-ready row of each parent, which the commit of the child wrote, and stops the
    /// host. Control: the run-ready row of the second parent is deleted, which is the state that the old second
    /// transaction left after a crash. That parent stays stranded on the fresh host, so the test can fail.
    /// </remarks>
    [Test]
    [RecoveryCase("AwaitingParticipants", CountHost.Embedded)]
    public async Task ChildOutcomeAndParentWakeSurviveAHostKilledBetweenThem()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(90));
        var ct = timeout.Token;
        var service = CompileKernelSubworkflowParityService();
        string baseConn = Environment.GetEnvironmentVariable(ConnectionVariable)!;
        string prefix = "kb2" + Guid.NewGuid().ToString("N")[..12];
        string tenant = "tenant-" + prefix;
        string poolName = "sub-pool-" + prefix;
        var gate = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
        var reached = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
        int atGate = 0;
        await using var source = BifrostNpgsqlDataSourceDefaults.CreatePooled(baseConn);
        IHost Build(bool gated) => BuildKernelCompositionHost(
            source,
            service,
            prefix,
            tenant,
            poolName,
            useWorkflowKernel: true,
            InvokeSubworkflowParityBindings,
            [
                ("parent-job", static (_, input, _, _) => ValueTask.FromResult(input + 5)),
                ("child-job", async (_, input, _, token) =>
                {
                    if (gated && input == 750)
                    {
                        if (Interlocked.Increment(ref atGate) == 2)
                        {
                            reached.TrySetResult(true);
                        }

                        await gate.Task.WaitAsync(token);
                    }

                    return input + 50;
                }),
            ],
            kernelLeaseDuration: TimeSpan.FromSeconds(2));
        try
        {
            string[] scopes;
            using (var first = Build(gated: true))
            {
                await EnsureWorkflowStorageAsync(first.Services, ct);
                await first.StartAsync(ct);
                await using var runScope = first.Services.CreateAsyncScope();
                var runs = runScope.ServiceProvider.GetRequiredService<IWorkflowRunClient>();
                var handle = new WorkflowHandle<int>("kernel-subworkflow-proof", "parent-flow", 1, Schema);
                var kept = (WorkflowStartResult<int>.Accepted)await runs.StartAsync(handle, 10, "b2-deliv-1", ct);
                var stranded = (WorkflowStartResult<int>.Accepted)await runs.StartAsync(handle, 10, "b2-deliv-2", ct);
                scopes = [kept.Receipt.Scope, stranded.Receipt.Scope];
                await reached.Task.WaitAsync(ct);

                await using var holderScope = await WorkflowConnectionScope.OpenAsync(source, ct);
                var holder = holderScope.Connection;
                await using var holdTx = await holder.BeginTransactionAsync(ct);
                await HandleProcessTextAsync(ct, tenant, scopes, holder, holdTx);

                gate.TrySetResult(true);
                await using var probeScope = await WorkflowConnectionScope.OpenAsync(source, ct);
                var probe = probeScope.Connection;
                await ProcessDeterministicLatchAsync(ct, tenant, probe);

                await ProcessTextArrayAsync(ct, tenant, poolName, scopes, probe);

                await ProcessFirstAsync(ct, first);

                await ProcessTextAsync(ct, tenant, scopes, probe);

                await holdTx.RollbackAsync(ct);
            }

            using var fresh = Build(gated: false);
            await fresh.StartAsync(ct);
            var kernel = fresh.Services.GetRequiredService<EmbeddedWorkflowKernelService>();
            await kernel.SweepPoolAsync(poolName, reclaimExpired: true, ct, checkTimedHorizon: true);
            await WaitForKernelRunStatusAsync(source, prefix + "doc", tenant, scopes[0], "Succeeded", ct);
            await kernel.SweepPoolAsync(poolName, reclaimExpired: true, ct, checkTimedHorizon: true);
            await using (var check = source.CreateCommand(
                "SELECT status FROM bifrost_server.workflow_run WHERE tenant = $1 AND scope = $2"))
            {
                PgParamBuilder.For(check.Parameters)
                    .Text(tenant)
                    .Text(scopes[1]);
                await Assert.That(await check.ExecuteScalarAsync(ct) as string).IsEqualTo("Waiting");
            }

            await fresh.StopAsync(ct);
        }
        finally
        {
            await DropMultiPoolRowsAndSchemasAsync(baseConn, prefix, [poolName]);
        }

        static async ValueTask ProcessFirstAsync(CancellationToken ct, IHost first)
        {
            try
            {
                await first.StopAsync(ct);
            }
            catch (PostgresException exception) when (exception.SqlState == "57P01")
            {
            }
        }

        static async ValueTask ProcessDeterministicLatchAsync(CancellationToken ct, string tenant, NpgsqlConnection? probe)
        {
            await Bifrost.Tests.Shared.DeterministicLatch.PollUntilAsync(
                async token =>
                {
                    await using var count = new NpgsqlCommand(
                        "SELECT count(*) FROM bifrost_server.workflow_run WHERE tenant = $1 AND scope LIKE 'bifrost-child:%' AND status = 'Succeeded'", probe);
                    PgParamBuilder.For(count.Parameters).Text(tenant);
                    return (long)(await count.ExecuteScalarAsync(token))! >= 2;
                },
                TimeSpan.FromMinutes(1),
                ct);
        }

        static async ValueTask ProcessTextAsync(CancellationToken ct, string tenant, string[] scopes, NpgsqlConnection probe)
        {
            await using (var lose = new NpgsqlCommand(
                "DELETE FROM bifrost_server.workflow_queue WHERE tenant = $1 AND scope = $2 AND queue_kind = 6", probe))
            {
                PgParamBuilder.For(lose.Parameters)
                    .Text(tenant)
                    .Text(scopes[1]);
                await Assert.That(await lose.ExecuteNonQueryAsync(ct)).IsEqualTo(1);
            }
        }

        static async ValueTask HandleProcessTextAsync(
            CancellationToken ct,
            string tenant,
            string[] scopes,
            NpgsqlConnection holder,
            NpgsqlTransaction holdTx)
        {
            await using (var hold = new NpgsqlCommand(
                "SELECT count(*) FROM (SELECT 1 FROM bifrost_server.workflow_run WHERE tenant = $1 AND scope = ANY($2) FOR UPDATE) AS held", holder, holdTx))
            {
                PgParamBuilder.For(hold.Parameters)
                    .Text(tenant)
                    .TextArray(scopes);
                await Assert.That(Convert.ToInt32(await hold.ExecuteScalarAsync(ct), System.Globalization.CultureInfo.InvariantCulture)).IsEqualTo(2);
            }
        }

        static async ValueTask ProcessTextArrayAsync(
            CancellationToken ct,
            string tenant,
            string poolName,
            string[] scopes,
            NpgsqlConnection probe)
        {
            await using (var facts = new NpgsqlCommand(
                """
                SELECT (SELECT count(*) FROM bifrost_server.workflow_child_link AS l
                        WHERE l.parent_tenant = $1 AND l.terminal_outcome = 'Completed' AND l.final_revision IS NOT NULL AND l.parent_pool = $3),
                       (SELECT count(*) FROM bifrost_server.workflow_queue AS q
                        WHERE q.tenant = $1 AND q.scope = ANY($2) AND q.queue_kind = 6 AND q.pool = $3),
                       (SELECT count(*) FROM bifrost_server.workflow_run AS wr
                        WHERE wr.tenant = $1 AND wr.scope = ANY($2) AND wr.status = 'Waiting' AND wr.current_node = 'call-child')
                """,
                probe))
            {
                PgParamBuilder.For(facts.Parameters)
                    .Text(tenant)
                    .TextArray(scopes)
                    .Text(poolName);
                await using var reader = await facts.ExecuteReaderAsync(ct);
                await reader.ReadAsync(ct);
                await Assert.That(reader.GetInt64(0)).IsEqualTo(2L);
                await Assert.That(reader.GetInt64(1)).IsEqualTo(2L);
                await Assert.That(reader.GetInt64(2)).IsEqualTo(2L);
            }
        }
    }
}
