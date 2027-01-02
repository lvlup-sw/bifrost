// =============================================================================
// <copyright file="BifrostServerTests.WaitProtocolCases.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Collections.Concurrent;
using System.Globalization;
using System.Net;
using System.Text.Json;
using Bifrost.Contracts.Generated;
using Bifrost.Postgres;
using Bifrost.Services;
using Bifrost.Services.Compilation;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Http;
using Microsoft.AspNetCore.Server.Kestrel.Core;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Npgsql;

namespace Bifrost.Server.Tests;

/// <summary>
/// The other cases of the server waits on the kernel protocol (task 3.7): the named signal wait of a node table, the
/// signal that is stored before its wait opens, refused and unknown signals, an approval that the worker cannot
/// evaluate, a decision that an older host saved, signal-with-start, a pause during a sleep, a restart from an
/// approval, a host that stops between the two commits of an unnamed wait, two decisions in a race, and the counts
/// of the kernel calls of each way through a wait.
/// </summary>
public sealed partial class BifrostServerTests
{
    private const string SignalFlow = "server-signal-flow";
    private const string SignalDeployment = "dep-wait-signals";
    private const string PaymentSignal = "payment.captured";

    /// <summary>
    /// A signal node of a node table opens a named visit with its deadline. A signal reads the snapshot through
    /// <c>deliver_signals_batch_v1</c> and commits through <c>apply_wait_inputs_v1</c>. The worker decides with no
    /// lock held. The deadline of a second run fires: the worker sees <c>SignalTimedOut</c> and the visit is
    /// <c>TimedOut</c>. The guard sees each commit.
    /// </summary>
    /// <returns>A task that completes when the test ends.</returns>
    [Test]
    public async Task NamedSignalWaitTakesOneIngressAndOneApplyWithNoLockAndItsDeadlineFires()
    {
        await using var db = await PrivateDatabase.CreateAsync(RequireWaitProtocolDatabase());
        var evaluated = new ConcurrentQueue<BindingEvaluateKindV1>();
        await using var workerApp = await StartWaitWorkerAsync(item =>
        {
            evaluated.Enqueue(item.EvaluateKind);
            return item.EvaluateKind switch
            {
                BindingEvaluateKindV1.WorkflowStart => WaitStep(item, "await-payment", new { stage = "asked" }),
                BindingEvaluateKindV1.SignalDelivered => WaitStep(item, null, new { stage = "paid" }),
                BindingEvaluateKindV1.SignalTimedOut => WaitStep(item, null, new { stage = "expired" }),
                _ => WaitRefusal(item),
            };
        });

        const string tenant = "tenant-named-signal";
        var log = new CommandLog();
        await using var server = await StartLoggedServerHostAsync(db.ConnectionString, workerApp.BaseUri, log);
        var runtime = server.App.Services.GetRequiredService<ServerWorkflowRuntime>();
        await runtime.InitializeAsync();
        runtime.RegisterPortableServiceJson(SignalDeployment, CompileServerSignalCatalog().PortableJson);
        await WaitVisitGuard.InstallAsync(db.ConnectionString);
        using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        var locked = new ConcurrentQueue<string>();
        runtime.BeforeWaitEvaluationProbe = async (evaluation, token) =>
        {
            if (await FindHeldRunLockAsync(db.ConnectionString, evaluation.Tenant, evaluation.WorkflowName, evaluation.Scope, token) is { } held)
            {
                locked.Enqueue($"{evaluation.Kind}: {held}");
            }
        };

        long registrations = log.Count("register_waits_batch_v1(");
        var started = await runtime.StartWorkflowAsync(tenant, StartOf(SignalFlow, "paid", SignalDeployment), deadline.Token);
        await Assert.That(started.Status).IsEqualTo(ServerWorkflowRunStatus.Waiting);
        await Assert.That(log.Count("register_waits_batch_v1(") - registrations).IsEqualTo(1L);
        var visit = await ReadSignalVisitAsync(db.ConnectionString, tenant, "paid");
        await Assert.That(visit.SignalName).IsEqualTo(PaymentSignal);
        await Assert.That(visit.TimeoutAt).IsNotNull();
        await Assert.That(visit.QueueKind).IsEqualTo((short)4);

        long ingresses = log.Count("deliver_signals_batch_v1(");
        long applies = log.Count("apply_wait_inputs_v1(");
        registrations = log.Count("register_waits_batch_v1(");
        var paid = await runtime.SignalWorkflowAsync(tenant, SignalFlow, 1, "paid", SignalOf(PaymentSignal, "pay-1"), deadline.Token);
        await Assert.That(paid.Status).IsEqualTo(ServerWorkflowRunStatus.Succeeded);
        await Assert.That(log.Count("deliver_signals_batch_v1(") - ingresses).IsEqualTo(1L);
        await Assert.That(log.Count("apply_wait_inputs_v1(") - applies).IsEqualTo(1L);
        await Assert.That(log.Count("register_waits_batch_v1(") - registrations).IsEqualTo(0L);
        await Assert.That(locked).IsEmpty();

        await runtime.StartWorkflowAsync(tenant, StartOf(SignalFlow, "expired", SignalDeployment), deadline.Token);
        var expiring = await ReadSignalVisitAsync(db.ConnectionString, tenant, "expired");
        await MakeVisitDueAsync(db.ConnectionString, tenant, "expired", expiring.CursorId);
        var expired = (await runtime.QueryWorkflowStateAsync(tenant, SignalFlow, 1, "expired", deadline.Token))!;
        while (expired.Status != ServerWorkflowRunStatus.Succeeded)
        {
            await runtime.DrainDueTimedWaitsAsync(deadline.Token);
            expired = (await runtime.QueryWorkflowStateAsync(tenant, SignalFlow, 1, "expired", deadline.Token))!;
        }

        await Assert.That(((JsonElement)expired.State.Payload!).GetProperty("stage").GetString()).IsEqualTo("expired");
        await Assert.That(evaluated).Contains(BindingEvaluateKindV1.SignalTimedOut);
        await Assert.That((await ReadSignalVisitAsync(db.ConnectionString, tenant, "expired")).Status).IsEqualTo("TimedOut");
        await Assert.That(locked).IsEmpty();
        await Assert.That(await WaitVisitGuard.CountWaitingRunsWithoutVisitAsync(db.ConnectionString)).IsEqualTo(0L);
    }

    /// <summary>
    /// A signal that arrives during a sleep is stored. When the sleep ends into the named signal wait, the function
    /// gives the stored signal back, and the host applies it: the worker sees the signal one time, the run moves once
    /// and the signal row is consumed one time.
    /// </summary>
    /// <returns>A task that completes when the test ends.</returns>
    [Test]
    public async Task SignalStoredBeforeItsNamedWaitIsAppliedWhenTheWaitOpens()
    {
        await using var db = await PrivateDatabase.CreateAsync(RequireWaitProtocolDatabase());
        int signalOffers = 0;
        await using var workerApp = await StartWaitWorkerAsync(item =>
        {
            if (item.EvaluateKind == BindingEvaluateKindV1.SignalDelivered)
            {
                Interlocked.Increment(ref signalOffers);
            }

            return item.EvaluateKind switch
            {
                BindingEvaluateKindV1.WorkflowStart => WaitStep(item, "nap", new { stage = "napping" }, sleepMs: 3_600_000),
                BindingEvaluateKindV1.SleepWake => WaitStep(item, "await-payment", new { stage = "asked" }),
                BindingEvaluateKindV1.SignalDelivered => WaitStep(item, null, new { stage = "paid" }),
                _ => WaitRefusal(item),
            };
        });

        const string tenant = "tenant-early-signal";
        const string scope = "early-1";
        await using var server = await StartServerHostAsync(db.ConnectionString, workerApp.BaseUri);
        var runtime = server.App.Services.GetRequiredService<ServerWorkflowRuntime>();
        await runtime.InitializeAsync();
        runtime.RegisterPortableServiceJson(SignalDeployment, CompileServerSignalCatalog().PortableJson);
        await WaitVisitGuard.InstallAsync(db.ConnectionString);
        using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(30));

        var sleeping = await runtime.StartWorkflowAsync(tenant, StartOf(SignalFlow, scope, SignalDeployment), deadline.Token);
        await Assert.That(sleeping.CurrentNode).IsEqualTo("nap");
        var stored = await runtime.SignalWorkflowAsync(tenant, SignalFlow, 1, scope, SignalOf(PaymentSignal, "early-pay"), deadline.Token);
        await Assert.That(stored.Revision).IsEqualTo(sleeping.Revision);
        await Assert.That(await CountSignalRowsAsync(db.ConnectionString, tenant, scope, "early-pay", consumed: false)).IsEqualTo(1L);
        await Assert.That(Volatile.Read(ref signalOffers)).IsEqualTo(0);

        await MakeSleepDueAsync(db.ConnectionString, tenant, scope);
        var settled = (await runtime.QueryWorkflowStateAsync(tenant, SignalFlow, 1, scope, deadline.Token))!;
        while (settled.Status != ServerWorkflowRunStatus.Succeeded)
        {
            await runtime.DrainDueTimedWaitsAsync(deadline.Token);
            settled = (await runtime.QueryWorkflowStateAsync(tenant, SignalFlow, 1, scope, deadline.Token))!;
        }

        await Assert.That(Volatile.Read(ref signalOffers)).IsEqualTo(1);
        await Assert.That(settled.Revision).IsEqualTo(sleeping.Revision + 2);
        await Assert.That(await CountSignalRowsAsync(db.ConnectionString, tenant, scope, "early-pay", consumed: true)).IsEqualTo(1L);
    }

    /// <summary>
    /// A signal that the worker refuses with <c>InvalidSignal</c> is consumed with disposition 1, and the run still
    /// waits. A signal that the worker does not take, with no code, stays stored, and a later signal of another name
    /// that the worker takes is applied. The broken control is a worker that refuses each signal with no code: then
    /// the bad signal stays stored too.
    /// </summary>
    /// <returns>A task that completes when the test ends.</returns>
    [Test]
    public async Task RefusedSignalIsDiscardedAndAnUntakenSignalDoesNotBlockAnotherName()
    {
        await using var db = await PrivateDatabase.CreateAsync(RequireWaitProtocolDatabase());
        bool refuseWithCode = true;
        await using var workerApp = await StartWaitWorkerAsync(item =>
        {
            if (item.EvaluateKind == BindingEvaluateKindV1.WorkflowStart)
            {
                return WaitStep(item, "await-any", new { stage = "started" });
            }

            if (item.EvaluateKind != BindingEvaluateKindV1.SignalDelivered)
            {
                return WaitRefusal(item);
            }

            return SignalNameOf(item) switch
            {
                "bad" when Volatile.Read(ref refuseWithCode) => new BindingEvaluateResultV1 { ItemId = item.ItemId, Succeeded = false, ErrorCode = "InvalidSignal" },
                "taken" => WaitStep(item, null, new { stage = "taken" }),
                _ => WaitRefusal(item),
            };
        });

        const string tenant = "tenant-refused-signal";
        const string workflow = "refused-signal-wf";
        await using var server = await StartServerHostAsync(db.ConnectionString, workerApp.BaseUri);
        var runtime = server.App.Services.GetRequiredService<ServerWorkflowRuntime>();
        await runtime.InitializeAsync();
        runtime.RegisterWorkflowRoute("default", new string('f', 64), workflow, 1);
        await WaitVisitGuard.InstallAsync(db.ConnectionString);
        using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(30));

        var started = await runtime.StartWorkflowAsync(tenant, StartOf(workflow, "run-1"), deadline.Token);
        var refused = await runtime.SignalWorkflowAsync(tenant, workflow, 1, "run-1", SignalOf("bad", "bad-1"), deadline.Token);
        await Assert.That(refused.Status).IsEqualTo(ServerWorkflowRunStatus.Waiting);
        await Assert.That(refused.Revision).IsEqualTo(started.Revision);
        await Assert.That(await ReadSignalDispositionAsync(db.ConnectionString, tenant, "run-1", "bad-1")).IsEqualTo("true/1");

        var untaken = await runtime.SignalWorkflowAsync(tenant, workflow, 1, "run-1", SignalOf("unknown", "unknown-1"), deadline.Token);
        await Assert.That(untaken.Status).IsEqualTo(ServerWorkflowRunStatus.Waiting);
        await Assert.That(await ReadSignalDispositionAsync(db.ConnectionString, tenant, "run-1", "unknown-1")).IsEqualTo("false/0");

        var taken = await runtime.SignalWorkflowAsync(tenant, workflow, 1, "run-1", SignalOf("taken", "taken-1"), deadline.Token);
        await Assert.That(taken.Status).IsEqualTo(ServerWorkflowRunStatus.Succeeded);
        await Assert.That(await ReadSignalDispositionAsync(db.ConnectionString, tenant, "run-1", "taken-1")).IsEqualTo("true/0");
        await Assert.That(await ReadSignalDispositionAsync(db.ConnectionString, tenant, "run-1", "unknown-1")).IsEqualTo("false/0");

        Volatile.Write(ref refuseWithCode, false);
        await runtime.StartWorkflowAsync(tenant, StartOf(workflow, "run-2"), deadline.Token);
        await runtime.SignalWorkflowAsync(tenant, workflow, 1, "run-2", SignalOf("bad", "bad-2"), deadline.Token);
        await Assert.That(await ReadSignalDispositionAsync(db.ConnectionString, tenant, "run-2", "bad-2")).IsEqualTo("false/0")
            .Because("a worker that gives no refusal code leaves the signal stored");
    }

    /// <summary>
    /// A worker that cannot evaluate a decision three times makes the decision fail with nothing stored: the approval
    /// is still pending and the run still waits. A later decision is applied. A worker that fails one time does not
    /// make the decision fail.
    /// </summary>
    /// <returns>A task that completes when the test ends.</returns>
    [Test]
    public async Task ApprovalThatTheWorkerCannotEvaluateStoresNothingAndALaterDecisionApplies()
    {
        await using var db = await PrivateDatabase.CreateAsync(RequireWaitProtocolDatabase());
        int failuresLeft = 3;
        int decisionCalls = 0;
        await using var workerApp = await StartWaitWorkerAsync(item =>
        {
            if (item.EvaluateKind == BindingEvaluateKindV1.WorkflowStart)
            {
                return WaitStep(item, "manager-approval", new { stage = "asked" });
            }

            if (item.EvaluateKind != BindingEvaluateKindV1.ApprovalDecided)
            {
                return WaitRefusal(item);
            }

            Interlocked.Increment(ref decisionCalls);
            return Interlocked.Decrement(ref failuresLeft) >= 0 ? WaitRefusal(item) : WaitStep(item, null, new { stage = "decided" });
        });

        const string tenant = "tenant-approval-failure";
        await using var server = await StartServerHostAsync(db.ConnectionString, workerApp.BaseUri);
        var runtime = server.App.Services.GetRequiredService<ServerWorkflowRuntime>();
        await runtime.InitializeAsync();
        runtime.RegisterPortableServiceJson("dep-wait-failures", CompileServerApprovalCatalog().PortableJson);
        await WaitVisitGuard.InstallAsync(db.ConnectionString);
        using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        var grants = new HashSet<string>(StringComparer.Ordinal) { "orders.approve" };

        var started = await runtime.StartWorkflowAsync(tenant, StartOf("server-approval-flow", "run-1", "dep-wait-failures"), deadline.Token);
        var approval = await ReadApprovalVisitAsync(db.ConnectionString, tenant, "run-1");
        await Assert.ThrowsAsync<InvalidOperationException>(async () =>
            await runtime.DecideServerApprovalAsync(approval.ApprovalId, Guid.CreateVersion7(), "manager-1", true, grants, deadline.Token));
        await Assert.That(Volatile.Read(ref decisionCalls)).IsEqualTo(3);
        await Assert.That((await ReadApprovalVisitAsync(db.ConnectionString, tenant, "run-1")).Status).IsEqualTo("Pending");
        var waiting = (await runtime.QueryWorkflowStateAsync(tenant, "server-approval-flow", 1, "run-1", deadline.Token))!;
        await Assert.That(waiting.Status).IsEqualTo(ServerWorkflowRunStatus.Waiting);
        await Assert.That(waiting.Revision).IsEqualTo(started.Revision);

        Volatile.Write(ref failuresLeft, 1);
        var decided = await runtime.DecideServerApprovalAsync(approval.ApprovalId, Guid.CreateVersion7(), "manager-1", false, grants, deadline.Token);
        await Assert.That(decided).IsNotNull();
        await Assert.That(decided!.Status).IsEqualTo("Rejected");
        await Assert.That(Volatile.Read(ref decisionCalls)).IsEqualTo(5);
        await Assert.That((await runtime.QueryWorkflowStateAsync(tenant, "server-approval-flow", 1, "run-1", deadline.Token))!.Status)
            .IsEqualTo(ServerWorkflowRunStatus.Succeeded);
    }

    /// <summary>
    /// A decision that an older host saved without the successor is continued by the run-ready row: the worker
    /// evaluates the saved outcome one time and the run advances with the saved decision. A new decision with the same
    /// outcome then returns the saved decision, and one with the other outcome returns the saved row.
    /// </summary>
    /// <returns>A task that completes when the test ends.</returns>
    [Test]
    public async Task DecisionThatAnOlderHostSavedIsContinuedByTheRunReadyRow()
    {
        await using var db = await PrivateDatabase.CreateAsync(RequireWaitProtocolDatabase());
        var outcomes = new ConcurrentQueue<string>();
        await using var workerApp = await StartWaitWorkerAsync(item =>
        {
            if (item.EvaluateKind == BindingEvaluateKindV1.WorkflowStart)
            {
                return WaitStep(item, "manager-approval", new { stage = "asked" });
            }

            if (item.EvaluateKind != BindingEvaluateKindV1.ApprovalDecided)
            {
                return WaitRefusal(item);
            }

            string outcome = JsonSerializer.SerializeToElement(item.Arguments[0], WireOptions).GetProperty("outcome").GetString()!;
            outcomes.Enqueue(outcome);
            return WaitStep(item, null, new { decisionOutcome = outcome });
        });

        const string tenant = "tenant-saved-decision";
        await using var server = await StartServerHostAsync(db.ConnectionString, workerApp.BaseUri);
        var runtime = server.App.Services.GetRequiredService<ServerWorkflowRuntime>();
        await runtime.InitializeAsync();
        runtime.RegisterPortableServiceJson("dep-wait-saved", CompileServerApprovalCatalog().PortableJson);
        using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        var grants = new HashSet<string>(StringComparer.Ordinal) { "orders.approve" };

        var started = await runtime.StartWorkflowAsync(tenant, StartOf("server-approval-flow", "run-1", "dep-wait-saved"), deadline.Token);
        var approval = await ReadApprovalVisitAsync(db.ConnectionString, tenant, "run-1");
        Guid savedDecision = Guid.CreateVersion7();
        await SaveDecisionAsAnOlderHostDidAsync(db.ConnectionString, tenant, "run-1", approval.ApprovalId, savedDecision);

        var advanced = (await runtime.QueryWorkflowStateAsync(tenant, "server-approval-flow", 1, "run-1", deadline.Token))!;
        while (advanced.Status != ServerWorkflowRunStatus.Succeeded)
        {
            await runtime.DrainDueTimedWaitsAsync(deadline.Token);
            advanced = (await runtime.QueryWorkflowStateAsync(tenant, "server-approval-flow", 1, "run-1", deadline.Token))!;
        }

        await Assert.That(outcomes.ToArray()).IsEquivalentTo(new[] { "Approved" });
        await Assert.That(advanced.Revision).IsEqualTo(started.Revision + 1);
        var kept = await ReadApprovalVisitAsync(db.ConnectionString, tenant, "run-1");
        await Assert.That(kept.Status).IsEqualTo("Approved");

        var same = await runtime.DecideServerApprovalAsync(approval.ApprovalId, Guid.CreateVersion7(), "manager-2", true, grants, deadline.Token);
        await Assert.That(same?.DecisionId).IsEqualTo(savedDecision);
        var other = await runtime.DecideServerApprovalAsync(approval.ApprovalId, Guid.CreateVersion7(), "manager-2", false, grants, deadline.Token);
        await Assert.That(other?.Status).IsEqualTo("Approved");
        await Assert.That(other?.DecisionId).IsEqualTo(savedDecision);
        await Assert.That(outcomes.Count).IsEqualTo(1);
    }

    /// <summary>
    /// A fresh host recovers signals, approvals, saved decisions and paused runs from the database.
    /// The fixture writes the older host's decisions between hosts so the first host cannot consume the wake.
    /// </summary>
    /// <remarks>
    /// The second saved decision loses its run-ready row and must stay waiting. A second paused run stays
    /// on hold across the restart and rejects its signal.
    /// </remarks>
    /// <returns>A task that completes when the test ends.</returns>
    [Test]
    [RecoveryCase("AwaitingInput", CountHost.Server)]
    [RecoveryCase("RegistrationInterrupted", CountHost.Server)]
    [RecoveryCase("OperatorHold", CountHost.Server)]
    public async Task AFreshServerHostFindsAndFinishesEachWaitThatItsStoppedHostLeft()
    {
        await using var db = await PrivateDatabase.CreateAsync(RequireWaitProtocolDatabase());
        await using var workerApp = await StartWaitWorkerAsync(item => item.EvaluateKind switch
        {
            BindingEvaluateKindV1.WorkflowStart when item.WorkflowName == "server-approval-flow" => WaitStep(item, "manager-approval", new { stage = "asked" }),
            BindingEvaluateKindV1.WorkflowStart => WaitStep(item, "await-payment", new { stage = "asked" }),
            BindingEvaluateKindV1.SignalDelivered => WaitStep(item, null, new { stage = "paid" }),
            BindingEvaluateKindV1.ApprovalDecided => WaitStep(
                item,
                null,
                new { decisionOutcome = JsonSerializer.SerializeToElement(item.Arguments[0], WireOptions).GetProperty("outcome").GetString() }),
            _ => WaitRefusal(item),
        });

        const string tenant = "tenant-restart-waits";
        const string approvals = "server-approval-flow";
        string[] savedScopes = ["saved", "saved-control"];
        var grants = new HashSet<string>(StringComparer.Ordinal) { "orders.approve" };
        using var deadline = new CancellationTokenSource(TestTiming.Deadline(TimeSpan.FromSeconds(60)));
        ApprovalVisitRow approval;
        await using (var first = await StartServerHostAsync(db.ConnectionString, workerApp.BaseUri))
        {
            var runtime = await ReadyWaitRuntimeAsync(first);
            await runtime.StartWorkflowAsync(tenant, StartOf(SignalFlow, "signal", SignalDeployment), deadline.Token);
            await runtime.StartWorkflowAsync(tenant, StartOf(approvals, "approval", "dep-restart-approvals"), deadline.Token);
            approval = await ReadApprovalVisitAsync(db.ConnectionString, tenant, "approval");
            foreach (string scope in savedScopes)
            {
                await runtime.StartWorkflowAsync(tenant, StartOf(approvals, scope, "dep-restart-approvals"), deadline.Token);
            }

            foreach (string scope in new[] { "paused", "paused-control" })
            {
                await runtime.StartWorkflowAsync(tenant, StartOf(SignalFlow, scope, SignalDeployment), deadline.Token);
                var paused = await runtime.PauseWorkflowAsync(tenant, SignalFlow, 1, scope, cancellationToken: deadline.Token);
                await Assert.That(paused.Status).IsEqualTo(ServerWorkflowRunStatus.Paused);
            }
        }

        foreach (string scope in savedScopes)
        {
            var visit = await ReadApprovalVisitAsync(db.ConnectionString, tenant, scope);
            await SaveDecisionAsAnOlderHostDidAsync(db.ConnectionString, tenant, scope, visit.ApprovalId, Guid.CreateVersion7());
        }

        await using (var connectionScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(db.ConnectionString))
        {
            var connection = connectionScope.Connection;
            await using var drop = new NpgsqlCommand(
                "DELETE FROM bifrost_server.workflow_queue WHERE tenant = $1 AND scope = 'saved-control' AND queue_kind = 6", connection);
            PgParamBuilder.For(drop.Parameters).Text(tenant);
            await Assert.That(await drop.ExecuteNonQueryAsync()).IsEqualTo(1);
        }

        await using var second = await StartServerHostAsync(db.ConnectionString, workerApp.BaseUri);
        var fresh = await ReadyWaitRuntimeAsync(second);
        var paid = await fresh.SignalWorkflowAsync(tenant, SignalFlow, 1, "signal", SignalOf(PaymentSignal, "restart-pay"), deadline.Token);
        await Assert.That(paid.Status).IsEqualTo(ServerWorkflowRunStatus.Succeeded);

        var decided = await fresh.DecideServerApprovalAsync(approval.ApprovalId, Guid.CreateVersion7(), "manager-1", true, grants, deadline.Token);
        await Assert.That(decided?.Status).IsEqualTo("Approved");
        await Assert.That((await fresh.QueryWorkflowStateAsync(tenant, approvals, 1, "approval", deadline.Token))!.Status).IsEqualTo(ServerWorkflowRunStatus.Succeeded);

        var saved = (await fresh.QueryWorkflowStateAsync(tenant, approvals, 1, "saved", deadline.Token))!;
        while (saved.Status != ServerWorkflowRunStatus.Succeeded)
        {
            await fresh.DrainDueTimedWaitsAsync(deadline.Token);
            saved = (await fresh.QueryWorkflowStateAsync(tenant, approvals, 1, "saved", deadline.Token))!;
        }

        await Assert.That(((JsonElement)saved.State.Payload!).GetProperty("decisionOutcome").GetString()).IsEqualTo("Approved");
        await fresh.DrainDueTimedWaitsAsync(deadline.Token);
        await Assert.That((await fresh.QueryWorkflowStateAsync(tenant, approvals, 1, "saved-control", deadline.Token))!.Status).IsEqualTo(ServerWorkflowRunStatus.Waiting);

        var resumed = await fresh.ResumeWorkflowAsync(tenant, SignalFlow, 1, "paused", cancellationToken: deadline.Token);
        await Assert.That(resumed.Status).IsEqualTo(ServerWorkflowRunStatus.Waiting);
        var resumedPaid = await fresh.SignalWorkflowAsync(tenant, SignalFlow, 1, "paused", SignalOf(PaymentSignal, "resumed-pay"), deadline.Token);
        await Assert.That(resumedPaid.Status).IsEqualTo(ServerWorkflowRunStatus.Succeeded);
        var held = await fresh.SignalWorkflowAsync(tenant, SignalFlow, 1, "paused-control", SignalOf(PaymentSignal, "held-pay"), deadline.Token);
        await Assert.That(held.Status).IsEqualTo(ServerWorkflowRunStatus.Paused);

        async Task<ServerWorkflowRuntime> ReadyWaitRuntimeAsync(RunningApp host)
        {
            var runtime = host.App.Services.GetRequiredService<ServerWorkflowRuntime>();
            await runtime.InitializeAsync();
            runtime.RegisterPortableServiceJson(SignalDeployment, CompileServerSignalCatalog().PortableJson);
            runtime.RegisterPortableServiceJson("dep-restart-approvals", CompileServerApprovalCatalog().PortableJson);
            return runtime;
        }
    }

    /// <summary>
    /// Signal-with-start sent twice with the same signal id starts one run, consumes the signal one time, and leaves one
    /// pending visit at the revision of the run. The unnamed visit of the first wait stays pending at its old revision,
    /// as the design of the unnamed wait states. The guard sees each commit.
    /// </summary>
    /// <returns>A task that completes when the test ends.</returns>
    [Test]
    public async Task SignalWithStartSentTwiceStartsOneRunAndConsumesTheSignalOnce()
    {
        await using var db = await PrivateDatabase.CreateAsync(RequireWaitProtocolDatabase());
        int signalOffers = 0;
        await using var workerApp = await StartWaitWorkerAsync(item =>
        {
            if (item.EvaluateKind == BindingEvaluateKindV1.SignalDelivered)
            {
                Interlocked.Increment(ref signalOffers);
                return WaitStep(item, "await-second", new { stage = "first-taken" });
            }

            return item.EvaluateKind == BindingEvaluateKindV1.WorkflowStart
                ? WaitStep(item, "await-first", new { stage = "started" })
                : WaitRefusal(item);
        });

        const string tenant = "tenant-signal-with-start";
        const string workflow = "signal-with-start-wf";
        await using var server = await StartServerHostAsync(db.ConnectionString, workerApp.BaseUri);
        var runtime = server.App.Services.GetRequiredService<ServerWorkflowRuntime>();
        await runtime.InitializeAsync();
        runtime.RegisterWorkflowRoute("default", new string('a', 64), workflow, 1);
        await WaitVisitGuard.InstallAsync(db.ConnectionString);
        using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        var request = new ServerWorkflowSignalWithStartRequest
        {
            WorkflowName = workflow,
            Scope = "run-1",
            InitialState = MakeStateEnvelope(JsonSerializer.SerializeToElement(new { stage = "new" }, WireOptions)),
            SignalName = "first",
            SignalDeduplicationId = "sws-1",
            SignalPayload = JsonSerializer.SerializeToElement(new { amount = 1 }, WireOptions),
        };

        var first = await runtime.SignalWithStartWorkflowAsync(tenant, request, deadline.Token);
        var second = await runtime.SignalWithStartWorkflowAsync(tenant, request, deadline.Token);

        await Assert.That(second.RunId).IsEqualTo(first.RunId);
        await Assert.That(second.CurrentNode).IsEqualTo("await-second");
        await Assert.That(second.Revision).IsEqualTo(first.Revision);
        await Assert.That(Volatile.Read(ref signalOffers)).IsEqualTo(1);
        await Assert.That(await CountSignalRowsAsync(db.ConnectionString, tenant, "run-1", "sws-1", consumed: true)).IsEqualTo(1L);
        await Assert.That(await CountRowsAsync(db.ConnectionString, "SELECT count(*) FROM bifrost_server.workflow_run WHERE tenant = $1", tenant)).IsEqualTo(1L);
        await Assert.That(await CountRowsAsync(
            db.ConnectionString,
            """
            SELECT count(*) FROM bifrost_server.workflow_signal_cursor AS c
            JOIN bifrost_server.workflow_run AS wr
              ON wr.tenant = c.tenant AND wr.workflow_name = c.workflow_name AND wr.scope = c.scope
             AND wr.generation = c.generation AND wr.revision = c.revision
            WHERE c.tenant = $1 AND c.status = 'Pending'
            """,
            tenant)).IsEqualTo(1L);
        await Assert.That(await WaitVisitGuard.CountWaitingRunsWithoutVisitAsync(db.ConnectionString)).IsEqualTo(0L);
    }

    /// <summary>
    /// A pause during a sleep and a resume on the same deployment keep the timer: its id and its deadline move to the
    /// new generation and revision, and the queue row is the sleep wake of that timer at that deadline.
    /// </summary>
    /// <returns>A task that completes when the test ends.</returns>
    [Test]
    public async Task PauseDuringASleepKeepsTheTimerAndItsDeadline()
    {
        await using var db = await PrivateDatabase.CreateAsync(RequireWaitProtocolDatabase());
        await using var workerApp = await StartWaitWorkerAsync(item => item.EvaluateKind switch
        {
            BindingEvaluateKindV1.WorkflowStart => WaitStep(item, "nap", new { stage = "napping" }, sleepMs: 3_600_000),
            BindingEvaluateKindV1.SleepWake => WaitStep(item, null, new { stage = "awake" }),
            _ => WaitRefusal(item),
        });

        const string tenant = "tenant-pause-sleep";
        const string workflow = "pause-sleep-wf";
        await using var server = await StartServerHostAsync(db.ConnectionString, workerApp.BaseUri);
        var runtime = server.App.Services.GetRequiredService<ServerWorkflowRuntime>();
        await runtime.InitializeAsync();
        runtime.RegisterWorkflowRoute("default", new string('b', 64), workflow, 1);
        await WaitVisitGuard.InstallAsync(db.ConnectionString);
        using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(30));

        await runtime.StartWorkflowAsync(tenant, StartOf(workflow, "run-1"), deadline.Token);
        var before = await ReadTimerVisitAsync(db.ConnectionString, tenant, "run-1");
        await runtime.PauseWorkflowAsync(tenant, workflow, 1, "run-1", cancellationToken: deadline.Token);
        var resumed = await runtime.ResumeWorkflowAsync(tenant, workflow, 1, "run-1", cancellationToken: deadline.Token);
        var after = await ReadTimerVisitAsync(db.ConnectionString, tenant, "run-1");

        await Assert.That(resumed.Status).IsEqualTo(ServerWorkflowRunStatus.Waiting);
        await Assert.That(after.TimerId).IsEqualTo(before.TimerId);
        await Assert.That(after.DueAt).IsEqualTo(before.DueAt);
        await Assert.That(after.Status).IsEqualTo("Pending");
        await Assert.That(after.Generation).IsEqualTo(resumed.Generation);
        await Assert.That(after.Revision).IsEqualTo(resumed.Revision);
        await Assert.That(after.QueueKind).IsEqualTo((short)2);
        await Assert.That(after.QueueVisit).IsEqualTo(before.TimerId);
        await Assert.That(after.QueueDue).IsEqualTo(before.DueAt);

        await MakeSleepDueAsync(db.ConnectionString, tenant, "run-1");
        var awake = (await runtime.QueryWorkflowStateAsync(tenant, workflow, 1, "run-1", deadline.Token))!;
        while (awake.Status != ServerWorkflowRunStatus.Succeeded)
        {
            await runtime.DrainDueTimedWaitsAsync(deadline.Token);
            awake = (await runtime.QueryWorkflowStateAsync(tenant, workflow, 1, "run-1", deadline.Token))!;
        }
    }

    /// <summary>
    /// A restart from an approval node closes the old approval as <c>Superseded</c>: a decision for its id finds
    /// nothing. The new approval visit at the new generation is decidable, and the decision ends the run.
    /// </summary>
    /// <returns>A task that completes when the test ends.</returns>
    [Test]
    public async Task RestartFromAnApprovalSupersedesTheOldVisitAndOpensADecidableOne()
    {
        await using var db = await PrivateDatabase.CreateAsync(RequireWaitProtocolDatabase());
        await using var workerApp = await StartWaitWorkerAsync(item => item.EvaluateKind switch
        {
            BindingEvaluateKindV1.WorkflowStart => WaitStep(item, "manager-approval", new { stage = "asked" }),
            BindingEvaluateKindV1.ApprovalDecided => WaitStep(item, null, new { stage = "decided" }),
            _ => WaitRefusal(item),
        });

        const string tenant = "tenant-restart-approval";
        await using var server = await StartServerHostAsync(db.ConnectionString, workerApp.BaseUri);
        var runtime = server.App.Services.GetRequiredService<ServerWorkflowRuntime>();
        await runtime.InitializeAsync();
        runtime.RegisterPortableServiceJson("dep-wait-restart", CompileServerApprovalCatalog().PortableJson);
        await WaitVisitGuard.InstallAsync(db.ConnectionString);
        using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        var grants = new HashSet<string>(StringComparer.Ordinal) { "orders.approve" };

        await runtime.StartWorkflowAsync(tenant, StartOf("server-approval-flow", "run-1", "dep-wait-restart"), deadline.Token);
        var old = await ReadApprovalVisitAsync(db.ConnectionString, tenant, "run-1");
        var restarted = await runtime.RestartWorkflowAsync(
            tenant, "server-approval-flow", 1, "run-1", new ServerWorkflowRestartRequest { FromNode = "manager-approval" }, deadline.Token);
        await Assert.That(restarted.Status).IsEqualTo(ServerWorkflowRunStatus.Waiting);
        await Assert.That(await ReadApprovalStatusAsync(db.ConnectionString, old.ApprovalId)).IsEqualTo("Superseded");
        await Assert.That(await runtime.DecideServerApprovalAsync(old.ApprovalId, Guid.CreateVersion7(), "manager-1", true, grants, deadline.Token)).IsNull();

        Guid fresh = await ReadPendingApprovalIdAsync(db.ConnectionString, tenant, "run-1", restarted.Generation);
        await Assert.That(fresh).IsNotEqualTo(old.ApprovalId);
        var decided = await runtime.DecideServerApprovalAsync(fresh, Guid.CreateVersion7(), "manager-1", true, grants, deadline.Token);
        await Assert.That(decided?.Status).IsEqualTo("Approved");
        await Assert.That((await runtime.QueryWorkflowStateAsync(tenant, "server-approval-flow", 1, "run-1", deadline.Token))!.Status)
            .IsEqualTo(ServerWorkflowRunStatus.Succeeded);
    }

    /// <summary>
    /// A host that stops after the second registration of an unnamed wait and before the apply loses nothing. The
    /// named visit that the host committed has a run-ready row, so a fresh host applies the stored signal one time from
    /// its sweep. The test commits that registration itself, with the arguments of the host, and then replaces the host.
    /// The broken control removes the run-ready row of a second run: the sweep of the fresh host then leaves its signal.
    /// </summary>
    /// <returns>A task that completes when the test ends.</returns>
    [Test]
    public async Task HostThatStopsBetweenTheSecondRegistrationAndTheApplyLosesNoSignal()
    {
        await using var db = await PrivateDatabase.CreateAsync(RequireWaitProtocolDatabase());
        bool accept = false;
        int accepted = 0;
        await using var workerApp = await StartWaitWorkerAsync(item =>
        {
            if (item.EvaluateKind == BindingEvaluateKindV1.WorkflowStart)
            {
                return WaitStep(item, "await-go", new { stage = "started" });
            }

            if (item.EvaluateKind == BindingEvaluateKindV1.SignalDelivered && Volatile.Read(ref accept))
            {
                Interlocked.Increment(ref accepted);
                return WaitStep(item, null, new { stage = "done" });
            }

            return WaitRefusal(item);
        });

        const string tenant = "tenant-stopped-host";
        const string workflow = "stopped-host-wf";
        const string scope = "run-1";
        await using (var first = await StartServerHostAsync(db.ConnectionString, workerApp.BaseUri))
        {
            var runtime = first.App.Services.GetRequiredService<ServerWorkflowRuntime>();
            await runtime.InitializeAsync();
            runtime.RegisterWorkflowRoute("default", new string('9', 64), workflow, 1);
            using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(30));
            await runtime.StartWorkflowAsync(tenant, StartOf(workflow, scope), deadline.Token);
            var stored = await runtime.SignalWorkflowAsync(tenant, workflow, 1, scope, SignalOf("go", "go-1"), deadline.Token);
            await Assert.That(stored.Status).IsEqualTo(ServerWorkflowRunStatus.Waiting);
            await Assert.That(await CountSignalRowsAsync(db.ConnectionString, tenant, scope, "go-1", consumed: false)).IsEqualTo(1L);
            await Assert.That(await RegisterNamedWaitAsTheHostDoesAsync(db.ConnectionString, tenant, workflow, scope, "go")).IsEqualTo("1/6");

            await runtime.StartWorkflowAsync(tenant, StartOf(workflow, "control"), deadline.Token);
            await runtime.SignalWorkflowAsync(tenant, workflow, 1, "control", SignalOf("go", "go-control"), deadline.Token);
            await Assert.That(await RegisterNamedWaitAsTheHostDoesAsync(db.ConnectionString, tenant, workflow, "control", "go")).IsEqualTo("1/6");
            await CountRowsAsync(db.ConnectionString, "WITH gone AS (DELETE FROM bifrost_server.workflow_queue WHERE scope = $1 RETURNING 1) SELECT count(*) FROM gone", "control");
        }

        Volatile.Write(ref accept, true);
        await using var second = await StartServerHostAsync(db.ConnectionString, workerApp.BaseUri);
        var fresh = second.App.Services.GetRequiredService<ServerWorkflowRuntime>();
        await fresh.InitializeAsync();
        fresh.RegisterWorkflowRoute("default", new string('9', 64), workflow, 1);
        using var drain = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        var settled = (await fresh.QueryWorkflowStateAsync(tenant, workflow, 1, scope, drain.Token))!;
        while (settled.Status != ServerWorkflowRunStatus.Succeeded)
        {
            await fresh.DrainDueTimedWaitsAsync(drain.Token);
            settled = (await fresh.QueryWorkflowStateAsync(tenant, workflow, 1, scope, drain.Token))!;
        }

        await Assert.That(Volatile.Read(ref accepted)).IsEqualTo(1);
        await Assert.That(await CountSignalRowsAsync(db.ConnectionString, tenant, scope, "go-1", consumed: true)).IsEqualTo(1L);

        await fresh.DrainDueTimedWaitsAsync(drain.Token);
        await Assert.That(await CountSignalRowsAsync(db.ConnectionString, tenant, "control", "go-control", consumed: false)).IsEqualTo(1L)
            .Because("with no run-ready row the sweep of the fresh host does not find the run");
        await Assert.That((await fresh.QueryWorkflowStateAsync(tenant, workflow, 1, "control", drain.Token))!.Status).IsEqualTo(ServerWorkflowRunStatus.Waiting);
        await Assert.That(Volatile.Read(ref accepted)).IsEqualTo(1);
    }

    /// <summary>
    /// Two decisions with different outcomes race for one approval. One is applied, the other gets the saved row or
    /// nothing, the database reports no deadlock, and the guard refuses no commit.
    /// </summary>
    /// <returns>A task that completes when the test ends.</returns>
    [Test]
    public async Task TwoDecisionsInARaceApplyOneAndRefuseTheOther()
    {
        await using var db = await PrivateDatabase.CreateAsync(RequireWaitProtocolDatabase());
        var evaluating = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        int arrivals = 0;
        await using var workerApp = await StartWaitWorkerAsync(async (item, ct) =>
        {
            if (item.EvaluateKind == BindingEvaluateKindV1.WorkflowStart)
            {
                return WaitStep(item, "manager-approval", new { stage = "asked" });
            }

            if (item.EvaluateKind == BindingEvaluateKindV1.ApprovalDecided)
            {
                if (Interlocked.Increment(ref arrivals) >= 2)
                {
                    evaluating.TrySetResult();
                }

                await evaluating.Task.WaitAsync(TimeSpan.FromSeconds(5), ct);
                string outcome = JsonSerializer.SerializeToElement(item.Arguments[0], WireOptions).GetProperty("outcome").GetString()!;
                return WaitStep(item, null, new { decisionOutcome = outcome });
            }

            return WaitRefusal(item);
        });

        const string tenant = "tenant-decision-race";
        await using var server = await StartServerHostAsync(db.ConnectionString, workerApp.BaseUri);
        var runtime = server.App.Services.GetRequiredService<ServerWorkflowRuntime>();
        await runtime.InitializeAsync();
        runtime.RegisterPortableServiceJson("dep-wait-race", CompileServerApprovalCatalog().PortableJson);
        await WaitVisitGuard.InstallAsync(db.ConnectionString);
        using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        var grants = new HashSet<string>(StringComparer.Ordinal) { "orders.approve" };

        await runtime.StartWorkflowAsync(tenant, StartOf("server-approval-flow", "run-1", "dep-wait-race"), deadline.Token);
        var approval = await ReadApprovalVisitAsync(db.ConnectionString, tenant, "run-1");
        Guid approveId = Guid.CreateVersion7();
        Guid rejectId = Guid.CreateVersion7();
        var decisions = await Task.WhenAll(
            runtime.DecideServerApprovalAsync(approval.ApprovalId, approveId, "manager-1", true, grants, deadline.Token).AsTask(),
            runtime.DecideServerApprovalAsync(approval.ApprovalId, rejectId, "manager-2", false, grants, deadline.Token).AsTask());
        await Assert.That(Volatile.Read(ref arrivals)).IsGreaterThanOrEqualTo(2);

        var stored = await ReadApprovalVisitAsync(db.ConnectionString, tenant, "run-1");
        await Assert.That(stored.Status is "Approved" or "Rejected").IsTrue();
        Guid winner = stored.Status == "Approved" ? approveId : rejectId;
        var won = stored.Status == "Approved" ? decisions[0] : decisions[1];
        await Assert.That(won).IsNotNull().Because("only the losing call can end without an approval");
        foreach (var decision in decisions)
        {
            if (decision is null)
            {
                continue;
            }

            await Assert.That(decision.Status).IsEqualTo(stored.Status);
            await Assert.That(decision.DecisionId).IsEqualTo(winner);
        }

        var run = (await runtime.QueryWorkflowStateAsync(tenant, "server-approval-flow", 1, "run-1", deadline.Token))!;
        await Assert.That(run.Status).IsEqualTo(ServerWorkflowRunStatus.Succeeded);
        await Assert.That(((JsonElement)run.State.Payload!).GetProperty("decisionOutcome").GetString()).IsEqualTo(stored.Status);
        await Assert.That(await CountRowsAsync(
            db.ConnectionString, "SELECT deadlocks FROM pg_stat_database WHERE datname = current_database() AND $1 <> ''", tenant)).IsEqualTo(0L);
    }

    /// <summary>
    /// The count gates of the server waits (DR-15, task 3.12). A start into a wait registers it one time. A signal for
    /// an unnamed wait takes one store, one registration under the real name and one apply. A sleep wake takes one apply.
    /// An approval takes two applies. The control is the counter itself: a code path with one call more fails the gate.
    /// </summary>
    /// <returns>A task that completes when the test ends.</returns>
    [Test]
    public async Task EachWayThroughAServerWaitSendsItsCountedKernelCalls()
    {
        await using var db = await PrivateDatabase.CreateAsync(RequireWaitProtocolDatabase());
        await using var workerApp = await StartWaitWorkerAsync(item => (item.WorkflowName, item.EvaluateKind) switch
        {
            ("count-wf", BindingEvaluateKindV1.WorkflowStart) => WaitStep(item, "await-go", new { stage = "started" }),
            ("count-wf", BindingEvaluateKindV1.SignalDelivered) => WaitStep(item, "nap", new { stage = "napping" }, sleepMs: 3_600_000),
            ("count-wf", BindingEvaluateKindV1.SleepWake) => WaitStep(item, null, new { stage = "awake" }),
            ("server-approval-flow", BindingEvaluateKindV1.WorkflowStart) => WaitStep(item, "manager-approval", new { stage = "asked" }),
            ("server-approval-flow", BindingEvaluateKindV1.ApprovalDecided) => WaitStep(item, null, new { stage = "decided" }),
            _ => WaitRefusal(item),
        });

        const string tenant = "tenant-wait-counts";
        var log = new CommandLog();
        await using var server = await StartLoggedServerHostAsync(db.ConnectionString, workerApp.BaseUri, log);
        var runtime = server.App.Services.GetRequiredService<ServerWorkflowRuntime>();
        await runtime.InitializeAsync();
        runtime.RegisterWorkflowRoute("default", new string('7', 64), "count-wf", 1);
        runtime.RegisterPortableServiceJson("dep-wait-counts", CompileServerApprovalCatalog().PortableJson);
        using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(30));

        await log.ExpectAsync(new() { ["register_waits_batch_v1("] = 1, ["apply_wait_inputs_v1("] = 0 }, async () =>
            await runtime.StartWorkflowAsync(tenant, StartOf("count-wf", "run-1"), deadline.Token));
        await log.ExpectAsync(new() { ["register_waits_batch_v1("] = 1, ["deliver_signals_batch_v1("] = 1, ["apply_wait_inputs_v1("] = 1 }, async () =>
            await runtime.SignalWorkflowAsync(tenant, "count-wf", 1, "run-1", SignalOf("go", "go-1"), deadline.Token));
        await log.ExpectAsync(new() { ["register_waits_batch_v1("] = 0, ["apply_wait_inputs_v1("] = 1 }, async () =>
        {
            await MakeSleepDueAsync(db.ConnectionString, tenant, "run-1");
            while ((await runtime.QueryWorkflowStateAsync(tenant, "count-wf", 1, "run-1", deadline.Token))!.Status != ServerWorkflowRunStatus.Succeeded)
            {
                await runtime.DrainDueTimedWaitsAsync(deadline.Token);
            }
        });

        await runtime.StartWorkflowAsync(tenant, StartOf("server-approval-flow", "run-2", "dep-wait-counts"), deadline.Token);
        var approval = await ReadApprovalVisitAsync(db.ConnectionString, tenant, "run-2");
        await log.ExpectAsync(new() { ["register_waits_batch_v1("] = 0, ["apply_wait_inputs_v1("] = 2 }, async () =>
            await runtime.DecideServerApprovalAsync(
                approval.ApprovalId, Guid.CreateVersion7(), "manager-1", true, new HashSet<string>(StringComparer.Ordinal) { "orders.approve" }, deadline.Token));

        await runtime.StartWorkflowAsync(tenant, StartOf("server-approval-flow", "run-3", "dep-wait-counts"), deadline.Token);
        var control = await ReadApprovalVisitAsync(db.ConnectionString, tenant, "run-3");
        var broken = await Assert.ThrowsAsync<InvalidOperationException>(async () =>
            await log.ExpectAsync(new() { ["apply_wait_inputs_v1("] = 1 }, async () =>
                await runtime.DecideServerApprovalAsync(
                    control.ApprovalId, Guid.CreateVersion7(), "manager-1", true, new HashSet<string>(StringComparer.Ordinal) { "orders.approve" }, deadline.Token)));
        await Assert.That(broken!.Message).Contains("apply_wait_inputs_v1( was called 2 times");
    }

    /// <summary>
    /// A signal whose successor is a step. With the kernel queue the step takes its lease in the commit of the signal;
    /// through the allocator only, the host takes back the continuation row and the allocator admits the step. In both
    /// cases the step runs one time, the run succeeds, no queue row and no slot remain, and the pool count is back at
    /// its start value.
    /// </summary>
    /// <param name="allocatorOnly">True to admit each step through the allocator only.</param>
    /// <returns>A task that completes when the test ends.</returns>
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task SignalWhoseSuccessorIsAStepRunsTheStepOnceAndReleasesItsPlace(bool allocatorOnly)
    {
        await using var db = await PrivateDatabase.CreateAsync(RequireWaitProtocolDatabase());
        int stepCalls = 0;
        await using var workerApp = await StartLoopbackHttp2AppAsync(endpoints =>
        {
            endpoints.MapPost("/bifrost/v1/bindings:evaluate", async (HttpContext http) =>
            {
                var batch = (await JsonSerializer.DeserializeAsync<BindingEvaluateBatchRequestV1>(http.Request.Body, WireOptions, http.RequestAborted))!;
                return Results.Json(
                    new BindingEvaluateBatchResponseV1
                    {
                        ProtocolVersion = "1.0",
                        Results = [.. batch.Items.Select(item => item.EvaluateKind switch
                        {
                            BindingEvaluateKindV1.WorkflowStart => WaitStep(item, "await-go", new { stage = "started" }),
                            BindingEvaluateKindV1.SignalDelivered => DispatchStep(item, "do-work"),
                            _ => WaitRefusal(item),
                        })],
                    },
                    WireOptions);
            });
            endpoints.MapPost("/bifrost/v1/steps:execute", async (HttpContext http) =>
            {
                Interlocked.Increment(ref stepCalls);
                var request = (await JsonSerializer.DeserializeAsync<StepExecuteRequestV1>(http.Request.Body, WireOptions, http.RequestAborted))!;
                http.Response.StatusCode = StatusCodes.Status200OK;
                http.Response.ContentType = "application/x-ndjson";
                JsonElement result = JsonSerializer.SerializeToElement(new { worked = true });
                await WriteNdjsonFrameAsync(http.Response, new StepCompletedFrameV1
                {
                    Outcome = StepAttemptOutcomeKindV1.Succeeded,
                    Result = result,
                    ResultSchemaId = "orders.work-result",
                    ResultDigest = ServerStepStore.ComputePrefixedSha256(result),
                    SpeculativeContinuation = new SpeculativeContinuationV1
                    {
                        ExpectedRunRevision = request.ContinuationContext!.ExpectedRunRevision,
                        NextState = MakeStateEnvelope(JsonSerializer.SerializeToElement(new { stage = "worked" }, WireOptions)),
                        NextNode = null,
                        LoopIterations = new Dictionary<string, int>(StringComparer.Ordinal),
                    },
                }, http.RequestAborted);
            });
        });

        const string tenant = "tenant-signal-step";
        const string workflow = "signal-step-wf";
        await using var server = await StartServerHostAsync(db.ConnectionString, workerApp.BaseUri);
        var runtime = server.App.Services.GetRequiredService<ServerWorkflowRuntime>();
        await runtime.InitializeAsync();
        runtime.RegisterWorkflowRoute("default", new string('5', 64), workflow, 1);
        runtime.AdmitThroughAllocatorOnly = allocatorOnly;
        await WaitVisitGuard.InstallAsync(db.ConnectionString);
        using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        const string places = """
            SELECT (SELECT count(*) FROM bifrost_server.workflow_slot WHERE tenant = $1)
                 + (SELECT COALESCE(sum(active_count), 0) FROM bifrost_allocation.pool)
            """;

        await runtime.StartWorkflowAsync(tenant, StartOf(workflow, "run-1"), deadline.Token);
        long placesBefore = await CountRowsAsync(db.ConnectionString, places, tenant);
        await runtime.SignalWorkflowAsync(tenant, workflow, 1, "run-1", SignalOf("go", "go-1"), deadline.Token);
        var settled = await runtime.AttachWorkflowAsync(tenant, workflow, 1, "run-1", deadline.Token);

        await Assert.That(settled?.Status).IsEqualTo(ServerWorkflowRunStatus.Succeeded);
        await Assert.That(Volatile.Read(ref stepCalls)).IsEqualTo(1);
        await Assert.That(await CountRowsAsync(db.ConnectionString, "SELECT count(*) FROM bifrost_server.workflow_queue WHERE tenant = $1", tenant)).IsEqualTo(0L);
        await Assert.That(await CountRowsAsync(db.ConnectionString, places, tenant)).IsEqualTo(placesBefore);
        await Assert.That(await CountSignalRowsAsync(db.ConnectionString, tenant, "run-1", "go-1", consumed: true)).IsEqualTo(1L);
    }

    private static BindingEvaluateResultV1 DispatchStep(BindingEvaluateItemV1 item, string node) =>
        new()
        {
            ItemId = item.ItemId,
            Succeeded = true,
            Continuation = new SpeculativeContinuationV1
            {
                ExpectedRunRevision = item.ExpectedRunRevision ?? 0,
                NextState = MakeStateEnvelope(JsonSerializer.SerializeToElement(new { stage = "dispatched" }, WireOptions)),
                NextNode = node,
                LoopIterations = new Dictionary<string, int>(StringComparer.Ordinal),
                NextDispatch = new StagedDispatchIntentV1
                {
                    JobName = "work",
                    JobVersion = 1,
                    Request = new { step = 1 },
                    RequestSchemaId = "orders.work",
                    OperationKey = "op-" + item.ItemId,
                    DeadlineUtc = DateTimeOffset.UtcNow.AddMinutes(5).ToString("O", System.Globalization.CultureInfo.InvariantCulture),
                },
            },
        };

    private static CompiledService CompileServerSignalCatalog()
    {
        var compilation = ServiceCompiler.Compile(new ServiceDefinition(
            ServiceKey: "server-signal-service",
            FormatVersion: ServiceCompiler.FormatVersion,
            Pools: [new PoolDefinition("default", PoolOrdering.FirstInFirstOut, 16, 16, 1, 16)],
            Jobs: [],
            Workflows:
            [
                new WorkflowDefinition(
                    new VersionedKey(SignalFlow, 1),
                    "orders.state",
                    "await-payment",
                    [
                        new NodeDefinition(
                            "await-payment",
                            NodeKind.Signal,
                            [
                                new EdgeDefinition(
                                    EdgeKind.Signaled,
                                    "signaled",
                                    "paid",
                                    new BindingReference("orders.on-paid", ["orders.state", "orders.payment"], "orders.state")),
                                new EdgeDefinition(EdgeKind.TimedOut, "timed-out", "expired"),
                            ],
                            Timeout: TimeSpan.FromMinutes(5))
                        {
                            Signal = new SignalDefinition(PaymentSignal, "orders.payment"),
                        },
                        new NodeDefinition("paid", NodeKind.End, []),
                        new NodeDefinition("expired", NodeKind.End, []),
                    ]),
            ],
            Schedules: [],
            RequiredCapabilities: [],
            RoleContracts: [],
            Imports: [])
        {
            NormalizationVersion = ServiceCompiler.CurrentNormalizationVersion,
        });
        if (!compilation.IsSuccess || compilation.Service is null)
        {
            throw new InvalidOperationException(
                "Failed to compile the test signal catalog: " + string.Join("; ", compilation.Diagnostics.Select(static d => d.Code + " " + d.Message)));
        }

        return compilation.Service;
    }

    private static async Task<LoggedHost> StartLoggedServerHostAsync(string connectionString, Uri workerBaseUri, ILoggerProvider log, int poolCapacity = 32, bool backgroundRecovery = true)
    {
        var builder = WebApplication.CreateSlimBuilder(new WebApplicationOptions { EnvironmentName = "Development" });
        builder.Logging.ClearProviders();
        builder.WebHost.ConfigureKestrel(kestrel => kestrel.Listen(IPAddress.Loopback, 0, listen => listen.Protocols = HttpProtocols.Http2));
        var loggers = LoggerFactory.Create(logging => logging.SetMinimumLevel(LogLevel.Trace).AddProvider(log));
        var sourceBuilder = BifrostNpgsqlDataSourceDefaults.CreateBuilder(connectionString);
        sourceBuilder.UseLoggerFactory(loggers);
        var source = BifrostNpgsqlDataSourceDefaults.BuildConfigured(sourceBuilder);
        builder.Services.AddBifrostServer(_ => source, opts =>
        {
            opts.UseInsecureDevelopmentDefaults();
            opts.DefaultHandlerBaseUri = workerBaseUri;
            opts.DefaultPoolCapacity = poolCapacity;
            opts.EnableBackgroundRecovery = backgroundRecovery;
            opts.AttachPollInterval = TimeSpan.FromMilliseconds(15);
        });

        var app = builder.Build();
        app.MapBifrostServer();
        await Bifrost.Tests.Shared.AsyncResourceStack.StartWebApplicationAsync(app);
        return new LoggedHost(app, source, loggers);
    }

    private static async Task<SignalVisitRow> ReadSignalVisitAsync(string connectionString, string tenant, string scope)
    {
        await using var connectionScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(connectionString);
        var connection = connectionScope.Connection;
        await using var command = new NpgsqlCommand(
            """
            SELECT c.cursor_id, c.signal_name, c.status, c.timeout_at, q.queue_kind
            FROM bifrost_server.workflow_signal_cursor AS c
            LEFT JOIN bifrost_server.workflow_queue AS q
              ON q.tenant = c.tenant AND q.workflow_name = c.workflow_name AND q.workflow_version = c.workflow_version AND q.scope = c.scope
            WHERE c.tenant = $1 AND c.scope = $2
            ORDER BY c.opened_at DESC
            LIMIT 1
            """,
            connection);
        PgParamBuilder.For(command.Parameters)
            .Text(tenant)
            .Text(scope);
        await using var reader = await command.ExecuteReaderAsync();
        if (!await reader.ReadAsync())
        {
            throw new InvalidOperationException($"The run '{scope}' has no signal visit.");
        }

        return new SignalVisitRow(
            reader.GetGuid(0),
            reader.GetString(1),
            reader.GetString(2),
            PgRowReader.Over(reader).IsNull(3) ? null : await reader.GetFieldValueAsync<DateTimeOffset>(3),
            PgRowReader.Over(reader).Int16OrNull(4));
    }

    private static async Task<TimerVisitRow> ReadTimerVisitAsync(string connectionString, string tenant, string scope)
    {
        await using var connectionScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(connectionString);
        var connection = connectionScope.Connection;
        await using var command = new NpgsqlCommand(
            """
            SELECT t.timer_id, t.status, t.generation, t.revision, t.due_at, q.queue_kind, q.invocation_id, q.not_before
            FROM bifrost_server.workflow_timer AS t
            LEFT JOIN bifrost_server.workflow_queue AS q
              ON q.tenant = t.tenant AND q.workflow_name = t.workflow_name AND q.workflow_version = t.workflow_version AND q.scope = t.scope
            WHERE t.tenant = $1 AND t.scope = $2 AND t.status = 'Pending'
            """,
            connection);
        PgParamBuilder.For(command.Parameters)
            .Text(tenant)
            .Text(scope);
        await using var reader = await command.ExecuteReaderAsync();
        if (!await reader.ReadAsync())
        {
            throw new InvalidOperationException($"The run '{scope}' has no pending timer.");
        }

        var row = new TimerVisitRow(
            reader.GetGuid(0),
            reader.GetString(1),
            reader.GetInt64(2),
            reader.GetInt32(3),
            await reader.GetFieldValueAsync<DateTimeOffset>(4),
            PgRowReader.Over(reader).Int16OrNull(5),
            PgRowReader.Over(reader).GuidOrNull(6),
            PgRowReader.Over(reader).IsNull(7) ? null : await reader.GetFieldValueAsync<DateTimeOffset>(7));
        if (await reader.ReadAsync())
        {
            throw new InvalidOperationException($"The run '{scope}' has more than one pending timer.");
        }

        return row;
    }

    private static async Task MakeSleepDueAsync(string connectionString, string tenant, string scope)
    {
        var sleep = await ReadTimerVisitAsync(connectionString, tenant, scope);
        await MakeVisitDueAsync(connectionString, tenant, scope, sleep.TimerId);
    }

    /// <summary>Makes one open sleep, approval deadline or signal deadline due with its queue row.</summary>
    private static async Task MakeVisitDueAsync(string connectionString, string tenant, string scope, Guid visitId)
    {
        await using var connectionScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(connectionString);
        if (await RunGatedFixtureWrite.MakeWaitsDueAsync(connectionScope.Connection, tenant, scope, visit: visitId) != 1)
        {
            throw new InvalidOperationException("The visit has no due row in the queue, so its sleep cannot end and its deadline cannot fire.");
        }
    }

    private static async Task<string> ReadSignalDispositionAsync(string connectionString, string tenant, string scope, string deliveryId)
    {
        await using var connectionScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(connectionString);
        var connection = connectionScope.Connection;
        await using var command = new NpgsqlCommand(
            "SELECT consumed || '/' || disposition FROM bifrost_server.workflow_signal WHERE tenant = $1 AND scope = $2 AND deduplication_id = $3",
            connection);
        PgParamBuilder.For(command.Parameters)
            .Text(tenant)
            .Text(scope)
            .Text(deliveryId);
        return (string?)await command.ExecuteScalarAsync() ?? "missing";
    }

    private static async Task<string> ReadApprovalStatusAsync(string connectionString, Guid approvalId)
    {
        await using var connectionScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(connectionString);
        var connection = connectionScope.Connection;
        await using var command = new NpgsqlCommand("SELECT status FROM bifrost_server.workflow_approval WHERE approval_id = $1", connection);
        PgParamBuilder.For(command.Parameters).Uuid(approvalId);
        return (string?)await command.ExecuteScalarAsync() ?? "missing";
    }

    private static async Task<Guid> ReadPendingApprovalIdAsync(string connectionString, string tenant, string scope, long generation)
    {
        await using var connectionScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(connectionString);
        var connection = connectionScope.Connection;
        await using var command = new NpgsqlCommand(
            "SELECT approval_id FROM bifrost_server.workflow_approval WHERE tenant = $1 AND scope = $2 AND generation = $3 AND status = 'Pending'",
            connection);
        PgParamBuilder.For(command.Parameters)
            .Text(tenant)
            .Text(scope)
            .BigInt(generation);
        return (Guid?)await command.ExecuteScalarAsync() ?? throw new InvalidOperationException("The restarted run has no pending approval.");
    }

    /// <summary>
    /// Task 3.10: forced interleavings of an operator verb and a kernel write on one run (defect B-11, DR-7). A holder
    /// session takes a row lock. The first write is seen blocked by the holder, then the second write is seen blocked by
    /// another session, both through <c>pg_blocking_pids</c>, and only then does the holder roll back. The verbs lock the
    /// generation row before the run row, as every kernel write does, so no case ends in a deadlock (SQLSTATE 40P01).
    /// The cases are a decision with a resume, a restart with a resume, a pause with a cross-pool step, and a pause with
    /// an apply that holds a reserved slot. The two controls run the verb with the order from before the fix (the run
    /// row, then the generation row) in the same interleaving, and PostgreSQL then ends one write with 40P01.
    /// </summary>
    /// <param name="interleaving">The case.</param>
    /// <returns>A task that completes when the test ends.</returns>
    [Test]
    [Arguments("decide with resume")]
    [Arguments("restart with resume")]
    [Arguments("restart with resume, verb from before the fix")]
    [Arguments("pause with a cross-pool step")]
    [Arguments("pause with a reserved-slot apply")]
    [Arguments("pause with a reserved-slot apply, verb from before the fix")]
    public async Task OperatorVerbAndKernelWriteMeetInOneLockOrder(string interleaving)
    {
        await using var db = await PrivateDatabase.CreateAsync(RequireWaitProtocolDatabase());
        await using var workerApp = await StartWaitWorkerAsync(item => item.EvaluateKind switch
        {
            BindingEvaluateKindV1.WorkflowStart => WaitStep(item, "manager-approval", new { stage = "asked" }),
            _ => WaitRefusal(item),
        });

        const string tenant = "tenant-lock-order";
        const string flow = "server-approval-flow";
        const string scope = "run-1";
        const string generationScope = "wf:" + flow + "@1:" + scope;
        await using var server = await StartServerHostAsync(db.ConnectionString, workerApp.BaseUri);
        var runtime = server.App.Services.GetRequiredService<ServerWorkflowRuntime>();
        await runtime.InitializeAsync();
        runtime.RegisterPortableServiceJson("dep-lock-order", CompileServerApprovalCatalog().PortableJson);
        using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(90));
        await runtime.StartWorkflowAsync(tenant, StartOf(flow, scope, "dep-lock-order"), deadline.Token);
        bool paused = interleaving.StartsWith("decide", StringComparison.Ordinal) || interleaving.StartsWith("restart", StringComparison.Ordinal);
        if (paused)
        {
            await runtime.PauseWorkflowAsync(tenant, flow, 1, scope, cancellationToken: deadline.Token);
        }

        var run = (await runtime.QueryWorkflowStateAsync(tenant, flow, 1, scope, deadline.Token))!;
        var approval = await ReadApprovalVisitAsync(db.ConnectionString, tenant, scope);
        string runLock = $"SELECT 1 FROM bifrost_server.workflow_run WHERE tenant = '{tenant}' AND scope = '{scope}' FOR NO KEY UPDATE";
        const string runHead = "SELECT run_id, deployment_id, graph_digest";
        const string generationLock = "FROM bifrost_allocation.generation AS g";
        const string EmptyJson = "{}";
        string decision = string.Create(CultureInfo.InvariantCulture, $"""
            SELECT COALESCE(string_agg(o_ord || ':' || o_code, ',' ORDER BY o_ord), '')
            FROM bifrost_server.apply_wait_inputs_v1('', 'lock-order-pool', ARRAY[0], ARRAY['{tenant}'], ARRAY['{flow}'], ARRAY[1], ARRAY['{scope}'],
                ARRAY[{run.Generation}]::bigint[], ARRAY[{run.Revision}], ARRAY[1::smallint], ARRAY['{approval.ApprovalId}'::uuid],
                ARRAY['{Guid.CreateVersion7()}'], ARRAY['Approved'], p_actor => ARRAY['amy'], p_grant_ord => ARRAY[0], p_grant => ARRAY['orders.approve'],
                p_next_status => ARRAY['Running'], p_next_node => ARRAY['after'], p_next_effect_scope => ARRAY['effect'],
                p_state => ARRAY['{EmptyJson}'], p_loops => ARRAY['{EmptyJson}'], p_staged => ARRAY['{EmptyJson}'],
                p_next_invocation => ARRAY[gen_random_uuid()], p_next_work => ARRAY[gen_random_uuid()], p_next_lease => ARRAY[gen_random_uuid()],
                p_reserved => ARRAY[true], p_next_pool => ARRAY['lock-order-pool'], p_workflow_capacity => 10, p_tenant_capacity => 10,
                p_pool_limit => 8, p_tenant_limit => 8, p_lease => interval '1 minute', p_wait => {(interleaving.StartsWith("pause", StringComparison.Ordinal) ? "true" : "false")})
            """);
        string crossPool = string.Create(CultureInfo.InvariantCulture, $"""
            SELECT COALESCE(string_agg(o_ord || ':' || o_code, ',' ORDER BY o_ord), '')
            FROM bifrost_server.hand_off_cross_pool_v1(
                ARRAY[0], ARRAY['{tenant}'], ARRAY['{flow}'], ARRAY[1], ARRAY['{scope}'], ARRAY[{run.Generation}]::bigint[], ARRAY[{run.Revision}],
                ARRAY[gen_random_uuid()], ARRAY[gen_random_uuid()], ARRAY['after'], ARRAY['{EmptyJson}'], ARRAY['{EmptyJson}'], ARRAY['eff'], ARRAY[''],
                ARRAY['lock-order-source'], ARRAY['lock-order-pool'], ARRAY[true], ARRAY[gen_random_uuid()], ARRAY[gen_random_uuid()],
                ARRAY[gen_random_uuid()], ARRAY[10], ARRAY[10], ARRAY[8], ARRAY[8], interval '1 minute', true, false)
            """);
        string verbFromBeforeTheFix = string.Create(CultureInfo.InvariantCulture, $"""
            SELECT 1 FROM bifrost_server.workflow_run /* verb from before the fix */
            WHERE tenant = '{tenant}' AND workflow_name = '{flow}' AND workflow_version = 1 AND scope = '{scope}' FOR UPDATE
            """);
        string raiseFromBeforeTheFix = string.Create(CultureInfo.InvariantCulture, $"""
            INSERT INTO bifrost_allocation.generation (tenant, scope, generation) VALUES ('{tenant}', '{generationScope}', {run.Generation + 1})
            ON CONFLICT (tenant, scope) DO UPDATE SET generation = GREATEST(bifrost_allocation.generation.generation + 1, EXCLUDED.generation)
            """);
        await ExecuteSqlAsync(db.ConnectionString, """
            INSERT INTO bifrost_allocation.pool (pool, workflow_capacity, workflow_tenant_capacity, virtual_policy)
            VALUES ('lock-order-pool', 10, 10, 'fifo:1') ON CONFLICT DO NOTHING
            """);

        Task<string> Sql(string sql, CancellationToken token) => ScalarTextAsync(db.ConnectionString, sql, token);
        async Task<string> OldVerb(CancellationToken token)
        {
            await using var connectionScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(db.ConnectionString, token);
            var connection = connectionScope.Connection;
            await using var transaction = await connection.BeginTransactionAsync(token);
            await using (var lockRun = new NpgsqlCommand(verbFromBeforeTheFix, connection, transaction))
            {
                await lockRun.ExecuteNonQueryAsync(token);
            }

            await using (var raise = new NpgsqlCommand(raiseFromBeforeTheFix, connection, transaction))
            {
                await raise.ExecuteNonQueryAsync(token);
            }

            await transaction.RollbackAsync(token);
            return "raised";
        }

        async Task<string> Resume(CancellationToken token) =>
            (await runtime.ResumeWorkflowAsync(tenant, flow, 1, scope, cancellationToken: token)).Status.ToString();
        async Task<string> Pause(CancellationToken token) =>
            (await runtime.PauseWorkflowAsync(tenant, flow, 1, scope, cancellationToken: token)).Status.ToString();
        async Task<string> Restart(CancellationToken token) =>
            (await runtime.RestartWorkflowAsync(tenant, flow, 1, scope, new ServerWorkflowRestartRequest { FromNode = "manager-approval" }, token)).Status.ToString();

        string poolLock = "SELECT 1 FROM bifrost_allocation.pool WHERE pool = 'lock-order-pool' FOR NO KEY UPDATE";
        string approvalLock = $"SELECT 1 FROM bifrost_server.workflow_approval WHERE approval_id = '{approval.ApprovalId}' FOR UPDATE";
        LockInterleavingCase Case(string holder, Func<CancellationToken, Task<string>> first, string firstStatement, Func<CancellationToken, Task<string>> second, string secondStatement) => new()
        {
            Name = "server " + interleaving,
            ConnectionString = db.ConnectionString,
            HolderSql = holder,
            First = first,
            FirstStatement = firstStatement,
            Second = second,
            SecondStatement = secondStatement,
        };

        LockInterleavingCase forced = interleaving switch
        {
            "decide with resume" => Case(approvalLock, token => Sql(decision, token), "apply_wait_inputs_v1", Resume, generationLock),
            "restart with resume" => Case(runLock, Restart, runHead, Resume, generationLock),
            "restart with resume, verb from before the fix" => Case(runLock, OldVerb, "verb from before the fix", Resume, runHead),
            "pause with a cross-pool step" => Case(poolLock, token => Sql(crossPool, token), "hand_off_cross_pool_v1", Pause, runHead),
            "pause with a reserved-slot apply" => Case(runLock, Pause, runHead, token => Sql(decision, token), "apply_wait_inputs_v1"),
            "pause with a reserved-slot apply, verb from before the fix" => Case(runLock, OldVerb, "verb from before the fix", token => Sql(decision, token), "apply_wait_inputs_v1"),
            _ => throw new ArgumentOutOfRangeException(nameof(interleaving), interleaving, null),
        };

        LockInterleavingResult result = await LockWaitHarness.InterleaveAsync(forced, deadline.Token);

        if (interleaving.EndsWith("from before the fix", StringComparison.Ordinal))
        {
            await Assert.That(result.Deadlocked).IsTrue().Because("the verb that locks the run row before the generation row makes a cycle with this write: " + result);
            return;
        }

        await Assert.That(result.Deadlocked).IsFalse().Because(result.ToString());
        await Assert.That(result.SecondBlockedBy).Contains(result.FirstProcessId).Because("the second write waits in line behind the first: " + result);
        var after = (await runtime.QueryWorkflowStateAsync(tenant, flow, 1, scope, deadline.Token))!;
        switch (interleaving)
        {
            case "decide with resume":
                await Assert.That(result.FirstFault).IsNull();
                await Assert.That(result.First).IsNotEqualTo("0:1").Because("a decision for a paused run is not applied");
                await Assert.That(result.SecondFault).IsNull();
                await Assert.That(after.Generation).IsEqualTo(run.Generation + 1);
                break;
            case "restart with resume":
                await Assert.That(result.FirstFault).IsNull();
                await Assert.That(result.SecondFault).IsTypeOf<WorkflowOperatorConflictException>();
                await Assert.That(after.Generation).IsEqualTo(run.Generation + 1);
                break;
            case "pause with a cross-pool step":
                await Assert.That(result.First).IsEqualTo("0:6").Because("the claim of the step is not the lease of the run");
                await Assert.That(result.Second).IsEqualTo(nameof(ServerWorkflowRunStatus.Paused));
                break;
            default:
                await Assert.That(result.First).IsEqualTo(nameof(ServerWorkflowRunStatus.Paused));
                await Assert.That(result.Second).IsEqualTo("0:11").Because("the pause raised the generation before the apply took the row");
                await Assert.That(after.Status).IsEqualTo(ServerWorkflowRunStatus.Paused);
                break;
        }
    }

    private static async Task ExecuteSqlAsync(string connectionString, string sql)
    {
        await using var connectionScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(connectionString);
        var connection = connectionScope.Connection;
        await using var command = new NpgsqlCommand(sql, connection);
        await command.ExecuteNonQueryAsync();
    }

    private static async Task<string> ScalarTextAsync(string connectionString, string sql, CancellationToken cancellationToken)
    {
        await using var connectionScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(connectionString, cancellationToken);
        var connection = connectionScope.Connection;
        await using var command = new NpgsqlCommand(sql, connection);
        return await command.ExecuteScalarAsync(cancellationToken) as string ?? string.Empty;
    }

    private static async Task<long> CountRowsAsync(string connectionString, string sql, string argument)
    {
        await using var connectionScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(connectionString);
        var connection = connectionScope.Connection;
        await using var command = new NpgsqlCommand(sql, connection);
        PgParamBuilder.For(command.Parameters).Text(argument);
        return Convert.ToInt64(await command.ExecuteScalarAsync(), System.Globalization.CultureInfo.InvariantCulture);
    }

    /// <summary>
    /// Writes the rows that a 4.1.0 host left for a decided approval: the approval holds the decision, and the run still
    /// waits at that approval. The deadline row of the approval becomes the run-ready row that is due now.
    /// </summary>
    private static async Task SaveDecisionAsAnOlderHostDidAsync(string connectionString, string tenant, string scope, Guid approvalId, Guid decisionId)
    {
        Action<PgParamBuilder> ofDecision = bind => bind.Uuid("approval", approvalId).Uuid("decision", decisionId);
        await using var connectionScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(connectionString);
        int moved = await RunGatedFixtureWrite.RunAsync(
            connectionScope.Connection,
            tenant,
            scope,
            [
                new(
                    RunGatedTable.Approval,
                    $"""
                    UPDATE bifrost_server.workflow_approval AS a
                    SET status = 'Approved', decision_id = @decision, actor = 'manager-1', decided_at = clock_timestamp()
                    FROM {RunGatedFixtureWrite.Held}
                    WHERE (a.tenant, a.workflow_name, a.workflow_version, a.scope) = (@tenant, held.workflow_name, held.workflow_version, held.scope)
                      AND a.approval_id = @approval AND a.status = 'Pending'
                    """,
                    ofDecision),
                new(
                    RunGatedTable.Queue,
                    $"""
                    UPDATE bifrost_server.workflow_queue AS q SET queue_kind = 6, not_before = @past
                    FROM {RunGatedFixtureWrite.Held}, bifrost_server.workflow_approval AS saved
                    WHERE (q.tenant, q.workflow_name, q.workflow_version, q.scope) = (@tenant, held.workflow_name, held.workflow_version, held.scope)
                      AND saved.approval_id = @approval AND saved.decision_id = @decision
                      AND q.invocation_id = saved.approval_id AND q.queue_kind = 5
                    """,
                    ofDecision),
            ]);
        if (moved != 1)
        {
            throw new InvalidOperationException("The test saved no decision, so it proves nothing.");
        }
    }

    /// <summary>
    /// Commits the second registration of an unnamed wait as the host does: the same node, state and loops at the
    /// revision of the run, with the name of the accepted signal and no claim.
    /// </summary>
    /// <returns>The result code and the queue kind of the run, as text.</returns>
    private static async Task<string> RegisterNamedWaitAsTheHostDoesAsync(string connectionString, string tenant, string workflow, string scope, string signalName)
    {
        await using var connectionScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(connectionString);
        var connection = connectionScope.Connection;
        await using var command = new NpgsqlCommand(
            """
            WITH run AS (
                SELECT wr.generation, wr.revision, wr.current_node, wr.run_id
                FROM bifrost_server.workflow_run AS wr
                WHERE wr.tenant = $1 AND wr.workflow_name = $2 AND wr.workflow_version = 1 AND wr.scope = $3
            ), cp AS (
                SELECT wc.state_envelope::text AS state, COALESCE(wc.loop_iterations::text, '{}') AS loops
                FROM bifrost_server.workflow_checkpoint AS wc, run
                WHERE wc.run_id = run.run_id
                ORDER BY wc.revision DESC
                LIMIT 1
            )
            SELECT r.o_code::text
            FROM run, cp, bifrost_server.register_waits_batch_v1('', ARRAY[0], ARRAY[$1], ARRAY[$2], ARRAY[1], ARRAY[$3],
                ARRAY[run.generation], ARRAY[run.revision], ARRAY[NULL::uuid], ARRAY[NULL::uuid],
                ARRAY[4::smallint], ARRAY[gen_random_uuid()], ARRAY[run.current_node], ARRAY[cp.state], ARRAY[cp.loops],
                ARRAY[''], ARRAY['default'], ARRAY[NULL::interval], ARRAY[NULL::timestamptz], ARRAY[NULL::uuid],
                ARRAY[$4], ARRAY[NULL::text], ARRAY[NULL::text], ARRAY[NULL::text], ARRAY[NULL::uuid], true, true) AS r
            """,
            connection);
        PgParamBuilder.For(command.Parameters)
            .Text(tenant)
            .Text(workflow)
            .Text(scope)
            .Text(signalName);
        string code = (string?)await command.ExecuteScalarAsync() ?? "none";
        await using var queue = new NpgsqlCommand(
            "SELECT queue_kind::text FROM bifrost_server.workflow_queue WHERE tenant = $1 AND workflow_name = $2 AND scope = $3",
            connection);
        PgParamBuilder.For(queue.Parameters)
            .Text(tenant)
            .Text(workflow)
            .Text(scope);
        return code + "/" + ((string?)await queue.ExecuteScalarAsync() ?? "none");
    }

    private sealed record SignalVisitRow(Guid CursorId, string SignalName, string Status, DateTimeOffset? TimeoutAt, short? QueueKind);

    private sealed record TimerVisitRow(
        Guid TimerId,
        string Status,
        long Generation,
        int Revision,
        DateTimeOffset DueAt,
        short? QueueKind,
        Guid? QueueVisit,
        DateTimeOffset? QueueDue);

    private sealed record LoggedHost(WebApplication App, NpgsqlDataSource Source, ILoggerFactory Loggers) : IAsyncDisposable
    {
        public async ValueTask DisposeAsync()
        {
            await Bifrost.Tests.Shared.AsyncResourceStack.StopWebApplicationAsync(this.App);
            await this.App.DisposeAsync();
            await this.Source.DisposeAsync();
            this.Loggers.Dispose();
        }
    }

    /// <summary>
    /// Records the text of each command that the data source of a server host completes, so a test counts the calls of
    /// one store function. Run the code path in <see cref="ExpectAsync"/>, which fails when a counted call is missing or
    /// added. Only one run of the test may be in a wait while it counts, because the text holds no run key.
    /// </summary>
    private sealed class CommandLog : ILoggerProvider
    {
        private readonly ConcurrentQueue<string> completed = new();

        public long Count(string fragment) => this.completed.Count(text => text.Contains(fragment, StringComparison.Ordinal));

        public async Task ExpectAsync(Dictionary<string, long> expected, Func<Task> work)
        {
            var before = expected.Keys.ToDictionary(static key => key, this.Count, StringComparer.Ordinal);
            await work();
            var wrong = expected
                .Where(pair => this.Count(pair.Key) - before[pair.Key] != pair.Value)
                .Select(pair => $"{pair.Key} was called {this.Count(pair.Key) - before[pair.Key]} times; the gate allows {pair.Value}")
                .ToList();
            if (wrong.Count > 0)
            {
                throw new InvalidOperationException(string.Join("; ", wrong));
            }
        }

        public ILogger CreateLogger(string categoryName) => new Recorder(this, categoryName == "Npgsql.Command");

        public void Dispose()
        {
        }

        private sealed class Recorder(CommandLog owner, bool commandCategory) : ILogger
        {
            public IDisposable? BeginScope<TState>(TState state)
                where TState : notnull => null;

            public bool IsEnabled(LogLevel logLevel) => commandCategory;

            public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter)
            {
                string text = formatter(state, exception);
                if (commandCategory && text.Contains("execution completed", StringComparison.Ordinal))
                {
                    owner.completed.Enqueue(text);
                }
            }
        }
    }
}
