// =============================================================================
// <copyright file="BifrostServerTests.WaitProtocol.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Collections.Concurrent;
using System.Text.Json;
using Bifrost.Contracts.Generated;
using Bifrost.Postgres;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Http;
using Microsoft.Extensions.DependencyInjection;
using Npgsql;

namespace Bifrost.Server.Tests;

/// <summary>
/// The waits of the server host on the kernel protocol (task 3.7). Each test proves one clause of the task, and each
/// has a broken control: the write or the state of the route that the task deleted must fail the same observation.
/// </summary>
public sealed partial class BifrostServerTests
{
    /// <summary>
    /// Clause 1. A guard in the database refuses, at commit, each server run that is <c>Waiting</c> with no pending
    /// visit at its generation and revision. The run enters a wait at a start, from a signal, from a timer, at a resume
    /// and at a restart, and each commit passes the guard. The control is the write of the deleted route: the status
    /// alone. The guard refuses it.
    /// </summary>
    /// <returns>A task that completes when the test ends.</returns>
    [Test]
    public async Task NoServerRunCommitsWaitingWithoutItsVisit()
    {
        await using var db = await PrivateDatabase.CreateAsync(RequireWaitProtocolDatabase());
        await using var workerApp = await StartWaitWorkerAsync(item => (item.EvaluateKind, item.CurrentNode) switch
        {
            (BindingEvaluateKindV1.WorkflowStart, _) => WaitStep(item, "await-order", new { stage = "started" }),
            (BindingEvaluateKindV1.SignalDelivered, "await-order") when SignalNameOf(item) == "order.placed" =>
                WaitStep(item, "cool-off", new { stage = "ordered" }, sleepMs: 0),
            (BindingEvaluateKindV1.SleepWake, "cool-off") => WaitStep(item, "await-payment", new { stage = "cooled" }),
            (BindingEvaluateKindV1.SignalDelivered, "await-payment") when SignalNameOf(item) == "payment.captured" =>
                WaitStep(item, null, new { stage = "paid" }),
            _ => WaitRefusal(item),
        });

        const string tenant = "tenant-wait-visit";
        const string workflow = "wait-visit-wf";
        const string scope = "order-1";
        await using var server = await StartServerHostAsync(db.ConnectionString, workerApp.BaseUri);
        var runtime = server.App.Services.GetRequiredService<ServerWorkflowRuntime>();
        await runtime.InitializeAsync();
        runtime.RegisterWorkflowRoute("default", new string('c', 64), workflow, 1);
        await WaitVisitGuard.InstallAsync(db.ConnectionString);
        using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(30));

        var started = await runtime.StartWorkflowAsync(tenant, StartOf(workflow, scope), deadline.Token);
        await Assert.That(started.Status).IsEqualTo(ServerWorkflowRunStatus.Waiting);
        await Assert.That(started.CurrentNode).IsEqualTo("await-order");
        await Assert.That(await WaitVisitGuard.CountWaitingRunsWithoutVisitAsync(db.ConnectionString)).IsEqualTo(0L);

        var ordered = await runtime.SignalWorkflowAsync(tenant, workflow, 1, scope, SignalOf("order.placed", "order-1"), deadline.Token);
        while (ordered.CurrentNode != "await-payment")
        {
            await runtime.DrainDueTimedWaitsAsync(deadline.Token);
            ordered = (await runtime.QueryWorkflowStateAsync(tenant, workflow, 1, scope, deadline.Token))!;
        }

        await Assert.That(ordered.Status).IsEqualTo(ServerWorkflowRunStatus.Waiting);
        await Assert.That(await WaitVisitGuard.CountWaitingRunsWithoutVisitAsync(db.ConnectionString)).IsEqualTo(0L);

        await runtime.PauseWorkflowAsync(tenant, workflow, 1, scope, cancellationToken: deadline.Token);
        var resumed = await runtime.ResumeWorkflowAsync(tenant, workflow, 1, scope, cancellationToken: deadline.Token);
        await Assert.That(resumed.Status).IsEqualTo(ServerWorkflowRunStatus.Waiting);
        await Assert.That(await WaitVisitGuard.CountWaitingRunsWithoutVisitAsync(db.ConnectionString)).IsEqualTo(0L);

        var restarted = await runtime.RestartWorkflowAsync(
            tenant, workflow, 1, scope, new ServerWorkflowRestartRequest { FromNode = "await-payment" }, deadline.Token);
        await Assert.That(restarted.Status).IsEqualTo(ServerWorkflowRunStatus.Waiting);
        await Assert.That(await WaitVisitGuard.CountWaitingRunsWithoutVisitAsync(db.ConnectionString)).IsEqualTo(0L);
        await Assert.That(await WaitVisitGuard.ReadCheckCountAsync(db.ConnectionString)).IsGreaterThanOrEqualTo(6L);

        var broken = await Assert.ThrowsAsync<PostgresException>(() => CommitWaitingWithoutVisitAsync(db.ConnectionString, tenant, scope));
        await Assert.That(broken!.SqlState).IsEqualTo(WaitVisitGuard.ViolationSqlState);
        await Assert.That((await runtime.QueryWorkflowStateAsync(tenant, workflow, 1, scope, deadline.Token))!.Revision).IsEqualTo(restarted.Revision);

        var paid = await runtime.SignalWorkflowAsync(tenant, workflow, 1, scope, SignalOf("payment.captured", "payment-1"), deadline.Token);
        await Assert.That(paid.Status).IsEqualTo(ServerWorkflowRunStatus.Succeeded);
    }

    /// <summary>
    /// Clause 2. An approval keeps its id, its pending status and its deadline across a pause and a resume. It is then
    /// decided, and the decision and the end of the run are one commit. The deadline of a second approval fires after
    /// its resume. The first control leaves the visit at the generation from before the pause, which is defect B-1: that
    /// approval is not decidable. The second control commits a decision alone, which is defect B-5: the guard refuses it.
    /// </summary>
    /// <returns>A task that completes when the test ends.</returns>
    [Test]
    public async Task ApprovalStaysDecidableAndItsDeadlineFiresAfterPauseAndResume()
    {
        await using var db = await PrivateDatabase.CreateAsync(RequireWaitProtocolDatabase());
        await using var workerApp = await StartWaitWorkerAsync(item => item.EvaluateKind switch
        {
            BindingEvaluateKindV1.WorkflowStart => WaitStep(item, "manager-approval", new { stage = "asked" }),
            BindingEvaluateKindV1.ApprovalDecided => WaitStep(
                item,
                null,
                new { decisionOutcome = JsonSerializer.SerializeToElement(item.Arguments[0], WireOptions).GetProperty("outcome").GetString() }),
            _ => WaitRefusal(item),
        });

        const string tenant = "tenant-wait-approval";
        const string workflow = "server-approval-flow";
        await using var server = await StartServerHostAsync(db.ConnectionString, workerApp.BaseUri);
        var runtime = server.App.Services.GetRequiredService<ServerWorkflowRuntime>();
        await runtime.InitializeAsync();
        runtime.RegisterPortableServiceJson("dep-wait-approvals", CompileServerApprovalCatalog().PortableJson);
        await WaitVisitGuard.InstallAsync(db.ConnectionString);
        using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        var grants = new HashSet<string>(StringComparer.Ordinal) { "orders.approve" };

        var decidedRun = await runtime.StartWorkflowAsync(tenant, StartOf(workflow, "decided", "dep-wait-approvals"), deadline.Token);
        await Assert.That(decidedRun.Status).IsEqualTo(ServerWorkflowRunStatus.Waiting);
        var opened = await ReadApprovalVisitAsync(db.ConnectionString, tenant, "decided");
        await runtime.PauseWorkflowAsync(tenant, workflow, 1, "decided", cancellationToken: deadline.Token);
        var resumed = await runtime.ResumeWorkflowAsync(tenant, workflow, 1, "decided", cancellationToken: deadline.Token);
        var kept = await ReadApprovalVisitAsync(db.ConnectionString, tenant, "decided");
        await Assert.That(kept.ApprovalId).IsEqualTo(opened.ApprovalId);
        await Assert.That(kept.Status).IsEqualTo("Pending");
        await Assert.That(kept.Generation).IsEqualTo(resumed.Generation);
        await Assert.That(kept.Revision).IsEqualTo(resumed.Revision);
        await Assert.That(kept.TimeoutAt).IsEqualTo(opened.TimeoutAt);
        await Assert.That(kept.QueueKind).IsEqualTo((short)5);
        await Assert.That(kept.QueueVisit).IsEqualTo(opened.ApprovalId);
        await Assert.That(kept.QueueDue).IsEqualTo(opened.TimeoutAt);

        var decision = await runtime.DecideServerApprovalAsync(opened.ApprovalId, Guid.CreateVersion7(), "manager-1", true, grants, deadline.Token);
        await Assert.That(decision).IsNotNull();
        await Assert.That(decision!.Status).IsEqualTo("Approved");
        var approved = (await runtime.QueryWorkflowStateAsync(tenant, workflow, 1, "decided", deadline.Token))!;
        await Assert.That(approved.Status).IsEqualTo(ServerWorkflowRunStatus.Succeeded);
        await Assert.That(((JsonElement)approved.State.Payload!).GetProperty("decisionOutcome").GetString()).IsEqualTo("Approved");

        await runtime.StartWorkflowAsync(tenant, StartOf(workflow, "expired", "dep-wait-approvals"), deadline.Token);
        var expiring = await ReadApprovalVisitAsync(db.ConnectionString, tenant, "expired");
        await runtime.PauseWorkflowAsync(tenant, workflow, 1, "expired", cancellationToken: deadline.Token);
        await runtime.ResumeWorkflowAsync(tenant, workflow, 1, "expired", cancellationToken: deadline.Token);
        var waiting = await ReadApprovalVisitAsync(db.ConnectionString, tenant, "expired");
        await Assert.That(waiting.QueueVisit).IsEqualTo(expiring.ApprovalId);
        await Assert.That(waiting.QueueDue).IsEqualTo(expiring.TimeoutAt);
        await MakeApprovalDeadlineDueAsync(db.ConnectionString, expiring.ApprovalId);
        var timedOut = (await runtime.QueryWorkflowStateAsync(tenant, workflow, 1, "expired", deadline.Token))!;
        while (timedOut.Status != ServerWorkflowRunStatus.Succeeded)
        {
            await runtime.DrainDueTimedWaitsAsync(deadline.Token);
            timedOut = (await runtime.QueryWorkflowStateAsync(tenant, workflow, 1, "expired", deadline.Token))!;
        }

        await Assert.That(((JsonElement)timedOut.State.Payload!).GetProperty("decisionOutcome").GetString()).IsEqualTo("TimedOut");
        await Assert.That((await ReadApprovalVisitAsync(db.ConnectionString, tenant, "expired")).Status).IsEqualTo("TimedOut");

        await runtime.StartWorkflowAsync(tenant, StartOf(workflow, "stranded", "dep-wait-approvals"), deadline.Token);
        var stranded = await ReadApprovalVisitAsync(db.ConnectionString, tenant, "stranded");
        await runtime.PauseWorkflowAsync(tenant, workflow, 1, "stranded", cancellationToken: deadline.Token);
        await LeaveApprovalAtTheGenerationBeforeThePauseAsync(db.ConnectionString, stranded.ApprovalId);
        await runtime.ResumeWorkflowAsync(tenant, workflow, 1, "stranded", cancellationToken: deadline.Token);
        var lost = await runtime.DecideServerApprovalAsync(stranded.ApprovalId, Guid.CreateVersion7(), "manager-1", true, grants, deadline.Token);
        await Assert.That(lost).IsNull();

        var alone = await Assert.ThrowsAsync<PostgresException>(() => CommitDecisionWithoutAdvanceAsync(db.ConnectionString, tenant, "stranded"));
        await Assert.That(alone!.SqlState).IsEqualTo(WaitVisitGuard.DecisionViolationSqlState);
    }

    /// <summary>
    /// Clause 3. A signal that the run consumed is sent again after a pause and a resume, at the new generation. The
    /// kernel answers that it is a duplicate: the worker is not asked again and the run does not move. The same id
    /// with other content is refused. The control removes the receipt of the signal, as a store with one receipt for
    /// each generation would lose it: then the worker is asked again.
    /// </summary>
    /// <returns>A task that completes when the test ends.</returns>
    [Test]
    public async Task RepeatedSignalIdStaysADuplicateAfterResume()
    {
        await using var db = await PrivateDatabase.CreateAsync(RequireWaitProtocolDatabase());
        int firstOffers = 0;
        await using var workerApp = await StartWaitWorkerAsync(item =>
        {
            if (item.EvaluateKind == BindingEvaluateKindV1.WorkflowStart)
            {
                return WaitStep(item, "await-first", new { stage = "started" });
            }

            if (item.EvaluateKind != BindingEvaluateKindV1.SignalDelivered)
            {
                return WaitRefusal(item);
            }

            string name = SignalNameOf(item);
            if (name == "first")
            {
                Interlocked.Increment(ref firstOffers);
            }

            return (item.CurrentNode, name) switch
            {
                ("await-first", "first") => WaitStep(item, "await-second", new { stage = "first-taken" }),
                ("await-second", "second") => WaitStep(item, null, new { stage = "second-taken" }),
                _ => WaitRefusal(item),
            };
        });

        const string tenant = "tenant-wait-duplicate";
        const string workflow = "wait-duplicate-wf";
        const string scope = "run-1";
        await using var server = await StartServerHostAsync(db.ConnectionString, workerApp.BaseUri);
        var runtime = server.App.Services.GetRequiredService<ServerWorkflowRuntime>();
        await runtime.InitializeAsync();
        runtime.RegisterWorkflowRoute("default", new string('d', 64), workflow, 1);
        await WaitVisitGuard.InstallAsync(db.ConnectionString);
        using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(30));

        await runtime.StartWorkflowAsync(tenant, StartOf(workflow, scope), deadline.Token);
        var taken = await runtime.SignalWorkflowAsync(tenant, workflow, 1, scope, SignalOf("first", "sig-first"), deadline.Token);
        await Assert.That(taken.CurrentNode).IsEqualTo("await-second");
        await Assert.That(Volatile.Read(ref firstOffers)).IsEqualTo(1);

        await runtime.PauseWorkflowAsync(tenant, workflow, 1, scope, cancellationToken: deadline.Token);
        var resumed = await runtime.ResumeWorkflowAsync(tenant, workflow, 1, scope, cancellationToken: deadline.Token);
        await Assert.That(resumed.Generation).IsEqualTo(taken.Generation + 2);

        var repeated = await runtime.SignalWorkflowAsync(tenant, workflow, 1, scope, SignalOf("first", "sig-first"), deadline.Token);
        await Assert.That(repeated.Revision).IsEqualTo(resumed.Revision);
        await Assert.That(repeated.Generation).IsEqualTo(resumed.Generation);
        await Assert.That(repeated.CurrentNode).IsEqualTo("await-second");
        await Assert.That(Volatile.Read(ref firstOffers)).IsEqualTo(1);
        await Assert.That(await CountSignalRowsAsync(db.ConnectionString, tenant, scope, "sig-first", consumed: true)).IsEqualTo(1L);
        await Assert.ThrowsAsync<InvalidOperationException>(async () =>
            await runtime.SignalWorkflowAsync(tenant, workflow, 1, scope, SignalOf("first", "sig-first", amount: 2), deadline.Token));
        await Assert.That(Volatile.Read(ref firstOffers)).IsEqualTo(1);

        await ForgetSignalReceiptAsync(db.ConnectionString, tenant, scope, "sig-first");
        await runtime.SignalWorkflowAsync(tenant, workflow, 1, scope, SignalOf("first", "sig-first"), deadline.Token);
        await Assert.That(Volatile.Read(ref firstOffers)).IsGreaterThan(1);

        var finished = await runtime.SignalWorkflowAsync(tenant, workflow, 1, scope, SignalOf("second", "sig-second"), deadline.Token);
        await Assert.That(finished.Status).IsEqualTo(ServerWorkflowRunStatus.Succeeded);
    }

    /// <summary>
    /// Clause 4. Immediately before each legacy evaluation of a signal, a timer and an approval, a second session takes
    /// the rows of the run with <c>FOR UPDATE NOWAIT</c> and finds no session that is idle in a transaction. It succeeds
    /// each time, so the host holds no lock while the worker decides. The control holds the run row as the deleted route
    /// did, and the same probe reports the lock.
    /// </summary>
    /// <returns>A task that completes when the test ends.</returns>
    [Test]
    public async Task LegacyEvaluationOfAWaitInputRunsWithNoLockHeld()
    {
        await using var db = await PrivateDatabase.CreateAsync(RequireWaitProtocolDatabase());
        await using var workerApp = await StartWaitWorkerAsync(item => (item.WorkflowName, item.EvaluateKind) switch
        {
            ("lock-free-wf", BindingEvaluateKindV1.WorkflowStart) => WaitStep(item, "await-go", new { stage = "started" }),
            ("lock-free-wf", BindingEvaluateKindV1.SignalDelivered) => WaitStep(item, "nap", new { stage = "napping" }, sleepMs: 0),
            ("lock-free-wf", BindingEvaluateKindV1.SleepWake) => WaitStep(item, null, new { stage = "awake" }),
            ("server-approval-flow", BindingEvaluateKindV1.WorkflowStart) => WaitStep(item, "manager-approval", new { stage = "asked" }),
            ("server-approval-flow", BindingEvaluateKindV1.ApprovalDecided) => WaitStep(item, null, new { stage = "decided" }),
            _ => WaitRefusal(item),
        });

        const string tenant = "tenant-wait-locks";
        await using var server = await StartServerHostAsync(db.ConnectionString, workerApp.BaseUri);
        var runtime = server.App.Services.GetRequiredService<ServerWorkflowRuntime>();
        await runtime.InitializeAsync();
        runtime.RegisterWorkflowRoute("default", new string('e', 64), "lock-free-wf", 1);
        runtime.RegisterPortableServiceJson("dep-wait-locks", CompileServerApprovalCatalog().PortableJson);
        using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        var evaluated = new ConcurrentQueue<BindingEvaluateKindV1>();
        var locked = new ConcurrentQueue<string>();
        runtime.BeforeWaitEvaluationProbe = async (evaluation, token) =>
        {
            evaluated.Enqueue(evaluation.Kind);
            if (await FindHeldRunLockAsync(db.ConnectionString, evaluation.Tenant, evaluation.WorkflowName, evaluation.Scope, token) is { } held)
            {
                locked.Enqueue($"{evaluation.Kind}: {held}");
            }
        };

        await runtime.StartWorkflowAsync(tenant, StartOf("lock-free-wf", "run-1"), deadline.Token);
        var signalled = await runtime.SignalWorkflowAsync(tenant, "lock-free-wf", 1, "run-1", SignalOf("go", "go-1"), deadline.Token);
        while (signalled.Status != ServerWorkflowRunStatus.Succeeded)
        {
            await runtime.DrainDueTimedWaitsAsync(deadline.Token);
            signalled = (await runtime.QueryWorkflowStateAsync(tenant, "lock-free-wf", 1, "run-1", deadline.Token))!;
        }

        await runtime.StartWorkflowAsync(tenant, StartOf("server-approval-flow", "run-2", "dep-wait-locks"), deadline.Token);
        var approval = await ReadApprovalVisitAsync(db.ConnectionString, tenant, "run-2");
        var decision = await runtime.DecideServerApprovalAsync(
            approval.ApprovalId, Guid.CreateVersion7(), "manager-1", true, new HashSet<string>(StringComparer.Ordinal) { "orders.approve" }, deadline.Token);
        await Assert.That(decision).IsNotNull();

        await Assert.That(evaluated).Contains(BindingEvaluateKindV1.SignalDelivered);
        await Assert.That(evaluated).Contains(BindingEvaluateKindV1.SleepWake);
        await Assert.That(evaluated).Contains(BindingEvaluateKindV1.ApprovalDecided);
        await Assert.That(locked).IsEmpty();

        await runtime.StartWorkflowAsync(tenant, StartOf("lock-free-wf", "run-3"), deadline.Token);
        await using var holderScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(db.ConnectionString, deadline.Token);
        var holder = holderScope.Connection;
        await using var holderTransaction = await holder.BeginTransactionAsync(deadline.Token);
        await using (var hold = new NpgsqlCommand(
            "SELECT 1 FROM bifrost_server.workflow_run WHERE tenant = $1 AND workflow_name = 'lock-free-wf' AND scope = 'run-3' FOR NO KEY UPDATE",
            holder,
            holderTransaction))
        {
            PgParamBuilder.For(hold.Parameters).Text(tenant);
            await hold.ExecuteNonQueryAsync(deadline.Token);
        }

        await Assert.That(await FindHeldRunLockAsync(db.ConnectionString, tenant, "lock-free-wf", "run-3", deadline.Token)).IsNotNull();
        await holderTransaction.RollbackAsync(deadline.Token);
    }

    private static string RequireWaitProtocolDatabase() =>
        GetBaseConnectionString() ?? throw new InvalidOperationException(
            "Set BIFROST_ALLOCATION_TEST_CONN to a disposable PostgreSQL server. A wait protocol case that does not run is a failure.");

    private static Task<RunningApp> StartWaitWorkerAsync(Func<BindingEvaluateItemV1, BindingEvaluateResultV1> script) =>
        StartWaitWorkerAsync((item, _) => Task.FromResult(script(item)));

    private static Task<RunningApp> StartWaitWorkerAsync(Func<BindingEvaluateItemV1, CancellationToken, Task<BindingEvaluateResultV1>> script) =>
        StartLoopbackHttp2AppAsync(endpoints =>
        {
            endpoints.MapPost("/bifrost/v1/bindings:evaluate", async (HttpContext http) =>
            {
                var batch = (await JsonSerializer.DeserializeAsync<BindingEvaluateBatchRequestV1>(http.Request.Body, WireOptions, http.RequestAborted))!;
                var results = new BindingEvaluateResultV1[batch.Items.Count];
                for (int i = 0; i < batch.Items.Count; i++)
                {
                    results[i] = await script(batch.Items[i], http.RequestAborted);
                }

                return Results.Json(
                    new BindingEvaluateBatchResponseV1 { ProtocolVersion = "1.0", Results = results },
                    WireOptions);
            });
        });

    private static BindingEvaluateResultV1 WaitStep(BindingEvaluateItemV1 item, string? nextNode, object state, int? sleepMs = null) =>
        new()
        {
            ItemId = item.ItemId,
            Succeeded = true,
            Continuation = new SpeculativeContinuationV1
            {
                ExpectedRunRevision = item.ExpectedRunRevision ?? 0,
                NextState = MakeStateEnvelope(JsonSerializer.SerializeToElement(state, WireOptions)),
                NextNode = nextNode,
                SleepDurationMs = sleepMs,
                LoopIterations = new Dictionary<string, int>(StringComparer.Ordinal),
            },
        };

    private static BindingEvaluateResultV1 WaitRefusal(BindingEvaluateItemV1 item) => new() { ItemId = item.ItemId, Succeeded = false };

    private static string SignalNameOf(BindingEvaluateItemV1 item) =>
        JsonSerializer.SerializeToElement(item.Arguments[0], WireOptions).GetProperty("signalName").GetString()!;

    private static ServerWorkflowStartRequest StartOf(string workflow, string scope, string? deployment = null) =>
        new()
        {
            WorkflowName = workflow,
            WorkflowVersion = 1,
            Scope = scope,
            DeploymentId = deployment,
            OperationKey = "start-" + scope,
            InitialState = MakeStateEnvelope(JsonSerializer.SerializeToElement(new { stage = "new" }, WireOptions)),
        };

    private static ServerWorkflowSignalRequest SignalOf(string name, string deliveryId, int amount = 1) =>
        new()
        {
            SignalName = name,
            DeduplicationId = deliveryId,
            Payload = JsonSerializer.SerializeToElement(new { amount }, WireOptions),
        };

    private static async Task CommitWaitingWithoutVisitAsync(string connectionString, string tenant, string scope)
    {
        await using var connectionScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(connectionString);
        var connection = connectionScope.Connection;
        await using var command = new NpgsqlCommand(
            """
            UPDATE bifrost_server.workflow_run
            SET revision = revision + 1, status = 'Waiting', updated_at = clock_timestamp()
            WHERE tenant = $1 AND scope = $2
            """,
            connection);
        PgParamBuilder.For(command.Parameters)
            .Text(tenant)
            .Text(scope);
        await command.ExecuteNonQueryAsync();
    }

    private static async Task CommitDecisionWithoutAdvanceAsync(string connectionString, string tenant, string scope)
    {
        await using var connectionScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(connectionString);
        var connection = connectionScope.Connection;
        await using var command = new NpgsqlCommand(
            """
            UPDATE bifrost_server.workflow_approval AS wa
            SET status = 'Approved', decision_id = gen_random_uuid(), actor = 'manager-1', decided_at = clock_timestamp()
            FROM bifrost_server.workflow_run AS wr
            WHERE wr.tenant = $1 AND wr.scope = $2 AND wa.tenant = wr.tenant AND wa.workflow_name = wr.workflow_name
              AND wa.workflow_version = wr.workflow_version AND wa.scope = wr.scope
              AND wa.generation = wr.generation AND wa.revision = wr.revision AND wa.status = 'Pending'
            """,
            connection);
        PgParamBuilder.For(command.Parameters)
            .Text(tenant)
            .Text(scope);
        if (await command.ExecuteNonQueryAsync() != 1)
        {
            throw new InvalidOperationException("The control decided no approval, so it proves nothing.");
        }
    }

    private static async Task<ApprovalVisitRow> ReadApprovalVisitAsync(string connectionString, string tenant, string scope)
    {
        await using var connectionScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(connectionString);
        var connection = connectionScope.Connection;
        await using var command = new NpgsqlCommand(
            """
            SELECT wa.approval_id, wa.status, wa.generation, wa.revision, wa.timeout_at, q.queue_kind, q.invocation_id, q.not_before
            FROM bifrost_server.workflow_approval AS wa
            LEFT JOIN bifrost_server.workflow_queue AS q
              ON q.tenant = wa.tenant AND q.workflow_name = wa.workflow_name AND q.workflow_version = wa.workflow_version AND q.scope = wa.scope
            WHERE wa.tenant = $1 AND wa.scope = $2
            ORDER BY wa.opened_at
            LIMIT 1
            """,
            connection);
        PgParamBuilder.For(command.Parameters)
            .Text(tenant)
            .Text(scope);
        await using var reader = await command.ExecuteReaderAsync();
        if (!await reader.ReadAsync())
        {
            throw new InvalidOperationException($"The run '{scope}' has no approval visit.");
        }

        return new ApprovalVisitRow(
            reader.GetGuid(0),
            reader.GetString(1),
            reader.GetInt64(2),
            reader.GetInt32(3),
            PgRowReader.Over(reader).IsNull(4) ? null : await reader.GetFieldValueAsync<DateTimeOffset>(4),
            PgRowReader.Over(reader).Int16OrNull(5),
            PgRowReader.Over(reader).GuidOrNull(6),
            PgRowReader.Over(reader).IsNull(7) ? null : await reader.GetFieldValueAsync<DateTimeOffset>(7));
    }

    private static async Task MakeApprovalDeadlineDueAsync(string connectionString, Guid approvalId)
    {
        await using var connectionScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(connectionString);
        var connection = connectionScope.Connection;
        await using var command = new NpgsqlCommand(
            """
            WITH due AS (
                UPDATE bifrost_server.workflow_approval SET timeout_at = clock_timestamp()
                WHERE approval_id = $1
                RETURNING approval_id
            )
            UPDATE bifrost_server.workflow_queue AS q SET not_before = clock_timestamp()
            FROM due
            WHERE q.invocation_id = due.approval_id AND q.queue_kind = 5
            """,
            connection);
        PgParamBuilder.For(command.Parameters).Uuid(approvalId);
        if (await command.ExecuteNonQueryAsync() != 1)
        {
            throw new InvalidOperationException("The approval has no deadline row in the queue, so its deadline cannot fire.");
        }
    }

    private static async Task LeaveApprovalAtTheGenerationBeforeThePauseAsync(string connectionString, Guid approvalId)
    {
        await using var connectionScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(connectionString);
        var connection = connectionScope.Connection;
        await using var command = new NpgsqlCommand(
            "UPDATE bifrost_server.workflow_approval SET generation = generation - 1 WHERE approval_id = $1 AND status = 'Pending'",
            connection);
        PgParamBuilder.For(command.Parameters).Uuid(approvalId);
        if (await command.ExecuteNonQueryAsync() != 1)
        {
            throw new InvalidOperationException("The control did not move the approval, so it proves nothing.");
        }
    }

    private static async Task<long> CountSignalRowsAsync(string connectionString, string tenant, string scope, string deliveryId, bool consumed)
    {
        await using var connectionScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(connectionString);
        var connection = connectionScope.Connection;
        await using var command = new NpgsqlCommand(
            "SELECT count(*) FROM bifrost_server.workflow_signal WHERE tenant = $1 AND scope = $2 AND deduplication_id = $3 AND consumed = $4",
            connection);
        PgParamBuilder.For(command.Parameters)
            .Text(tenant)
            .Text(scope)
            .Text(deliveryId)
            .Bool(consumed);
        return (long)(await command.ExecuteScalarAsync())!;
    }

    private static async Task ForgetSignalReceiptAsync(string connectionString, string tenant, string scope, string deliveryId)
    {
        await using var connectionScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(connectionString);
        var connection = connectionScope.Connection;
        await using var command = new NpgsqlCommand(
            "DELETE FROM bifrost_server.workflow_signal WHERE tenant = $1 AND scope = $2 AND deduplication_id = $3",
            connection);
        PgParamBuilder.For(command.Parameters)
            .Text(tenant)
            .Text(scope)
            .Text(deliveryId);
        if (await command.ExecuteNonQueryAsync() != 1)
        {
            throw new InvalidOperationException("The control removed no receipt, so it proves nothing.");
        }
    }

    /// <summary>
    /// Tells if another session holds a lock on a row of the run, or is idle inside a transaction. It takes each row of
    /// the run, its visits, its signals and its generation with <c>FOR UPDATE NOWAIT</c>, and then rolls back.
    /// </summary>
    /// <returns>The description of the lock that it found, or null when the run is free.</returns>
    private static async Task<string?> FindHeldRunLockAsync(
        string connectionString, string tenant, string workflow, string scope, CancellationToken cancellationToken)
    {
        await using var connectionScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(connectionString, cancellationToken);
        var connection = connectionScope.Connection;
        await using (var idle = new NpgsqlCommand(
            """
            SELECT count(*) FROM pg_stat_activity
            WHERE datname = current_database() AND pid <> pg_backend_pid() AND state LIKE 'idle in transaction%'
            """,
            connection))
        {
            if ((long)(await idle.ExecuteScalarAsync(cancellationToken))! != 0)
            {
                return "a session is idle in a transaction";
            }
        }

        await using var transaction = await connection.BeginTransactionAsync(cancellationToken);
        QualifiedPgObject[] tables =
        [
            PgIdentifier.Qualify("bifrost_server", "workflow_run"),
            PgIdentifier.Qualify("bifrost_server", "workflow_signal_cursor"),
            PgIdentifier.Qualify("bifrost_server", "workflow_approval"),
            PgIdentifier.Qualify("bifrost_server", "workflow_timer"),
            PgIdentifier.Qualify("bifrost_server", "workflow_signal"),
        ];
        try
        {
            foreach (var table in tables)
            {
                await using var take = new NpgsqlCommand(
                    $"SELECT 1 FROM {table} WHERE tenant = $1 AND workflow_name = $2 AND scope = $3 FOR UPDATE NOWAIT",
                    connection,
                    transaction);
                PgParamBuilder.For(take.Parameters)
                    .Text(tenant)
                    .Text(workflow)
                    .Text(scope);
                await take.ExecuteNonQueryAsync(cancellationToken);
            }

            await using var generation = new NpgsqlCommand(
                "SELECT 1 FROM bifrost_allocation.generation WHERE tenant = $1 AND scope = 'wf:' || $2 || '@1:' || $3 FOR UPDATE NOWAIT",
                connection,
                transaction);
            PgParamBuilder.For(generation.Parameters)
                .Text(tenant)
                .Text(workflow)
                .Text(scope);
            await generation.ExecuteNonQueryAsync(cancellationToken);
            return null;
        }
        catch (PostgresException exception) when (exception.SqlState == PostgresErrorCodes.LockNotAvailable)
        {
            return exception.MessageText;
        }
        finally
        {
            await transaction.RollbackAsync(CancellationToken.None);
        }
    }

    private sealed record ApprovalVisitRow(
        Guid ApprovalId,
        string Status,
        long Generation,
        int Revision,
        DateTimeOffset? TimeoutAt,
        short? QueueKind,
        Guid? QueueVisit,
        DateTimeOffset? QueueDue);
}

/// <summary>
/// A guard that a test installs in its private database. At each commit it checks each server run that the transaction
/// wrote as <c>Waiting</c>: the run must have a pending visit (a timer, a signal cursor or an approval) at its
/// generation and revision. A violation fails the commit with <see cref="ViolationSqlState"/>. It also checks each
/// approval that the transaction decided: the run must have left that approval in the same commit. A violation fails
/// the commit with <see cref="DecisionViolationSqlState"/>.
/// </summary>
/// <remarks>
/// The guard is a deferred constraint trigger, so it reads the state that the transaction commits and not a state in
/// the middle of it. It changes the shape of the workflow store. Remove it before a second host checks the store.
/// </remarks>
internal static class WaitVisitGuard
{
    /// <summary>The SQLSTATE of a commit that leaves a waiting server run with no visit.</summary>
    internal const string ViolationSqlState = "BFT01";

    /// <summary>The SQLSTATE of a commit that leaves a decided approval with a run that still waits at that approval.</summary>
    internal const string DecisionViolationSqlState = "BFT02";

    private const string PendingVisitSql = """
        (EXISTS (SELECT 1 FROM bifrost_server.workflow_timer AS v
                 WHERE v.tenant = wr.tenant AND v.workflow_name = wr.workflow_name AND v.workflow_version = wr.workflow_version
                   AND v.scope = wr.scope AND v.generation = wr.generation AND v.revision = wr.revision AND v.status = 'Pending')
         OR EXISTS (SELECT 1 FROM bifrost_server.workflow_signal_cursor AS v
                 WHERE v.tenant = wr.tenant AND v.workflow_name = wr.workflow_name AND v.workflow_version = wr.workflow_version
                   AND v.scope = wr.scope AND v.generation = wr.generation AND v.revision = wr.revision AND v.status = 'Pending')
         OR EXISTS (SELECT 1 FROM bifrost_server.workflow_approval AS v
                 WHERE v.tenant = wr.tenant AND v.workflow_name = wr.workflow_name AND v.workflow_version = wr.workflow_version
                   AND v.scope = wr.scope AND v.generation = wr.generation AND v.revision = wr.revision AND v.status = 'Pending'))
        """;

    /// <summary>Installs the guard.</summary>
    /// <param name="connectionString">The private database of the test.</param>
    /// <returns>A task that completes when the guard is active.</returns>
    internal static Task InstallAsync(string connectionString) =>
        ExecuteAsync(
            connectionString,
            $$"""
            CREATE SEQUENCE public.wait_visit_checks;
            CREATE FUNCTION public.assert_waiting_run_has_visit() RETURNS trigger LANGUAGE plpgsql AS $guard$
            BEGIN
                IF EXISTS (
                    SELECT 1 FROM bifrost_server.workflow_run AS wr
                    WHERE wr.tenant = NEW.tenant AND wr.workflow_name = NEW.workflow_name
                      AND wr.workflow_version = NEW.workflow_version AND wr.scope = NEW.scope
                      AND wr.status = 'Waiting') THEN
                    PERFORM nextval('public.wait_visit_checks');
                    IF EXISTS (
                        SELECT 1 FROM bifrost_server.workflow_run AS wr
                        WHERE wr.tenant = NEW.tenant AND wr.workflow_name = NEW.workflow_name
                          AND wr.workflow_version = NEW.workflow_version AND wr.scope = NEW.scope
                          AND wr.status = 'Waiting' AND NOT {{PendingVisitSql}}) THEN
                        RAISE EXCEPTION 'The server run %/% committed Waiting with no visit.', NEW.workflow_name, NEW.scope
                            USING ERRCODE = '{{ViolationSqlState}}';
                    END IF;
                END IF;
                RETURN NULL;
            END
            $guard$;
            CREATE CONSTRAINT TRIGGER waiting_run_has_visit
                AFTER INSERT OR UPDATE ON bifrost_server.workflow_run
                DEFERRABLE INITIALLY DEFERRED
                FOR EACH ROW WHEN (NEW.status = 'Waiting' AND NEW.service_schema = '')
                EXECUTE FUNCTION public.assert_waiting_run_has_visit();
            CREATE FUNCTION public.assert_decided_approval_has_advanced() RETURNS trigger LANGUAGE plpgsql AS $guard$
            BEGIN
                IF EXISTS (
                    SELECT 1 FROM bifrost_server.workflow_approval AS wa
                    JOIN bifrost_server.workflow_run AS wr
                      ON wr.tenant = wa.tenant AND wr.workflow_name = wa.workflow_name
                     AND wr.workflow_version = wa.workflow_version AND wr.scope = wa.scope
                    WHERE wa.approval_id = NEW.approval_id AND wa.status IN ('Approved', 'Rejected', 'TimedOut')
                      AND wr.status = 'Waiting' AND wr.generation = wa.generation AND wr.revision = wa.revision) THEN
                    RAISE EXCEPTION 'The approval % committed a decision and its run did not advance.', NEW.approval_id
                        USING ERRCODE = '{{DecisionViolationSqlState}}';
                END IF;
                RETURN NULL;
            END
            $guard$;
            CREATE CONSTRAINT TRIGGER decided_approval_has_advanced
                AFTER UPDATE ON bifrost_server.workflow_approval
                DEFERRABLE INITIALLY DEFERRED
                FOR EACH ROW WHEN (NEW.status IN ('Approved', 'Rejected', 'TimedOut') AND NEW.service_schema = '')
                EXECUTE FUNCTION public.assert_decided_approval_has_advanced();
            """);

    /// <summary>Removes the guard, so the workflow store has its recorded shape again.</summary>
    /// <param name="connectionString">The private database of the test.</param>
    /// <returns>A task that completes when the guard is gone.</returns>
    internal static Task RemoveAsync(string connectionString) =>
        ExecuteAsync(
            connectionString,
            """
            DROP TRIGGER waiting_run_has_visit ON bifrost_server.workflow_run;
            DROP FUNCTION public.assert_waiting_run_has_visit();
            DROP TRIGGER decided_approval_has_advanced ON bifrost_server.workflow_approval;
            DROP FUNCTION public.assert_decided_approval_has_advanced();
            DROP SEQUENCE public.wait_visit_checks;
            """);

    /// <summary>Reads the number of commits that the guard checked.</summary>
    /// <param name="connectionString">The private database of the test.</param>
    /// <returns>The number of checks.</returns>
    internal static async Task<long> ReadCheckCountAsync(string connectionString)
    {
        await using var connectionScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(connectionString);
        var connection = connectionScope.Connection;
        await using var command = new NpgsqlCommand(
            "SELECT CASE WHEN is_called THEN last_value ELSE 0 END FROM public.wait_visit_checks", connection);
        return (long)(await command.ExecuteScalarAsync())!;
    }

    /// <summary>Counts the committed server runs that are <c>Waiting</c> with no pending visit.</summary>
    /// <param name="connectionString">The private database of the test.</param>
    /// <returns>The number of such runs. It must be zero.</returns>
    internal static async Task<long> CountWaitingRunsWithoutVisitAsync(string connectionString)
    {
        await using var connectionScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(connectionString);
        var connection = connectionScope.Connection;
        await using var command = new NpgsqlCommand(
            $"SELECT count(*) FROM bifrost_server.workflow_run AS wr WHERE wr.service_schema = '' AND wr.status = 'Waiting' AND NOT {PendingVisitSql}",
            connection);
        return (long)(await command.ExecuteScalarAsync())!;
    }

    private static async Task ExecuteAsync(string connectionString, string sql)
    {
        await using var connectionScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(connectionString);
        var connection = connectionScope.Connection;
        await using var command = new NpgsqlCommand(sql, connection);
        await command.ExecuteNonQueryAsync();
    }
}
