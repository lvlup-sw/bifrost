// =============================================================================
// <copyright file="WorkflowCoordinatorTests.KernelCallerTxAndOutbox.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Collections.Concurrent;
using System.Data;
using System.Text.Json;
using System.Text.Json.Serialization.Metadata;
using Bifrost.Builders;
using Bifrost.Contracts;
using Bifrost.Durable.Workflow;
using Bifrost.Durable.Workflow.Supervisor;
using Bifrost.Execution;
using Bifrost.Execution.Continuation;
using Bifrost.Postgres;
using Bifrost.Services;
using Bifrost.Services.Compilation;
using Microsoft.Extensions.DependencyInjection;
using Npgsql;
using Wolverine;
using Wolverine.Postgresql;

namespace Bifrost.Durable.Tests;

public sealed record KernelTerminalNotice(
    Guid EmissionId,
    WorkflowRunIdentity Run,
    long Revision,
    string End,
    int FinalState,
    Guid? LastWorkId) : IWorkflowTerminalMessage;

public sealed class KernelTerminalInboxProbe
{
    public ConcurrentBag<KernelTerminalNotice> Arrivals { get; } = [];

    public ConcurrentBag<KernelTerminalNotice> Handled { get; } = [];
}

public static class KernelTerminalNoticeHandler
{
    public static Task Handle(
        KernelTerminalNotice message,
        Envelope envelope,
        WorkflowTransactions transactions,
        KernelTerminalInboxProbe probe,
        CancellationToken ct)
    {
        probe.Arrivals.Add(message);
        return transactions.ExecuteAsync(ExecutionTransaction.Resume, message.EmissionId, envelope, async (context, token) =>
        {
            var verified = await WorkflowEmissionReceipt.ReadCurrentAsync(context, message.EmissionId, envelope.Body, token);
            if (verified is not null)
            {
                probe.Handled.Add(message);
            }

            return true;
        }, ct);
    }
}

public sealed partial class WorkflowCoordinatorTests
{
    private const string KernelNoticeSchema = "probe.kernel-terminal-notice.v1";

    /// <summary>Two open admissions share a tenant and bounded pool but have distinct delivery keys.
    /// PostgreSQL rejects any wait on the first transaction before it can be released.</summary>
    [Test]
    public async Task SecondCallerTransactionCanCommitWhileFirstAdmissionStillHoldsItsScope(CancellationToken ct)
    {
        string schema = "kctx" + Guid.NewGuid().ToString("N")[..16];
        var service = Compile();
        var handle = RunHandle(service);
        string tenant = Guid.NewGuid().ToString("N");
        var policy = new PerDeliveryTransactionPolicy();
        var principal = new RemoteJobPrincipal { TenantId = tenant, ActorId = "author" };
        try
        {
            await using var fixture = await Fixture.StartAsync(
                service: service,
                providerSchema: schema,
                physicalPool: Pool + schema,
                supervisedLimits: NewSupervisorLimits(),
                polling: new SupervisorPollingPolicy { Interval = TimeSpan.FromMilliseconds(15), MaxOwned = 8, ScanBatch = 16 },
                effects: true,
                effectPlan: new FixtureRerunEffectPlan(),
                productionFastPath: true,
                useWorkflowKernel: true,
                configureProducer: s => s.AddSingleton<IDurableWorkflowStartPolicy>(policy),
                inProcessWorker: static (value, _, _) => ValueTask.FromResult(value + 10));
            var client = new DurableWorkflowClient(fixture.Coordinator, policy, principal, JsonSerializerOptions.Web);
            await using var scope = fixture.OpenEffectScope();
            var runs = RunClient(scope.ServiceProvider, tenant);
            await using var first = await WorkflowConnectionScope.OpenAsync(fixture.Database, ct);
            await using var other = await WorkflowConnectionScope.OpenAsync(fixture.Database, ct);
            await using var tx1 = await first.Connection.BeginTransactionAsync(IsolationLevel.ReadCommitted, ct);
            var staged = (StagedWorkflowStart<int>.Accepted)await client.StageStartAsync(handle, 11, "open-a", tx1, ct);
            await Assert.That(await runs.GetRunAsync(handle, staged.Id, ct)).IsNull();
            await using var tx2 = await other.Connection.BeginTransactionAsync(IsolationLevel.ReadCommitted, ct);
            await using (var bound = new NpgsqlCommand("SET LOCAL lock_timeout = '500ms'", other.Connection, tx2))
            {
                await bound.ExecuteNonQueryAsync(ct);
            }

            var independent = (StagedWorkflowStart<int>.Accepted)await client.StageStartAsync(handle, 27, "open-b", tx2, ct);
            await FencedCommit.CommitOnceAsync(tx2);
            await Assert.That(await runs.GetRunAsync(handle, independent.Id, ct)).IsNotNull();
            await Assert.That(await runs.GetRunAsync(handle, staged.Id, ct)).IsNull();
            await tx1.RollbackAsync(ct);
            await independent.AfterCommitAsync();
            var committed = TestValue.Required(await runs.GetRunAsync(handle, independent.Id, ct));
            await Assert.That(await committed.WaitForCompletionAsync(ct) is WorkflowCompletion<int>.Succeeded).IsTrue();
            await Assert.That(await runs.GetRunAsync(handle, staged.Id, ct)).IsNull();
        }
        finally
        {
            await DropCarrierSchemasAsync(schema);
        }
    }

    [Test]
    public async Task KernelCallerTransactionStartCommitsAndRollsBackAtomicallyAndRecoversWithoutWake()
    {
        string schema = "kctx" + Guid.NewGuid().ToString("N")[..16];
        var service = Compile();
        var handle = RunHandle(service);
        string tenant = Guid.NewGuid().ToString("N");
        var policy = new PerDeliveryTransactionPolicy();
        var principal = new RemoteJobPrincipal { TenantId = tenant, ActorId = "author" };
        var pauseCrashOnOriginalHost = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        WorkflowStartReceipt unnotifiedReceipt;

        try
        {
            await using (var fixture = await Fixture.StartAsync(
                service: service,
                providerSchema: schema,
                physicalPool: Pool + schema,
                supervisedLimits: NewSupervisorLimits(),
                polling: new SupervisorPollingPolicy { Interval = TimeSpan.FromMilliseconds(15), MaxOwned = 8, ScanBatch = 16 },
                effects: true,
                effectPlan: new FixtureRerunEffectPlan(),
                productionFastPath: true,
                useWorkflowKernel: true,
                configureProducer: s => s.AddSingleton<IDurableWorkflowStartPolicy>(policy),
                inProcessWorker: async (value, _, token) =>
                {
                    return await PauseBeforeUnnotifiedStartAsync(pauseCrashOnOriginalHost, value, token);
                }))
            {
                var ledgerTable = PgIdentifier.Qualify(schema + "doc", "order_ledger");
                await fixture.ExecuteEffectFixtureSqlAsync($"CREATE SCHEMA IF NOT EXISTS {PgIdentifier.Quote(schema + "doc")}; CREATE TABLE {ledgerTable}(order_key text PRIMARY KEY, run_id text NOT NULL)");
                var client = new DurableWorkflowClient(fixture.Coordinator, policy, principal, JsonSerializerOptions.Web);
                await using var scope = fixture.OpenEffectScope();
                var runs = RunClient(scope.ServiceProvider, tenant);
                await using var connScope = await WorkflowConnectionScope.OpenAsync(fixture.Database);
                var conn = connScope.Connection;

                await AssertCallerRollbackAsync(handle, fixture, ledgerTable, client, runs, conn);

                var stagedCommit = await CommitWithLedgerAsync(client, runs, conn, ledgerTable);

                var committedRunIdentity = IdentityFromReceipt(stagedCommit.Receipt);
                await WaitForCommittedRunAsync(fixture, committedRunIdentity);

                var finalSnap = TestValue.Required(await fixture.ReadRunOrKernelAsync(committedRunIdentity));
                await Assert.That(finalSnap.State.GetInt32()).IsEqualTo(52);

                await AssertTransactionReplayAsync(handle, client, conn, stagedCommit);

                await AssertNoVisitDocumentsAsync(fixture);

                long intentCount = (long)((await fixture.ExecuteEffectFixtureSqlAsync(
                    "SELECT count(*) FROM bifrost_allocation.intent WHERE pool = $1",
                    fixture.PhysicalPool)) ?? throw new InvalidOperationException("Expected non-null value."));
                await Assert.That(intentCount).IsEqualTo(0L);

                unnotifiedReceipt = await CommitWithoutNotificationAsync(client, conn);
            }

            await using (var restarted = await Fixture.StartAsync(
                service: service,
                providerSchema: schema,
                physicalPool: Pool + schema,
                supervisedLimits: NewSupervisorLimits(),
                polling: new SupervisorPollingPolicy { Interval = TimeSpan.FromMilliseconds(15), MaxOwned = 8, ScanBatch = 16 },
                effects: true,
                effectPlan: new FixtureRerunEffectPlan(),
                productionFastPath: true,
                useWorkflowKernel: true,
                configureProducer: s => s.AddSingleton<IDurableWorkflowStartPolicy>(policy),
                inProcessWorker: static (value, _, _) => ValueTask.FromResult(value + 10)))
            {
                var crashRunIdentity = IdentityFromReceipt(unnotifiedReceipt);
                await WaitForRecoveredRunAsync(restarted, crashRunIdentity);
                var recoveredSnap = TestValue.Required(await restarted.ReadRunOrKernelAsync(crashRunIdentity));
                await Assert.That(recoveredSnap.State.GetInt32()).IsEqualTo(70);

                var restartedClient = new DurableWorkflowClient(restarted.Coordinator, policy, principal, JsonSerializerOptions.Web);
                var replay = (WorkflowStartResult.Accepted)await restartedClient.StartWorkflowAsync(handle, 50, "ord-crash");
                await Assert.That(replay.Replayed).IsTrue();
            }
        }
        finally
        {
            pauseCrashOnOriginalHost.TrySetCanceled();
            await DropCarrierSchemasAsync(schema);
        }

        async Task<StagedWorkflowStart<int>.Accepted> CommitWithLedgerAsync(
            DurableWorkflowClient client,
            DurableWorkflowRuns runs,
            NpgsqlConnection conn,
            QualifiedPgObject ledgerTable)
        {
            await using var commitTx = await conn.BeginTransactionAsync(IsolationLevel.ReadCommitted);
            var stagedCommit = (StagedWorkflowStart<int>.Accepted)await client.StageStartAsync(handle, 32, "ord-ok", commitTx);
            await Assert.That(policy.Seen).IsSameReferenceAs(commitTx);
            await using (var ins = new NpgsqlCommand($"INSERT INTO {ledgerTable}(order_key, run_id) VALUES ('ord-ok', $1)", conn, commitTx))
            {
                PgParamBuilder.For(ins.Parameters).Text(stagedCommit.Id.Value);
                await ins.ExecuteNonQueryAsync();
            }

            await Assert.That(await runs.GetRunAsync(handle, stagedCommit.Id)).IsNull();
            await FencedCommit.CommitOnceAsync(commitTx);
            await Assert.That(await runs.GetRunAsync(handle, stagedCommit.Id)).IsNotNull();
            await stagedCommit.AfterCommitAsync();
            return stagedCommit;
        }

        async Task<WorkflowStartReceipt> CommitWithoutNotificationAsync(DurableWorkflowClient client, NpgsqlConnection conn)
        {
            await using var unnotifiedTx = await conn.BeginTransactionAsync(IsolationLevel.ReadCommitted);
            var stagedUnnotified = (StagedWorkflowStart<int>.Accepted)await client.StageStartAsync(handle, 50, "ord-crash", unnotifiedTx);
            await FencedCommit.CommitOnceAsync(unnotifiedTx);
            return stagedUnnotified.Receipt;
        }

        static async ValueTask<int> PauseBeforeUnnotifiedStartAsync(
            TaskCompletionSource pauseCrashOnOriginalHost,
            int value,
            CancellationToken token)
        {
            if (value >= 50)
            {
                await pauseCrashOnOriginalHost.Task.WaitAsync(token);
            }

            return value + 10;
        }

        static async ValueTask AssertNoVisitDocumentsAsync(Fixture fixture)
        {
            await using (var query = fixture.Documents.QuerySession())
            {
                await Assert.That(await query.Query<WorkflowVisitDocument>().CountAsync()).IsEqualTo(0);
            }
        }

        static async ValueTask WaitForCommittedRunAsync(Fixture fixture, WorkflowRunIdentity committedRunIdentity)
        {
            await fixture.WaitForAsync("kernel caller-tx completion", async () =>
            {
                var snap = await fixture.ReadRunOrKernelAsync(committedRunIdentity);
                return snap?.TerminalOutcome == EdgeKind.Success ? snap.Id : null;
            });
        }

        static async ValueTask WaitForRecoveredRunAsync(Fixture restarted, WorkflowRunIdentity crashRunIdentity)
        {
            await restarted.WaitForAsync("recovered unnotified caller-tx start before replay", async () =>
            {
                var snap = await restarted.ReadRunOrKernelAsync(crashRunIdentity);
                return snap?.TerminalOutcome == EdgeKind.Success ? snap.Id : null;
            });
        }

        static async ValueTask AssertTransactionReplayAsync(
            WorkflowHandle<int> handle,
            DurableWorkflowClient client,
            NpgsqlConnection conn,
            StagedWorkflowStart<int>.Accepted stagedCommit)
        {
            await using (var replayTx = await conn.BeginTransactionAsync(IsolationLevel.ReadCommitted))
            {
                var readBack = await client.ReadDeliveryAsync(handle, "ord-ok", replayTx);
                await Assert.That(readBack).IsNotNull();
                await Assert.That(readBack!.InitialState).IsEqualTo(32);
                var replaySame = (StagedWorkflowStart<int>.Accepted)await client.StageStartAsync(handle, 32, "ord-ok", replayTx);
                await Assert.That(replaySame.Replayed).IsTrue();
                await Assert.That(replaySame.Receipt).IsEqualTo(stagedCommit.Receipt);
                var replayConflict = (StagedWorkflowStart<int>.Rejected)await client.StageStartAsync(handle, 99, "ord-ok", replayTx);
                await Assert.That(replayConflict.Reason).IsEqualTo(JobStartFailure.Conflict);
                await FencedCommit.CommitOnceAsync(replayTx);
            }
        }

        static async ValueTask AssertCallerRollbackAsync(
            WorkflowHandle<int> handle,
            Fixture fixture,
            QualifiedPgObject ledgerTable,
            DurableWorkflowClient client,
            DurableWorkflowRuns runs,
            NpgsqlConnection conn)
        {
            await using (var rollbackTx = await conn.BeginTransactionAsync(IsolationLevel.ReadCommitted))
            {
                var stagedRollback = (StagedWorkflowStart<int>.Accepted)await client.StageStartAsync(handle, 15, "ord-rb", rollbackTx);
                await using (var ins = new NpgsqlCommand($"INSERT INTO {ledgerTable}(order_key, run_id) VALUES ('ord-rb', $1)", conn, rollbackTx))
                {
                    PgParamBuilder.For(ins.Parameters).Text(stagedRollback.Id.Value);
                    await ins.ExecuteNonQueryAsync();
                }

                await Assert.That(await runs.GetRunAsync(handle, stagedRollback.Id)).IsNull();
                await rollbackTx.RollbackAsync();
                await Assert.That(await runs.GetRunAsync(handle, stagedRollback.Id)).IsNull();
                long rbLedger = (long)((await fixture.ExecuteEffectFixtureSqlAsync($"SELECT count(*) FROM {ledgerTable} WHERE order_key = 'ord-rb'")) ?? throw new InvalidOperationException("Expected non-null value."));
                await Assert.That(rbLedger).IsEqualTo(0L);
            }
        }
    }

    [Test]
    public async Task KernelCallerTransactionSignalDeliveryCommitsAndRollsBackAtomically()
    {
        var serviceBuilder = Service.Create("kernel-caller-signal");
        var number = new Schema<int>(Schema);
        var pool = serviceBuilder.Pool("logical");
        var job = serviceBuilder.Job("execute", 1, number, number).In(pool).Handler("durable.execute");
        serviceBuilder.Workflow("await-then-work", 1, number)
            .Signal("wait-sig", "sig.go", number, "sig.apply", ApplySignalDelta, signaled: "work")
            .Dispatch("work", job, d => d
                .Request("durable.request", Project)
                .Deadline("durable.deadline", Deadline)
                .OnSuccess("durable.reduce", Reduce));
        var compiled = ServiceCompiler.Compile(serviceBuilder.Build()).Service ?? throw new InvalidOperationException("Expected non-null value.");
        var handle = new WorkflowHandle<int>("kernel-caller-signal", "await-then-work", 1, Schema);
        string tenant = Guid.NewGuid().ToString("N");
        var principal = new RemoteJobPrincipal { TenantId = tenant, ActorId = "caller" };
        string schema = "kcs" + Guid.NewGuid().ToString("N")[..16];

        try
        {
            await ProcessFixtureAsync(compiled, handle, principal, schema);
        }
        finally
        {
            await DropCarrierSchemasAsync(schema);
        }

        static async ValueTask ProcessFixtureAsync(
            CompiledService compiled,
            WorkflowHandle<int> handle,
            RemoteJobPrincipal principal,
            string schema)
        {
            await using var fixture = await Fixture.StartAsync(
                service: compiled,
                providerSchema: schema,
                physicalPool: Pool + schema,
                supervisedLimits: NewSupervisorLimits(),
                polling: new SupervisorPollingPolicy { Interval = TimeSpan.FromMilliseconds(15), MaxOwned = 8, ScanBatch = 16 },
                effects: true,
                effectPlan: new FixtureRerunEffectPlan(),
                productionFastPath: true,
                useWorkflowKernel: true,
                customBindings: static (binding, args, ctx) => binding.Id switch
                {
                    "sig.apply" => JsonSerializer.SerializeToElement(ApplySignalDelta(args[0].GetInt32(), args[1].GetInt32())),
                    "durable.request" => args[0],
                    "durable.reduce" => args[1],
                    "durable.deadline" => ctx.Facts,
                    _ => throw new InvalidOperationException($"Unexpected binding {binding.Id}"),
                },
                inProcessWorker: static (value, _, _) => ValueTask.FromResult(value * 2));

            var client = new DurableWorkflowClient(fixture.Coordinator, new ProducerPolicy(), principal, JsonSerializerOptions.Web);
            var started = (WorkflowStartResult.Accepted)await client.StartWorkflowAsync(handle, 5, "sig-run-1");
            var runIdentity = IdentityFromReceipt(started.Receipt);

            var auditTable = PgIdentifier.Qualify(schema + "doc", "signal_audit");
            await fixture.ExecuteEffectFixtureSqlAsync($"CREATE SCHEMA IF NOT EXISTS {PgIdentifier.Quote(schema + "doc")}; CREATE TABLE {auditTable}(delivery text PRIMARY KEY)");
            await using var connScope = await WorkflowConnectionScope.OpenAsync(fixture.Database);
            var conn = connScope.Connection;

            await using (var rbTx = await conn.BeginTransactionAsync(IsolationLevel.ReadCommitted))
            {
                (DurableSignalDeliveryResult rbRes, CallerTransactionCommit _) = await client.SendSignalAsync(
                    runIdentity,
                    new WorkflowSignal { Name = "sig.go", PayloadSchema = Schema, DeliveryKey = "deliv-rb" },
                    7,
                    rbTx);
                await Assert.That(rbRes.Status).IsEqualTo(DurableSignalDeliveryStatus.Consumed);
                await using (var ins = new NpgsqlCommand($"INSERT INTO {auditTable} VALUES ('deliv-rb')", conn, rbTx))
                {
                    await ins.ExecuteNonQueryAsync();
                }

                await rbTx.RollbackAsync();
            }

            var stillWaiting = (await fixture.ReadRunOrKernelAsync(runIdentity)) ?? throw new InvalidOperationException("Expected non-null value.");
            await Assert.That(stillWaiting.NextNode).IsEqualTo("wait-sig");
            long auditCountAfterRb = (long)((await fixture.ExecuteEffectFixtureSqlAsync($"SELECT count(*) FROM {auditTable}")) ?? throw new InvalidOperationException("Expected non-null value."));
            await Assert.That(auditCountAfterRb).IsEqualTo(0L);

            await using (var okTx = await conn.BeginTransactionAsync(IsolationLevel.ReadCommitted))
            {
                (DurableSignalDeliveryResult okRes, CallerTransactionCommit okCommit) = await client.SendSignalAsync(
                    runIdentity,
                    new WorkflowSignal { Name = "sig.go", PayloadSchema = Schema, DeliveryKey = "deliv-rb" },
                    7,
                    okTx);
                await Assert.That(okRes.Status).IsEqualTo(DurableSignalDeliveryStatus.Consumed);
                await using (var ins = new NpgsqlCommand($"INSERT INTO {auditTable} VALUES ('deliv-rb')", conn, okTx))
                {
                    await ins.ExecuteNonQueryAsync();
                }

                await FencedCommit.CommitOnceAsync(okTx);
                await okCommit.AfterCommitAsync();
            }

            await fixture.WaitForAsync("kernel caller-tx signal continuation", async () =>
            {
                var doc = await fixture.ReadRunOrKernelAsync(runIdentity);
                return doc?.TerminalOutcome == EdgeKind.Success ? doc.Id : null;
            });

            var finished = TestValue.Required(await fixture.ReadRunOrKernelAsync(runIdentity));
            await Assert.That(finished.State.GetInt32()).IsEqualTo(24);
        }
    }

    [Test]
    public async Task KernelTerminalEmissionStagesOutboxAtomicallyAcrossDispatchAndApprovalWithFaultRollback()
    {
        var serviceBuilder = Service.Create("kernel-outbox-emit");
        var number = new Schema<int>(Schema);
        var noticeSchema = new Schema<KernelTerminalNotice>(KernelNoticeSchema);
        var pool = serviceBuilder.Pool("logical");
        var job = serviceBuilder.Job("execute", 1, number, number).In(pool).Handler("durable.execute");
        serviceBuilder.Workflow("dispatch-then-emit", 1, number)
            .Step("prep", "durable.fork.z", ForkZ, "work")
            .Dispatch("work", job, d => d
                .Request("durable.request", Project)
                .Deadline("durable.deadline", Deadline)
                .OnSuccess("durable.reduce", Reduce, "done"))
            .End("done", "kernel.emit.notice", noticeSchema, 1, ProjectKernelNotice);
        serviceBuilder.Workflow("approve-then-emit", 1, number)
            .Approval("gate", TerminalEmissionProbe.Grant, "approved-end", "rejected-end")
            .End("approved-end", "kernel.emit.notice", noticeSchema, 1, ProjectKernelNotice)
            .End("rejected-end");
        var compiled = ServiceCompiler.Compile(serviceBuilder.Build()).Service ?? throw new InvalidOperationException("Expected non-null value.");

        var probe = new KernelTerminalInboxProbe();
        string schema = "ko" + Guid.NewGuid().ToString("N")[..16];
        try
        {
            await using var fixture = await Fixture.StartAsync(
                service: compiled,
                providerSchema: schema,
                physicalPool: Pool + schema,
                supervisedLimits: NewSupervisorLimits(),
                polling: new SupervisorPollingPolicy { Interval = TimeSpan.FromMilliseconds(15), MaxOwned = 8, ScanBatch = 16 },
                effects: true,
                effectPlan: new FixtureRerunEffectPlan(),
                useWorkflowKernel: true,
                customBindings: static (binding, args, ctx) => binding.Id switch
                {
                    "kernel.emit.notice" => JsonSerializer.SerializeToElement(
                        ProjectKernelNotice(
                            args[0].GetInt32(),
                            args[1].Deserialize(DurableWebJsonContext.Default.CompletionReceipt) ?? throw new InvalidOperationException("Expected non-null value.")),
                        (JsonTypeInfo<KernelTerminalNotice>)JsonSerializerOptions.Web.GetTypeInfo(typeof(KernelTerminalNotice))),
                    "durable.fork.z" => Json(ForkZ(args[0].GetInt32())),
                    "durable.request" => args[0],
                    "durable.reduce" => args[1],
                    "durable.deadline" => ctx.Facts,
                    _ => throw new InvalidOperationException($"Unexpected binding {binding.Id}"),
                },
                inProcessWorker: static (value, _, _) => ValueTask.FromResult(value + 5),
                configureHost: options =>
                {
                    options.Durability.Mode = DurabilityMode.Solo;
                    UseTerminalJson(options);
                    options.Services.AddSingleton(probe);
                    options.Services.AddWorkflowTerminalMessage(
                        KernelNoticeSchema,
                        1,
                        Digest(KernelNoticeSchema),
                        (JsonTypeInfo<KernelTerminalNotice>)JsonSerializerOptions.Web.GetTypeInfo(typeof(KernelTerminalNotice)));
                    options.PublishMessage<KernelTerminalNotice>().ToPostgresqlQueue("kernel_notice_q").UseDurableOutbox();
                    options.Discovery.IncludeType(typeof(KernelTerminalNoticeHandler));
                    options.ListenToPostgresqlQueue("kernel_notice_q").UseDurableInbox();
                });

            var approvalRun = fixture.NewRun() with { Workflow = new("approve-then-emit", 1) };
            await fixture.Coordinator.StartAsync(approvalRun, Json(10), Inputs(DateTimeOffset.UtcNow));
            var parked = (await fixture.ReadRunOrKernelAsync(approvalRun)) ?? throw new InvalidOperationException("Expected non-null value.");
            var decision = new WorkflowApprovalDecision(Guid.NewGuid(), "approver", true, PatchGrants);

            foreach (string cut in new[] { "BeforeCommit" })
            {
                fixture.Fault.Cut(ExecutionTransaction.Resume);
                await ProcessCutAsync(fixture, parked, decision);
                var afterFault = TestValue.Required(await fixture.ReadRunOrKernelAsync(approvalRun));
                await Assert.That(afterFault.Revision).IsEqualTo(1L);
                await Assert.That(await SqlDeliveryAndEmissionStore.CountEmissionsAsync(fixture.Documents)).IsEqualTo(0);
                long stagedOutboxRows = (long)((await fixture.ExecuteEffectFixtureSqlAsync(
                    $"SELECT count(*) FROM {schema}msg.wolverine_outgoing_envelopes WHERE message_type LIKE '%KernelTerminalNotice%'")) ?? throw new InvalidOperationException("Expected non-null value."));
                await Assert.That(stagedOutboxRows).IsEqualTo(0L);
            }

            var resolved = await fixture.Coordinator.DecideApprovalAsync(parked.Run, TestValue.Required(parked.CursorId), decision);
            await Assert.That((resolved.Receipt ?? throw new InvalidOperationException("Expected non-null value.")).Outcome).IsEqualTo(DurableApprovalOutcome.Approved);

            var dispatchRun = fixture.NewRun() with { Workflow = new("dispatch-then-emit", 1) };
            await fixture.Coordinator.StartAsync(dispatchRun, Json(20), Inputs(DateTimeOffset.UtcNow.AddHours(1)));

            await fixture.WaitForAsync("both kernel terminal messages delivered via Wolverine outbox/inbox", () =>
                Task.FromResult(probe.Handled.Count >= 2 ? (Guid?)Guid.NewGuid() : null));

            await Assert.That(probe.Arrivals.Count(m => m.Run.Scope == approvalRun.Scope)).IsEqualTo(1);
            await Assert.That(probe.Arrivals.Count(m => m.Run.Scope == dispatchRun.Scope)).IsEqualTo(1);
            var handledByScope = probe.Handled.ToDictionary(m => m.Run.Scope, StringComparer.Ordinal);
            await Assert.That(handledByScope[approvalRun.Scope].FinalState).IsEqualTo(10);
            await Assert.That(handledByScope[approvalRun.Scope].End).IsEqualTo("approved-end");
            await Assert.That(handledByScope[dispatchRun.Scope].FinalState).IsEqualTo(35);
            await Assert.That(handledByScope[dispatchRun.Scope].End).IsEqualTo("done");
            await Assert.That(handledByScope[dispatchRun.Scope].LastWorkId).IsNotNull();

            await Assert.That(await SqlDeliveryAndEmissionStore.CountEmissionsAsync(fixture.Documents)).IsEqualTo(2);
            long relayed = (long)((await fixture.ExecuteEffectFixtureSqlAsync(
                "SELECT count(*) FROM bifrost_server.workflow_emission_receipt WHERE service_schema = $1 AND relay_state = 1",
                fixture.Documents.Options.DatabaseSchemaName)) ?? throw new InvalidOperationException("Expected non-null value."));
            await Assert.That(relayed).IsEqualTo(2L);
            await using var query = fixture.Documents.QuerySession();
            await Assert.That(await query.Query<WorkflowVisitDocument>().CountAsync()).IsEqualTo(0);
        }
        finally
        {
            await DropCarrierSchemasAsync(schema);
        }

        static async ValueTask ProcessCutAsync(Fixture fixture, WorkflowRunDocument parked, WorkflowApprovalDecision decision)
        {
            await Assert.ThrowsAsync<FixtureFault>(() =>
                fixture.Coordinator.DecideApprovalAsync(parked.Run, parked.CursorId ?? throw new InvalidOperationException("Expected non-null value."), decision));
        }
    }

    private static WorkflowRunIdentity IdentityFromReceipt(WorkflowStartReceipt receipt) =>
        new(
            receipt.Tenant,
            receipt.Scope,
            receipt.Generation,
            new VersionedKey(receipt.Workflow, receipt.Version),
            receipt.GraphDigest)
        {
            ActivationId = receipt.ActivationId,
        };

    private static int ApplySignalDelta(int state, int delta) => state + delta;

    /// <summary>
    /// The projection of the terminal message throws, or gives a message without the emission identity. The run reached its
    /// end after a job, at a timer, at the wake of a parent, or as a child. It goes to <c>ReviewRequired</c> with the
    /// evidence and the state of the end. The job does not run again, the ledger entry of the job commits with the review,
    /// and a child in review gives its parent no outcome.
    /// </summary>
    /// <remarks>
    /// Kill probe: when the exception leaves the step, the timer or the wake, nothing commits. The lease or the claim
    /// ends, and the host runs the job, the timer or the wake again: the wait stops at the second projection.
    /// </remarks>
    /// <param name="workflow">The workflow, which selects how the run reaches its end.</param>
    /// <param name="path">The call site of a job: <c>in-process</c>, <c>carried</c> or <c>detached</c>.</param>
    /// <param name="wrongIdentity">Whether the projection gives another emission identity in place of an exception.</param>
    /// <returns>A task that completes when the test ends.</returns>
    [Test]
    [Arguments("emit-job", "in-process", false)]
    [Arguments("emit-job", "in-process", true)]
    [Arguments("emit-job", "carried", false)]
    [Arguments("emit-job", "detached", false)]
    [Arguments("emit-timer", "in-process", false)]
    [Arguments("emit-parent", "in-process", false)]
    [Arguments("emit-child", "in-process", false)]
    public async Task ATerminalMessageThatCannotBeProjectedMovesTheRunToReviewAsync(string workflow, string path, bool wrongIdentity)
    {
        int jobs = 0;
        int projections = 0;
        await using var bench = await FailingUndoBench.StartAsync(
            (binding, args, context) =>
            {
                if (binding.Id != "kernel.emit.notice")
                {
                    return InvokeFailingUndoBindings(binding, args, context, "throws");
                }

                Interlocked.Increment(ref projections);
                if (!wrongIdentity)
                {
                    throw new InvalidOperationException("notice-boom");
                }

                var receipt = args[1].Deserialize(DurableWebJsonContext.Default.CompletionReceipt)
                    ?? throw new InvalidOperationException("Expected non-null value.");
                return JsonSerializer.SerializeToElement(
                    ProjectKernelNotice(args[0].GetInt32(), receipt) with { EmissionId = Guid.NewGuid() },
                    (JsonTypeInfo<KernelTerminalNotice>)JsonSerializerOptions.Web.GetTypeInfo(typeof(KernelTerminalNotice)));
            },
            other: (_, input, _, _) =>
            {
                Interlocked.Increment(ref jobs);
                return ValueTask.FromResult(input + 20);
            },
            undo: static (_, ordinal, _, _) => ValueTask.FromResult(ordinal),
            admissionWindow: path == "in-process" ? null : TimeSpan.FromHours(1),
            service: CompileFailingEmissionService(),
            configure: static options =>
            {
                options.Durability.Mode = DurabilityMode.Solo;
                UseTerminalJson(options);
                options.Services.AddWorkflowTerminalMessage(
                    KernelNoticeSchema,
                    1,
                    Digest(KernelNoticeSchema),
                    (JsonTypeInfo<KernelTerminalNotice>)JsonSerializerOptions.Web.GetTypeInfo(typeof(KernelTerminalNotice)));
                options.PublishMessage<KernelTerminalNotice>().ToPostgresqlQueue("kernel_notice_q").UseDurableOutbox();
            });
        bench.Kernel.CarriedOutcomesDetached = path == "detached";
        var run = await bench.StartAsync(workflow);
        var reviewed = run;
        if (workflow == "emit-child")
        {
            string? child = null;
            await Bifrost.Tests.Shared.DeterministicLatch.PollUntilAsync(
                async token => (child = await ScalarTextAsync(
                    bench.Connection,
                    "SELECT scope FROM bifrost_server.workflow_run WHERE tenant = $1 AND workflow_name = 'emit-leaf'",
                    token,
                    bench.Tenant)) is { Length: > 0 },
                TimeSpan.FromSeconds(15),
                bench.Token);
            reviewed = run with { Scope = child ?? throw new InvalidOperationException("The parent started no child.") };
        }

        string reason = wrongIdentity
            ? "InvalidDataException: A terminal projection must preserve its emission identity."
            : "InvalidOperationException: notice-boom";
        string expected = workflow switch
        {
            "emit-job" => "ReviewRequired state=25 0:done:DecisionFailed: " + reason + ":- ledger=step:false",
            "emit-timer" => "ReviewRequired state=5 3:done:DecisionFailed: " + reason + ":-",
            "emit-parent" => "ReviewRequired state=25 4:done:DecisionFailed: " + reason + ":-",
            _ => "ReviewRequired state=25 0:leaf-done:DecisionFailed: " + reason + ":-",
        };
        await bench.AssertReviewAsync(
            reviewed, expected + " rollbacks=- queued=0 slots=0 leases=0 intents=0", () => Volatile.Read(ref projections) > 1);
        await Assert.That(Volatile.Read(ref projections)).IsEqualTo(1);
        await Assert.That(Volatile.Read(ref jobs)).IsEqualTo(workflow == "emit-timer" ? 0 : 1);
        await Assert.That(await ScalarTextAsync(
            bench.Connection, "SELECT count(*)::text FROM bifrost_server.workflow_emission_receipt WHERE tenant = $1", bench.Token, bench.Tenant)).IsEqualTo("0");
        if (workflow == "emit-child")
        {
            await Assert.That(await ScalarTextAsync(
                bench.Connection, "SELECT status FROM bifrost_server.workflow_run WHERE tenant = $1 AND scope = $2", bench.Token, bench.Tenant, run.Scope))
                .IsEqualTo("Waiting").Because("a child in review has no outcome for its parent");
        }
    }

    /// <summary>Compiles workflows that end at an emitting node after a job, after a timer, after a child, and as a child.</summary>
    private static CompiledService CompileFailingEmissionService()
    {
        var definition = Service.Create("kernel-failing-undo");
        var number = new Schema<int>(Schema);
        var notice = new Schema<KernelTerminalNotice>(KernelNoticeSchema);
        var pool = definition.Pool("logical");
        definition.Job("forward-job", 1, number, number).In(pool).Recovery(JobRecovery.Idempotent).Handler("kundo.fwd");
        var other = definition.Job("other-job", 1, number, number).In(pool).Recovery(JobRecovery.Idempotent).Handler("kundo.other");
        definition.Job("undo-job", 1, number, number).In(pool).Recovery(JobRecovery.Idempotent).Handler("kundo.undo");
        definition.Workflow("emit-job", 1, number)
            .Dispatch(
                "step",
                other,
                d => d.Request("kundo.id", KCompIdentity).Deadline("kundo.dl", KCompMaxDeadline).OnSuccess("kundo.rep", KCompReplace, "done"),
                p => p.Compensate("undo-step", "kundo.undo1", KCompSagaSync2))
            .End("done", "kernel.emit.notice", notice, 1, ProjectKernelNotice);
        definition.Workflow("emit-timer", 1, number)
            .Sleep("nap", TimeSpan.FromMilliseconds(30), "done")
            .End("done", "kernel.emit.notice", notice, 1, ProjectKernelNotice);
        var quiet = definition.Workflow("quiet-leaf", 1, number)
            .Dispatch(
                "leaf-step",
                other,
                d => d.Request("kundo.id", KCompIdentity).Deadline("kundo.dl", KCompMaxDeadline).OnSuccess("kundo.rep", KCompReplace, "leaf-done"))
            .End("leaf-done");
        definition.Workflow("emit-parent", 1, number)
            .Subworkflow("call", quiet, "kundo.id", KCompIdentity, "kundo.rep", KCompReplace, next: "done")
            .End("done", "kernel.emit.notice", notice, 1, ProjectKernelNotice);
        var leaf = definition.Workflow("emit-leaf", 1, number)
            .Dispatch(
                "leaf-step",
                other,
                d => d.Request("kundo.id", KCompIdentity).Deadline("kundo.dl", KCompMaxDeadline).OnSuccess("kundo.rep", KCompReplace, "leaf-done"))
            .End("leaf-done", "kernel.emit.notice", notice, 1, ProjectKernelNotice);
        definition.Workflow("emit-child", 1, number)
            .Subworkflow("call", leaf, "kundo.id", KCompIdentity, "kundo.rep", KCompReplace, next: "done")
            .End("done");
        var compiled = ServiceCompiler.Compile(definition.Build());
        return compiled.Service ?? throw new InvalidOperationException(string.Join(Environment.NewLine, compiled.Diagnostics));
    }

    private static KernelTerminalNotice ProjectKernelNotice(int state, CompletionReceipt receipt) =>
        new(
            receipt.EmissionId,
            TerminalEmissionProbe.Run(receipt),
            receipt.Revision,
            receipt.End,
            state,
            receipt.WorkId);

    private sealed class PerDeliveryTransactionPolicy : ITransactionalWorkflowStartPolicy
    {
        internal NpgsqlTransaction? Seen { get; private set; }

        /// <summary>Gets or sets the scope and the generation of the next runs, or null for one scope for each delivery.</summary>
        internal (string Scope, long Generation)? Run { get; set; }

        public ValueTask<DurableWorkflowStartGrant> AuthorizeAsync(
            RemoteJobPrincipal principal,
            string service,
            VersionedKey workflow,
            string stateSchema,
            JsonElement initialState,
            string deliveryKey,
            CancellationToken cancellationToken) =>
            ValueTask.FromResult(new DurableWorkflowStartGrant(
                JobStartAccess.Allowed,
                JsonSerializer.SerializeToElement(DateTimeOffset.UtcNow.AddHours(1)),
                this.Run?.Scope ?? "scope-" + deliveryKey,
                this.Run?.Generation ?? 1));

        public async ValueTask<DurableWorkflowStartGrant> AuthorizeInTransactionAsync(
            NpgsqlTransaction transaction,
            RemoteJobPrincipal principal,
            string service,
            VersionedKey workflow,
            string stateSchema,
            JsonElement initialState,
            string deliveryKey,
            CancellationToken cancellationToken)
        {
            await using var command = new NpgsqlCommand("SELECT true", transaction.Connection, transaction);
            this.Seen = transaction;
            return await command.ExecuteScalarAsync(cancellationToken) is true
                ? await this.AuthorizeAsync(principal, service, workflow, stateSchema, initialState, deliveryKey, cancellationToken)
                : new DurableWorkflowStartGrant(JobStartAccess.Forbidden);
        }
    }
}
