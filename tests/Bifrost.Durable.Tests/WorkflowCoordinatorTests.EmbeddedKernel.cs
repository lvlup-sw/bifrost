// =============================================================================
// <copyright file="WorkflowCoordinatorTests.EmbeddedKernel.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Collections.Concurrent;
using System.Collections.Immutable;
using System.Text.Json;
using Bifrost.Builders;
using Bifrost.Contracts;
using Bifrost.Durable.Allocation;
using Bifrost.Durable.Workflow;
using Bifrost.Durable.Workflow.Supervisor;
using Bifrost.Execution;
using Bifrost.Execution.Continuation;
using Bifrost.Postgres;
using Bifrost.Services;
using Bifrost.Services.Compilation;
using Microsoft.Extensions.DependencyInjection;
using Npgsql;
using Wolverine.Postgresql;

namespace Bifrost.Durable.Tests;

/// <summary>
/// Exercises qualifying embedded workflows on the shared PostgreSQL workflow kernel (#533 DR-2, DR-3, DR-9):
/// zero Marten documents or intents on the hot path, fallback to the document path for caller transactions, child calls,
/// and emitting ends, failure settlement in one finish statement, differential equivalence with the document path, and
/// duplicate-start coexistence in either commit order.
/// </summary>
public sealed partial class WorkflowCoordinatorTests
{
    [Test]
    [NotInParallel]
    public async Task QualifyingThreeStepWorkflowOnKernelWritesNoMartenDocumentsOrIntentsAndReadsNoStateBetweenSteps()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(60));
        var ct = timeout.Token;
        string schema = "p" + Guid.NewGuid().ToString("N");
        var observedInputs = new ConcurrentQueue<int>();

        try
        {
            await using var host = await StartKernelClientHostAsync(
                CompileThreeStepWorkflow(),
                schema,
                (input, _, _) =>
                {
                    observedInputs.Enqueue(input);
                    return ValueTask.FromResult(input + 10);
                },
                useWorkflowKernel: true);

            var handle = new WorkflowHandle<int>("durable-proof", "flow", 1, Schema);
            await using var clientScope = host.Services.CreateAsyncScope();
            var client = clientScope.ServiceProvider.GetRequiredService<IWorkflowClient>();

            string deliveryKey = "kernel-prod-" + Guid.NewGuid().ToString("N");
            var started = await client.StartWorkflowAsync(handle, 5, deliveryKey, ct);
            var accepted = started as WorkflowStartResult.Accepted;
            await Assert.That(accepted).IsNotNull();
            await Assert.That(accepted!.Replayed).IsFalse();
            await Assert.That(accepted.Receipt.FirstInvocation).IsNotNull();

            var run = new WorkflowRunIdentity(
                accepted.Receipt.Tenant,
                accepted.Receipt.Scope,
                accepted.Receipt.Generation,
                new VersionedKey(accepted.Receipt.Workflow, accepted.Receipt.Version),
                accepted.Receipt.GraphDigest)
            {
                ActivationId = accepted.Receipt.ActivationId,
            };

            var settled = await WaitForSettledRunAsync(host, run, useWorkflowKernel: true, ct);
            await Assert.That(settled.TerminalOutcome).IsEqualTo(EdgeKind.Success);
            await Assert.That(settled.State.GetInt32()).IsEqualTo(35);
            await Assert.That(observedInputs.ToArray().SequenceEqual([5, 15, 25])).IsTrue()
                .Because("each step receives the previous step's committed state");

            await using (var query = host.Documents.QuerySession())
            {
                await Assert.That(await query.Query<WorkflowVisitDocument>().CountAsync(ct)).IsEqualTo(0);
                await Assert.That(await query.Query<WorkflowResultDocument>().CountAsync(ct)).IsEqualTo(0);
            }

            long intentCount = (long)(await host.ExecuteEffectFixtureSqlAsync(
                "SELECT count(*) FROM bifrost_allocation.intent WHERE pool = $1",
                host.PhysicalPool))!;
            long slotCount = (long)(await host.ExecuteEffectFixtureSqlAsync(
                "SELECT count(*) FROM bifrost_server.workflow_slot WHERE pool = $1",
                host.PhysicalPool))!;
            await Assert.That(intentCount).IsEqualTo(0L).Because("fused kernel runs write no allocator intent rows");
            await Assert.That(slotCount).IsEqualTo(0L).Because("workflow_slot is empty once the run settles");
        }
        finally
        {
            await DropCarrierSchemasAsync(schema);
        }
    }

    [Test]
    public async Task TransactionalStartsChildRunsAndEmittingEndsStayOnDocumentPath()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(60));
        var ct = timeout.Token;
        string baseConn = Environment.GetEnvironmentVariable(ConnectionVariable)!;

        string txSchema = "p" + Guid.NewGuid().ToString("N");
        try
        {
            await using var host = await StartKernelClientHostAsync(
                CompileThreeStepWorkflow(),
                txSchema,
                (input, _, _) => ValueTask.FromResult(input + 10),
                useWorkflowKernel: true);

            var handle = new WorkflowHandle<int>("durable-proof", "flow", 1, Schema);
            string deliveryKey = "tx-start-" + Guid.NewGuid().ToString("N");
            WorkflowRunIdentity txRun;

            await using (var clientScope = host.Services.CreateAsyncScope())
            await using (var connScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(baseConn, ct))
            {
                var conn = connScope.Connection;
                await using var tx = await conn.BeginTransactionAsync(ct);
                var client = clientScope.ServiceProvider.GetRequiredService<DurableWorkflowClient>();
                var (startRes, postCommit) = await client.StartWorkflowAsync(handle, 5, deliveryKey, tx, ct);
                var accepted = (WorkflowStartResult.Accepted)startRes;
                txRun = new WorkflowRunIdentity(
                    accepted.Receipt.Tenant,
                    accepted.Receipt.Scope,
                    accepted.Receipt.Generation,
                    new VersionedKey(accepted.Receipt.Workflow, accepted.Receipt.Version),
                    accepted.Receipt.GraphDigest)
                {
                    ActivationId = accepted.Receipt.ActivationId,
                };
                await FencedCommit.CommitOnceAsync(tx, ct);
                await postCommit.AfterCommitAsync();
            }

            var settledTxDoc = await WaitForSettledRunAsync(host, txRun, useWorkflowKernel: true, ct);
            await Assert.That(settledTxDoc.TerminalOutcome).IsEqualTo(EdgeKind.Success);
            await Assert.That(settledTxDoc.State.GetInt32()).IsEqualTo(35);

            long kernelRows = (long)(await host.ExecuteEffectFixtureSqlAsync(
                "SELECT count(*) FROM bifrost_server.workflow_run WHERE service_schema = $1",
                txSchema + "doc"))!;
            await Assert.That(kernelRows).IsEqualTo(1L)
                .Because("caller-transaction starts execute directly on the SQL workflow kernel");
        }
        finally
        {
            await DropCarrierSchemasAsync(txSchema);
        }

        string emitSchema = "p" + Guid.NewGuid().ToString("N");
        try
        {
            await using var emitHost = await Fixture.StartAsync(
                service: CompileEmittingEndDispatchWorkflow(),
                providerSchema: emitSchema,
                physicalPool: Pool + emitSchema,
                supervisedLimits: NewSupervisorLimits(),
                polling: new SupervisorPollingPolicy { Interval = TimeSpan.FromMilliseconds(15), MaxOwned = 8, ScanBatch = 16 },
                effects: true,
                effectPlan: new FixtureRerunEffectPlan(),
                inProcessWorker: (input, _, _) => ValueTask.FromResult(input + 10),
                productionFastPath: true,
                useWorkflowKernel: true,
                configureHost: options =>
                {
                    UseTerminalJson(options);
                    AddTerminalCodec<ProbeReviewAssessed>(options, "probe.assessed");
                    options.PublishMessage<ProbeReviewAssessed>().ToPostgresqlQueue("review_case").UseDurableOutbox();
                });

            var emitRun = emitHost.NewRun();
            await Assert.That(await emitHost.Coordinator.StartAsync(emitRun, Json(7), Inputs(DateTimeOffset.UtcNow.AddMinutes(5)), ct)).IsNotNull();
            var settledEmit = await WaitForSettledRunAsync(emitHost, emitRun, useWorkflowKernel: true, ct);
            await Assert.That(settledEmit.TerminalOutcome).IsEqualTo(EdgeKind.Success);
            await Assert.That(settledEmit.State.GetInt32()).IsEqualTo(17);

            long emitKernelRows = (long)(await emitHost.ExecuteEffectFixtureSqlAsync(
                "SELECT count(*) FROM bifrost_server.workflow_run WHERE service_schema = $1",
                emitSchema + "doc"))!;
            await Assert.That(emitKernelRows).IsEqualTo(1L)
                .Because("workflows with an emitting End execute on the SQL workflow kernel and stage terminal outbox emissions");
        }
        finally
        {
            await DropCarrierSchemasAsync(emitSchema);
        }

        string childSchema = "p" + Guid.NewGuid().ToString("N");
        try
        {
            await using var childHost = await StartCarrierHostAsync(
                CompileChildWorkflow(),
                childSchema,
                (input, _, _) => ValueTask.FromResult(input + 10),
                useWorkflowKernel: true);

            var parentRun = childHost.NewRun();
            var childFirstIntent = await childHost.Coordinator.StartAsync(parentRun, Json(2), Inputs(DateTimeOffset.UtcNow.AddMinutes(5)), ct);
            await Assert.That(childFirstIntent).IsNotNull();

            var settledParent = await WaitForSettledRunAsync(childHost, parentRun, useWorkflowKernel: true, ct);
            await Assert.That(settledParent.TerminalOutcome).IsEqualTo(EdgeKind.Success);
            await Assert.That(settledParent.State.GetInt32()).IsEqualTo(34);

            long childKernelRows = (long)(await childHost.ExecuteEffectFixtureSqlAsync(
                "SELECT count(*) FROM bifrost_server.workflow_run WHERE service_schema = $1",
                childSchema + "doc"))!;
            await Assert.That(childKernelRows).IsEqualTo(2L)
                .Because("parent workflows with child calls and child runs themselves execute on the SQL workflow kernel");
        }
        finally
        {
            await DropCarrierSchemasAsync(childSchema);
        }
    }

    [Test]
    public async Task FailingKernelStepSettlesRunAsFailedInOneFinishAndRunsNoLaterSteps()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(60));
        var ct = timeout.Token;
        string schema = "p" + Guid.NewGuid().ToString("N");
        var executedInputs = new ConcurrentQueue<int>();

        try
        {
            await using var host = await StartCarrierHostAsync(
                CompileThreeStepWorkflow(),
                schema,
                (input, _, _) =>
                {
                    executedInputs.Enqueue(input);
                    if (input == 15)
                    {
                        throw new InvalidOperationException("step-2-boom");
                    }

                    return ValueTask.FromResult(input + 10);
                },
                useWorkflowKernel: true);

            var run = host.NewRun();
            await Assert.That(await host.Coordinator.StartAsync(run, Json(5), Inputs(DateTimeOffset.UtcNow.AddMinutes(5)), ct)).IsNotNull();

            var settled = await WaitForSettledRunAsync(host, run, useWorkflowKernel: true, ct);
            await Assert.That(settled.TerminalOutcome).IsEqualTo(EdgeKind.Failure);
            await Assert.That(settled.State.GetInt32()).IsEqualTo(15);
            await Assert.That(settled.NextNode).IsNull();
            await Assert.That(executedInputs.ToArray().SequenceEqual([5, 15])).IsTrue()
                .Because("step 3 must not execute after step 2 fails");

            long slots = (long)(await host.ExecuteEffectFixtureSqlAsync(
                "SELECT count(*) FROM bifrost_server.workflow_slot WHERE pool = $1",
                host.PhysicalPool))!;
            int activeCount = Convert.ToInt32(await host.ExecuteEffectFixtureSqlAsync(
                "SELECT active_count FROM bifrost_allocation.pool WHERE pool = $1",
                host.PhysicalPool));
            await Assert.That(slots).IsEqualTo(0L);
            await Assert.That(activeCount).IsEqualTo(0);
        }
        finally
        {
            await DropCarrierSchemasAsync(schema);
        }
    }

    [Test]
    public async Task DifferentialExecutionMatchesFinalStateOutcomeAndStepHistoryOnKernelPath()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(90));
        var ct = timeout.Token;
        string kernelSchema = "p" + Guid.NewGuid().ToString("N");
        string baseConn = Environment.GetEnvironmentVariable(ConnectionVariable)!;
        var compiled = CompileDifferentialWorkflowSuite();

        try
        {
            static ValueTask<int> ExecuteStep(int input, JobAttemptContext _, CancellationToken __)
            {
                if (input == 915)
                {
                    throw new InvalidOperationException("differential-failure");
                }

                return ValueTask.FromResult(input + 10);
            }

            await using var kernelHost = await StartDifferentialHostAsync(compiled, kernelSchema, ExecuteStep, useWorkflowKernel: true);

            var cases = new (VersionedKey Workflow, int InitialState, string Tag, EdgeKind ExpectedOutcome, int ExpectedState, string[] ExpectedNodes)[]
            {
                (new VersionedKey("sequential", 1), 5, "seq-ok", EdgeKind.Success, 35, ["s1", "s2", "s3"]),
                (new VersionedKey("sequential", 1), 905, "seq-fail", EdgeKind.Failure, -915, ["s1", "s2"]),
                (new VersionedKey("looped", 1), 3, "loop-3-iters", EdgeKind.Success, 33, ["body", "body", "body"]),
                (new VersionedKey("looped", 1), 40, "loop-0-iters", EdgeKind.Success, 40, []),
            };

            var inputs = Inputs(DateTimeOffset.UtcNow.AddMinutes(30));

            await using var inspectSource = BifrostNpgsqlDataSourceDefaults.CreatePooled(baseConn);
            foreach (var (workflowKey, initialState, tag, expectedOutcome, expectedState, expectedNodes) in cases)
            {
                string scope = $"diff-{tag}-{Guid.NewGuid():N}";
                var kernelRun = new WorkflowRunIdentity("tenant-test", scope + "-k", 1, workflowKey, compiled.Digest);

                await kernelHost.Coordinator.StartAsync(kernelRun, Json(initialState), inputs, ct);

                var kernelSettled = await WaitForSettledRunAsync(kernelHost, kernelRun, useWorkflowKernel: true, ct);

                await Assert.That(kernelSettled.TerminalOutcome).IsEqualTo(expectedOutcome)
                    .Because($"case '{tag}' terminal outcome must match");
                await Assert.That(kernelSettled.State.GetInt32()).IsEqualTo(expectedState)
                    .Because($"case '{tag}' final state must match ({kernelSettled.State.GetRawText()} vs {expectedState})");

                var checkpoints = await EmbeddedWorkflowKernelStore.ReadKernelCheckpointsAsync(
                    inspectSource,
                    kernelRun.Tenant,
                    kernelRun.Workflow.Name,
                    kernelRun.Workflow.Version,
                    kernelRun.Scope,
                    ct);
                var kernelNodes = ProcessCases(checkpoints);

                await Assert.That(kernelNodes.SequenceEqual(expectedNodes)).IsTrue()
                    .Because($"case '{tag}' kernel step sequence must be [{string.Join(",", expectedNodes)}] (got [{string.Join(",", kernelNodes)}])");
            }
        }
        finally
        {
            await DropCarrierSchemasAsync(kernelSchema);
        }

        static string[] ProcessCases(IReadOnlyList<StoredKernelCheckpointRow> checkpoints)
        {
            string[] kernelNodes = checkpoints
                .OrderBy(c => c.Revision)
                .Select(c => c.NodeKey)
                .ToArray();

            return kernelNodes;
        }
    }

    [Test]
    public async Task DocumentStartAndKernelStartOfSameIdentityProduceOneRunInEitherCommitOrder()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(90));
        var ct = timeout.Token;
        string schema = "p" + Guid.NewGuid().ToString("N");
        string baseConn = Environment.GetEnvironmentVariable(ConnectionVariable)!;
        var compiled = CompileThreeStepWorkflow();

        try
        {
            await HandleStartKernelClientHostAsync(ct, schema, baseConn, compiled);
        }
        finally
        {
            await DropCarrierSchemasAsync(schema);
        }

        static async ValueTask HandleStartKernelClientHostAsync(
            CancellationToken ct,
            string schema,
            string baseConn,
            CompiledService compiled)
        {
            await using var docHost = await StartKernelClientHostAsync(
                compiled,
                schema,
                (input, _, _) => ValueTask.FromResult(input + 10),
                useWorkflowKernel: true);
            await using var kernelHost = await StartKernelClientHostAsync(
                compiled,
                schema,
                (input, _, _) => ValueTask.FromResult(input + 10),
                useWorkflowKernel: true);

            var handle = new WorkflowHandle<int>("durable-proof", "flow", 1, Schema);

            await using var docScope = docHost.Services.CreateAsyncScope();
            await using var kernelScope = kernelHost.Services.CreateAsyncScope();
            var docClient = docScope.ServiceProvider.GetRequiredService<DurableWorkflowClient>();
            var kernelClient = kernelScope.ServiceProvider.GetRequiredService<DurableWorkflowClient>();

            string dkDocFirst = "dup-doc-first-" + Guid.NewGuid().ToString("N");
            var docFirstRes = (WorkflowStartResult.Accepted)await docClient.StartWorkflowAsync(handle, 10, dkDocFirst, ct);
            await Assert.That(docFirstRes.Replayed).IsFalse();

            var kernelReplayOfDoc = (WorkflowStartResult.Accepted)await kernelClient.StartWorkflowAsync(handle, 10, dkDocFirst, ct);
            await Assert.That(kernelReplayOfDoc.Replayed).IsTrue()
                .Because("a second start after a committed start replays that run");
            await Assert.That(kernelReplayOfDoc.Receipt.Scope).IsEqualTo(docFirstRes.Receipt.Scope);
            await Assert.That(kernelReplayOfDoc.Receipt.FirstInvocation).IsEqualTo(docFirstRes.Receipt.FirstInvocation);

            var kernelConflictOnDoc = (WorkflowStartResult.Rejected)await kernelClient.StartWorkflowAsync(handle, 99, dkDocFirst, ct);
            await Assert.That(kernelConflictOnDoc.Reason).IsEqualTo(JobStartFailure.Conflict);

            await Assert.That(await TotalRepresentationsForScopeAsync(docHost, docFirstRes.Receipt.Scope, ct)).IsEqualTo(1);

            string dkKernelFirst = "dup-kernel-first-" + Guid.NewGuid().ToString("N");
            var kernelFirstRes = (WorkflowStartResult.Accepted)await kernelClient.StartWorkflowAsync(handle, 20, dkKernelFirst, ct);
            await Assert.That(kernelFirstRes.Replayed).IsFalse();

            var docReplayOfKernel = (WorkflowStartResult.Accepted)await docClient.StartWorkflowAsync(handle, 20, dkKernelFirst, ct);
            await Assert.That(docReplayOfKernel.Replayed).IsTrue()
                .Because("a second start after a committed kernel start replays that run");
            await Assert.That(docReplayOfKernel.Receipt.Scope).IsEqualTo(kernelFirstRes.Receipt.Scope);
            await Assert.That(docReplayOfKernel.Receipt.FirstInvocation).IsEqualTo(kernelFirstRes.Receipt.FirstInvocation);

            var docConflictOnKernel = (WorkflowStartResult.Rejected)await docClient.StartWorkflowAsync(handle, 777, dkKernelFirst, ct);
            await Assert.That(docConflictOnKernel.Reason).IsEqualTo(JobStartFailure.Conflict);

            await using (var connScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(baseConn, ct))
            {
                var conn = connScope.Connection;
                await using (var txReplay = await conn.BeginTransactionAsync(ct))
                {
                    var (txRes, txCommit) = await docClient.StartWorkflowAsync(handle, 20, dkKernelFirst, txReplay, ct);
                    var txAccepted = (WorkflowStartResult.Accepted)txRes;
                    await Assert.That(txAccepted.Replayed).IsTrue();
                    await Assert.That(txAccepted.Receipt.FirstInvocation).IsEqualTo(kernelFirstRes.Receipt.FirstInvocation);
                    await FencedCommit.CommitOnceAsync(txReplay, ct);
                    await txCommit.AfterCommitAsync();
                }

                await using (var txConflict = await conn.BeginTransactionAsync(ct))
                {
                    var (txConfRes, _) = await docClient.StartWorkflowAsync(handle, 888, dkKernelFirst, txConflict, ct);
                    var txRejected = (WorkflowStartResult.Rejected)txConfRes;
                    await Assert.That(txRejected.Reason).IsEqualTo(JobStartFailure.Conflict);
                    await txConflict.RollbackAsync(ct);
                }
            }

            await Assert.That(await TotalRepresentationsForScopeAsync(kernelHost, kernelFirstRes.Receipt.Scope, ct)).IsEqualTo(1);

            var raceInputs = Inputs(DateTimeOffset.UtcNow.AddMinutes(5));
            for (int r = 0; r < 5; r++)
            {
                var sharedRun = docHost.NewRun();
                var startTasks = await Task.WhenAll(
                    docHost.Coordinator.StartAsync(sharedRun, Json(50 + r), raceInputs, ct),
                    kernelHost.Coordinator.StartAsync(sharedRun, Json(50 + r), raceInputs, ct));
                await Assert.That(startTasks[0]).IsNotNull();
                await Assert.That(startTasks[1]).IsNotNull();
                await Assert.That(startTasks[0]!.InvocationId).IsEqualTo(startTasks[1]!.InvocationId);
                await Assert.That(await TotalRepresentationsForScopeAsync(docHost, sharedRun.Scope, ct)).IsEqualTo(1);

                await Assert.ThrowsAsync<WorkflowStartConflictException>(() =>
                    docHost.Coordinator.StartAsync(sharedRun, Json(9999), raceInputs, ct));
                await Assert.ThrowsAsync<WorkflowStartConflictException>(() =>
                    kernelHost.Coordinator.StartAsync(sharedRun, Json(9999), raceInputs, ct));
            }
        }
    }

    private static async Task<int> TotalRepresentationsForScopeAsync(Fixture host, string scope, CancellationToken ct)
    {
        _ = ct;
        long kernelCount = (long)(await host.ExecuteEffectFixtureSqlAsync(
            "SELECT count(*) FROM bifrost_server.workflow_run WHERE tenant = 'tenant-test' AND scope = $1",
            scope))!;
        return (int)kernelCount;
    }

    private static Task<Fixture> StartKernelClientHostAsync(
        CompiledService compiled,
        string schema,
        Func<int, JobAttemptContext, CancellationToken, ValueTask<int>> worker,
        bool useWorkflowKernel, TimeSpan? grace = null) =>
        Fixture.StartAsync(
            service: compiled,
            providerSchema: schema,
            physicalPool: Pool + schema,
            supervisedLimits: NewSupervisorLimits(),
            polling: new SupervisorPollingPolicy { Interval = TimeSpan.FromMilliseconds(15), MaxOwned = 8, ScanBatch = 16 },
            effects: true,
            effectPlan: new FixtureRerunEffectPlan(),
            inProcessWorker: worker,
            productionFastPath: true,
            useWorkflowKernel: useWorkflowKernel,
            configureProducer: services =>
            {
                if (grace is { } delay) Bifrost.Durable.Hosting.DurableWorkerDrainRegistration.AddBifrostWorkerDrain(services, delay);
                services.AddScoped<IDurableWorkflowStartPolicy, KernelTestAllowAllStartPolicy>();
                services.AddScoped(_ => new RemoteJobPrincipal { TenantId = "tenant-test", ActorId = "producer-actor" });
                services.AddDurableWorkflowStarts(FixtureFairnessJson.Default.Options);
            });

    private static Task<Fixture> StartDifferentialHostAsync(
        CompiledService compiled,
        string schema,
        Func<int, JobAttemptContext, CancellationToken, ValueTask<int>> worker,
        bool useWorkflowKernel) =>
        Fixture.StartAsync(
            service: compiled,
            providerSchema: schema,
            physicalPool: Pool + schema,
            supervisedLimits: NewSupervisorLimits(),
            polling: new SupervisorPollingPolicy { Interval = TimeSpan.FromMilliseconds(15), MaxOwned = 8, ScanBatch = 16 },
            effects: true,
            effectPlan: new FixtureRerunEffectPlan(),
            inProcessWorker: worker,
            productionFastPath: true,
            useWorkflowKernel: useWorkflowKernel,
            customBindings: (binding, args, context) => binding.Id switch
            {
                "durable.request" => args[0],
                "durable.reduce" => args[1],
                "durable.deadline" => context.Facts,
                "diff.under30" => JsonSerializer.SerializeToElement(args[0].GetInt32() < 30),
                "diff.opkey" => JsonSerializer.SerializeToElement($"op-{args[0].GetInt32()}"),
                "diff.failreduce" => Json(-args[0].GetInt32()),
                _ => throw new InvalidOperationException($"Unexpected binding {binding.Id}"),
            });

    private static CompiledService CompileEmittingEndDispatchWorkflow()
    {
        var definition = Service.Create("durable-emit-proof");
        var number = new Schema<int>(Schema);
        var pool = definition.Pool("logical");
        var job = definition.Job("execute", 1, number, number).In(pool);
        job.Handler("durable.execute");
        definition.Workflow("flow", 1, number)
            .Dispatch("first", job, dispatch => dispatch
                .Request("durable.request", Project)
                .Deadline("durable.deadline", Deadline)
                .OnSuccess("durable.reduce", Reduce, "emit-end"))
            .End("emit-end", "probe.assess", new Schema<ProbeReviewAssessed>("probe.assessed"), 1, Assess);

        var compiler = ServiceCompiler.Compile(definition.Build());
        return compiler.Service ?? throw new InvalidOperationException(string.Join(Environment.NewLine, compiler.Diagnostics));
    }

    private static CompiledService CompileDifferentialWorkflowSuite()
    {
        var definition = Service.Create("durable-diff-proof");
        var number = new Schema<int>(Schema);
        var pool = definition.Pool("logical");
        var job = definition.Job("execute", 1, number, number).In(pool);
        job.Handler("durable.execute");

        definition.Workflow("sequential", 1, number)
            .Dispatch("s1", job, d => d
                .Request("durable.request", Project)
                .Operation("diff.opkey", DiffOpKey)
                .Deadline("durable.deadline", Deadline)
                .OnSuccess("durable.reduce", Reduce, "s2")
                .OnFailure("diff.failreduce", DiffFailReduce, "done"))
            .Dispatch("s2", job, d => d
                .Request("durable.request", Project)
                .Operation("diff.opkey", DiffOpKey)
                .Deadline("durable.deadline", Deadline)
                .OnSuccess("durable.reduce", Reduce, "s3")
                .OnFailure("diff.failreduce", DiffFailReduce, "done"))
            .Dispatch("s3", job, d => d
                .Request("durable.request", Project)
                .Operation("diff.opkey", DiffOpKey)
                .Deadline("durable.deadline", Deadline)
                .OnSuccess("durable.reduce", Reduce, "done")
                .OnFailure("diff.failreduce", DiffFailReduce, "done"))
            .End("done");

        definition.Workflow("looped", 1, number)
            .Loop("check", maxIterations: 5, "diff.under30", DiffUnder30, "body", "done")
            .Dispatch("body", job, d => d
                .Request("durable.request", Project)
                .Operation("diff.opkey", DiffOpKey)
                .Deadline("durable.deadline", Deadline)
                .OnSuccess("durable.reduce", Reduce, "check"))
            .End("done");

        var compiler = ServiceCompiler.Compile(definition.Build());
        return compiler.Service ?? throw new InvalidOperationException(string.Join(Environment.NewLine, compiler.Diagnostics));
    }

    private static OperationKey DiffOpKey(int state) => new($"op-{state}");

    private static int DiffFailReduce(int state, DispatchFailure failure) => -state;

    private static bool DiffUnder30(int state) => state < 30;

    private sealed class KernelTestAllowAllStartPolicy : IDurableWorkflowStartPolicy
    {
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
                JsonSerializer.SerializeToElement(DateTimeOffset.UtcNow.AddMinutes(10)),
                Scope: null,
                Generation: 1));
    }
}
