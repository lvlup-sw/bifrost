// =============================================================================
// <copyright file="WorkflowCoordinatorTests.KernelCallerTxAdmission.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Collections.Concurrent;
using System.Data;
using System.Text.Json;
using Bifrost.Contracts;
using Bifrost.Durable.Allocation;
using Bifrost.Durable.Workflow;
using Bifrost.Durable.Workflow.Supervisor;
using Bifrost.Execution;
using Bifrost.Postgres;
using Bifrost.Services;
using Bifrost.Services.Compilation;
using Microsoft.Extensions.DependencyInjection;
using Npgsql;

namespace Bifrost.Durable.Tests;

public sealed partial class WorkflowCoordinatorTests
{
    /// <summary>
    /// Two callers hold their start transactions open on one pool without a pending limit. The second start has a lock
    /// timeout, so a wait for the first caller fails the test. A start through the lanes also runs to its end while both
    /// transactions are open.
    /// </summary>
    [Test]
    public async Task KernelCallerTransactionStartsOnAnUnlimitedPoolDoNotWaitForEachOther()
    {
        string schema = "kcun" + Guid.NewGuid().ToString("N")[..16];
        var service = Compile();
        var handle = RunHandle(service);
        var policy = new PerDeliveryTransactionPolicy();
        try
        {
            await using var fixture = await StartCallerAdmissionFixtureAsync(
                schema, service, policy, new() { Pool = int.MaxValue, PerTenant = int.MaxValue }, static (value, _) => ValueTask.FromResult(value + 10));
            var client = CallerAdmissionClient(fixture, policy);
            await using var firstConnectionScope = await WorkflowConnectionScope.OpenAsync(fixture.Database);
            var firstConnection = firstConnectionScope.Connection;
            await using var secondConnectionScope = await WorkflowConnectionScope.OpenAsync(fixture.Database);
            var secondConnection = secondConnectionScope.Connection;
            await using var first = await firstConnection.BeginTransactionAsync(IsolationLevel.ReadCommitted);
            await using var second = await secondConnection.BeginTransactionAsync(IsolationLevel.ReadCommitted);
            await SetLockTimeoutAsync(second);

            var stagedFirst = (StagedWorkflowStart<int>.Accepted)await client.StageStartAsync(handle, 1, "open-1", first);
            var stagedSecond = (StagedWorkflowStart<int>.Accepted)await client.StageStartAsync(handle, 2, "open-2", second);
            var lane = (WorkflowStartResult.Accepted)await client.StartWorkflowAsync(handle, 3, "lane-1").AsTask().WaitAsync(TimeSpan.FromSeconds(20));
            await WaitForCallerAdmissionSuccessAsync(fixture, lane.Receipt);

            await FencedCommit.CommitOnceAsync(second);
            await stagedSecond.AfterCommitAsync();
            await WaitForCallerAdmissionSuccessAsync(fixture, stagedSecond.Receipt);
            await FencedCommit.CommitOnceAsync(first);
            await stagedFirst.AfterCommitAsync();
            await WaitForCallerAdmissionSuccessAsync(fixture, stagedFirst.Receipt);
        }
        finally
        {
            await DropCarrierSchemasAsync(schema);
        }
    }

    /// <summary>
    /// One run holds the only place of the pool, so each accepted start stays pending. Starts in caller transactions and
    /// starts through the lanes then race for a small number of pending places. One case limits the pool and one case
    /// limits the tenant.
    /// </summary>
    [Test]
    [Arguments(3, int.MaxValue)]
    [Arguments(int.MaxValue, 3)]
    public async Task KernelCallerTransactionStartsNeverExceedAPendingLimit(int poolLimit, int tenantLimit)
    {
        string schema = "kclm" + Guid.NewGuid().ToString("N")[..16];
        var service = Compile();
        var handle = RunHandle(service);
        var policy = new PerDeliveryTransactionPolicy();
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        try
        {
            await using var fixture = await StartCallerAdmissionFixtureAsync(
                schema, service, policy, new() { Pool = poolLimit, PerTenant = tenantLimit }, async (value, token) =>
                {
                    entered.TrySetResult();
                    await release.Task.WaitAsync(token);
                    return value + 10;
                });
            await ExerciseStartLanesAsync(fixture);
        }
        finally
        {
            release.TrySetResult();
            await DropCarrierSchemasAsync(schema);
        }

        async Task ExerciseStartLanesAsync(Fixture fixture)
        {
            var client = CallerAdmissionClient(fixture, policy);
            var holder = (WorkflowStartResult.Accepted)await client.StartWorkflowAsync(handle, 1, "holder");
            await entered.Task.WaitAsync(TimeSpan.FromSeconds(30));

            var accepted = new ConcurrentBag<WorkflowStartReceipt>();
            var refused = new ConcurrentBag<JobStartFailure>();
            using var gate = new Barrier(12);
            await Task.WhenAll(Enumerable.Range(0, 12).Select(index => Task.Run(() => StartLaneAsync(index))));

            await Assert.That(accepted.Count).IsEqualTo(3);
            await Assert.That(refused.Count).IsEqualTo(9);
            await Assert.That(refused.All(static reason => reason == JobStartFailure.Full)).IsTrue();
            await Assert.That((long)(await fixture.ExecuteEffectFixtureSqlAsync(
                "SELECT count(*) FROM bifrost_server.workflow_queue WHERE pool = $1 AND queue_kind = 0", fixture.PhysicalPool))!).IsEqualTo(3L);

            release.TrySetResult();
            foreach (var receipt in accepted.Append(holder.Receipt))
            {
                await WaitForCallerAdmissionSuccessAsync(fixture, receipt);
            }

            async Task StartLaneAsync(int index)
            {
                gate.SignalAndWait();
                if (index % 3 == 0)
                {
                    var result = await client.StartWorkflowAsync(handle, index + 2, $"lane-{index}");
                    if (result is WorkflowStartResult.Accepted laneAccepted)
                    {
                        accepted.Add(laneAccepted.Receipt);
                    }
                    else
                    {
                        refused.Add(((WorkflowStartResult.Rejected)result).Reason);
                    }

                    return;
                }

                await using var connectionScope = await WorkflowConnectionScope.OpenAsync(fixture.Database);
                var connection = connectionScope.Connection;
                await using var transaction = await connection.BeginTransactionAsync(IsolationLevel.ReadCommitted);
                var staged = await client.StageStartAsync(handle, index + 2, $"caller-{index}", transaction);
                await using (var work = new NpgsqlCommand("SELECT pg_sleep(0.02)", connection, transaction))
                {
                    await work.ExecuteNonQueryAsync();
                }

                await FencedCommit.CommitOnceAsync(transaction);
                if (staged is StagedWorkflowStart<int>.Accepted callerAccepted)
                {
                    await callerAccepted.AfterCommitAsync();
                    accepted.Add(callerAccepted.Receipt);
                }
                else
                {
                    refused.Add(((StagedWorkflowStart<int>.Rejected)staged).Reason);
                }
            }
        }
    }

    /// <summary>
    /// The admission check of a start does not test that the pool row exists. A start on a pool without a row is accepted
    /// and its queue row waits, with a pending limit and without one.
    /// A bounded admission holds a ticket until the deferred trigger promotes it at commit.
    /// </summary>
    [Test]
    [Arguments(64)]
    [Arguments(int.MaxValue)]
    public async Task KernelCallerTransactionStartOnAMissingPoolRowIsStillAccepted(int limit)
    {
        string schema = "kcmp" + Guid.NewGuid().ToString("N")[..16];
        var service = Compile();
        var handle = RunHandle(service);
        var policy = new PerDeliveryTransactionPolicy();
        try
        {
            await using var fixture = await StartCallerAdmissionFixtureAsync(
                schema, service, policy, new() { Pool = limit, PerTenant = limit }, static (value, _) => ValueTask.FromResult(value + 10));
            var client = CallerAdmissionClient(fixture, policy);
            await using var connectionScope = await WorkflowConnectionScope.OpenAsync(fixture.Database);
            var connection = connectionScope.Connection;
            await using var transaction = await connection.BeginTransactionAsync(IsolationLevel.ReadCommitted);
            await using (var remove = new NpgsqlCommand("DELETE FROM bifrost_allocation.pool WHERE pool = $1", connection, transaction))
            {
                PgParamBuilder.For(remove.Parameters).Text(fixture.PhysicalPool);
                await Assert.That(await remove.ExecuteNonQueryAsync()).IsEqualTo(1);
            }

            var staged = await client.StageStartAsync(handle, 5, "missing-pool", transaction);
            await Assert.That(staged).IsTypeOf<StagedWorkflowStart<int>.Accepted>();
            await using (var queued = new NpgsqlCommand(
                "SELECT count(*) FROM bifrost_server.workflow_queue WHERE pool = $1 AND queue_kind = $2", connection, transaction))
            {
                PgParamBuilder.For(queued.Parameters).Text(fixture.PhysicalPool).Int(limit == int.MaxValue ? 0 : 7);
                await Assert.That((long)(await queued.ExecuteScalarAsync())!).IsEqualTo(1L);
            }

            await transaction.RollbackAsync();
        }
        finally
        {
            await DropCarrierSchemasAsync(schema);
        }
    }

    /// <summary>
    /// A pending limit refuses only a start whose first step is a job. A start that begins with a fork has no step of its
    /// own to count, so it is accepted, and its arms are pending rows of the pool above the limit.
    /// </summary>
    [Test]
    public async Task KernelCallerTransactionStartThatBeginsWithAForkIsNotRefusedByAPendingLimit()
    {
        string schema = "kcfk" + Guid.NewGuid().ToString("N")[..16];
        var service = Compile(fork: true);
        var handle = RunHandle(service);
        var policy = new PerDeliveryTransactionPolicy();
        try
        {
            await using var fixture = await StartCallerAdmissionFixtureAsync(
                schema, service, policy, new() { Pool = 2, PerTenant = 2 }, static (value, _) => ValueTask.FromResult(value));
            var client = CallerAdmissionClient(fixture, policy);
            await using var connectionScope = await WorkflowConnectionScope.OpenAsync(fixture.Database);
            var connection = connectionScope.Connection;
            await using var transaction = await connection.BeginTransactionAsync(IsolationLevel.ReadCommitted);
            foreach (string key in new[] { "fork-0", "fork-1", "fork-2" })
            {
                await Assert.That(await client.StageStartAsync(handle, 1, key, transaction)).IsTypeOf<StagedWorkflowStart<int>.Accepted>();
            }

            await using (var pending = new NpgsqlCommand(
                "SELECT count(*) FROM bifrost_server.workflow_queue WHERE pool = $1 AND queue_kind = 0 AND not_before IS NULL", connection, transaction))
            {
                PgParamBuilder.For(pending.Parameters).Text(fixture.PhysicalPool);
                await Assert.That((long)(await pending.ExecuteScalarAsync())!).IsEqualTo(6L);
            }

            await transaction.RollbackAsync();
        }
        finally
        {
            await DropCarrierSchemasAsync(schema);
        }
    }

    /// <summary>
    /// A start of a newer generation returns the pool place of the run that it replaces, so its transaction holds the pool
    /// row, also on a pool without a pending limit. The row is free again when the caller ends the transaction.
    /// </summary>
    [Test]
    public async Task KernelCallerTransactionStartThatReplacesARunHoldsThePoolRow()
    {
        string schema = "kcgn" + Guid.NewGuid().ToString("N")[..16];
        var service = Compile();
        var handle = RunHandle(service);
        var policy = new PerDeliveryTransactionPolicy();
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        try
        {
            await using var fixture = await StartCallerAdmissionFixtureAsync(
                schema, service, policy, new() { Pool = int.MaxValue, PerTenant = int.MaxValue }, async (value, token) =>
                {
                    entered.TrySetResult();
                    await release.Task.WaitAsync(token);
                    return value + 10;
                });
            var client = CallerAdmissionClient(fixture, policy);
            policy.Run = ("replaced", 1);
            _ = (WorkflowStartResult.Accepted)await client.StartWorkflowAsync(handle, 1, "generation-1");
            await entered.Task.WaitAsync(TimeSpan.FromSeconds(30));
            await using var connectionScope = await WorkflowConnectionScope.OpenAsync(fixture.Database);
            var connection = connectionScope.Connection;
            await using var transaction = await connection.BeginTransactionAsync(IsolationLevel.ReadCommitted);

            policy.Run = ("replaced", 2);
            var staged = await client.StageStartAsync(handle, 2, "generation-2", transaction);

            await Assert.That(staged).IsTypeOf<StagedWorkflowStart<int>.Accepted>();
            await Assert.That(await PoolRowIsFreeAsync(fixture)).IsFalse();
            await transaction.RollbackAsync();
            await Assert.That(await PoolRowIsFreeAsync(fixture)).IsTrue();
        }
        finally
        {
            release.TrySetResult();
            await DropCarrierSchemasAsync(schema);
        }
    }

    private static async Task<bool> PoolRowIsFreeAsync(Fixture fixture)
    {
        await using var command = fixture.Database.CreateCommand("SELECT 1 FROM bifrost_allocation.pool WHERE pool = $1 FOR NO KEY UPDATE NOWAIT");
        PgParamBuilder.For(command.Parameters).Text(fixture.PhysicalPool);
        try
        {
            return await command.ExecuteScalarAsync() is not null;
        }
        catch (PostgresException error) when (error.SqlState == PostgresErrorCodes.LockNotAvailable)
        {
            return false;
        }
    }

    private static Task<Fixture> StartCallerAdmissionFixtureAsync(
        string schema,
        CompiledService service,
        PerDeliveryTransactionPolicy policy,
        WorkflowPendingLimits pending,
        Func<int, CancellationToken, ValueTask<int>> worker) =>
        Fixture.StartAsync(
            service: service,
            providerSchema: schema,
            physicalPool: Pool + schema,
            pending: pending,
            supervisedLimits: NewSupervisorLimits(),
            polling: new SupervisorPollingPolicy { Interval = TimeSpan.FromMilliseconds(15), MaxOwned = 8, ScanBatch = 16 },
            effects: true,
            effectPlan: new FixtureRerunEffectPlan(),
            productionFastPath: true,
            useWorkflowKernel: true,
            configureProducer: services => services.AddSingleton<IDurableWorkflowStartPolicy>(policy),
            inProcessWorker: (value, _, token) => worker(value, token));

    private static DurableWorkflowClient CallerAdmissionClient(Fixture fixture, PerDeliveryTransactionPolicy policy) =>
        new(fixture.Coordinator, policy, new RemoteJobPrincipal { TenantId = Guid.NewGuid().ToString("N"), ActorId = "author" }, JsonSerializerOptions.Web);

    private static async Task SetLockTimeoutAsync(NpgsqlTransaction transaction)
    {
        await using var command = new NpgsqlCommand("SET LOCAL lock_timeout = '3s'", transaction.Connection, transaction);
        await command.ExecuteNonQueryAsync();
    }

    private static Task WaitForCallerAdmissionSuccessAsync(Fixture fixture, WorkflowStartReceipt receipt)
    {
        var identity = IdentityFromReceipt(receipt);
        return fixture.WaitForAsync("a start of the caller admission test", async () =>
        {
            var snapshot = await fixture.ReadRunOrKernelAsync(identity);
            return snapshot?.TerminalOutcome == EdgeKind.Success ? snapshot.Id : null;
        });
    }
}
