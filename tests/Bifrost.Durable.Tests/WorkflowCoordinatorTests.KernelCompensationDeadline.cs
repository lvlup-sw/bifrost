// =============================================================================
// <copyright file="WorkflowCoordinatorTests.KernelCompensationDeadline.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Collections.Concurrent;
using Bifrost.Builders;
using Bifrost.Contracts;
using Bifrost.Durable.Workflow;
using Bifrost.Execution;
using Bifrost.Postgres;
using Bifrost.Services;
using Bifrost.Services.Compilation;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Npgsql;

namespace Bifrost.Durable.Tests;

public sealed partial class WorkflowCoordinatorTests
{
    /// <summary>
    /// A compensation that states no deadline can begin at any time, so a retry after a delay of one hour runs. The test
    /// moves the stored instants of the parked retry one hour back, as if one hour passed.
    /// </summary>
    [Test]
    public async Task KernelCompensationWithNoStatedDeadlineRunsAfterADelayOfOneHour()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(45));
        var ct = timeout.Token;
        string baseConn = Environment.GetEnvironmentVariable(ConnectionVariable)!;
        string prefix = "kcdl" + Guid.NewGuid().ToString("N")[..12];
        string tenant = "tenant-" + prefix;
        string poolName = "deadline-pool-" + prefix;
        var undoCalls = new ConcurrentQueue<int>();

        await using var source = BifrostNpgsqlDataSourceDefaults.CreatePooled(baseConn);
        using var host = BuildKernelCompositionHost(
            source,
            CompileKernelDelayedUndoService(),
            prefix,
            tenant,
            poolName,
            useWorkflowKernel: true,
            InvokeSagaCompensationBindings,
            [
                ("forward-job", static (_, input, _, _) => input >= 20
                    ? throw new NonRetryableJobException("step-2-boom")
                    : ValueTask.FromResult(input + 20)),
                ("undo-job", (_, ordinal, _, _) =>
                {
                    undoCalls.Enqueue(ordinal);
                    return undoCalls.Count == 1 ? throw new InvalidOperationException("undo-boom") : ValueTask.FromResult(ordinal);
                }),
            ],
            proveAllCompensableVisits: true);
        try
        {
            await EnsureWorkflowStorageAsync(host.Services, ct);
            await host.StartAsync(ct);
            await using var scope = host.Services.CreateAsyncScope();
            var runs = scope.ServiceProvider.GetRequiredService<IWorkflowRunClient>();
            var handle = new WorkflowHandle<int>("kernel-delayed-undo", "delayed-undo", 1, Schema);

            var started = (WorkflowStartResult<int>.Accepted)await runs.StartAsync(handle, 5, "delayed-undo-1", ct);
            await Bifrost.Tests.Shared.DeterministicLatch.PollUntilAsync(
                async token => await LetOneHourPassForParkedUndoAsync(source, tenant, token) != 0,
                TestTiming.Deadline(TimeSpan.FromSeconds(40)),
                ct);

            _ = await started.Run.WaitForCompletionAsync(ct);
            await Assert.That(undoCalls.ToArray()).IsEquivalentTo(new[] { 1, 1 });
            await Assert.That(await ReadRollbackCompletedFlagAsync(
                host, source, prefix + "doc", tenant, started.Receipt, useWorkflowKernel: true, ct)).IsTrue();
            await host.StopAsync(ct);
        }
        finally
        {
            await DropMultiPoolRowsAndSchemasAsync(baseConn, prefix, [poolName]);
        }
    }

    private static async Task<int> LetOneHourPassForParkedUndoAsync(NpgsqlDataSource source, string tenant, CancellationToken ct)
    {
        await using var command = source.CreateCommand(
            """
            WITH moved AS (
                UPDATE bifrost_server.workflow_run AS r
                SET staged_dispatch = (r.staged_dispatch::jsonb
                    || jsonb_build_object('u', to_jsonb((r.staged_dispatch::jsonb->>'u')::timestamptz - interval '1 hour')))::text
                FROM bifrost_server.workflow_queue AS parked
                WHERE r.tenant = $1 AND NULLIF(r.staged_dispatch, '')::jsonb ? 'u'
                  AND parked.tenant = r.tenant AND parked.scope = r.scope AND parked.not_before IS NOT NULL
                RETURNING r.scope)
            UPDATE bifrost_server.workflow_queue AS q
            SET not_before = q.not_before - interval '1 hour'
            FROM moved
            WHERE q.tenant = $1 AND q.scope = moved.scope AND q.not_before IS NOT NULL
            """);
        PgParamBuilder.For(command.Parameters).Text(tenant);
        return await command.ExecuteNonQueryAsync(ct);
    }

    private static CompiledService CompileKernelDelayedUndoService()
    {
        var definition = Service.Create("kernel-delayed-undo");
        var number = new Schema<int>(Schema);
        var pool = definition.Pool("logical");
        var forward = definition.Job("forward-job", 1, number, number).In(pool).Recovery(JobRecovery.Idempotent).Handler("ksaga.fwd");
        var undo = definition.Job("undo-job", 1, number, number).In(pool).Recovery(JobRecovery.Idempotent).Handler("ksaga.undo");
        definition.Workflow("delayed-undo", 1, number)
            .Dispatch(
                "step-1",
                forward,
                d => d.Request("ksaga.id", KCompIdentity).Deadline("ksaga.dl", KCompMaxDeadline).OnSuccess("ksaga.rep", KCompReplace, "step-2"),
                p => p.CompensateJob("undo-step-1", undo, "ksaga.comp.req", KCompSagaReq, retry: new RetryPolicy(2, TimeSpan.FromHours(1))))
            .Dispatch(
                "step-2",
                forward,
                d => d.Request("ksaga.id", KCompIdentity).Deadline("ksaga.dl", KCompMaxDeadline).OnSuccess("ksaga.rep", KCompReplace, "done"))
            .End("done");
        var compiled = ServiceCompiler.Compile(definition.Build());
        return compiled.Service ?? throw new InvalidOperationException(string.Join(Environment.NewLine, compiled.Diagnostics));
    }
}
