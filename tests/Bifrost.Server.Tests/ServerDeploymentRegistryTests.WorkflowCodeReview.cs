// =============================================================================
// <copyright file="ServerDeploymentRegistryTests.WorkflowCodeReview.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Text.Json;
using Bifrost.Contracts.Generated;
using Bifrost.Postgres;
using Bifrost.Tests.Shared;
using Microsoft.Extensions.DependencyInjection;
using Npgsql;

namespace Bifrost.Server.Tests;

/// <summary>
/// Server-host end-to-end tests for issue #708: stored turns-without-progress fault limits
/// across step leases and due timers, excluding database outages (U-12).
/// </summary>
public sealed partial class ServerDeploymentRegistryTests
{
    /// <summary>
    /// On the server host, a simulated database outage during step execution never increments
    /// <c>no_progress_faults</c>, while repeated non-database host faults reach the stored limit
    /// and move the run to <c>ReviewRequired</c> with evidence and no held slot.
    /// </summary>
    [Test]
    public async Task ServerHostNoProgressLimitMovesFaultingStepToReviewWhileSkippingDbOutages()
    {
        await using var db = await PrivateDatabase.CreateAsync(RequireDatabase());
        await using var worker = await StartSdkWorkerAsync("server-np-step-worker", builder => builder
            .AddJobContract(PortableContract())
            .AddRawJobHandler("add", 1, (_, input, _) => ValueTask.FromResult(input), PortableSchema, PortableSchema));
        await using var server = await StartClientHostAsync(db.ConnectionString);
        var runtime = server.App.Services.GetRequiredService<ServerWorkflowRuntime>();
        var registry = server.App.Services.GetRequiredService<ServerDeploymentRegistry>();
        await registry.RegisterDeploymentAsync(PortableTenant, new ServerRegisterDeploymentRequest { DeploymentId = "dep-server-np-step", BaseUri = worker.BaseUri });
        await PublishAndActivateAsync(server.BaseUri, PortableProgram(ChainFlow()));

        int attempt = 0;
        var dbFaultSeen = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var firstHostFaultSeen = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var secondHostFaultSeen = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        runtime.MaxNoProgressTurns = 2;
        runtime.BeforeStepGrantExecutionProbe = (_, _) =>
        {
            int n = Interlocked.Increment(ref attempt);
            if (n == 1)
            {
                dbFaultSeen.TrySetResult();
                throw new NpgsqlException("server-db-outage");
            }

            if (n == 2)
            {
                firstHostFaultSeen.TrySetResult();
                throw new InvalidOperationException("server-step-fault-1");
            }

            secondHostFaultSeen.TrySetResult();
            throw new InvalidOperationException("server-step-fault-2");
        };

        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        await runtime.StartWorkflowAsync(PortableTenant, PortableStart("chain-flow", "server-np-step", count: 1));
        await dbFaultSeen.Task.WaitAsync(cts.Token);
        await WaitForServerFaultCountAsync(db.ConnectionString, "server-np-step", expectedFaults: 0, cts.Token);

        await ExpireServerTenantLeasesAsync(db.ConnectionString, cts.Token);
        await runtime.RecoverInFlightWorkflowsAsync(cts.Token);
        await firstHostFaultSeen.Task.WaitAsync(cts.Token);
        await WaitForServerFaultCountAsync(db.ConnectionString, "server-np-step", expectedFaults: 1, cts.Token);

        await ExpireServerTenantLeasesAsync(db.ConnectionString, cts.Token);
        await runtime.RecoverInFlightWorkflowsAsync(cts.Token);
        await secondHostFaultSeen.Task.WaitAsync(cts.Token);

        var settled = await runtime.AttachWorkflowAsync(PortableTenant, "chain-flow", 1, "server-np-step", cts.Token);
        await Assert.That(settled).IsNotNull();
        await Assert.That(settled!.Status).IsEqualTo(ServerWorkflowRunStatus.ReviewRequired);
        await Assert.That(await DecisionFailuresAsync(db.ConnectionString))
            .Contains("NoProgressLimitReached (2): InvalidOperationException: server-step-fault-2");
        await Assert.That(await CountAsync(
            db.ConnectionString, "SELECT count(*) FROM bifrost_server.workflow_slot WHERE tenant = $1", PortableTenant))
            .IsEqualTo(0L);
    }

    /// <summary>
    /// On the server host, repeated non-database host faults while serving a due sleep timer
    /// move the waiting run to <c>ReviewRequired</c> at the stored limit with its queue row cleared.
    /// </summary>
    [Test]
    public async Task ServerHostNoProgressLimitMovesFaultingDueTimerToReview()
    {
        await using var db = await PrivateDatabase.CreateAsync(RequireDatabase());
        await using var worker = await StartSdkWorkerAsync("server-np-timer-worker", builder => builder
            .AddJobContract(PortableContract())
            .AddRawJobHandler("add", 1, (_, input, _) => ValueTask.FromResult(input), PortableSchema, PortableSchema));
        await using var server = await StartClientHostAsync(db.ConnectionString);
        var runtime = server.App.Services.GetRequiredService<ServerWorkflowRuntime>();
        var registry = server.App.Services.GetRequiredService<ServerDeploymentRegistry>();
        await registry.RegisterDeploymentAsync(PortableTenant, new ServerRegisterDeploymentRequest { DeploymentId = "dep-server-np-timer", BaseUri = worker.BaseUri });
        await PublishAndActivateAsync(server.BaseUri, PortableProgram(ServerTimerFlow()));

        runtime.MaxNoProgressTurns = 2;
        runtime.BeforeDueWaitItemProbe = _ => throw new InvalidOperationException("server-timer-fault");

        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        await runtime.StartWorkflowAsync(PortableTenant, PortableStart("timer-np-flow", "server-np-timer", count: 1));
        _ = await WaitForRunAsync(runtime, "timer-np-flow", "server-np-timer", static r => r.Status == ServerWorkflowRunStatus.Waiting);

        await MakeServerTimersDueAsync(db.ConnectionString, cts.Token);
        await TryRecoverDueWaitsAsync(runtime, cts.Token);
        await WaitForServerFaultCountAsync(db.ConnectionString, "server-np-timer", expectedFaults: 1, cts.Token);

        await MakeServerTimersDueAsync(db.ConnectionString, cts.Token);
        await TryRecoverDueWaitsAsync(runtime, cts.Token);

        var settled = await runtime.AttachWorkflowAsync(PortableTenant, "timer-np-flow", 1, "server-np-timer", cts.Token);
        await Assert.That(settled).IsNotNull();
        await Assert.That(settled!.Status).IsEqualTo(ServerWorkflowRunStatus.ReviewRequired);
        await Assert.That(await DecisionFailuresAsync(db.ConnectionString))
            .Contains("NoProgressLimitReached (2): InvalidOperationException: server-timer-fault");
        await Assert.That(await CountAsync(
            db.ConnectionString, "SELECT count(*) FROM bifrost_server.workflow_queue WHERE tenant = $1 AND scope = 'server-np-timer'", PortableTenant))
            .IsEqualTo(0L);
    }

    private static async Task TryRecoverDueWaitsAsync(ServerWorkflowRuntime runtime, CancellationToken ct)
    {
        try
        {
            await runtime.RecoverInFlightWorkflowsAsync(ct);
        }
        catch (ServerWorkflowRuntime.DueWaitNotServedException)
        {
        }
    }

    private static string ServerTimerFlow() =>
        Flow(
            "timer-np-flow",
            "nap",
            """{"kind":"Sleep","key":"nap","routes":[{"kind":"Next","label":"next","target":"finish"}],"duration":{"kind":"literal","value":{"type":"duration","value":"PT3600S"}}}""");

    private static async Task ExpireServerTenantLeasesAsync(string connectionString, CancellationToken ct)
    {
        await using var scope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(connectionString, ct);
        await using var cmd = new NpgsqlCommand(
            "UPDATE bifrost_server.workflow_run SET lease_expires_at = clock_timestamp() - interval '1 minute' WHERE tenant = $1 AND lease_id IS NOT NULL",
            scope.Connection);
        PgParamBuilder.For(cmd.Parameters).Text(PortableTenant);
        _ = await cmd.ExecuteNonQueryAsync(ct);
    }

    private static async Task MakeServerTimersDueAsync(string connectionString, CancellationToken ct)
    {
        await using var scope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(connectionString, ct);
        _ = await RunGatedFixtureWrite.MakeWaitsDueAsync(scope.Connection, PortableTenant, cancellationToken: ct);
    }

    private static async Task WaitForServerFaultCountAsync(string connectionString, string scope, int expectedFaults, CancellationToken ct)
    {
        await using var connScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(connectionString, ct);
        await DeterministicLatch.PollUntilAsync(
            async token =>
            {
                await using var cmd = new NpgsqlCommand(
                    "SELECT no_progress_faults FROM bifrost_server.workflow_run WHERE tenant = $1 AND scope = $2",
                    connScope.Connection);
                PgParamBuilder.For(cmd.Parameters).Text(PortableTenant).Text(scope);
                return await cmd.ExecuteScalarAsync(token) is int current
                    && (expectedFaults == 0 ? current == 0 : current >= expectedFaults);
            },
            TimeSpan.FromSeconds(15),
            ct);
    }
}
