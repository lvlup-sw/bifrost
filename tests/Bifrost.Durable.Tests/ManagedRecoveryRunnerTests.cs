using Bifrost.Postgres;
using Npgsql;

using Bifrost.Durable.Workflow.Recovery;
using Bifrost.Durable.Workflow.Supervisor;
using Bifrost.Durable.Workflow.Supervisor.Runner;

namespace Bifrost.Durable.Tests;

/// <summary>Runs the trusted worker runner under a managed epoch, with its ledger on the workload cluster.</summary>
public sealed partial class WorkflowCoordinatorTests
{
    [Test]
    [NotInParallel]
    public async Task ManagedRunner_LedgerOnWorkloadCluster_AcceptsCurrentEpochAndRefusesStaleLaunchAndStop()
    {
        var primary = Environment.GetEnvironmentVariable(ConnectionVariable)!;
        await using var workload = BifrostNpgsqlDataSourceDefaults.CreatePooled(primary);
        var installation = $"managed-runner-{Guid.NewGuid():N}";
        var gate = ManagedRecoveryFixture.Gate(workload, installation, ManagedRecoveryFixture.HighWaterDirectory());
        var recovery = new RecoveryRuntimeSession(gate, new RecoveryEpoch(installation, 1));
        var ledgerConnection = await ManagedRecoveryFixture.CreateDatabaseAsync(primary);
        try
        {
            var epoch = await gate.StartAsync();
            var capture = new SupervisorRunner { CaptureOnly = true, ExpectedRecoveryEpoch = epoch };
            await using var fixture = await Fixture.StartAsync(supervisedRunner: capture, supervisedLimits: NewSupervisorLimits(),
                recovery: recovery);
            capture.VerifyAuthority = fixture.Supervisor.VerifyLaunchAuthorityAsync;
            var claim = await StartSupervisedAsync(fixture);
            await fixture.Supervisor.AdvanceAsync(claim);
            var request = capture.CapturedRequest!;
            await Assert.That(request.RecoveryEpoch).IsEqualTo(epoch);

            await using var ledger = BifrostNpgsqlDataSourceDefaults.CreatePooled(ledgerConnection);
            await TrustedWorkerRunner.MigrateAsync(ledger);
            var backend = new RunnerIsolationBackend(ledger, epoch, loseResponses: false);
            var runner = fixture.NewTrustedRunner(ledger, new RunnerDeployments(), backend, recovery);
            await runner.VerifyStorageAsync();

            var accepted = await runner.StartAsync(request, claim, CancellationToken.None);
            await Assert.That(accepted.State).IsEqualTo(IsolatedWorkerState.Running);
            await Assert.That(accepted.RecoveryEpoch).IsEqualTo(epoch);

            await Assert.That(await fixture.Supervisor.VerifyLaunchAuthorityAsync(claim, request.LaunchId)).IsTrue();
            await using (var move = workload.CreateCommand("UPDATE bifrost_allocation.managed_epoch SET epoch = 2 WHERE installation = $1"))
            {
                PgParamBuilder.For(move.Parameters).Text(installation);
                await move.ExecuteNonQueryAsync();
            }

            var staleStop = await runner.StopAsync(request.LaunchId, claim, epoch, CancellationToken.None);
            await Assert.That(staleStop.State).IsEqualTo(IsolatedWorkerState.Unknown);
            await Assert.That(backend.Stops).IsEqualTo(0);
            await Assert.That(recovery.Epoch).IsEqualTo(new RecoveryEpoch(installation, 2));

            var staleLaunch = await runner.StartAsync(request, claim, CancellationToken.None);
            await Assert.That(staleLaunch.State).IsEqualTo(IsolatedWorkerState.Unknown);
            await Assert.That(backend.Creates).IsEqualTo(1);
            await Assert.That(await fixture.Supervisor.VerifyLaunchAuthorityAsync(claim, request.LaunchId)).IsFalse();
        }
        finally
        {
            await ManagedRecoveryFixture.DropDatabaseAsync(ledgerConnection);
        }
    }
}
