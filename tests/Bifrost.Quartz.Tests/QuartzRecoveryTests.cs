using Bifrost.Postgres;
using Microsoft.Extensions.DependencyInjection;

using Npgsql;
using Quartz;

using Bifrost.Durable.Workflow.Recovery;
using Bifrost.Durable.Workflow.Scheduling;
using Bifrost.Execution.Scheduling;
using Bifrost.Services;
using Bifrost.Services.Scheduling;
using Bifrost.Testing;

namespace Bifrost.Quartz.Tests;

[Bifrost.Conventions.LockWaitTimingControl]
public sealed partial class QuartzWakeTests
{
    private const string IndependentConnectionVariable = "BIFROST_RECOVERY_CONTROL_TEST_CONN";

    [Test]
    [QuartzPostgresRequired]
    [IndependentControlRequired]
    public async Task ProtectedQuartzDrainsInFlightWritesAndRejectsOldLoginsAfterFence()
    {
        await using var workload = BifrostNpgsqlDataSourceDefaults.CreatePooled(Environment.GetEnvironmentVariable(ConnectionVariable) ?? throw new InvalidOperationException("Expected non-null value."));
        var controlConnection = Environment.GetEnvironmentVariable(IndependentConnectionVariable) ?? throw new InvalidOperationException("Expected non-null value.");
        await using var owner = BifrostNpgsqlDataSourceDefaults.CreatePooled(controlConnection);
        using var timeout = new CancellationTokenSource(TimeSpan.FromMinutes(3));
        var ct = timeout.Token;
        var schema = $"quartz_{Guid.NewGuid():N}";
        var oldLogin = schema + "_old";
        var newLogin = schema + "_new";
        var oldPassword = Guid.NewGuid().ToString("N");
        var newPassword = Guid.NewGuid().ToString("N");
        var prefix = schema + ".qrtz_";
        var due = DateTimeOffset.FromUnixTimeMilliseconds(DateTimeOffset.UtcNow.ToUnixTimeMilliseconds());
        var recovery = new PostgresRecoveryRuntimeGate(owner, workload, new FixtureRevocation());
        var issued = await recovery.InitializeAsync(schema, ct);
        var journal = new PostgresWorkflowScheduleJournal(workload);
        await journal.InitializeAsync(ct);
        await using (var admin = await WorkflowConnectionScope.OpenAsync(owner, ct))
        await using (var setup = new NpgsqlBatch(admin.Connection))
        {
            setup.BatchCommands.Add(new NpgsqlBatchCommand($"CREATE SCHEMA {PgIdentifier.Quote(schema)}"));
            setup.BatchCommands.Add(new NpgsqlBatchCommand(Bifrost.Tests.Shared.AsyncResourceStack.CreateRoleSql(oldLogin, $"LOGIN PASSWORD '{oldPassword}'")));
            setup.BatchCommands.Add(new NpgsqlBatchCommand(Bifrost.Tests.Shared.AsyncResourceStack.CreateRoleSql(newLogin, $"LOGIN PASSWORD '{newPassword}'")));
            setup.BatchCommands.Add(new NpgsqlBatchCommand(
                $"GRANT EXECUTE ON FUNCTION pg_catalog.pg_control_system() TO {PgIdentifier.Quote(oldLogin)}, {PgIdentifier.Quote(newLogin)}"));
            await setup.ExecuteNonQueryAsync(ct);
        }

        var bootstrap = CreateHost(journal, new QuartzWakeOptions
        {
            Service = schema,
            ConnectionString = controlConnection,
            TablePrefix = prefix,
            ProvisionQuartzSchema = true,
        });
        await using (var bootstrapOwner = (IAsyncDisposable)bootstrap)
        {
            _ = await bootstrap.Services.GetRequiredService<ISchedulerFactory>().GetScheduler(ct);
        }

        await PostgresQuartzRecoveryFence.EnrollAsync(recovery, owner, prefix, issued, oldLogin, ct);
        var oldSession = new RecoveryRuntimeSession(recovery, issued);
        var oldOptions = Options(oldLogin);
        var protectedJournal = new PostgresWorkflowScheduleJournal(workload, recovery: oldSession);
        await protectedJournal.RegisterAsync(new WorkflowSchedule(new(schema, "tenant", "protected-report"),
            new("protected-report", 1, new("report", 1), CadenceDefinition.Once(due), "UTC", MissedOccurrencePolicy.Skip, null,
                new("report.request", [PlatformSchemas.Occurrence], "report.input")), new('a', 64), due.AddMinutes(-1),
            TimeSpan.FromMinutes(5), TimeSpan.FromMinutes(10)), ct);
        var host = CreateHost(protectedJournal, oldOptions, oldSession);
        await using (var hostOwner = (IAsyncDisposable)host)
        {
            await host.StartAsync(ct);
            var scheduler = await host.Services.GetRequiredService<ISchedulerFactory>().GetScheduler(ct);
            await Assert.That(await scheduler.GetJobDetail(new JobKey("reconcile", "bifrost-workflow-wake"), ct)).IsNotNull();
            var claim = await WaitForClaimAsync(protectedJournal, schema, due, ct);
            await Assert.That(claim.Occurrence.NominalAt).IsEqualTo(due);
            await Assert.That(await protectedJournal.SettleAsync(claim, ScheduleSettlement.Delivered, due, cancellationToken: ct)).IsTrue();
            await host.StopAsync(ct);
        }

        await using var oldConnectionScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(oldOptions.ConnectionString, ct);
        var oldConnection = oldConnectionScope.Connection;
        await using var transaction = await oldConnection.BeginTransactionAsync(ct);
        await using (var write = new NpgsqlCommand($"INSERT INTO {PgIdentifier.Quote(schema)}.qrtz_locks VALUES ('fixture', 'before-pause')", oldConnection, transaction))
        {
            await write.ExecuteNonQueryAsync(ct);
        }

        var pausing = recovery.PauseClaimsAsync(issued, ct);
        await Task.Delay(150, ct);
        await Assert.That(pausing.IsCompleted).IsFalse();
        await FencedCommit.CommitOnceAsync(transaction, ct);
        await Assert.That((await pausing).Phase).IsEqualTo(RecoveryRuntimePhase.Paused);
        await AssertLoginRefusedAsync(oldConnection, "paused");

        var replacement = await recovery.FenceAsync(new(issued, "fixture-revocation", "fixture-point", DateTimeOffset.UtcNow), ct);
        await Assert.ThrowsAsync<RecoveryGateException>(() =>
            PostgresQuartzRecoveryFence.EnrollAsync(recovery, owner, prefix, replacement, oldLogin, ct));
        await PostgresQuartzRecoveryFence.EnrollAsync(recovery, owner, prefix, replacement, newLogin, ct);
        await AssertLoginRefusedAsync(oldConnection, "superseded");

        var current = new RecoveryRuntimeSession(recovery, replacement);
        var replacementHost = CreateHost(new PostgresWorkflowScheduleJournal(workload, recovery: current), Options(newLogin), current);
        await using var replacementOwner = (IAsyncDisposable)replacementHost;
        await replacementHost.StartAsync(ct);
        var replacementScheduler = await replacementHost.Services.GetRequiredService<ISchedulerFactory>().GetScheduler(ct);
        await Assert.That(await replacementScheduler.GetJobDetail(new JobKey("reconcile", "bifrost-workflow-wake"), ct)).IsNotNull();
        await replacementHost.StopAsync(ct);

        await using (var removeFence = owner.CreateCommand($"ALTER TABLE {PgIdentifier.Quote(schema)}.qrtz_scheduler_state DISABLE TRIGGER bifrost_quartz_epoch"))
        {
            await removeFence.ExecuteNonQueryAsync(ct);
        }

        var unfenced = CreateHost(new PostgresWorkflowScheduleJournal(workload, recovery: current), Options(newLogin), current);
        await using var unfencedOwner = (IAsyncDisposable)unfenced;
        await Assert.ThrowsAsync<RecoveryGateException>(() => unfenced.StartAsync(ct));

        await using (var conditional = owner.CreateCommand($"""
            CREATE OR REPLACE TRIGGER bifrost_quartz_epoch BEFORE INSERT OR UPDATE OR DELETE OR TRUNCATE ON {PgIdentifier.Quote(schema)}.qrtz_scheduler_state
                FOR EACH STATEMENT WHEN (false) EXECUTE FUNCTION bifrost_recovery_control.guard_quartz_mutation();
            ALTER TABLE {PgIdentifier.Quote(schema)}.qrtz_scheduler_state ENABLE ALWAYS TRIGGER bifrost_quartz_epoch;
            """))
        {
            await conditional.ExecuteNonQueryAsync(ct);
        }

        var skippedFence = CreateHost(new PostgresWorkflowScheduleJournal(workload, recovery: current), Options(newLogin), current);
        await using var skippedFenceOwner = (IAsyncDisposable)skippedFence;
        await Assert.ThrowsAsync<RecoveryGateException>(() => skippedFence.StartAsync(ct));

        QuartzWakeOptions Options(string login) => new()
        {
            Service = schema,
            ConnectionString = new NpgsqlConnectionStringBuilder(controlConnection)
            {
                Username = login,
                Password = login == oldLogin ? oldPassword : newPassword,
                Pooling = false,
            }.ConnectionString,
            TablePrefix = prefix,
            UseRecoveryFence = true,
            CalendarClock = new ExecutionHarness(due).Clock,
            WakeInterval = TimeSpan.FromMilliseconds(100),
            IdleWaitTime = TimeSpan.FromSeconds(1),
        };

        async Task AssertLoginRefusedAsync(NpgsqlConnection connection, string label)
        {
            await using var rejected = new NpgsqlCommand($"INSERT INTO {PgIdentifier.Quote(schema)}.qrtz_locks VALUES ('fixture', $1)", connection);
            PgParamBuilder.For(rejected.Parameters).Text(label);
            var error = await Assert.ThrowsAsync<PostgresException>(() => rejected.ExecuteNonQueryAsync(ct));
            await Assert.That(error!.SqlState).IsEqualTo(PostgresErrorCodes.InsufficientPrivilege);
        }
    }

    private sealed class FixtureRevocation : IRecoveryFenceAuthority
    {
        public ValueTask<bool> VerifyRevocationAsync(RecoveryFenceEvidence evidence, CancellationToken cancellationToken) => ValueTask.FromResult(true);
    }

    internal sealed class IndependentControlRequiredAttribute()
        : SkipAttribute($"Set {IndependentConnectionVariable} to a disposable independent PostgreSQL fixture")
    {
        public override Task<bool> ShouldSkip(TestRegisteredContext context) =>
            Task.FromResult(string.IsNullOrWhiteSpace(Environment.GetEnvironmentVariable(IndependentConnectionVariable)));
    }
}
