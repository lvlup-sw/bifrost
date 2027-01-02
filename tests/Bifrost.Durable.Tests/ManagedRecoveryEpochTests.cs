using Bifrost.Postgres;
using Microsoft.Extensions.DependencyInjection;
using Npgsql;

using Bifrost.Durable.Workflow.Recovery;
using static Bifrost.Durable.Tests.ManagedRecoveryFixture;

namespace Bifrost.Durable.Tests;

/// <summary>Verifies the managed epoch row, the provider preflight and the stale-epoch refusals.</summary>
public sealed class ManagedRecoveryEpochTests
{
    [Test]
    [Arguments(ManagedCommitAcknowledgment.Asynchronous)]
    [Arguments(ManagedCommitAcknowledgment.Unknown)]
    public async Task StartAsync_LosslessFailoverOnUnsafeProvider_RefusedNamingTheSetting(ManagedCommitAcknowledgment acknowledgment)
    {
        await using var workload = BifrostNpgsqlDataSourceDefaults.CreatePooled("Host=127.0.0.1;Port=1;Timeout=1");
        var gate = new ManagedRecoveryRuntimeGate(workload, new ManagedRecoveryOptions
        {
            Installation = "lossless",
            Acknowledgment = acknowledgment,
            RequireLosslessFailover = true,
            HighWaterDirectory = HighWaterDirectory(),
        });

        var error = await Assert.ThrowsAsync<RecoveryGateException>(() => gate.StartAsync());
        await Assert.That(error!.Message).Contains("ManagedRecoveryOptions.Acknowledgment");
        await Assert.That(error.Message).Contains("RequireLosslessFailover");
    }

    [Test]
    public async Task AddBifrostManagedRecovery_WithProtectedProfile_FailsAtStartup()
    {
        await using var control = BifrostNpgsqlDataSourceDefaults.CreatePooled("Host=127.0.0.1;Port=1");
        Action<ManagedRecoveryOptions> configure = options => options.Installation = "both";
        var managedFirst = new ServiceCollection().AddBifrostManagedRecovery(configure);
        var protectedFirst = new ServiceCollection()
            .AddBifrostRecoveryRuntime(control, new RecoveryEpoch("both", 1), new RefusingAuthority());

        await Assert.That(() => managedFirst.AddBifrostRecoveryRuntime(control, new RecoveryEpoch("both", 1), new RefusingAuthority()))
            .Throws<InvalidOperationException>();
        await Assert.That(() => protectedFirst.AddBifrostManagedRecovery(configure)).Throws<InvalidOperationException>();
    }

    [Test]
    public async Task AddBifrostManagedRecovery_CalledTwice_RegistersOneGate()
    {
        var services = new ServiceCollection()
            .AddBifrostManagedRecovery(options => options.Installation = "twice")
            .AddBifrostManagedRecovery(options => options.Installation = "twice");

        await Assert.That(services.Count(value => value.ServiceType == typeof(ManagedRecoveryRuntimeGate))).IsEqualTo(1);
        await Assert.That(services.Count(value => value.ServiceType == typeof(RecoveryRuntimeSession))).IsEqualTo(1);
    }

    [Test]
    public async Task EnterAsync_BeforeStart_Refused()
    {
        await using var workload = BifrostNpgsqlDataSourceDefaults.CreatePooled("Host=127.0.0.1;Port=1");
        var gate = Gate(workload, "unstarted", HighWaterDirectory());
        await Assert.ThrowsAsync<RecoveryGateException>(async () =>
            await gate.EnterAsync(new RecoveryEpoch("unstarted", 1), null, RecoveryMutation.Claim, Guid.NewGuid()));
    }

    [Test]
    [PostgresAllocatorTests.SkipIfNoAllocationDatabase]
    public async Task StartAsync_FreshInstallation_RecordsStatedGuaranteesAndServerIdentity()
    {
        var connection = await CreateDatabaseAsync(Primary);
        try
        {
            await using var workload = BifrostNpgsqlDataSourceDefaults.CreatePooled(connection);
            var gate = Gate(workload, "preflight", HighWaterDirectory());
            var epoch = await gate.StartAsync();

            await Assert.That(epoch).IsEqualTo(new RecoveryEpoch("preflight", 1));
            await using var read = workload.CreateCommand("""
                SELECT acknowledgment, automatic_failover, recovery_window, require_lossless_failover,
                       server_port = pg_catalog.inet_server_port(), system_identifier NOT LIKE '/%' AND system_identifier LIKE '%/________', restored_at IS NULL
                FROM bifrost_allocation.managed_epoch WHERE installation = 'preflight'
                """);
            await using var reader = await read.ExecuteReaderAsync();
            await Assert.That(await reader.ReadAsync()).IsTrue();
            await Assert.That(reader.GetInt16(0)).IsEqualTo((short)ManagedCommitAcknowledgment.Synchronous);
            await Assert.That(reader.GetBoolean(1)).IsTrue();
            await Assert.That(reader.GetTimeSpan(2)).IsEqualTo(TimeSpan.FromDays(7));
            await Assert.That(reader.GetBoolean(3)).IsFalse();
            await Assert.That(reader.GetBoolean(4)).IsTrue();
            await Assert.That(reader.GetBoolean(5)).IsTrue();
            await Assert.That(reader.GetBoolean(6)).IsTrue();
        }
        finally
        {
            await DropDatabaseAsync(connection);
        }
    }

    [Test]
    public async Task SharedHighWaterRequiresAnExplicitStore()
    {
        await using var workload = BifrostNpgsqlDataSourceDefaults.CreatePooled("Host=127.0.0.1;Port=1");
        var options = new ManagedRecoveryOptions { Installation = "shared", RequireSharedHighWater = true };
        await Assert.That(() => new ManagedRecoveryRuntimeGate(workload, options)).Throws<ArgumentException>();
    }

    [Test]
    [Arguments(false)]
    [Arguments(true)]
    [PostgresAllocatorTests.SkipIfNoAllocationDatabase]
    public async Task SharedHighWaterAllowsOnlyAnEmptyFirstStartAndNeverRebuildsADeletedFloor(bool deleted)
    {
        var connection = await CreateDatabaseAsync(Primary);
        try
        {
            await using var workload = BifrostNpgsqlDataSourceDefaults.CreatePooled(connection);
            var store = new SharedFloor();
            var options = SharedOptions(store);
            var initial = new ManagedRecoveryRuntimeGate(workload, options);
            var first = await initial.StartAsync();
            await Assert.That(store.Value).IsEqualTo(first.Value);
            var moved = await initial.RecordRestoreAsync();
            await Assert.That(moved.Value).IsGreaterThan(first.Value);
            await Assert.That(store.Value).IsEqualTo(moved.Value);
            var mark = await initial.ReadRestoreMarkAsync() ?? throw new InvalidOperationException("No restore mark.");
            store.Value = null;
            await Assert.ThrowsAsync<RecoveryGateException>(() => initial.ClearRestoreAsync(mark));
            store.Value = moved.Value + 1;
            await Assert.ThrowsAsync<RecoveryGateException>(() => initial.RecordRestoreAsync());
            await Assert.ThrowsAsync<RecoveryGateException>(() => initial.ClearRestoreAsync(mark));
            var stale = new ManagedRecoveryRuntimeGate(workload, options);
            await Assert.That(await stale.ClearRestoreAsync(mark)).IsFalse();
            await Assert.That(await initial.ReadRestoreMarkAsync()).IsEqualTo(mark);
            store.Value = moved.Value;
            await Assert.That(await initial.ClearRestoreAsync(mark)).IsTrue();
            var writes = store.Writes;
            long? missing = deleted ? null : first.Value;
            store.Value = missing;
            var replacement = new ManagedRecoveryRuntimeGate(workload, options);
            await Assert.ThrowsAsync<RecoveryGateException>(() => replacement.StartAsync());
            await Assert.ThrowsAsync<RecoveryGateException>(() => replacement.RecordRestoreAsync());
            await Assert.ThrowsAsync<RecoveryGateException>(() => initial.RecordRestoreAsync());
            await Assert.ThrowsAsync<RecoveryGateException>(() => initial.EnterWorkerAsync(moved, default).AsTask());
            await Assert.That(replacement.CurrentEpoch).IsNull();
            await Assert.That(store.Value).IsEqualTo(missing);
            await Assert.That(store.Writes).IsEqualTo(writes);

            store.Value = moved.Value;
            var verified = new ManagedRecoveryRuntimeGate(workload, options);
            await Assert.That(await verified.StartAsync()).IsEqualTo(moved);
            await Assert.That(await verified.ReadRestoreMarkAsync()).IsNull();
        }
        finally
        {
            await DropDatabaseAsync(connection);
        }
    }

    [Test]
    [PostgresAllocatorTests.SkipIfNoAllocationDatabase]
    public async Task SharedHighWaterReadsAgainWhenTheMarkLagsACommittedEpoch()
    {
        var connection = await CreateDatabaseAsync(Primary);
        try
        {
            await using var workload = BifrostNpgsqlDataSourceDefaults.CreatePooled(connection);
            var store = new SharedFloor();
            var epoch = await new ManagedRecoveryRuntimeGate(workload, SharedOptions(store)).StartAsync();
            var writes = store.Writes;
            store.StaleReads = 2;
            var joining = new ManagedRecoveryRuntimeGate(workload, SharedOptions(store));
            await Assert.That(await joining.StartAsync()).IsEqualTo(epoch);
            await Assert.That(await joining.ReadRestoreMarkAsync()).IsNull();
            await Assert.That(store.StaleReads).IsEqualTo(0);
            await Assert.That(store.Writes).IsEqualTo(writes);
        }
        finally
        {
            await DropDatabaseAsync(connection);
        }
    }

    [Test]
    [PostgresAllocatorTests.SkipIfNoAllocationDatabase]
    public async Task SharedHighWaterPreservesRestoreDetectionWhenAHostReplacesTheDatabase()
    {
        var connection = await CreateDatabaseAsync(Primary);
        try
        {
            await using var workload = BifrostNpgsqlDataSourceDefaults.CreatePooled(connection);
            var store = new SharedFloor { Value = 9 };
            var gate = new ManagedRecoveryRuntimeGate(workload, SharedOptions(store));
            var epoch = await gate.StartAsync();
            await Assert.That(epoch.Value).IsEqualTo(10);
            await Assert.That(store.Value).IsEqualTo(10);
            await Assert.That(await gate.ReadRestoreMarkAsync()).IsNotNull();
            await Assert.ThrowsAsync<RecoveryGateException>(() => gate.EnterWorkerAsync(epoch, default).AsTask());
        }
        finally
        {
            await DropDatabaseAsync(connection);
        }
    }

    [Test]
    [Arguments(false)]
    [Arguments(true)]
    [PostgresAllocatorTests.SkipIfNoAllocationDatabase]
    public async Task SharedHighWaterRequiresAnExactReadBackBeforeAdoption(bool advanced)
    {
        var connection = await CreateDatabaseAsync(Primary);
        try
        {
            await using var workload = BifrostNpgsqlDataSourceDefaults.CreatePooled(connection);
            var store = new SharedFloor { AdvanceInsteadOfConfirming = advanced };
            var gate = new ManagedRecoveryRuntimeGate(workload, SharedOptions(store));
            await Assert.ThrowsAsync<RecoveryGateException>(() => gate.StartAsync());
            await Assert.That(store.Writes).IsEqualTo(1);
            await Assert.That(gate.CurrentEpoch).IsNull();
        }
        finally
        {
            await DropDatabaseAsync(connection);
        }
    }

    [Test]
    [Arguments(-1)]
    [Arguments(0)]
    [Arguments(1)]
    [PostgresAllocatorTests.SkipIfNoAllocationDatabase]
    public async Task SharedHighWaterFencesLiveWorkAndStagedReceiptsWhenTheFloorDrifts(int change)
    {
        var connection = await CreateDatabaseAsync(Primary);
        try
        {
            await using var workload = BifrostNpgsqlDataSourceDefaults.CreatePooled(connection);
            var store = new SharedFloor();
            var gate = new ManagedRecoveryRuntimeGate(workload, SharedOptions(store));
            await gate.StartAsync();
            var epoch = await gate.RecordRestoreAsync();
            var mark = await gate.ReadRestoreMarkAsync() ?? throw new InvalidOperationException("No restore mark.");
            await Assert.That(await gate.ClearRestoreAsync(mark)).IsTrue();
            await using var permit = await gate.EnterAsync(epoch, null, RecoveryMutation.Claim, Guid.NewGuid());
            await using var openScope = await WorkflowConnectionScope.OpenAsync(workload);
            await using var transaction = await openScope.Connection.BeginTransactionAsync();
            var writes = store.Writes;
            store.Value = change == 0 ? null : epoch.Value + change;
            await Assert.ThrowsAsync<RecoveryGateException>(() =>
                gate.EnterAsync(epoch, null, RecoveryMutation.Claim, Guid.NewGuid()).AsTask());
            await Assert.ThrowsAsync<RecoveryGateException>(() =>
                gate.EnterAsync(epoch, null, RecoveryMutation.Callback, Guid.NewGuid()).AsTask());
            await Assert.ThrowsAsync<RecoveryGateException>(() => gate.EnterWorkerAsync(epoch, default).AsTask());
            await Assert.ThrowsAsync<RecoveryGateException>(() => gate.VerifySendAsync(epoch, default));
            await Assert.ThrowsAsync<RecoveryGateException>(() => gate.EnterStagedAsync(transaction, epoch, default).AsTask());
            await Assert.ThrowsAsync<RecoveryGateException>(() =>
                PostgresRecoveryRuntimeGate.StageWorkloadReceiptAsync(transaction, permit, CancellationToken.None));
            await Assert.That(store.Writes).IsEqualTo(writes);
            store.Value = epoch.Value;
            await using var callback = await gate.EnterAsync(epoch, null, RecoveryMutation.Callback, Guid.NewGuid());
            await using var worker = await gate.EnterWorkerAsync(epoch, default);
            await using var staged = await gate.EnterStagedAsync(transaction, epoch, default);
            await Assert.That(await gate.VerifySendAsync(epoch, default)).IsFalse();
            await PostgresRecoveryRuntimeGate.StageWorkloadReceiptAsync(transaction, permit, CancellationToken.None);
        }
        finally
        {
            await DropDatabaseAsync(connection);
        }
    }

    private static ManagedRecoveryOptions SharedOptions(IManagedRecoveryHighWater store) => new()
    {
        Installation = "shared",
        RequireSharedHighWater = true,
        HighWater = store,
        RecoveryWindow = TimeSpan.FromDays(7),
    };

    private sealed class SharedFloor : IManagedRecoveryHighWater
    {
        internal long? Value { get; set; }
        internal int Writes { get; private set; }
        internal bool? AdvanceInsteadOfConfirming { get; init; }

        internal int StaleReads { get; set; }

        public ValueTask<long?> ReadAsync(string installation, CancellationToken cancellationToken = default)
        {
            if (this.StaleReads == 0)
            {
                return ValueTask.FromResult(this.Value);
            }

            this.StaleReads--;
            return ValueTask.FromResult<long?>(null);
        }

        public ValueTask WriteAsync(RecoveryEpoch epoch, CancellationToken cancellationToken = default)
        {
            this.Writes++;
            this.Value = this.AdvanceInsteadOfConfirming switch
            {
                true => epoch.Value + 1,
                false => null,
                null => Math.Max(this.Value ?? 0, epoch.Value),
            };
            return ValueTask.CompletedTask;
        }
    }

    [Test]
    [PostgresAllocatorTests.SkipIfNoAllocationDatabase]
    public async Task StartAsync_TwoHosts_JoinOneEpoch()
    {
        var connection = await CreateDatabaseAsync(Primary);
        try
        {
            await using var workload = BifrostNpgsqlDataSourceDefaults.CreatePooled(connection);
            var first = Gate(workload, "two-hosts", HighWaterDirectory());
            var second = Gate(workload, "two-hosts", HighWaterDirectory());
            var epochs = await Task.WhenAll(first.StartAsync(), second.StartAsync());

            await Assert.That(epochs[0]).IsEqualTo(epochs[1]);
            await Assert.That(await ScalarAsync(connection, "SELECT epoch FROM bifrost_allocation.managed_epoch")).IsEqualTo(1L);
        }
        finally
        {
            await DropDatabaseAsync(connection);
        }
    }

    [Test]
    [PostgresAllocatorTests.SkipIfNoAllocationDatabase]
    public async Task VerifySendAsync_EpochRowMovedByAnotherHost_RefusedThenFollowed()
    {
        var connection = await CreateDatabaseAsync(Primary);
        try
        {
            await using var workload = BifrostNpgsqlDataSourceDefaults.CreatePooled(connection);
            var gate = Gate(workload, "stale-send", HighWaterDirectory());
            var session = new RecoveryRuntimeSession(gate, new RecoveryEpoch("stale-send", 1));
            var prepared = await gate.StartAsync();
            await gate.VerifySendAsync(prepared, CancellationToken.None);
            await ScalarAsync(connection, "UPDATE bifrost_allocation.managed_epoch SET epoch = 2");

            await Assert.ThrowsAsync<RecoveryGateException>(() => gate.VerifySendAsync(prepared, CancellationToken.None));
            await Assert.That(session.Epoch).IsEqualTo(new RecoveryEpoch("stale-send", 2));
            await Assert.ThrowsAsync<RecoveryGateException>(() => gate.VerifySendAsync(prepared, CancellationToken.None));
            await gate.VerifySendAsync(session.Epoch, CancellationToken.None);
            await Assert.ThrowsAsync<RecoveryGateException>(async () =>
                await session.EnterCallbackAsync(prepared, new RecoveryScope("tenant", "scope"), Guid.NewGuid()));
        }
        finally
        {
            await DropDatabaseAsync(connection);
        }
    }

    [Test]
    [PostgresAllocatorTests.SkipIfNoAllocationDatabase]
    public async Task VerifySendAsync_TimelineChangedOnTheSameServer_RenewsTheEpoch()
    {
        var connection = await CreateDatabaseAsync(Primary);
        try
        {
            await using var workload = BifrostNpgsqlDataSourceDefaults.CreatePooled(connection);
            var gate = Gate(workload, "timeline", HighWaterDirectory());
            var prepared = await gate.StartAsync();
            await ScalarAsync(connection,
                "UPDATE bifrost_allocation.managed_epoch SET system_identifier = split_part(system_identifier, '/', 1) || '/FFFFFFFF'");

            await Assert.ThrowsAsync<RecoveryGateException>(() => gate.VerifySendAsync(prepared, CancellationToken.None));
            await Assert.That(gate.CurrentEpoch!.Value).IsEqualTo(prepared.Value + 1);
            await Assert.That(gate.RenewalCount).IsEqualTo(1L);
            await gate.VerifySendAsync(gate.CurrentEpoch, CancellationToken.None);
        }
        finally
        {
            await DropDatabaseAsync(connection);
        }
    }

    [Test]
    [PostgresAllocatorTests.SkipIfNoAllocationDatabase]
    public async Task VerifySendAsync_RowBelowTheHostEpochWithoutAMark_DetectsARestore()
    {
        var connection = await CreateDatabaseAsync(Primary);
        var directory = HighWaterDirectory();
        try
        {
            await using var workload = BifrostNpgsqlDataSourceDefaults.CreatePooled(connection);
            var gate = Gate(workload, "rewound", directory);
            var started = await gate.StartAsync();
            await ScalarAsync(connection, "UPDATE bifrost_allocation.managed_epoch SET epoch = 5");
            await Assert.ThrowsAsync<RecoveryGateException>(() => gate.VerifySendAsync(started, CancellationToken.None));
            await Assert.That(gate.CurrentEpoch!.Value).IsEqualTo(5L);
            Directory.Delete(directory, recursive: true);
            await ScalarAsync(connection, "UPDATE bifrost_allocation.managed_epoch SET epoch = 3");

            await Assert.ThrowsAsync<RecoveryGateException>(() => gate.VerifySendAsync(gate.CurrentEpoch, CancellationToken.None));
            await Assert.That(gate.CurrentEpoch!.Value).IsEqualTo(6L);
            var marked = (bool)(await ScalarAsync(connection,
                "SELECT restored_at IS NOT NULL FROM bifrost_allocation.managed_epoch WHERE installation = 'rewound'"))!;
            await Assert.That(marked).IsTrue();
        }
        finally
        {
            await DropDatabaseAsync(connection);
        }
    }

    [Test]
    [PostgresAllocatorTests.SkipIfNoAllocationDatabase]
    public async Task StageWorkloadReceiptAsync_EpochMovedBeforeCommit_RefusesTheWrite()
    {
        var connection = await CreateDatabaseAsync(Primary);
        try
        {
            await using var workload = BifrostNpgsqlDataSourceDefaults.CreatePooled(connection);
            var gate = Gate(workload, "stale-write", HighWaterDirectory());
            var epoch = await gate.StartAsync();
            await using var permit = await gate.EnterAsync(epoch, new RecoveryScope("tenant", "scope"), RecoveryMutation.WorkflowWrite, Guid.NewGuid());
            await using (var openScope = await WorkflowConnectionScope.OpenAsync(workload))
            await using (var transaction = await openScope.Connection.BeginTransactionAsync())
            {
                await PostgresRecoveryRuntimeGate.StageWorkloadReceiptAsync(transaction, permit, CancellationToken.None);
                await transaction.RollbackAsync();
            }

            await ScalarAsync(connection, "UPDATE bifrost_allocation.managed_epoch SET epoch = 2");
            await using var laterScope = await WorkflowConnectionScope.OpenAsync(workload);
            var later = laterScope.Connection;
            await using var stale = await later.BeginTransactionAsync();
            await Assert.ThrowsAsync<RecoveryGateException>(() =>
                PostgresRecoveryRuntimeGate.StageWorkloadReceiptAsync(stale, permit, CancellationToken.None));
        }
        finally
        {
            await DropDatabaseAsync(connection);
        }
    }

    [Test]
    [PostgresAllocatorTests.SkipIfNoAllocationDatabase]
    [Arguments(true)]
    [Arguments(false)]
    public async Task StageWorkloadReceiptAsync_RowNamesAnotherClusterOrTimeline_RefusesTheWrite(bool changeCluster)
    {
        var connection = await CreateDatabaseAsync(Primary);
        try
        {
            await using var workload = BifrostNpgsqlDataSourceDefaults.CreatePooled(connection);
            var gate = Gate(workload, "promoted-copy", HighWaterDirectory());
            var epoch = await gate.StartAsync();
            await using var permit = await gate.EnterAsync(epoch, new RecoveryScope("tenant", "scope"), RecoveryMutation.WorkflowWrite, Guid.NewGuid());
            await ScalarAsync(connection, changeCluster
                ? "UPDATE bifrost_allocation.managed_epoch SET system_identifier = '0/' || pg_catalog.split_part(system_identifier, '/', 2)"
                : "UPDATE bifrost_allocation.managed_epoch SET system_identifier = pg_catalog.split_part(system_identifier, '/', 1) || '/FFFFFFFF'");
            await using var openScope = await WorkflowConnectionScope.OpenAsync(workload);
            var open = openScope.Connection;
            await using var transaction = await open.BeginTransactionAsync();

            await Assert.ThrowsAsync<RecoveryGateException>(() =>
                PostgresRecoveryRuntimeGate.StageWorkloadReceiptAsync(transaction, permit, CancellationToken.None));
        }
        finally
        {
            await DropDatabaseAsync(connection);
        }
    }

    [Test]
    [PostgresAllocatorTests.SkipIfNoAllocationDatabase]
    public async Task VerifySendAsync_EpochRowLost_RecreatesTheRowAboveTheFloorWithARestoreMark()
    {
        var connection = await CreateDatabaseAsync(Primary);
        try
        {
            await using var workload = BifrostNpgsqlDataSourceDefaults.CreatePooled(connection);
            var gate = Gate(workload, "lost-row", HighWaterDirectory());
            var started = await gate.StartAsync();
            await ScalarAsync(connection, "DELETE FROM bifrost_allocation.managed_epoch");

            await Assert.ThrowsAsync<RecoveryGateException>(() => gate.VerifySendAsync(started, CancellationToken.None));

            await Assert.That(gate.CurrentEpoch!.Value).IsEqualTo(2L);
            var marked = (bool)(await ScalarAsync(connection,
                "SELECT restored_at IS NOT NULL FROM bifrost_allocation.managed_epoch WHERE installation = 'lost-row' AND epoch = 2"))!;
            await Assert.That(marked).IsTrue();
        }
        finally
        {
            await DropDatabaseAsync(connection);
        }
    }

    [Test]
    [PostgresAllocatorTests.SkipIfNoAllocationDatabase]
    public async Task RecordRestoreAsync_RowRewoundAndHighWaterLost_MovesAboveTheHostEpoch()
    {
        var connection = await CreateDatabaseAsync(Primary);
        var directory = HighWaterDirectory();
        try
        {
            await using var workload = BifrostNpgsqlDataSourceDefaults.CreatePooled(connection);
            var gate = Gate(workload, "manual-restore", directory);
            var started = await gate.StartAsync();
            await ScalarAsync(connection, "UPDATE bifrost_allocation.managed_epoch SET epoch = 5");
            await Assert.ThrowsAsync<RecoveryGateException>(() => gate.VerifySendAsync(started, CancellationToken.None));
            Directory.Delete(directory, recursive: true);
            await ScalarAsync(connection, "UPDATE bifrost_allocation.managed_epoch SET epoch = 4");

            var restored = await gate.RecordRestoreAsync();

            await Assert.That(restored.Value).IsEqualTo(6L);
            await Assert.That(await gate.ReadRestoreMarkAsync()).IsNotNull();
        }
        finally
        {
            await DropDatabaseAsync(connection);
        }
    }

    [Test]
    [PostgresAllocatorTests.SkipIfNoAllocationDatabase]
    public async Task StartAsync_HighWaterWriteIgnoresCancellation_RefusedAtTheDeadlineAndNeverAdopted()
    {
        var connection = await CreateDatabaseAsync(Primary);
        var store = new StalledHighWater();
        try
        {
            await using var workload = BifrostNpgsqlDataSourceDefaults.CreatePooled(connection);
            var gate = new ManagedRecoveryRuntimeGate(workload, new ManagedRecoveryOptions
            {
                Installation = "stalled",
                DrainTimeout = TimeSpan.Zero,
                HighWater = store,
            });

            await Assert.ThrowsAsync<RecoveryGateException>(() => gate.StartAsync());
            store.Release.Release();
            await store.Returned.Task.WaitAsync(TimeSpan.FromSeconds(10));
            var late = gate.LastMove!;
            await Assert.ThrowsAsync<OperationCanceledException>(() => late.WaitAsync(TimeSpan.FromSeconds(10)));

            await Assert.That(gate.CurrentEpoch).IsNull();
        }
        finally
        {
            store.Release.Release();
            await DropDatabaseAsync(connection);
        }
    }

    [Test]
    public async Task FileManagedRecoveryHighWater_TwoStoresShareTheDirectory_KeepTheHighestEpoch()
    {
        var directory = HighWaterDirectory();
        var first = new FileManagedRecoveryHighWater(directory);
        var second = new FileManagedRecoveryHighWater(directory);

        await Task.WhenAll(Enumerable.Range(1, 200).Select(value => Task.Run(async () =>
            await (value % 2 == 0 ? first : second).WriteAsync(new RecoveryEpoch("shared-file", value)))));

        await Assert.That(await first.ReadAsync("shared-file")).IsEqualTo(200L);
        await Assert.That(await second.ReadAsync("shared-file")).IsEqualTo(200L);
    }

    [Test]
    [PostgresAllocatorTests.SkipIfNoAllocationDatabase]
    public async Task StartAsync_WorkloadRoleWithoutControlFunctions_StartsWithoutSystemIdentifier()
    {
        var connection = await CreateDatabaseAsync(Primary);
        var role = $"managed_role_{Guid.NewGuid():N}";
        try
        {
            var database = new NpgsqlConnectionStringBuilder(connection).Database;
            await ScalarAsync(connection, $"""
                {Bifrost.Tests.Shared.AsyncResourceStack.CreateRoleSql(role, "LOGIN PASSWORD 'managed'")};
                REVOKE EXECUTE ON FUNCTION pg_catalog.pg_control_system() FROM PUBLIC;
                GRANT CONNECT ON DATABASE {database} TO {role};
                GRANT USAGE ON SCHEMA bifrost_allocation TO {role};
                GRANT SELECT, INSERT, UPDATE ON bifrost_allocation.managed_epoch TO {role};
                """);
            var limited = new NpgsqlConnectionStringBuilder(connection) { Username = role, Password = "managed" }.ConnectionString;
            await using var workload = BifrostNpgsqlDataSourceDefaults.CreatePooled(limited);
            var gate = Gate(workload, "limited-role", HighWaterDirectory());

            var epoch = await gate.StartAsync();

            await Assert.That(epoch.Value).IsEqualTo(1L);
            var unavailable = (bool)(await ScalarAsync(connection,
                "SELECT system_identifier LIKE '/%' FROM bifrost_allocation.managed_epoch WHERE installation = 'limited-role'"))!;
            await Assert.That(unavailable).IsTrue();
            await using var permit = await gate.EnterAsync(epoch, null, RecoveryMutation.Ingress, Guid.NewGuid());
            await using var openScope = await WorkflowConnectionScope.OpenAsync(workload);
            var open = openScope.Connection;
            await using var transaction = await open.BeginTransactionAsync();
            await PostgresRecoveryRuntimeGate.StageWorkloadReceiptAsync(transaction, permit, CancellationToken.None);
            await FencedCommit.CommitOnceAsync(transaction);
            await permit.RecordCommittedAsync();
        }
        finally
        {
            await DropDatabaseAsync(connection);
            await ScalarAsync(Primary, $"DROP ROLE IF EXISTS {role}");
        }
    }

    private sealed class RefusingAuthority : IRecoveryFenceAuthority
    {
        public ValueTask<bool> VerifyRevocationAsync(RecoveryFenceEvidence evidence, CancellationToken cancellationToken) =>
            ValueTask.FromResult(false);
    }

    /// <summary>A high-water store whose write ignores cancellation until the test releases it.</summary>
    private sealed class StalledHighWater : IManagedRecoveryHighWater
    {
        public SemaphoreSlim Release { get; } = new(0);

        public TaskCompletionSource Returned { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public ValueTask<long?> ReadAsync(string installation, CancellationToken cancellationToken = default) => ValueTask.FromResult<long?>(null);

        public async ValueTask WriteAsync(RecoveryEpoch epoch, CancellationToken cancellationToken = default)
        {
            await this.Release.WaitAsync(CancellationToken.None);
            this.Returned.TrySetResult();
        }
    }
}
