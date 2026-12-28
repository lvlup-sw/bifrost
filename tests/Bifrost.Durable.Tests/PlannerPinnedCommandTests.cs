// =============================================================================
// <copyright file="PlannerPinnedCommandTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using Bifrost.Postgres;
using Npgsql;

using Bifrost.Durable.Allocation;

namespace Bifrost.Durable.Tests;

/// <summary>
/// Verifies that <see cref="PlannerPinnedCommand"/> applies its planner settings to the statement it runs and that
/// they end with the statement's transaction, so a <c>NoResetOnClose</c> pool never hands them to the next user.
/// </summary>
public sealed class PlannerPinnedCommandTests
{
    private const string DatabaseVariable = "BIFROST_ALLOCATION_TEST_CONN";

    /// <summary>Verifies the pin in an implicit transaction, a prepared re-execution, and an explicit transaction.</summary>
    [Test]
    [SkipIfNoDatabase]
    public async Task PinnedStatementsSeeThePinAndThePooledConnectionDoesNot()
    {
        var builder = new NpgsqlConnectionStringBuilder(Environment.GetEnvironmentVariable(DatabaseVariable))
        {
            NoResetOnClose = true,
            MaxPoolSize = 1,
        };
        await using var dataSource = BifrostNpgsqlDataSourceDefaults.CreatePooled(builder.ConnectionString);

        int backend;
        await using (var connectionScope = await WorkflowConnectionScope.OpenAsync(dataSource))
        {
            var connection = connectionScope.Connection;
            backend = connection.ProcessID;
            await using (var baseline = new NpgsqlCommand("SET enable_seqscan = on; SET jit = on;", connection))
            {
                await baseline.ExecuteNonQueryAsync();
            }

            await using var pinned = new PlannerPinnedCommand(
                "SELECT current_setting('enable_seqscan'), current_setting('jit'), $1::int",
                connection);
            var value = PgParamBuilder.For(pinned.Parameters).AddReusable<int>(NpgsqlTypes.NpgsqlDbType.Integer, 1);
            await pinned.PrepareAsync(CancellationToken.None);

            for (int i = 1; i <= 3; i++)
            {
                value.TypedValue = i;
                await using var reader = await pinned.ExecuteReaderAsync(CancellationToken.None);
                await Assert.That(await reader.ReadAsync()).IsTrue();
                await Assert.That(reader.GetString(0)).IsEqualTo("off");
                await Assert.That(reader.GetString(1)).IsEqualTo("off");
                await Assert.That(reader.GetInt32(2)).IsEqualTo(i);
            }

            await Assert.That(await SettingsAsync(connection)).IsEqualTo("on|on");

            await using (var transaction = await connection.BeginTransactionAsync())
            {
                await using var inTx = new PlannerPinnedCommand("SELECT current_setting('enable_seqscan')", connection, transaction);
                await Assert.That(await inTx.ExecuteScalarAsync(CancellationToken.None)).IsEqualTo("off");
                await FencedCommit.CommitOnceAsync(transaction);
            }

            await Assert.That(await SettingsAsync(connection)).IsEqualTo("on|on");
        }

        await using (var reusedScope = await WorkflowConnectionScope.OpenAsync(dataSource))
        {
            var reused = reusedScope.Connection;
            await Assert.That(reused.ProcessID).IsEqualTo(backend);
            await Assert.That(await SettingsAsync(reused)).IsEqualTo("on|on");
        }
    }

    /// <summary>Verifies that <see cref="PostgresWorkDispatcher.PreparedBatchSession"/> runs single-portal FIFO handoffs without mutating session state.</summary>
    [Test]
    [SkipIfNoDatabase]
    public async Task PreparedBatchSessionExecutesFastFifoHandoffWithoutMutatingSessionState()
    {
        string rawConn = Environment.GetEnvironmentVariable(DatabaseVariable)
            ?? throw new InvalidOperationException("Missing test connection string.");
        await using (var migrateConnScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(rawConn))
        {
            var migrateConn = migrateConnScope.Connection;
            await using var tx = await migrateConn.BeginTransactionAsync();
            await new PostgresAllocator().InitializeAsync(tx);
            await FencedCommit.CommitOnceAsync(tx);
        }

        var builder = new NpgsqlConnectionStringBuilder(rawConn)
        {
            NoResetOnClose = true,
            MaxPoolSize = 1,
        };
        await using var dataSource = BifrostNpgsqlDataSourceDefaults.CreatePooled(builder.ConnectionString);
        var limits = new AllocationLimits
        {
            Pool = 8,
            PerTenant = 8,
            FirstInFirstOut = true,
        };

        int backend;
        await using (var connectionScope = await WorkflowConnectionScope.OpenAsync(dataSource))
        {
            var connection = connectionScope.Connection;
            backend = connection.ProcessID;
            await using (var baseline = new NpgsqlCommand("SET enable_seqscan = on; SET jit = on;", connection))
            {
                await baseline.ExecuteNonQueryAsync();
            }

            await using (var session = await PostgresWorkDispatcher.PreparedBatchSession.CreateAsync(
                connection,
                $"pin-fifo-{Guid.NewGuid():N}",
                limits,
                topology: null,
                TimeSpan.FromMinutes(5),
                initialCompletionCapacity: 8,
                asynchronousGrantCommit: false))
            {
                await Assert.That(await SettingsAsync(connection)).IsEqualTo("on|on");
                await session.ExecuteHandoffAsync([], 2, replaceAcceptedOnly: false, [], CancellationToken.None);
                await Assert.That(await SettingsAsync(connection)).IsEqualTo("on|on");
            }

            await Assert.That(await SettingsAsync(connection)).IsEqualTo("on|on");
        }

        await using (var reusedScope = await WorkflowConnectionScope.OpenAsync(dataSource))
        {
            var reused = reusedScope.Connection;
            await Assert.That(reused.ProcessID).IsEqualTo(backend);
            await Assert.That(await SettingsAsync(reused)).IsEqualTo("on|on");
        }
    }

    /// <summary>Verifies that <see cref="Bifrost.Durable.Workflow.Kernel.FastUuidV7"/> emits unique version-7 GUIDs matching <c>ToString("N")</c>.</summary>
    [Test]
    public async Task FastUuidV7ProducesUniqueVersion7GuidsMatchingHexFormat()
    {
        var seen = new HashSet<Guid>(4096);
        for (int i = 0; i < 4096; i++)
        {
            Guid id = Bifrost.Durable.Workflow.Kernel.FastUuidV7.CreateWithHex(out string hex);
            await Assert.That(id.Version).IsEqualTo(7);
            await Assert.That(hex).IsEqualTo(id.ToString("N"));
            await Assert.That(seen.Add(id)).IsTrue();
        }
    }

    private static async Task<string> SettingsAsync(NpgsqlConnection connection)
    {
        await using var command = new NpgsqlCommand("SELECT current_setting('enable_seqscan') || '|' || current_setting('jit')", connection);
        return (string)(await command.ExecuteScalarAsync() ?? throw new InvalidOperationException("Missing settings scalar."));
    }

    internal sealed class SkipIfNoDatabaseAttribute()
        : SkipAttribute($"Set {DatabaseVariable} to a disposable PostgreSQL database")
    {
        public override Task<bool> ShouldSkip(TestRegisteredContext context) =>
            Task.FromResult(string.IsNullOrWhiteSpace(Environment.GetEnvironmentVariable(DatabaseVariable)));
    }
}
