// =============================================================================
// <copyright file="PlannerPinnedCommandTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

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
        await using var dataSource = NpgsqlDataSource.Create(builder.ConnectionString);

        int backend;
        await using (var connection = await dataSource.OpenConnectionAsync())
        {
            backend = connection.ProcessID;
            await using (var baseline = new NpgsqlCommand("SET enable_seqscan = on; SET jit = on;", connection))
            {
                await baseline.ExecuteNonQueryAsync();
            }

            await using var pinned = new PlannerPinnedCommand(
                "SELECT current_setting('enable_seqscan'), current_setting('jit'), $1::int",
                connection);
            var value = new NpgsqlParameter<int> { TypedValue = 1 };
            pinned.Parameters.Add(value);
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
                await transaction.CommitAsync();
            }

            await Assert.That(await SettingsAsync(connection)).IsEqualTo("on|on");
        }

        await using (var reused = await dataSource.OpenConnectionAsync())
        {
            await Assert.That(reused.ProcessID).IsEqualTo(backend);
            await Assert.That(await SettingsAsync(reused)).IsEqualTo("on|on");
        }
    }

    private static async Task<string> SettingsAsync(NpgsqlConnection connection)
    {
        await using var command = new NpgsqlCommand("SELECT current_setting('enable_seqscan') || '|' || current_setting('jit')", connection);
        return (string)(await command.ExecuteScalarAsync())!;
    }

    internal sealed class SkipIfNoDatabaseAttribute()
        : SkipAttribute($"Set {DatabaseVariable} to a disposable PostgreSQL database")
    {
        public override Task<bool> ShouldSkip(TestRegisteredContext context) =>
            Task.FromResult(string.IsNullOrWhiteSpace(Environment.GetEnvironmentVariable(DatabaseVariable)));
    }
}
