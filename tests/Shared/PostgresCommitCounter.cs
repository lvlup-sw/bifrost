// =============================================================================
// <copyright file="PostgresCommitCounter.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using Bifrost.Postgres;
using Npgsql;

namespace Bifrost.Tests.Shared;

/// <summary>
/// Measures committed work in a private clone. The observer runs on postgres, outside the sampled database.
/// Closing idle backends forces PostgreSQL to report pending statistics. Each new session commits exactly
/// one database startup transaction, so subtract the session count at both boundaries. The calibration
/// case checks these assumptions with known commits, a rollback, connection churn and unrelated traffic.
/// </summary>
internal sealed class PostgresCommitCounter : IAsyncDisposable
{
    private readonly string database;
    private readonly string admin;

    private PostgresCommitCounter(string database, string connection, string admin)
    {
        this.database = database;
        this.admin = admin;
        this.Source = BifrostNpgsqlDataSourceDefaults.CreatePooled(connection);
    }

    internal NpgsqlDataSource Source { get; }

    internal static async Task<PostgresCommitCounter> CreateAsync(
        string connection,
        string template,
        Func<string, CancellationToken, Task> initialize,
        CancellationToken cancellationToken)
    {
        var clone = await PostgresTestTemplateDatabase.CreateFromTemplateAsync(
            connection, template, "bifrost_commits", initialize, cancellationToken);
        return new PostgresCommitCounter(clone.DatabaseName, clone.ConnectionString, clone.AdminConnectionString);
    }

    internal async Task<long> ReadAsync(CancellationToken cancellationToken)
    {
        this.Source.Clear();
        await using var observer = await WorkflowConnectionScope.OpenFromConnectionStringAsync(this.admin, cancellationToken);
        await using var cmd = new NpgsqlCommand(
            "SELECT xact_commit, sessions FROM pg_stat_database WHERE datname = $1 AND numbackends = 0",
            observer.Connection);
        PgParamBuilder.For(cmd.Parameters).Text(this.database);
        long committed = 0;
        long sessions = 0;
        await DeterministicLatch.PollUntilAsync(
            async token =>
            {
                await using var reader = await cmd.ExecuteReaderAsync(token);
                if (!await reader.ReadAsync(token))
                {
                    return false;
                }

                committed = PgRowReader.Over(reader).Int64(0);
                sessions = PgRowReader.Over(reader).Int64(1);
                return true;
            },
            TimeSpan.FromSeconds(3),
            cancellationToken);
        if (Environment.GetEnvironmentVariable("BIFROST_EVIDENCE") is { Length: > 0 } path)
        {
            await File.AppendAllTextAsync(Path.Combine(path, this.database + ".tsv"),
                FormattableString.Invariant($"{committed}\t{sessions}\t{committed - sessions}\n"), cancellationToken);
        }

        return committed - sessions;
    }

    public async ValueTask DisposeAsync()
    {
        await this.Source.DisposeAsync();
        await using var observer = await WorkflowConnectionScope.OpenFromConnectionStringAsync(this.admin);
        await using var drop = new NpgsqlCommand(
            $"DROP DATABASE IF EXISTS {PgIdentifier.Quote(this.database)} WITH (FORCE)",
            observer.Connection);
        await drop.ExecuteNonQueryAsync();
    }
}
