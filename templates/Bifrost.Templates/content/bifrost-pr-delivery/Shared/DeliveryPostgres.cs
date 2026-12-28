using System.Data.Common;
using Npgsql;
using NpgsqlTypes;

namespace PrDelivery.Postgres;

/// <summary>Uses the same preparation settings for the workload and runner databases.</summary>
internal static class BifrostNpgsqlDataSourceDefaults
{
    internal static NpgsqlDataSource CreatePooled(string connectionString)
    {
        var settings = new NpgsqlConnectionStringBuilder(connectionString);
        var configured = new DbConnectionStringBuilder { ConnectionString = settings.ConnectionString };
        if (!configured.ContainsKey("Max Auto Prepare"))
        {
            settings.MaxAutoPrepare = 64;
        }

        if (!configured.ContainsKey("Auto Prepare Min Usages"))
        {
            settings.AutoPrepareMinUsages = 2;
        }

        return NpgsqlDataSource.Create(settings.ConnectionString);
    }
}

/// <summary>Keeps the advisory lock and the registration commands on a single connection.</summary>
internal readonly struct WorkflowConnectionScope : IAsyncDisposable
{
    private WorkflowConnectionScope(NpgsqlConnection connection) => this.Connection = connection;

    internal NpgsqlConnection Connection { get; }

    internal static async ValueTask<WorkflowConnectionScope> OpenAsync(NpgsqlDataSource source, CancellationToken token) =>
        new(await source.OpenConnectionAsync(token));

    public ValueTask DisposeAsync() => this.Connection.DisposeAsync();
}

/// <summary>A lost acknowledgement is resolved by replaying the same revision key on the next request.</summary>
internal static class FencedCommit
{
    internal static Task CommitOnceAsync(NpgsqlTransaction transaction, CancellationToken token) =>
        transaction.CommitAsync(token);
}

/// <summary>Appends the three non-null positional parameter types used by revision intake.</summary>
internal readonly ref struct PgParamBuilder
{
    private readonly NpgsqlParameterCollection parameters;

    private PgParamBuilder(NpgsqlParameterCollection parameters) => this.parameters = parameters;

    internal static PgParamBuilder For(NpgsqlParameterCollection parameters) => new(parameters);

    internal PgParamBuilder Text(string value) => this.Append(NpgsqlDbType.Text, value);

    internal PgParamBuilder Int(int value) => this.Append(NpgsqlDbType.Integer, value);

    internal PgParamBuilder TimestampTz(DateTimeOffset value) => this.Append(NpgsqlDbType.TimestampTz, value.ToUniversalTime());

    private PgParamBuilder Append<T>(NpgsqlDbType type, T value) where T : notnull
    {
        this.parameters.Add(new NpgsqlParameter<T> { NpgsqlDbType = type, TypedValue = value });
        return this;
    }
}
