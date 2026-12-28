using System.Globalization;

using Bifrost.Postgres;
using Npgsql;

namespace Bifrost.Tests.Shared;

/// <summary>
/// A disposable login role with the rights of a workload: it reads and writes rows in the given schemas and
/// calls their functions, but it owns nothing and cannot change the schema.
/// </summary>
/// <remarks>
/// A lease case runs its write, its holder session and its observer session under this role, after the owner
/// installed the migrations. A write that passes only for the owner of the tables does not pass here.
/// </remarks>
internal sealed class LockWaitWorkloadRole : IAsyncDisposable
{
    private readonly string ownerConnectionString;

    private LockWaitWorkloadRole(string ownerConnectionString, string name, string connectionString)
    {
        this.ownerConnectionString = ownerConnectionString;
        this.Name = name;
        this.ConnectionString = connectionString;
    }

    /// <summary>Gets the name of the role.</summary>
    public string Name { get; }

    /// <summary>Gets a connection string that logs in as the role, on the database of the owner.</summary>
    public string ConnectionString { get; }

    /// <summary>Creates the role and grants it the workload rights on each schema that exists.</summary>
    /// <param name="ownerConnectionString">A connection string of the owner of the schemas, on the database to use.</param>
    /// <param name="schemas">The schemas that the workload reads and writes.</param>
    /// <returns>The role.</returns>
    /// <exception cref="LockWaitHarnessException">The role can change one of the schemas, so it is no workload role.</exception>
    public static async Task<LockWaitWorkloadRole> CreateAsync(string ownerConnectionString, params string[] schemas)
    {
        string name = "lockwait_" + Guid.NewGuid().ToString("N");
        string password = Guid.NewGuid().ToString("N");
        NpgsqlConnectionStringBuilder owner = new(ownerConnectionString) { Pooling = false };
        await using var connectionScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(owner.ConnectionString);
        var connection = connectionScope.Connection;
        await using (NpgsqlTransaction transaction = await connection.BeginTransactionAsync())
        {
            await ExecuteAsync(connection, Bifrost.Tests.Shared.AsyncResourceStack.CreateRoleSql(name, $"LOGIN PASSWORD '{password}'"), transaction);
            await ExecuteAsync(connection, $"GRANT CONNECT ON DATABASE \"{connection.Database}\" TO {name}", transaction);
            foreach (string schema in schemas)
            {
                await ExecuteAsync(
                    connection,
                    $"GRANT USAGE ON SCHEMA \"{schema}\" TO {name}; " +
                    $"GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA \"{schema}\" TO {name}; " +
                    $"GRANT USAGE, SELECT, UPDATE ON ALL SEQUENCES IN SCHEMA \"{schema}\" TO {name}",
                    transaction);
                await using NpgsqlCommand check = new("SELECT has_schema_privilege(@role, @schema, 'CREATE')", connection, transaction);
                PgParamBuilder.For(check.Parameters)
                    .Text("role", name)
                    .Text("schema", schema);
                if (await check.ExecuteScalarAsync() is true)
                {
                    throw new LockWaitHarnessException(
                        string.Create(CultureInfo.InvariantCulture, $"The role {name} can create objects in schema {schema}, so it is no workload role."));
                }
            }

            await FencedCommit.CommitOnceAsync(transaction);
        }

        int commandTimeoutSeconds = Math.Max(180, (int)Math.Ceiling(TestTiming.Deadline(TimeSpan.FromSeconds(60)).TotalSeconds));
        NpgsqlConnectionStringBuilder workload = new(ownerConnectionString)
        {
            Username = name,
            Password = password,
        };
        workload.CommandTimeout = Math.Max(workload.CommandTimeout, commandTimeoutSeconds);
        return new LockWaitWorkloadRole(ownerConnectionString, name, workload.ConnectionString);
    }

    /// <summary>Removes the rights of the role and drops it.</summary>
    /// <returns>A task that ends when the role is gone.</returns>
    public async ValueTask DisposeAsync()
    {
        WorkflowConnectionScope.ClearPool(this.ConnectionString);

        NpgsqlConnectionStringBuilder owner = new(this.ownerConnectionString) { Pooling = false };
        await using var connectionScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(owner.ConnectionString);
        var connection = connectionScope.Connection;
        await ExecuteAsync(connection, $"DROP OWNED BY {this.Name}; DROP ROLE {this.Name}");
    }

    private static async Task ExecuteAsync(NpgsqlConnection connection, string sql, NpgsqlTransaction? transaction = null)
    {
        await using NpgsqlCommand command = new(sql, connection, transaction);
        await command.ExecuteNonQueryAsync();
    }
}
