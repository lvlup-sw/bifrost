using System.Text.Json;

using Bifrost.Schema;

using Bifrost.Schema.Postgres;
using Npgsql;

namespace Bifrost.Schema.Tool;

internal static class Program
{
    public static async Task<int> Main(string[] args)
    {
        if (args is ["preflight", "workflow", "--target-manifest", _] or ["target-manifest", "workflow", "--registrations", _])
        {
            return await WorkflowPreflight.RunAsync(args[0], args[3]);
        }

        if (args is not (["status" or "plan", _] or ["apply", _, _] or ["apply", _, _, "--exclusive"] or ["verify-approval-drain", _, _, _, _] or ["verify-dependency-drain", _, _, _, _, _]))
        {
            Console.Error.WriteLine("Usage: bifrost-schema status|plan STORE or bifrost-schema apply STORE MIGRATION [--exclusive] or bifrost-schema verify-approval-drain DOCUMENT_SCHEMA RUN_ID APPROVAL_ID GRAPH_DIGEST or bifrost-schema verify-dependency-drain SOURCE_SCHEMA KEY MAXIMUM BURST STARTS_PER_SECOND");
            Console.Error.WriteLine("       bifrost-schema target-manifest workflow --registrations FILE or bifrost-schema preflight workflow --target-manifest FILE");
            return 64;
        }

        var connectionString = Environment.GetEnvironmentVariable("BIFROST_SCHEMA_CONNECTION");
        if (string.IsNullOrWhiteSpace(connectionString))
        {
            Console.Error.WriteLine("Set BIFROST_SCHEMA_CONNECTION to the selected store's connection string.");
            return 64;
        }

        try
        {
            using var cancel = new CancellationTokenSource();
            Console.CancelKeyPress += (_, e) =>
            {
                e.Cancel = true;
                cancel.Cancel();
            };
            await using var connectionScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(connectionString, cancel.Token);
            var connection = connectionScope.Connection;
            if (args[0] == "verify-dependency-drain")
            {
                var receipt = await LegacyDependencyDrain.VerifyAsync(connection, args[1], args[2], args[3], args[4], args[5], cancel.Token);
                Console.WriteLine(JsonSerializer.Serialize(receipt));
                return 0;
            }

            if (args[0] == "verify-approval-drain")
            {
                if (!Guid.TryParseExact(args[2], "D", out var run) || !Guid.TryParseExact(args[3], "D", out var cursor))
                {
                    throw new ArgumentException("Use canonical UUIDs for the original run and approval cursor.");
                }

                var receipt = await LegacyApprovalDrain.VerifyAsync(connection, args[1], run, cursor, args[4], cancel.Token);
                Console.WriteLine(JsonSerializer.Serialize(receipt));
                return 0;
            }

            var workloadSystem = Environment.GetEnvironmentVariable("BIFROST_SCHEMA_WORKLOAD_SYSTEM");
            if (args[1] is "control" or "catalog" || (args[1] == "runner" && workloadSystem is not null))
            {
                if (!ulong.TryParse(workloadSystem, System.Globalization.NumberStyles.None,
                    System.Globalization.CultureInfo.InvariantCulture, out var expected) || expected == 0)
                {
                    throw new InvalidOperationException("Set BIFROST_SCHEMA_WORKLOAD_SYSTEM to the protected workload's PostgreSQL system identifier.");
                }

                await using var identity = new NpgsqlCommand("SELECT system_identifier::text FROM pg_catalog.pg_control_system()", connection);
                if (await identity.ExecuteScalarAsync(cancel.Token) is not string actual
                    || actual == expected.ToString(System.Globalization.CultureInfo.InvariantCulture))
                {
                    throw new InvalidOperationException("The selected store must be independent of the protected workload cluster.");
                }
            }

            await using var tx = await connection.BeginTransactionAsync(System.Data.IsolationLevel.ReadCommitted, cancel.Token);
            var operation = args[0];
            SchemaPlan plan;
            if (operation == "apply")
            {
                plan = args.Length == 4
                    ? await SchemaMigrator.UpgradeExclusiveAsync(args[1], args[2], tx, cancel.Token)
                    : await SchemaMigrator.UpgradeAsync(args[1], args[2], tx, cancel.Token);
            }
            else
            {
                await using var readOnly = new NpgsqlCommand("SET TRANSACTION READ ONLY", connection, tx);
                await readOnly.ExecuteNonQueryAsync(cancel.Token);
                plan = await SchemaMigrator.PlanAsync(args[1], tx, cancel.Token);
            }

            await FencedCommit.CommitOnceAsync(tx, cancel.Token);
            Console.WriteLine(JsonSerializer.Serialize(new { Operation = operation, Plan = plan }));
            return 0;
        }
        catch (OperationCanceledException)
        {
            return 130;
        }
        catch (Exception ex) when (ex is NpgsqlException or InvalidOperationException or ArgumentException)
        {
            Console.Error.WriteLine(ex.Message);
            return 1;
        }
    }
}
