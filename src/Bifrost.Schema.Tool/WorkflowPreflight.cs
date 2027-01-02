// =============================================================================
// <copyright file="WorkflowPreflight.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Data;
using System.Text.Json;
using Bifrost.Schema.Postgres;
using Npgsql;

namespace Bifrost.Schema.Tool;

/// <summary>Inventories all supported document schemas and the workflow store in one read-only snapshot.</summary>
internal static class WorkflowPreflight
{
    private const string DocumentTables = """
        SELECT n.nspname
        FROM pg_catalog.pg_class c JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
        WHERE c.relname = 'mt_doc_workflowrundocument' AND NOT c.relispartition
        ORDER BY n.nspname COLLATE "C"
        """;

    internal static async Task<int> RunAsync(string operation, string file)
    {
        using var cancel = new CancellationTokenSource();
        Console.CancelKeyPress += (_, e) =>
        {
            e.Cancel = true;
            cancel.Cancel();
        };

        try
        {
            if (operation == "target-manifest")
            {
                var registrations = await ReadAsync<WorkflowRegistration[]>(file, cancel.Token);
                var compiled = WorkflowTarget.Compile(registrations);
                Console.WriteLine(JsonSerializer.Serialize(new TargetFile(compiled, compiled.Hash())));
                return 0;
            }

            var manifest = await ReadAsync<TargetFile>(file, cancel.Token);
            ArgumentNullException.ThrowIfNull(manifest.Manifest);
            manifest.Manifest.Verify();
            if (manifest.TargetDigest != manifest.Manifest.Hash())
            {
                throw new InvalidDataException("Target digest mismatch.");
            }

            string? connectionString = Environment.GetEnvironmentVariable("BIFROST_SCHEMA_CONNECTION");
            if (string.IsNullOrWhiteSpace(connectionString))
            {
                Console.Error.WriteLine("Set BIFROST_SCHEMA_CONNECTION to the workload connection string.");
                return 64;
            }

            var census = await InspectAsync(connectionString, manifest.Manifest, cancel.Token);
            Console.WriteLine(JsonSerializer.Serialize(census.Report()));
            return census.ExitCode;
        }
        catch (OperationCanceledException)
        {
            return 130;
        }
        catch (Exception ex) when (ex is NpgsqlException or InvalidOperationException or ArgumentException or IOException or
            UnauthorizedAccessException or JsonException or InvalidDataException or FormatException or OverflowException or KeyNotFoundException)
        {
            string reason = ex switch
            {
                PostgresException { SqlState: "42501" } => "incomplete-visibility",
                NpgsqlException => "database-inspection-failed",
                InvalidOperationException => "unrecognized-history-or-registration",
                _ => "invalid-or-stale-manifest",
            };
            Console.WriteLine(JsonSerializer.Serialize(new
            {
                Operation = operation,
                State = "unknown",
                Complete = false,
                Reason = reason,
                Remediation = "Check all schema and table grants, history and candidate registrations. Regenerate the target and rescan.",
            }));
            return 3;
        }
    }

    private static async Task<T> ReadAsync<T>(string path, CancellationToken cancellationToken)
        where T : class
    {
        await using var file = File.OpenRead(path);
        if (file.Length is 0 or > 16 * 1024 * 1024)
        {
            throw new InvalidDataException("Expected a nonempty manifest of at most 16 MiB.");
        }

        return await JsonSerializer.DeserializeAsync<T>(file, cancellationToken: cancellationToken)
            ?? throw new InvalidDataException("Empty input.");
    }

    private static async Task<WorkflowCensus> InspectAsync(string connectionString, WorkflowTarget target, CancellationToken cancellationToken)
    {
        await using var scope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(connectionString, cancellationToken);
        await using var tx = await scope.Connection.BeginTransactionAsync(IsolationLevel.RepeatableRead, cancellationToken);
        await using var readOnly = new NpgsqlCommand("SET TRANSACTION READ ONLY; SET LOCAL row_security = off; SET LOCAL search_path = pg_catalog",
            scope.Connection, tx);
        await readOnly.ExecuteNonQueryAsync(cancellationToken);
        var plan = await SchemaMigrator.InspectWorkflowSnapshotAsync(tx, cancellationToken);
        if (plan.RenameFrom is not null)
        {
            throw new InvalidOperationException("Inspect the original schema with the matching release.");
        }

        var census = new WorkflowCensus(plan, target, Environment.GetEnvironmentVariable("BIFROST_SCHEMA_SAMPLE_IDS") == "1");
        foreach (string schema in await DocumentSchemasAsync(tx, cancellationToken))
        {
            await ReadDocumentsAsync(tx, schema, census, cancellationToken);
        }

        if (plan.State != "empty")
        {
            int installed = StoreDefinition.Get("workflow").History.Length - plan.Apply.Count;
            await ReadKernelAsync(tx, installed, census, cancellationToken);
            census.CheckOpenIndex(await SchemaMigrator.HasConsistentOpenRunsAsync(tx, installed, cancellationToken));
        }

        await FencedCommit.CommitOnceAsync(tx, cancellationToken);
        return census;
    }

    private static async Task<List<string>> DocumentSchemasAsync(NpgsqlTransaction tx, CancellationToken cancellationToken)
    {
        var tables = new List<string>();
        await using var command = new NpgsqlCommand(DocumentTables, tx.Connection, tx);
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            tables.Add(reader.GetString(0));
        }

        return tables;
    }

    private static async Task ReadDocumentsAsync(NpgsqlTransaction tx, string schema, WorkflowCensus census, CancellationToken cancellationToken)
    {
        var documents = PgIdentifier.Quote(schema);
        await using var command = new NpgsqlCommand($$"""
            SELECT id::text, data #>> '{Run,Tenant}', data->>'Revision', data->>'TerminalOutcome',
                   data ? 'TerminalOutcome' OR
                       (data ?| ARRAY['NextNode','CursorId','CurrentInvocation'] AND nullif(data #>> '{Run,GraphDigest}', '') IS NOT NULL),
                   data #>> '{Run,GraphDigest}', data->>'NextNode' IS NOT NULL
            FROM {{documents}}.mt_doc_workflowrundocument ORDER BY id
            """, tx.Connection, tx);
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            census.Document(reader.GetString(0), Text(reader, 1), Text(reader, 2), Text(reader, 3),
                !PgRowReader.Over(reader).IsNull(4) && reader.GetBoolean(4), Text(reader, 5), reader.GetBoolean(6));
        }
    }

    private static async Task ReadKernelAsync(NpgsqlTransaction tx, int installed, WorkflowCensus census, CancellationToken cancellationToken)
    {
        await using var command = new NpgsqlCommand(SchemaMigrator.WorkflowInventoryQuery(installed), tx.Connection, tx);
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            census.Kernel(new(reader.GetGuid(0), reader.GetString(1), reader.GetString(2), reader.GetInt32(3),
                reader.GetString(4), reader.GetString(5), reader.GetInt32(6), reader.GetString(7), Text(reader, 8),
                Text(reader, 9), Text(reader, 10), Text(reader, 11), Text(reader, 12), Text(reader, 13),
                reader.GetInt64(14), JsonSerializer.Deserialize<SignalTarget[]>(reader.GetString(15)) ?? [], reader.GetString(16), reader.GetBoolean(17),
                Text(reader, 18), Text(reader, 19), Text(reader, 20), Text(reader, 21), Text(reader, 22), reader.GetBoolean(23),
                Text(reader, 24), Text(reader, 25), Text(reader, 26), Text(reader, 27), Text(reader, 28), reader.GetBoolean(29),
                Text(reader, 30), Text(reader, 31), Text(reader, 32)));
        }
    }

    private static string? Text(NpgsqlDataReader row, int index) => PgRowReader.Over(row).StringOrNull(index);

    private sealed record TargetFile(WorkflowTarget Manifest, string TargetDigest);
}
