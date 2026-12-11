// =============================================================================
// <copyright file="DurableStartupWarmer.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using Bifrost.Durable.Allocation;

using Marten;

using Microsoft.Extensions.DependencyInjection;

using Npgsql;
using NpgsqlTypes;

namespace Bifrost.Durable.Workflow;

internal static class DurableStartupWarmer
{
    internal static async Task WarmAsync(
        IServiceProvider services,
        IReadOnlySet<string> stores,
        CancellationToken cancellationToken)
    {
        var dataSource = DurableWorkflowRegistration.DataSource(services);
        var csb = new NpgsqlConnectionStringBuilder(dataSource.ConnectionString);
        if (!csb.Pooling)
        {
            var unpooledStore = services.GetService<IDocumentStore>();
            string? unpooledSchema = unpooledStore?.Options?.DatabaseSchemaName;
            if (!string.IsNullOrWhiteSpace(unpooledSchema))
            {
                await using var probe = await dataSource.OpenConnectionAsync(cancellationToken);
                var probed = await ProbeCoordinatorTablesAsync(probe, unpooledSchema, cancellationToken);
                if (probed.HasRunCursor)
                {
                    WorkflowActivationStore.MarkCursorTableReady(dataSource, unpooledStore, unpooledSchema);
                }
            }

            return;
        }

        int warmConnections = Math.Clamp(Math.Min(4, csb.MaxPoolSize / 2), 1, 4);
        var documentStore = services.GetService<IDocumentStore>();
        string? schema = documentStore?.Options?.DatabaseSchemaName;

        var connections = new NpgsqlConnection?[warmConnections];
        try
        {
            var openTasks = new Task[warmConnections];
            for (int i = 0; i < warmConnections; i++)
            {
                int slot = i;
                openTasks[i] = Task.Run(
                    async () =>
                    {
                        connections[slot] = await dataSource.OpenConnectionAsync(cancellationToken);
                    },
                    cancellationToken);
            }

            await Task.WhenAll(openTasks);

            CoordinatorSchemaTables tables = default;
            if (!string.IsNullOrWhiteSpace(schema))
            {
                tables = await ProbeCoordinatorTablesAsync(connections[0]!, schema, cancellationToken);
                if (tables.HasRunCursor)
                {
                    WorkflowActivationStore.MarkCursorTableReady(dataSource, documentStore, schema);
                }
            }

            bool warmAllocator = stores.Contains("allocator");
            var prepareTasks = new Task[warmConnections];
            for (int i = 0; i < warmConnections; i++)
            {
                var connection = connections[i]!;
                prepareTasks[i] = Task.Run(
                    async () =>
                    {
                        if (warmAllocator)
                        {
                            await PostgresAllocator.PrepareHotStatementsAsync(connection, cancellationToken);
                        }

                        if (!string.IsNullOrWhiteSpace(schema))
                        {
                            await PrepareCoordinatorStatementsAsync(connection, schema, tables, cancellationToken);
                        }
                    },
                    cancellationToken);
            }

            await Task.WhenAll(prepareTasks);
        }
        finally
        {
            for (int i = 0; i < connections.Length; i++)
            {
                if (connections[i] is { } connection)
                {
                    await connection.DisposeAsync();
                }
            }
        }
    }

    private static async Task<CoordinatorSchemaTables> ProbeCoordinatorTablesAsync(
        NpgsqlConnection connection,
        string schema,
        CancellationToken cancellationToken)
    {
        await using var cmd = new NpgsqlCommand(
            """
            SELECT
                to_regclass($1) IS NOT NULL,
                to_regclass($2) IS NOT NULL,
                to_regclass($3) IS NOT NULL,
                to_regclass($4) IS NOT NULL,
                to_regclass($5) IS NOT NULL,
                to_regclass($6) IS NOT NULL
            """,
            connection);
        cmd.Parameters.Add(new NpgsqlParameter<string> { NpgsqlDbType = NpgsqlDbType.Text, TypedValue = $"{schema}.mt_doc_workflowrundocument" });
        cmd.Parameters.Add(new NpgsqlParameter<string> { NpgsqlDbType = NpgsqlDbType.Text, TypedValue = $"{schema}.workflow_run_cursor" });
        cmd.Parameters.Add(new NpgsqlParameter<string> { NpgsqlDbType = NpgsqlDbType.Text, TypedValue = $"{schema}.mt_doc_workflowrunseeddocument" });
        cmd.Parameters.Add(new NpgsqlParameter<string> { NpgsqlDbType = NpgsqlDbType.Text, TypedValue = $"{schema}.mt_doc_workflowvisitdocument" });
        cmd.Parameters.Add(new NpgsqlParameter<string> { NpgsqlDbType = NpgsqlDbType.Text, TypedValue = $"{schema}.mt_doc_workflowresultdocument" });
        cmd.Parameters.Add(new NpgsqlParameter<string> { NpgsqlDbType = NpgsqlDbType.Text, TypedValue = $"{schema}.mt_doc_workflowactivationdocument" });
        await using var reader = await cmd.ExecuteReaderAsync(cancellationToken);
        if (!await reader.ReadAsync(cancellationToken))
        {
            return default;
        }

        return new CoordinatorSchemaTables(
            HasRunDoc: reader.GetBoolean(0),
            HasRunCursor: reader.GetBoolean(1),
            HasRunSeedDoc: reader.GetBoolean(2),
            HasVisitDoc: reader.GetBoolean(3),
            HasResultDoc: reader.GetBoolean(4),
            HasActivationDoc: reader.GetBoolean(5));
    }

    private static async Task PrepareCoordinatorStatementsAsync(
        NpgsqlConnection connection,
        string schema,
        CoordinatorSchemaTables tables,
        CancellationToken cancellationToken)
    {
        if (tables.HasRunDoc)
        {
            await PrepareGuidDocumentTableAsync(connection, schema, "mt_doc_workflowrundocument", cancellationToken);
        }

        if (tables.HasRunSeedDoc)
        {
            await PrepareGuidDocumentTableAsync(connection, schema, "mt_doc_workflowrunseeddocument", cancellationToken);
        }

        if (tables.HasVisitDoc)
        {
            await PrepareGuidDocumentTableAsync(connection, schema, "mt_doc_workflowvisitdocument", cancellationToken);
        }

        if (tables.HasResultDoc)
        {
            await PostgresAllocator.PrepareStatementAsync(
                connection,
                $"""
                 INSERT INTO {schema}.mt_doc_workflowresultdocument (id, data, "mt_version", "mt_last_modified")
                 SELECT u.id, u.data::jsonb, u.ver, transaction_timestamp()
                 FROM unnest($1::varchar[], $2::text[], $3::uuid[]) AS u(id, data, ver)
                 """,
                [
                    NpgsqlDbType.Array | NpgsqlDbType.Varchar,
                    NpgsqlDbType.Array | NpgsqlDbType.Text,
                    NpgsqlDbType.Array | NpgsqlDbType.Uuid,
                ],
                cancellationToken);
            await PostgresAllocator.PrepareStatementAsync(
                connection,
                $"""
                 INSERT INTO {schema}.mt_doc_workflowresultdocument (id, data, "mt_version", "mt_last_modified")
                 SELECT u.id, u.data::jsonb, u.ver, transaction_timestamp()
                 FROM unnest($1::varchar[], $2::text[], $3::uuid[]) AS u(id, data, ver)
                 ON CONFLICT (id) DO UPDATE SET
                     data = excluded.data,
                     "mt_version" = excluded."mt_version",
                     "mt_last_modified" = excluded."mt_last_modified"
                 """,
                [
                    NpgsqlDbType.Array | NpgsqlDbType.Varchar,
                    NpgsqlDbType.Array | NpgsqlDbType.Text,
                    NpgsqlDbType.Array | NpgsqlDbType.Uuid,
                ],
                cancellationToken);
        }

        if (tables.HasRunCursor)
        {
            await PostgresAllocator.PrepareStatementAsync(
                connection,
                $"""
                 SELECT revision, state::text, current_invocation, next_node, cursor_id, loop_iterations::text
                 FROM {schema}.workflow_run_cursor
                 WHERE id = $1
                 """,
                [NpgsqlDbType.Uuid],
                cancellationToken);
            await PostgresAllocator.PrepareStatementAsync(
                connection,
                $"""
                 SELECT id, revision, state::text, current_invocation, next_node, cursor_id, loop_iterations::text
                 FROM {schema}.workflow_run_cursor
                 WHERE id = ANY($1)
                 """,
                [NpgsqlDbType.Array | NpgsqlDbType.Uuid],
                cancellationToken);
            await PostgresAllocator.PrepareStatementAsync(
                connection,
                $"""
                 INSERT INTO {schema}.workflow_run_cursor (id, revision, state, current_invocation, next_node, cursor_id, loop_iterations)
                 SELECT u.id, u.rev, u.state::jsonb, u.cur_inv, u.next_node, u.cur_id, u.loops::jsonb
                 FROM unnest($1::uuid[], $2::bigint[], $3::text[], $4::uuid[], $5::text[], $6::uuid[], $7::text[])
                     AS u(id, rev, state, cur_inv, next_node, cur_id, loops)
                 ON CONFLICT (id) DO UPDATE SET
                     revision = excluded.revision,
                     state = excluded.state,
                     current_invocation = excluded.current_invocation,
                     next_node = excluded.next_node,
                     cursor_id = excluded.cursor_id,
                     loop_iterations = excluded.loop_iterations
                 WHERE {schema}.workflow_run_cursor.revision < excluded.revision
                 """,
                [
                    NpgsqlDbType.Array | NpgsqlDbType.Uuid,
                    NpgsqlDbType.Array | NpgsqlDbType.Bigint,
                    NpgsqlDbType.Array | NpgsqlDbType.Text,
                    NpgsqlDbType.Array | NpgsqlDbType.Uuid,
                    NpgsqlDbType.Array | NpgsqlDbType.Text,
                    NpgsqlDbType.Array | NpgsqlDbType.Uuid,
                    NpgsqlDbType.Array | NpgsqlDbType.Text,
                ],
                cancellationToken);
        }

        if (tables.HasActivationDoc)
        {
            await PostgresAllocator.PrepareStatementAsync(
                connection,
                $"""
                 INSERT INTO {schema}.mt_doc_workflowactivationdocument (id, data, "mt_version", "mt_dotnet_type", "mt_last_modified")
                 VALUES ($1, $2::jsonb, $3, $4, transaction_timestamp())
                 ON CONFLICT (id) DO NOTHING
                 """,
                [NpgsqlDbType.Text, NpgsqlDbType.Text, NpgsqlDbType.Uuid, NpgsqlDbType.Text],
                cancellationToken);
        }
    }

    private static async Task PrepareGuidDocumentTableAsync(
        NpgsqlConnection connection,
        string schema,
        string tableName,
        CancellationToken cancellationToken)
    {
        await PostgresAllocator.PrepareStatementAsync(
            connection,
            $"SELECT data, mt_dotnet_type, id, mt_version FROM {schema}.{tableName} AS d WHERE id = $1",
            [NpgsqlDbType.Uuid],
            cancellationToken);
        await PostgresAllocator.PrepareStatementAsync(
            connection,
            $"SELECT data, mt_dotnet_type, id, mt_version FROM {schema}.{tableName} AS d WHERE id = ANY($1)",
            [NpgsqlDbType.Array | NpgsqlDbType.Uuid],
            cancellationToken);
        await PostgresAllocator.PrepareStatementAsync(
            connection,
            $"""
             INSERT INTO {schema}.{tableName} (id, data, "mt_version", "mt_last_modified")
             SELECT u.id, u.data::jsonb, u.ver, transaction_timestamp()
             FROM unnest($1::uuid[], $2::text[], $3::uuid[]) AS u(id, data, ver)
             """,
            [
                NpgsqlDbType.Array | NpgsqlDbType.Uuid,
                NpgsqlDbType.Array | NpgsqlDbType.Text,
                NpgsqlDbType.Array | NpgsqlDbType.Uuid,
            ],
            cancellationToken);
        await PostgresAllocator.PrepareStatementAsync(
            connection,
            $"""
             INSERT INTO {schema}.{tableName} (id, data, "mt_version", "mt_last_modified")
             SELECT u.id, u.data::jsonb, u.ver, transaction_timestamp()
             FROM unnest($1::uuid[], $2::text[], $3::uuid[]) AS u(id, data, ver)
             ON CONFLICT (id) DO UPDATE SET
                 data = excluded.data,
                 "mt_version" = excluded."mt_version",
                 "mt_last_modified" = excluded."mt_last_modified"
             """,
            [
                NpgsqlDbType.Array | NpgsqlDbType.Uuid,
                NpgsqlDbType.Array | NpgsqlDbType.Text,
                NpgsqlDbType.Array | NpgsqlDbType.Uuid,
            ],
            cancellationToken);
    }

    private readonly record struct CoordinatorSchemaTables(
        bool HasRunDoc,
        bool HasRunCursor,
        bool HasRunSeedDoc,
        bool HasVisitDoc,
        bool HasResultDoc,
        bool HasActivationDoc);
}
