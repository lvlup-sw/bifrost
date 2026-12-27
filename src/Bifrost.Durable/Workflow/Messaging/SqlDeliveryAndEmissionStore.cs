// =============================================================================
// <copyright file="SqlDeliveryAndEmissionStore.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Text.Json;
using Bifrost.Durable.Workflow.Kernel;
using Bifrost.Durable.Workflow.Recovery;
using Npgsql;
using NpgsqlTypes;

namespace Bifrost.Durable.Workflow;

internal static class SqlDeliveryAndEmissionStore
{
    internal static string SchemaOf(WorkflowTransactionContext context) =>
        context.Documents.DocumentStore.Options.DatabaseSchemaName ?? string.Empty;

    internal static string SchemaOf(VisitAndResultStore documents) =>
        documents.Options.DatabaseSchemaName ?? string.Empty;

    internal static Task<WorkflowDeliveryDocument?> LoadDeliveryAsync(
        WorkflowTransactionContext context, Guid deliveryId, CancellationToken cancellationToken) =>
        LoadDeliveryAsync(context.Transaction.Connection!, context.Transaction, SchemaOf(context), deliveryId, cancellationToken);

    internal static async Task<WorkflowDeliveryDocument?> LoadDeliveryAsync(
        NpgsqlDataSource dataSource, string serviceSchema, Guid deliveryId, CancellationToken cancellationToken)
    {
        await using var conn = await dataSource.OpenConnectionAsync(cancellationToken);
        return await LoadDeliveryAsync(conn, null, serviceSchema, deliveryId, cancellationToken);
    }

    internal static async Task<WorkflowDeliveryDocument?> LoadDeliveryAsync(
        VisitAndResultStore documents, Guid deliveryId, CancellationToken cancellationToken = default)
    {
        await using var conn = documents.DataSource.CreateConnection();
        await conn.OpenAsync(cancellationToken);
        return await LoadDeliveryAsync(conn, null, SchemaOf(documents), deliveryId, cancellationToken);
    }

    internal static async Task<WorkflowDeliveryDocument?> LoadDeliveryAsync(
        NpgsqlConnection connection, NpgsqlTransaction? transaction, string serviceSchema, Guid deliveryId,
        CancellationToken cancellationToken)
    {
        await using var check = new NpgsqlCommand(
            "SELECT to_regclass('bifrost_server.workflow_delivery_receipt') IS NOT NULL",
            connection,
            transaction);
        if (await check.ExecuteScalarAsync(cancellationToken) is not true)
        {
            return null;
        }

        await using var cmd = new NpgsqlCommand(
            """
            SELECT payload::text
            FROM bifrost_server.workflow_delivery_receipt
            WHERE service_schema = $1 AND delivery_id = $2
            """,
            connection,
            transaction);
        cmd.Parameters.AddWithValue(serviceSchema);
        cmd.Parameters.AddWithValue(deliveryId);
        return await cmd.ExecuteScalarAsync(cancellationToken) is string json
            ? DeserializeDelivery(json)
            : null;
    }

    internal static Task InsertDeliveryAsync(
        WorkflowTransactionContext context, WorkflowDeliveryDocument document, CancellationToken cancellationToken) =>
        WriteDeliveryAsync(context.Transaction.Connection!, context.Transaction, SchemaOf(context), document, upsert: false, cancellationToken);

    internal static Task InsertDeliveryAsync(
        NpgsqlConnection connection, NpgsqlTransaction? transaction, string serviceSchema,
        WorkflowDeliveryDocument document, CancellationToken cancellationToken) =>
        WriteDeliveryAsync(connection, transaction, serviceSchema, document, upsert: false, cancellationToken);

    internal static Task StoreDeliveryOnConnectionAsync(
        NpgsqlConnection connection, NpgsqlTransaction? transaction, string serviceSchema,
        WorkflowDeliveryDocument document, CancellationToken cancellationToken) =>
        WriteDeliveryAsync(connection, transaction, serviceSchema, document, upsert: true, cancellationToken);

    internal static Task StoreEmissionOnConnectionAsync(
        NpgsqlConnection connection, NpgsqlTransaction? transaction, string serviceSchema,
        WorkflowEmissionReceipt receipt, CancellationToken cancellationToken) =>
        WriteEmissionAsync(connection, transaction, serviceSchema, receipt, upsert: true, cancellationToken);

    internal static async Task StoreDeliveryAsync(
        VisitAndResultStore documents, WorkflowDeliveryDocument document, CancellationToken cancellationToken = default)
    {
        await using var conn = documents.DataSource.CreateConnection();
        await conn.OpenAsync(cancellationToken);
        await WriteDeliveryAsync(conn, null, SchemaOf(documents), document, upsert: true, cancellationToken);
    }

    internal static async Task<IReadOnlyList<WorkflowDeliveryDocument>> ListDeliveriesAsync(
        VisitAndResultStore documents, CancellationToken cancellationToken = default)
    {
        await using var conn = documents.DataSource.CreateConnection();
        await conn.OpenAsync(cancellationToken);
        await using var check = new NpgsqlCommand(
            "SELECT to_regclass('bifrost_server.workflow_delivery_receipt') IS NOT NULL",
            conn);
        if (await check.ExecuteScalarAsync(cancellationToken) is not true)
        {
            return [];
        }

        await using var cmd = new NpgsqlCommand(
            """
            SELECT payload::text
            FROM bifrost_server.workflow_delivery_receipt
            WHERE service_schema = $1
            ORDER BY recorded_at ASC
            """,
            conn);
        cmd.Parameters.AddWithValue(SchemaOf(documents));
        var list = new List<WorkflowDeliveryDocument>();
        await using var reader = await cmd.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            list.Add(DeserializeDelivery(reader.GetString(0)));
        }

        return list;
    }

    private static async Task WriteDeliveryAsync(
        NpgsqlConnection connection, NpgsqlTransaction? transaction, string serviceSchema,
        WorkflowDeliveryDocument document, bool upsert, CancellationToken cancellationToken)
    {
        string payloadJson = JsonSerializer.Serialize(document, DurableDefaultJsonContext.Default.WorkflowDeliveryDocument);
        string sql = upsert
            ? """
              INSERT INTO bifrost_server.workflow_delivery_receipt (
                  service_schema, delivery_id, tenant, workflow_name, workflow_version,
                  scope, generation, delivery_key, state_schema, service_name, payload
              )
              VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11::jsonb)
              ON CONFLICT (service_schema, delivery_id) DO UPDATE SET
                  tenant = EXCLUDED.tenant,
                  workflow_name = EXCLUDED.workflow_name,
                  workflow_version = EXCLUDED.workflow_version,
                  scope = EXCLUDED.scope,
                  generation = EXCLUDED.generation,
                  delivery_key = EXCLUDED.delivery_key,
                  state_schema = EXCLUDED.state_schema,
                  service_name = EXCLUDED.service_name,
                  payload = EXCLUDED.payload
              """
            : """
              INSERT INTO bifrost_server.workflow_delivery_receipt (
                  service_schema, delivery_id, tenant, workflow_name, workflow_version,
                  scope, generation, delivery_key, state_schema, service_name, payload
              )
              VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11::jsonb)
              """;
        await using var cmd = new NpgsqlCommand(sql, connection, transaction);
        cmd.Parameters.AddWithValue(serviceSchema);
        cmd.Parameters.AddWithValue(document.Id);
        cmd.Parameters.AddWithValue(document.Run.Tenant);
        cmd.Parameters.AddWithValue(document.Run.Workflow.Name);
        cmd.Parameters.AddWithValue(document.Run.Workflow.Version);
        cmd.Parameters.AddWithValue(document.Run.Scope);
        cmd.Parameters.AddWithValue(document.Run.Generation);
        cmd.Parameters.AddWithValue(document.DeliveryKey);
        cmd.Parameters.AddWithValue(document.StateSchema);
        cmd.Parameters.AddWithValue(document.Service);
        cmd.Parameters.AddWithValue(NpgsqlDbType.Jsonb, payloadJson);
        await cmd.ExecuteNonQueryAsync(cancellationToken);
    }

    internal static async Task InsertDeliveriesBatchAsync(
        NpgsqlConnection connection, NpgsqlTransaction transaction, string serviceSchema,
        IReadOnlyList<WorkflowDeliveryDocument> documents, CancellationToken cancellationToken)
    {
        if (documents.Count == 0)
        {
            return;
        }

        if (documents.Count == 1)
        {
            await InsertDeliveryAsync(connection, transaction, serviceSchema, documents[0], cancellationToken);
            return;
        }

        int count = documents.Count;
        var ids = new Guid[count];
        var tenants = new string[count];
        var names = new string[count];
        var versions = new int[count];
        var scopes = new string[count];
        var generations = new long[count];
        var deliveryKeys = new string[count];
        var stateSchemas = new string[count];
        var services = new string[count];
        var payloads = new string[count];
        for (int i = 0; i < count; i++)
        {
            var doc = documents[i];
            ids[i] = doc.Id;
            tenants[i] = doc.Run.Tenant;
            names[i] = doc.Run.Workflow.Name;
            versions[i] = doc.Run.Workflow.Version;
            scopes[i] = doc.Run.Scope;
            generations[i] = doc.Run.Generation;
            deliveryKeys[i] = doc.DeliveryKey;
            stateSchemas[i] = doc.StateSchema;
            services[i] = doc.Service;
            payloads[i] = JsonSerializer.Serialize(doc, DurableDefaultJsonContext.Default.WorkflowDeliveryDocument);
        }

        await using var cmd = new NpgsqlCommand(
            """
            INSERT INTO bifrost_server.workflow_delivery_receipt (
                service_schema, delivery_id, tenant, workflow_name, workflow_version,
                scope, generation, delivery_key, state_schema, service_name, payload
            )
            SELECT $1, u.id, u.tenant, u.wname, u.wver, u.scope, u.gen, u.dkey, u.sschema, u.svc, u.payload::jsonb
            FROM unnest(
                $2::uuid[], $3::text[], $4::text[], $5::integer[], $6::text[],
                $7::bigint[], $8::text[], $9::text[], $10::text[], $11::text[]
            ) AS u(id, tenant, wname, wver, scope, gen, dkey, sschema, svc, payload)
            """,
            connection,
            transaction);
        cmd.Parameters.AddWithValue(serviceSchema);
        cmd.Parameters.AddWithValue(ids);
        cmd.Parameters.AddWithValue(tenants);
        cmd.Parameters.AddWithValue(names);
        cmd.Parameters.AddWithValue(versions);
        cmd.Parameters.AddWithValue(scopes);
        cmd.Parameters.AddWithValue(generations);
        cmd.Parameters.AddWithValue(deliveryKeys);
        cmd.Parameters.AddWithValue(stateSchemas);
        cmd.Parameters.AddWithValue(services);
        cmd.Parameters.AddWithValue(payloads);
        await cmd.ExecuteNonQueryAsync(cancellationToken);
    }

    internal static async Task<int> CountDeliveriesAsync(
        VisitAndResultStore documents, CancellationToken cancellationToken = default)
    {
        await using var conn = documents.DataSource.CreateConnection();
        await conn.OpenAsync(cancellationToken);
        return await CountDeliveriesOnConnectionAsync(conn, SchemaOf(documents), cancellationToken);
    }

    internal static async Task<int> CountDeliveriesAsync(
        NpgsqlDataSource dataSource, string serviceSchema, CancellationToken cancellationToken = default)
    {
        await using var conn = await dataSource.OpenConnectionAsync(cancellationToken);
        return await CountDeliveriesOnConnectionAsync(conn, serviceSchema, cancellationToken);
    }

    private static async Task<int> CountDeliveriesOnConnectionAsync(
        NpgsqlConnection conn, string serviceSchema, CancellationToken cancellationToken)
    {
        await using var check = new NpgsqlCommand(
            "SELECT to_regclass('bifrost_server.workflow_delivery_receipt') IS NOT NULL",
            conn);
        if (await check.ExecuteScalarAsync(cancellationToken) is not true)
        {
            return 0;
        }

        await using var cmd = new NpgsqlCommand(
            """
            SELECT (
                SELECT count(*)::int FROM bifrost_server.workflow_delivery_receipt WHERE service_schema = $1
            ) + (
                SELECT CASE
                    WHEN to_regclass('bifrost_server.workflow_run') IS NULL THEN 0
                    ELSE (
                        SELECT count(*)::int
                        FROM bifrost_server.workflow_run AS wr
                        WHERE wr.service_schema = $1
                          AND wr.run_origin->>'d' IS NOT NULL
                          AND NOT EXISTS (
                              SELECT 1
                              FROM bifrost_server.workflow_delivery_receipt AS dr
                              WHERE dr.service_schema = $1 AND dr.delivery_id::text = wr.run_origin->>'d'
                          )
                    )
                END
            )
            """,
            conn);
        cmd.Parameters.AddWithValue(serviceSchema);
        return (await cmd.ExecuteScalarAsync(cancellationToken)) is int count
            ? count
            : throw new InvalidOperationException("Expected integer scalar result.");
    }

    internal static Task<WorkflowEmissionReceipt?> LoadEmissionAsync(
        WorkflowTransactionContext context, Guid emissionId, CancellationToken cancellationToken) =>
        LoadEmissionAsync(context.Transaction.Connection!, context.Transaction, SchemaOf(context), emissionId, cancellationToken);

    internal static async Task<WorkflowEmissionReceipt?> LoadEmissionAsync(
        NpgsqlDataSource dataSource, string serviceSchema, Guid emissionId, CancellationToken cancellationToken = default)
    {
        await using var conn = await dataSource.OpenConnectionAsync(cancellationToken);
        return await LoadEmissionAsync(conn, null, serviceSchema, emissionId, cancellationToken);
    }

    internal static async Task<WorkflowEmissionReceipt?> LoadEmissionAsync(
        VisitAndResultStore documents, Guid emissionId, CancellationToken cancellationToken = default)
    {
        await using var conn = documents.DataSource.CreateConnection();
        await conn.OpenAsync(cancellationToken);
        return await LoadEmissionAsync(conn, null, SchemaOf(documents), emissionId, cancellationToken);
    }

    internal static async Task<WorkflowEmissionReceipt?> LoadEmissionAsync(
        NpgsqlConnection connection, NpgsqlTransaction? transaction, string serviceSchema, Guid emissionId,
        CancellationToken cancellationToken)
    {
        await using var cmd = new NpgsqlCommand(
            """
            SELECT payload::text
            FROM bifrost_server.workflow_emission_receipt
            WHERE service_schema = $1 AND emission_id = $2
            """,
            connection,
            transaction);
        cmd.Parameters.AddWithValue(serviceSchema);
        cmd.Parameters.AddWithValue(emissionId);
        return await cmd.ExecuteScalarAsync(cancellationToken) is string json
            ? DeserializeEmission(json)
            : null;
    }

    internal static Task InsertEmissionAsync(
        WorkflowTransactionContext context, WorkflowEmissionReceipt receipt, CancellationToken cancellationToken) =>
        WriteEmissionAsync(context.Transaction.Connection!, context.Transaction, SchemaOf(context), receipt, upsert: false, cancellationToken);

    internal static Task InsertEmissionAsync(
        NpgsqlConnection connection, NpgsqlTransaction transaction, string serviceSchema,
        WorkflowEmissionReceipt receipt, CancellationToken cancellationToken) =>
        WriteEmissionAsync(connection, transaction, serviceSchema, receipt, upsert: false, cancellationToken);

    internal static async Task StoreEmissionAsync(
        VisitAndResultStore documents, WorkflowEmissionReceipt receipt, CancellationToken cancellationToken = default)
    {
        await using var conn = documents.DataSource.CreateConnection();
        await conn.OpenAsync(cancellationToken);
        await WriteEmissionAsync(conn, null, SchemaOf(documents), receipt, upsert: true, cancellationToken);
    }

    private static async Task WriteEmissionAsync(
        NpgsqlConnection connection, NpgsqlTransaction? transaction, string serviceSchema,
        WorkflowEmissionReceipt receipt, bool upsert, CancellationToken cancellationToken)
    {
        string payloadJson = JsonSerializer.Serialize(receipt, DurableWebJsonContext.Default.WorkflowEmissionReceipt);
        var c = receipt.Completion;
        string sql = upsert
            ? """
              INSERT INTO bifrost_server.workflow_emission_receipt (
                  service_schema, emission_id, tenant, scope, generation,
                  workflow_name, workflow_version, end_node, revision,
                  message_schema, message_version, codec_digest, payload_digest, payload
              )
              VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14::jsonb)
              ON CONFLICT (service_schema, emission_id) DO UPDATE SET
                  payload_digest = EXCLUDED.payload_digest,
                  payload = EXCLUDED.payload
              """
            : """
              INSERT INTO bifrost_server.workflow_emission_receipt (
                  service_schema, emission_id, tenant, scope, generation,
                  workflow_name, workflow_version, end_node, revision,
                  message_schema, message_version, codec_digest, payload_digest, payload, relay_state
              )
              VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14::jsonb, 0)
              """;
        await using var cmd = new NpgsqlCommand(sql, connection, transaction);
        cmd.Parameters.AddWithValue(serviceSchema);
        cmd.Parameters.AddWithValue(receipt.Id);
        cmd.Parameters.AddWithValue(c.Tenant);
        cmd.Parameters.AddWithValue(c.Scope);
        cmd.Parameters.AddWithValue(c.Generation);
        cmd.Parameters.AddWithValue(c.Workflow.Name);
        cmd.Parameters.AddWithValue(c.Workflow.Version);
        cmd.Parameters.AddWithValue(c.End);
        cmd.Parameters.AddWithValue(c.Revision);
        cmd.Parameters.AddWithValue(receipt.Schema);
        cmd.Parameters.AddWithValue(receipt.MessageVersion);
        cmd.Parameters.AddWithValue(receipt.CodecDigest);
        cmd.Parameters.AddWithValue(receipt.PayloadDigest);
        cmd.Parameters.AddWithValue(NpgsqlDbType.Jsonb, payloadJson);
        await cmd.ExecuteNonQueryAsync(cancellationToken);
    }

    /// <summary>Claims up to <paramref name="limit"/> unsent receipts for <paramref name="owner"/> in one exchange.</summary>
    /// <remarks>
    /// Calls <c>claim_emission_relays_v1</c>. The function locks the receipts with <c>SKIP LOCKED</c>, samples the clock
    /// after the locks, and returns only the receipts that had no claim or a claim that ended at or before the sample.
    /// </remarks>
    internal static async Task<IReadOnlyList<ClaimedEmissionRelay>> ClaimEmissionRelaysAsync(
        NpgsqlDataSource dataSource, string serviceSchema, Guid owner, TimeSpan lease, int limit,
        CancellationToken cancellationToken)
    {
        await using var call = await WorkflowKernel.EnterFenceAsync(KernelRecoveryFence.Of(dataSource), cancellationToken);
        await using var conn = await dataSource.OpenConnectionAsync(cancellationToken);
        await using var cmd = new NpgsqlCommand(
            """
            SELECT o_emission_id, o_payload, o_attempt, o_claimed_until
            FROM bifrost_server.claim_emission_relays_v1($1, $2, $3, $4)
            """,
            conn);
        cmd.Parameters.AddWithValue(serviceSchema);
        cmd.Parameters.AddWithValue(owner);
        cmd.Parameters.AddWithValue(lease);
        cmd.Parameters.AddWithValue(limit);
        var claimed = new List<ClaimedEmissionRelay>();
        await using var fenced = await call.ReadFunctionAsync(cmd, cancellationToken);
        var reader = fenced.Reader;
        while (await reader.ReadAsync(cancellationToken))
        {
            claimed.Add(new ClaimedEmissionRelay(
                reader.GetGuid(0),
                DeserializeEmission(reader.GetString(1)),
                reader.GetInt32(2),
                await reader.GetFieldValueAsync<DateTimeOffset>(3, cancellationToken)));
        }

        return claimed;
    }

    /// <summary>Marks claimed receipts as sent inside <paramref name="transaction"/>, with no recovery fence.</summary>
    internal static Task<short[]> SettleEmissionRelaysAsync(
        NpgsqlTransaction transaction, string serviceSchema, IReadOnlyList<Guid> emissionIds, Guid owner,
        CancellationToken cancellationToken) =>
        SettleEmissionRelaysAsync(transaction, serviceSchema, emissionIds, owner, WorkflowKernel.FencedCall.None, cancellationToken);

    /// <summary>Marks claimed receipts as sent inside <paramref name="transaction"/> and returns one code for each id.</summary>
    /// <param name="transaction">The transaction of the relay.</param>
    /// <param name="serviceSchema">The service schema.</param>
    /// <param name="emissionIds">The receipts to settle.</param>
    /// <param name="owner">The claim owner.</param>
    /// <param name="fence">The recovery fence of the call. The relay confirms it after its commit.</param>
    /// <param name="cancellationToken">A token that cancels the call.</param>
    /// <remarks>
    /// Calls <c>settle_emission_relays_v1</c>. Code 1 is Applied, 2 sent already, 6 a claim that ended or that another
    /// owner holds, and 10 not found. The codes are in the order of <paramref name="emissionIds"/>.
    /// </remarks>
    internal static async Task<short[]> SettleEmissionRelaysAsync(
        NpgsqlTransaction transaction, string serviceSchema, IReadOnlyList<Guid> emissionIds, Guid owner,
        WorkflowKernel.FencedCall fence, CancellationToken cancellationToken)
    {
        await using var cmd = new NpgsqlCommand(
            """
            SELECT o_ord, o_code
            FROM bifrost_server.settle_emission_relays_v1($1, $2, $3)
            """,
            transaction.Connection,
            transaction);
        cmd.Parameters.AddWithValue(serviceSchema);
        cmd.Parameters.AddWithValue(emissionIds.ToArray());
        cmd.Parameters.AddWithValue(owner);
        var codes = new short[emissionIds.Count];
        await using var fenced = await fence.ReadFunctionAsync(cmd, cancellationToken);
        while (await fenced.Reader.ReadAsync(cancellationToken))
        {
            codes[fenced.Reader.GetInt32(0) - 1] = fenced.Reader.GetInt16(1);
        }

        return codes;
    }

    /// <summary>Marks claimed receipts that exhausted relay preparation attempts as unsendable (<c>relay_state = 2</c>).</summary>
    internal static async Task<short[]> FailEmissionRelaysAsync(
        NpgsqlDataSource dataSource, string serviceSchema, IReadOnlyList<Guid> emissionIds, Guid owner,
        CancellationToken cancellationToken)
    {
        await using var cmd = dataSource.CreateCommand(
            """
            SELECT o_ord, o_code
            FROM bifrost_server.settle_emission_relays_v1($1, $2, $3, NULL, NULL, 2::smallint)
            """);
        cmd.Parameters.AddWithValue(serviceSchema);
        cmd.Parameters.AddWithValue(emissionIds.ToArray());
        cmd.Parameters.AddWithValue(owner);
        var codes = new short[emissionIds.Count];
        await using var reader = await cmd.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            codes[reader.GetInt32(0) - 1] = reader.GetInt16(1);
        }

        return codes;
    }

    /// <summary>Returns the time until the first claim of an unsent receipt ends, or null when no receipt waits.</summary>
    /// <remarks>
    /// A relay reads this only at startup and after a recovery pass. A receipt that another host claimed and did not settle
    /// becomes free when its claim ends. The time comes from the database clock, and the result is only a wake hint: the
    /// claim function decides again under its locks.
    /// </remarks>
    internal static async Task<TimeSpan?> NextEmissionRelayDueAsync(
        NpgsqlDataSource dataSource, string serviceSchema, CancellationToken cancellationToken)
    {
        await using var cmd = dataSource.CreateCommand(
            """
            SELECT min(COALESCE(e.relay_claimed_until, statement_timestamp())) - statement_timestamp()
            FROM bifrost_server.workflow_emission_receipt AS e
            WHERE e.service_schema = $1
              AND e.relay_state = 0
            """);
        cmd.Parameters.AddWithValue(serviceSchema);
        return await cmd.ExecuteScalarAsync(cancellationToken) is TimeSpan due
            ? (due > TimeSpan.Zero ? due : TimeSpan.Zero)
            : null;
    }

    internal static async Task<IReadOnlyList<WorkflowEmissionReceipt>> ListEmissionsAsync(
        VisitAndResultStore documents, CancellationToken cancellationToken = default)
    {
        await using var conn = documents.DataSource.CreateConnection();
        await conn.OpenAsync(cancellationToken);
        await using var cmd = new NpgsqlCommand(
            """
            SELECT payload::text
            FROM bifrost_server.workflow_emission_receipt
            WHERE service_schema = $1
            ORDER BY recorded_at ASC
            """,
            conn);
        cmd.Parameters.AddWithValue(SchemaOf(documents));
        var list = new List<WorkflowEmissionReceipt>();
        await using var reader = await cmd.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            list.Add(DeserializeEmission(reader.GetString(0)));
        }

        return list;
    }

    internal static async Task<int> CountEmissionsAsync(
        VisitAndResultStore documents, CancellationToken cancellationToken = default)
    {
        await using var conn = documents.DataSource.CreateConnection();
        await conn.OpenAsync(cancellationToken);
        await using var cmd = new NpgsqlCommand(
            "SELECT count(*)::int FROM bifrost_server.workflow_emission_receipt WHERE service_schema = $1",
            conn);
        cmd.Parameters.AddWithValue(SchemaOf(documents));
        return (await cmd.ExecuteScalarAsync(cancellationToken)) is int count
            ? count
            : throw new InvalidOperationException("Expected integer scalar result.");
    }

    private static WorkflowDeliveryDocument DeserializeDelivery(string json) =>
        JsonSerializer.Deserialize(json, DurableDefaultJsonContext.Default.WorkflowDeliveryDocument)
        ?? throw new InvalidOperationException("Corrupt workflow delivery receipt payload.");

    private static WorkflowEmissionReceipt DeserializeEmission(string json) =>
        JsonSerializer.Deserialize(json, DurableWebJsonContext.Default.WorkflowEmissionReceipt)
        ?? throw new InvalidOperationException("Corrupt workflow emission receipt payload.");
}

/// <summary>A receipt that one relay owner claimed, with its attempt number and the end of its claim.</summary>
internal sealed record ClaimedEmissionRelay(Guid EmissionId, WorkflowEmissionReceipt Receipt, int Attempt, DateTimeOffset ClaimedUntil);
