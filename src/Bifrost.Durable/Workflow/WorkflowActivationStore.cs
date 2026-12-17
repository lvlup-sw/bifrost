// =============================================================================
// <copyright file="WorkflowActivationStore.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Collections.Concurrent;
using System.Collections.Immutable;
using System.Runtime.CompilerServices;
using System.Text;
using System.Text.Json;
using Bifrost.Durable.Allocation;
using Bifrost.Execution.Continuation;
using Bifrost.Services.Compilation;
using Marten;
using Npgsql;
using NpgsqlTypes;

namespace Bifrost.Durable.Workflow;

internal readonly record struct ResidentContinuationSnapshot(
    WorkflowRunDocument Run,
    ImmutableArray<WorkflowVisitDocument> DeferredVisits,
    bool CurrentVisitElided);

internal readonly record struct FencedCursorCasEntry(
    Guid RunId,
    long ExpectedGeneration,
    long ExpectedRevision,
    WorkflowRunDocument AdvancedRun);

/// <summary>
/// One sequential direct step handed to its successor under the run's carrier allocator row. The cursor records the
/// successor's own identity and input so a host that reclaims the expired carrier lease resumes the current step.
/// </summary>
internal readonly record struct CarriedCursorEntry(
    Guid RunId,
    string Tenant,
    string Scope,
    long ExpectedGeneration,
    long ExpectedRevision,
    WorkflowRunDocument AdvancedRun,
    Guid CarrierWorkId,
    Guid LeaseId,
    Guid? StepWorkId,
    string? StepPayload,
    string? StepOperationKey,
    DateTimeOffset? StepDeadline);

/// <summary>
/// Persists immutable <see cref="WorkflowActivationDocument"/> rows once per <c>(Database, Schema, ActivationId)</c>,
/// maintains the HOT-updated <c>workflow_run_cursor</c> side table for intermediate W3 step transitions, and reconstructs
/// elided direct-leased <see cref="WorkflowVisitDocument"/> instances on crash recovery.
/// </summary>
internal static class WorkflowActivationStore
{
    private const int MaxResidentEntriesPerStore = 65_536;
    private static readonly string ActivationDotNetType = typeof(WorkflowActivationDocument).FullName!;
    private static readonly ConditionalWeakTable<NpgsqlDataSource, ConcurrentDictionary<(string Schema, string ActivationId), byte>> Confirmed = new();
    private static readonly ConditionalWeakTable<NpgsqlDataSource, ConcurrentDictionary<string, byte>> CursorTablesReady = new();
    private static readonly ConditionalWeakTable<NpgsqlDataSource, ConcurrentDictionary<string, bool>> CarrierCursorSchemas = new();
    private static readonly ConditionalWeakTable<IDocumentStore, object> ReadyDocumentStores = new();
    private static readonly ConditionalWeakTable<IDocumentStore, ConcurrentDictionary<Guid, ResidentContinuationSnapshot>> ResidentContinuations = new();
    private static readonly ConditionalWeakTable<IDocumentStore, ConcurrentDictionary<Guid, byte>> DirectStartElidedVisits = new();
    private static readonly ConditionalWeakTable<IDocumentStore, ConcurrentDictionary<Guid, byte>> ReconstructedElidedVisits = new();

    private static long loadVisitsSelectCount;
    private static long loadRunsWithCursorSelectCount;
    private static long cursorCasMissFallbackCount;

    internal static long LoadVisitsSelectCount => Volatile.Read(ref loadVisitsSelectCount);

    internal static long LoadRunsWithCursorSelectCount => Volatile.Read(ref loadRunsWithCursorSelectCount);

    internal static long CursorCasMissFallbackCount => Volatile.Read(ref cursorCasMissFallbackCount);

    internal static void RecordLoadVisitsSelect() => Interlocked.Increment(ref loadVisitsSelectCount);

    internal static void RecordCursorCasMissFallback() => Interlocked.Increment(ref cursorCasMissFallbackCount);

    internal static void StageResidentContinuation(
        IDocumentStore? store,
        Guid invocationId,
        ResidentContinuationSnapshot snapshot)
    {
        if (store is null || invocationId == Guid.Empty)
        {
            return;
        }

        var map = ResidentContinuations.GetValue(store, static _ => new ConcurrentDictionary<Guid, ResidentContinuationSnapshot>());
        if (map.Count >= MaxResidentEntriesPerStore)
        {
            map.Clear();
        }

        map[invocationId] = snapshot;
    }

    internal static bool IsResidentContinuationVisitElided(IDocumentStore? store, Guid invocationId) =>
        store is not null &&
        invocationId != Guid.Empty &&
        ResidentContinuations.TryGetValue(store, out var map) &&
        map.TryGetValue(invocationId, out var existing) &&
        existing.CurrentVisitElided;

    internal static bool TryTakeResidentContinuation(
        IDocumentStore? store,
        Guid invocationId,
        out ResidentContinuationSnapshot snapshot)
    {
        if (store is not null &&
            invocationId != Guid.Empty &&
            ResidentContinuations.TryGetValue(store, out var map) &&
            map.TryRemove(invocationId, out snapshot))
        {
            return true;
        }

        snapshot = default;
        return false;
    }

    internal static void MarkDirectStartVisitElided(IDocumentStore? store, Guid invocationId)
    {
        if (store is null || invocationId == Guid.Empty)
        {
            return;
        }

        var map = DirectStartElidedVisits.GetValue(store, static _ => new ConcurrentDictionary<Guid, byte>());
        if (map.Count >= MaxResidentEntriesPerStore)
        {
            map.Clear();
        }

        map[invocationId] = 1;
    }

    internal static bool TryConsumeDirectStartVisitElided(IDocumentStore? store, Guid invocationId) =>
        store is not null &&
        invocationId != Guid.Empty &&
        DirectStartElidedVisits.TryGetValue(store, out var map) &&
        map.TryRemove(invocationId, out _);

    internal static void MarkReconstructedElidedVisit(IDocumentStore? store, Guid invocationId)
    {
        if (store is null || invocationId == Guid.Empty)
        {
            return;
        }

        var map = ReconstructedElidedVisits.GetValue(store, static _ => new ConcurrentDictionary<Guid, byte>());
        if (map.Count >= MaxResidentEntriesPerStore)
        {
            map.Clear();
        }

        map[invocationId] = 1;
    }

    internal static bool TryConsumeReconstructedElidedVisit(IDocumentStore? store, Guid invocationId) =>
        store is not null &&
        invocationId != Guid.Empty &&
        ReconstructedElidedVisits.TryGetValue(store, out var map) &&
        map.TryRemove(invocationId, out _);

    internal static bool IsCursorTableReady(NpgsqlDataSource dataSource, string schema) =>
        CursorTablesReady.TryGetValue(dataSource, out var schemas) && schemas.ContainsKey(schema);

    internal static bool IsCursorTableReady(IDocumentStore? store) =>
        store is not null && ReadyDocumentStores.TryGetValue(store, out _);

    internal static void MarkCursorTableReady(NpgsqlDataSource dataSource, IDocumentStore? store, string schema)
    {
        CursorTablesReady
            .GetValue(dataSource, static _ => new ConcurrentDictionary<string, byte>(StringComparer.Ordinal))
            .TryAdd(schema, 1);
        if (store is not null)
        {
            ReadyDocumentStores.GetValue(store, static _ => new object());
        }
    }

    internal static ValueTask<bool> EnsureCursorTableReadyAsync(
        NpgsqlDataSource? dataSource,
        IDocumentStore? store,
        NpgsqlConnection connection,
        NpgsqlTransaction? transaction,
        string schema,
        CancellationToken cancellationToken)
    {
        if (string.IsNullOrEmpty(schema))
        {
            return ValueTask.FromResult(false);
        }

        if ((dataSource is not null && IsCursorTableReady(dataSource, schema)) || IsCursorTableReady(store))
        {
            if (store?.Options is { } storeOptions && string.Equals(storeOptions.DatabaseSchemaName, schema, StringComparison.Ordinal))
            {
                ReadyDocumentStores.GetValue(store, static _ => new object());
            }

            return ValueTask.FromResult(true);
        }

        return ProbeCursorTableCoreAsync(dataSource, store, connection, transaction, schema, cancellationToken);
    }

    private static async ValueTask<bool> ProbeCursorTableCoreAsync(
        NpgsqlDataSource? dataSource,
        IDocumentStore? store,
        NpgsqlConnection connection,
        NpgsqlTransaction? transaction,
        string schema,
        CancellationToken cancellationToken)
    {
        await using var cmd = new NpgsqlCommand("SELECT to_regclass($1) IS NOT NULL", connection, transaction);
        cmd.Parameters.AddWithValue($"{schema}.workflow_run_cursor");
        bool exists = await cmd.ExecuteScalarAsync(cancellationToken) is true;
        if (exists)
        {
            if (dataSource is not null)
            {
                MarkCursorTableReady(dataSource, store, schema);
            }
            else if (store is not null)
            {
                ReadyDocumentStores.GetValue(store, static _ => new object());
            }
        }

        return exists;
    }

    internal static async Task<HashSet<Guid>> TryApplyFencedCursorBatchAsync(
        NpgsqlTransaction transaction,
        string schema,
        IReadOnlyList<FencedCursorCasEntry> entries,
        CancellationToken cancellationToken)
    {
        var confirmed = new HashSet<Guid>(entries.Count);
        if (entries.Count == 0 || string.IsNullOrEmpty(schema))
        {
            return confirmed;
        }

        int count = entries.Count;
        var ids = new Guid[count];
        var gens = new long[count];
        var expectedRevs = new long[count];
        var nextRevs = new long[count];
        var states = new string[count];
        var currentInvocations = new Guid?[count];
        var nextNodes = new string?[count];
        var cursorIds = new Guid?[count];
        var loopJsons = new string?[count];

        for (int i = 0; i < count; i++)
        {
            var e = entries[i];
            var doc = e.AdvancedRun;
            ids[i] = e.RunId;
            gens[i] = e.ExpectedGeneration;
            expectedRevs[i] = e.ExpectedRevision;
            nextRevs[i] = doc.Revision;
            states[i] = doc.State.GetRawText();
            currentInvocations[i] = doc.CurrentInvocation;
            nextNodes[i] = doc.NextNode;
            cursorIds[i] = doc.CursorId;
            loopJsons[i] = doc.LoopIterations.IsEmpty ? null : JsonSerializer.Serialize(doc.LoopIterations);
        }

        await using var batch = new NpgsqlBatch(transaction.Connection, transaction);
        batch.BatchCommands.Add(new NpgsqlBatchCommand("SET LOCAL enable_seqscan = off;"));
        batch.BatchCommands.Add(new NpgsqlBatchCommand("SET LOCAL jit = off;"));
        var cmd = new NpgsqlBatchCommand(
            $"""
             UPDATE {schema}.workflow_run_cursor AS c
             SET generation = u.gen,
                 revision = u.next_rev,
                 state = u.state::jsonb,
                 current_invocation = u.cur_inv,
                 next_node = u.next_node,
                 cursor_id = u.cur_id,
                 loop_iterations = u.loops::jsonb
             FROM unnest($1::uuid[], $2::bigint[], $3::bigint[], $4::bigint[], $5::text[], $6::uuid[], $7::text[], $8::uuid[], $9::text[])
                 AS u(id, gen, expected_rev, next_rev, state, cur_inv, next_node, cur_id, loops)
             WHERE c.id = u.id
               AND c.generation = u.gen
               AND c.revision = u.expected_rev
             RETURNING c.id
             """);
        cmd.Parameters.AddWithValue(ids);
        cmd.Parameters.AddWithValue(gens);
        cmd.Parameters.AddWithValue(expectedRevs);
        cmd.Parameters.AddWithValue(nextRevs);
        cmd.Parameters.AddWithValue(states);
        cmd.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Uuid, Value = currentInvocations });
        cmd.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, Value = nextNodes });
        cmd.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Uuid, Value = cursorIds });
        cmd.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, Value = loopJsons });
        batch.BatchCommands.Add(cmd);

        await using var reader = await batch.ExecuteReaderAsync(cancellationToken);
        do
        {
            while (await reader.ReadAsync(cancellationToken))
            {
                confirmed.Add(reader.GetGuid(0));
            }
        }
        while (await reader.NextResultAsync(cancellationToken));

        return confirmed;
    }

    internal static ValueTask<bool> EnsureCarrierCursorReadyAsync(
        NpgsqlDataSource dataSource,
        NpgsqlTransaction transaction,
        string schema,
        CancellationToken cancellationToken)
    {
        if (string.IsNullOrEmpty(schema))
        {
            return ValueTask.FromResult(false);
        }

        if (CarrierCursorSchemas.TryGetValue(dataSource, out var known) && known.TryGetValue(schema, out bool ready) && ready)
        {
            return ValueTask.FromResult(true);
        }

        return ProbeCarrierCursorAsync(dataSource, transaction, schema, cancellationToken);
    }

    private static async ValueTask<bool> ProbeCarrierCursorAsync(
        NpgsqlDataSource dataSource,
        NpgsqlTransaction transaction,
        string schema,
        CancellationToken cancellationToken)
    {
        await using var cmd = new NpgsqlCommand(
            """
            SELECT count(*) = 5
            FROM pg_catalog.pg_attribute
            WHERE attrelid = to_regclass($1)
              AND NOT attisdropped
              AND attname IN ('carrier_work_id', 'step_work_id', 'step_payload', 'step_operation_key', 'step_deadline')
            """,
            transaction.Connection,
            transaction);
        cmd.Parameters.AddWithValue($"{schema}.workflow_run_cursor");
        bool ready = await cmd.ExecuteScalarAsync(cancellationToken) is true;
        if (ready)
        {
            CarrierCursorSchemas.GetValue(dataSource, static _ => new ConcurrentDictionary<string, bool>(StringComparer.Ordinal))[schema] = true;
        }

        return ready;
    }

    /// <summary>
    /// Advances each carried run's cursor in one statement and returns the runs it moved. A run moves only when its cursor
    /// is still at the expected generation and revision, its scope generation is locked and still current, and the carrier
    /// row is locked and still open under the caller's unexpired lease, so a superseded run or a reclaimed lease refuses the hand-off.
    /// </summary>
    internal static async Task<HashSet<Guid>> TryApplyCarriedCursorBatchAsync(
        NpgsqlTransaction transaction,
        string schema,
        IReadOnlyList<CarriedCursorEntry> entries,
        CancellationToken cancellationToken)
    {
        var confirmed = new HashSet<Guid>(entries.Count);
        if (entries.Count == 0 || string.IsNullOrEmpty(schema))
        {
            return confirmed;
        }

        int count = entries.Count;
        var ids = new Guid[count];
        var tenants = new string[count];
        var scopes = new string[count];
        var gens = new long[count];
        var expectedRevs = new long[count];
        var nextRevs = new long[count];
        var states = new string[count];
        var currentInvocations = new Guid?[count];
        var nextNodes = new string?[count];
        var cursorIds = new Guid?[count];
        var loopJsons = new string?[count];
        var carrierWorkIds = new Guid[count];
        var leaseIds = new Guid[count];
        var stepWorkIds = new Guid?[count];
        var stepPayloads = new string?[count];
        var stepOperationKeys = new string?[count];
        var stepDeadlines = new DateTimeOffset?[count];

        for (int i = 0; i < count; i++)
        {
            var e = entries[i];
            var doc = e.AdvancedRun;
            ids[i] = e.RunId;
            tenants[i] = e.Tenant;
            scopes[i] = e.Scope;
            gens[i] = e.ExpectedGeneration;
            expectedRevs[i] = e.ExpectedRevision;
            nextRevs[i] = doc.Revision;
            states[i] = doc.State.GetRawText();
            currentInvocations[i] = doc.CurrentInvocation;
            nextNodes[i] = doc.NextNode;
            cursorIds[i] = doc.CursorId;
            loopJsons[i] = doc.LoopIterations.IsEmpty ? null : JsonSerializer.Serialize(doc.LoopIterations);
            carrierWorkIds[i] = e.CarrierWorkId;
            leaseIds[i] = e.LeaseId;
            stepWorkIds[i] = e.StepWorkId;
            stepPayloads[i] = e.StepPayload;
            stepOperationKeys[i] = e.StepOperationKey;
            stepDeadlines[i] = e.StepDeadline;
        }

        await using var batch = new NpgsqlBatch(transaction.Connection, transaction);
        batch.BatchCommands.Add(new NpgsqlBatchCommand("SELECT set_config('enable_seqscan', 'off', true), set_config('jit', 'off', true)"));
        var cmd = new NpgsqlBatchCommand(
            $"""
             WITH input AS (
                 SELECT u.id, u.tenant, u.scope, u.gen, u.expected_rev, u.next_rev, u.state, u.cur_inv, u.next_node,
                        u.cur_id, u.loops, u.carrier_work, u.lease_id, u.step_work, u.step_payload, u.step_op, u.step_deadline
                 FROM unnest($1::uuid[], $2::text[], $3::text[], $4::bigint[], $5::bigint[], $6::bigint[], $7::text[], $8::uuid[],
                             $9::text[], $10::uuid[], $11::text[], $12::uuid[], $13::uuid[], $14::uuid[], $15::text[], $16::text[],
                             $17::timestamptz[])
                     AS u(id, tenant, scope, gen, expected_rev, next_rev, state, cur_inv, next_node, cur_id, loops, carrier_work,
                          lease_id, step_work, step_payload, step_op, step_deadline)
             ),
             locked_gen AS MATERIALIZED (
                 SELECT g.tenant, g.scope, g.generation
                 FROM bifrost_allocation.generation AS g
                 JOIN (SELECT DISTINCT inp.tenant, inp.scope FROM input AS inp) AS dg
                   ON g.tenant = dg.tenant AND g.scope = dg.scope
                 ORDER BY g.tenant COLLATE "C", g.scope COLLATE "C"
                 FOR SHARE OF g
             ),
             locked_intent AS MATERIALIZED (
                 SELECT i.tenant, i.work_id, i.outcome_kind, i.lease_id, i.lease_expires_at
                 FROM bifrost_allocation.intent AS i
                 JOIN (
                     SELECT DISTINCT inp.tenant, inp.carrier_work
                     FROM input AS inp
                     JOIN locked_gen AS lg
                       ON lg.tenant = inp.tenant
                      AND lg.scope = inp.scope
                      AND lg.generation = inp.gen
                 ) AS di
                   ON i.tenant = di.tenant AND i.work_id = di.carrier_work
                 ORDER BY i.tenant COLLATE "C", i.work_id
                 FOR SHARE OF i
             )
             UPDATE {schema}.workflow_run_cursor AS c
             SET revision = u.next_rev,
                 state = u.state::jsonb,
                 current_invocation = u.cur_inv,
                 next_node = u.next_node,
                 cursor_id = u.cur_id,
                 loop_iterations = u.loops::jsonb,
                 carrier_work_id = u.carrier_work,
                 step_work_id = u.step_work,
                 step_payload = u.step_payload,
                 step_operation_key = u.step_op,
                 step_deadline = u.step_deadline
             FROM input AS u
             JOIN locked_gen AS lg
               ON lg.tenant = u.tenant
              AND lg.scope = u.scope
              AND lg.generation = u.gen
             JOIN locked_intent AS li
               ON li.tenant = u.tenant
              AND li.work_id = u.carrier_work
              AND li.outcome_kind IS NULL
              AND li.lease_id = u.lease_id
              AND li.lease_expires_at > clock_timestamp()
             WHERE c.id = u.id
               AND c.generation = u.gen
               AND c.revision = u.expected_rev
             RETURNING c.id
             """);
        cmd.Parameters.AddWithValue(ids);
        cmd.Parameters.AddWithValue(tenants);
        cmd.Parameters.AddWithValue(scopes);
        cmd.Parameters.AddWithValue(gens);
        cmd.Parameters.AddWithValue(expectedRevs);
        cmd.Parameters.AddWithValue(nextRevs);
        cmd.Parameters.AddWithValue(states);
        cmd.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Uuid, Value = currentInvocations });
        cmd.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, Value = nextNodes });
        cmd.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Uuid, Value = cursorIds });
        cmd.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, Value = loopJsons });
        cmd.Parameters.AddWithValue(carrierWorkIds);
        cmd.Parameters.AddWithValue(leaseIds);
        cmd.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Uuid, Value = stepWorkIds });
        cmd.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, Value = stepPayloads });
        cmd.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, Value = stepOperationKeys });
        cmd.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.TimestampTz, Value = stepDeadlines });
        batch.BatchCommands.Add(cmd);

        await using var reader = await batch.ExecuteReaderAsync(cancellationToken);
        do
        {
            while (await reader.ReadAsync(cancellationToken))
            {
                if (reader.GetFieldType(0) == typeof(Guid))
                {
                    confirmed.Add(reader.GetGuid(0));
                }
            }
        }
        while (await reader.NextResultAsync(cancellationToken));

        return confirmed;
    }

    internal static async ValueTask EnsureActivationRecordedAsync(
        WorkflowTransactionContext context,
        NpgsqlDataSource dataSource,
        IDocumentStore? store,
        ActivationManifest manifest,
        CancellationToken cancellationToken)
    {
        string activationId = manifest.Identity;
        if (store?.Options is not { } storeOptions)
        {
            context.Documents.Store(new WorkflowActivationDocument(activationId, manifest.GraphDigest, manifest.Service, manifest.CanonicalJson));
            return;
        }

        string schema = storeOptions.DatabaseSchemaName;
        var map = Confirmed.GetValue(dataSource, static _ => new ConcurrentDictionary<(string Schema, string ActivationId), byte>());
        if (map.ContainsKey((schema, activationId)))
        {
            return;
        }

        var doc = new WorkflowActivationDocument(activationId, manifest.GraphDigest, manifest.Service, manifest.CanonicalJson);
        string json = storeOptions.Serializer().ToJson(doc);
        await using var cmd = new NpgsqlCommand(
            $"""
             INSERT INTO {schema}.mt_doc_workflowactivationdocument (id, data, "mt_version", "mt_dotnet_type", "mt_last_modified")
             VALUES ($1, $2::jsonb, $3, $4, transaction_timestamp())
             ON CONFLICT (id) DO NOTHING
             """,
            context.Transaction.Connection,
            context.Transaction);
        cmd.Parameters.AddWithValue(activationId);
        cmd.Parameters.AddWithValue(json);
        cmd.Parameters.AddWithValue(Guid.CreateVersion7());
        cmd.Parameters.AddWithValue(ActivationDotNetType);
        await cmd.ExecuteNonQueryAsync(cancellationToken);
        context.StageActivationConfirmed(dataSource, schema, activationId);
    }

    internal static void MarkConfirmed(NpgsqlDataSource dataSource, string schema, string activationId)
    {
        var map = Confirmed.GetValue(dataSource, static _ => new ConcurrentDictionary<(string Schema, string ActivationId), byte>());
        map.TryAdd((schema, activationId), 1);
    }

    // Conditional column additions take an exclusive lock even when all columns exist.
    // Inspect the database, including on a cold replica, before taking any locks on the live cursor.
    private static async Task<bool> CursorLayoutReadyAsync(NpgsqlConnection connection, string schema, CancellationToken token)
    {
        await using var check = new NpgsqlCommand("""
            SELECT EXISTS (
                SELECT FROM pg_catalog.pg_class
                WHERE oid=to_regclass($1) AND 'fillfactor=45'=ANY(reloptions)
            ) AND (
                SELECT count(*)=6 FROM pg_catalog.pg_attribute
                WHERE attrelid=to_regclass($2) AND NOT attisdropped
                  AND attname IN ('generation','carrier_work_id','step_work_id',
                                  'step_payload','step_operation_key','step_deadline')
            )
            """, connection);
        check.Parameters.AddWithValue($"{schema}.mt_doc_workflowrundocument");
        check.Parameters.AddWithValue($"{schema}.workflow_run_cursor");
        return await check.ExecuteScalarAsync(token) is true;
    }

    internal static async Task PreseedCatalogAsync(
        NpgsqlDataSource dataSource,
        IDocumentStore store,
        WorkflowActivationCatalog? catalog,
        CancellationToken cancellationToken)
    {
        string schema = store.Options.DatabaseSchemaName;
        await using var connection = await dataSource.OpenConnectionAsync(cancellationToken);
        await using (var tune = new NpgsqlCommand(
            $"""
             CREATE SCHEMA IF NOT EXISTS {schema};
             ALTER TABLE IF EXISTS {schema}.mt_doc_workflowrundocument SET (fillfactor = 45);
             CREATE TABLE IF NOT EXISTS {schema}.workflow_run_cursor (
                 id uuid PRIMARY KEY,
                 generation bigint NOT NULL DEFAULT 1,
                 revision bigint NOT NULL,
                 state jsonb NOT NULL,
                 current_invocation uuid NULL,
                 next_node text NULL,
                 cursor_id uuid NULL,
                 loop_iterations jsonb NULL
             ) WITH (fillfactor = 45);
             ALTER TABLE {schema}.workflow_run_cursor
                 ADD COLUMN IF NOT EXISTS generation bigint NOT NULL DEFAULT 1,
                 ADD COLUMN IF NOT EXISTS carrier_work_id uuid NULL,
                 ADD COLUMN IF NOT EXISTS step_work_id uuid NULL,
                 ADD COLUMN IF NOT EXISTS step_payload text NULL,
                 ADD COLUMN IF NOT EXISTS step_operation_key text NULL,
                 ADD COLUMN IF NOT EXISTS step_deadline timestamptz NULL;
             """,
            connection))
        {
            if (!await CursorLayoutReadyAsync(connection, schema, cancellationToken))
            {
                await tune.ExecuteNonQueryAsync(cancellationToken);
            }
        }

        MarkCursorTableReady(dataSource, store, schema);
        CarrierCursorSchemas.GetValue(dataSource, static _ => new ConcurrentDictionary<string, bool>(StringComparer.Ordinal))[schema] = true;

        if (catalog is null)
        {
            return;
        }

        await using (var checkActivationTable = new NpgsqlCommand("SELECT to_regclass($1) IS NOT NULL", connection))
        {
            checkActivationTable.Parameters.AddWithValue($"{schema}.mt_doc_workflowactivationdocument");
            if (await checkActivationTable.ExecuteScalarAsync(cancellationToken) is not true)
            {
                return;
            }
        }

        var serializer = store.Options.Serializer();
        foreach (var activation in catalog.Activations)
        {
            var manifest = activation.Manifest;
            string activationId = manifest.Identity;
            var doc = new WorkflowActivationDocument(activationId, manifest.GraphDigest, manifest.Service, manifest.CanonicalJson);
            await using var cmd = new NpgsqlCommand(
                $"""
                 INSERT INTO {schema}.mt_doc_workflowactivationdocument (id, data, "mt_version", "mt_dotnet_type", "mt_last_modified")
                 VALUES ($1, $2::jsonb, $3, $4, transaction_timestamp())
                 ON CONFLICT (id) DO NOTHING
                 """,
                connection);
            cmd.Parameters.AddWithValue(activationId);
            cmd.Parameters.AddWithValue(serializer.ToJson(doc));
            cmd.Parameters.AddWithValue(Guid.CreateVersion7());
            cmd.Parameters.AddWithValue(ActivationDotNetType);
            await cmd.ExecuteNonQueryAsync(cancellationToken);
            MarkConfirmed(dataSource, schema, activationId);
        }
    }

    internal static ValueTask<WorkflowRunDocument?> LoadRunWithCursorAsync(
        WorkflowTransactionContext context,
        Guid runId,
        CancellationToken cancellationToken)
    {
        var store = context.Documents.DocumentStore;
        return LoadRunWithCursorCoreAsync(
            context,
            dataSource: null,
            store,
            store?.Options?.DatabaseSchemaName ?? string.Empty,
            runId,
            cancellationToken);
    }

    internal static ValueTask<WorkflowRunDocument?> LoadRunWithCursorAsync(
        WorkflowTransactionContext context,
        NpgsqlDataSource dataSource,
        IDocumentStore? store,
        Guid runId,
        CancellationToken cancellationToken)
    {
        string? schema = store?.Options?.DatabaseSchemaName;
        return LoadRunWithCursorCoreAsync(
            context,
            dataSource,
            store,
            schema ?? string.Empty,
            runId,
            cancellationToken);
    }

    private static async ValueTask<WorkflowRunDocument?> LoadRunWithCursorCoreAsync(
        WorkflowTransactionContext context,
        NpgsqlDataSource? dataSource,
        IDocumentStore? store,
        string schema,
        Guid runId,
        CancellationToken cancellationToken)
    {
        Interlocked.Increment(ref loadRunsWithCursorSelectCount);
        var doc = await context.Documents.LoadAsync<WorkflowRunDocument>(runId, cancellationToken);
        if (doc is null)
        {
            return null;
        }

        return await OverlayRunCursorOnConnectionAsync(
            dataSource,
            store,
            context.Transaction.Connection!,
            context.Transaction,
            schema,
            doc,
            cancellationToken);
    }

    internal static ValueTask<WorkflowRunDocument> OverlayRunCursorOnConnectionAsync(
        NpgsqlDataSource? dataSource,
        IDocumentStore? store,
        NpgsqlConnection connection,
        NpgsqlTransaction? transaction,
        WorkflowRunDocument doc,
        CancellationToken cancellationToken) =>
        OverlayRunCursorOnConnectionAsync(
            dataSource,
            store,
            connection,
            transaction,
            store?.Options?.DatabaseSchemaName ?? string.Empty,
            doc,
            cancellationToken);

    private static async ValueTask<WorkflowRunDocument> OverlayRunCursorOnConnectionAsync(
        NpgsqlDataSource? dataSource,
        IDocumentStore? store,
        NpgsqlConnection connection,
        NpgsqlTransaction? transaction,
        string schema,
        WorkflowRunDocument doc,
        CancellationToken cancellationToken)
    {
        if (doc.TerminalOutcome is not null || string.IsNullOrEmpty(schema))
        {
            return doc;
        }

        bool cursorTableReady = await EnsureCursorTableReadyAsync(
            dataSource,
            store,
            connection,
            transaction,
            schema,
            cancellationToken);
        if (!cursorTableReady)
        {
            return doc;
        }

        await using var cmd = new NpgsqlCommand(
            $"""
             SELECT revision, state::text, current_invocation, next_node, cursor_id, loop_iterations::text
             FROM {schema}.workflow_run_cursor
             WHERE id = $1 AND generation = $2
             """,
            connection,
            transaction);
        cmd.Parameters.AddWithValue(doc.Id);
        cmd.Parameters.AddWithValue(doc.Run.Generation);
        await using var reader = await cmd.ExecuteReaderAsync(cancellationToken);
        if (!await reader.ReadAsync(cancellationToken))
        {
            return doc;
        }

        long cursorRevision = reader.GetInt64(0);
        if (cursorRevision <= doc.Revision)
        {
            return doc;
        }

        return ApplyCursorRow(doc, cursorRevision, reader, 1);
    }

    internal static async Task<Dictionary<Guid, WorkflowRunDocument>> LoadRunsWithCursorBatchAsync(
        WorkflowTransactionContext context,
        NpgsqlDataSource dataSource,
        IDocumentStore store,
        IReadOnlyCollection<Guid> runIds,
        CancellationToken cancellationToken)
    {
        if (runIds.Count > 0)
        {
            Interlocked.Increment(ref loadRunsWithCursorSelectCount);
        }

        var runById = new Dictionary<Guid, WorkflowRunDocument>(runIds.Count);
        if (runIds.Count == 1)
        {
            Guid singleId = runIds.First();
            if (await context.Documents.LoadAsync<WorkflowRunDocument>(singleId, cancellationToken) is { } singleRun)
            {
                runById[singleRun.Id] = singleRun;
            }
        }
        else if (runIds.Count > 1)
        {
            var loadedRuns = await context.Documents.LoadManyAsync<WorkflowRunDocument>(cancellationToken, runIds);
            foreach (var runDoc in loadedRuns)
            {
                runById[runDoc.Id] = runDoc;
            }
        }

        string? schema = store?.Options?.DatabaseSchemaName;
        if (runById.Count == 0 || schema is null)
        {
            return runById;
        }

        if (!await EnsureCursorTableReadyAsync(dataSource, store, context.Transaction.Connection!, context.Transaction, schema, cancellationToken))
        {
            return runById;
        }

        var ids = runById.Keys.ToArray();
        await using var cmd = new NpgsqlCommand(
            $"""
             SELECT id, generation, revision, state::text, current_invocation, next_node, cursor_id, loop_iterations::text
             FROM {schema}.workflow_run_cursor
             WHERE id = ANY($1)
             """,
            context.Transaction.Connection,
            context.Transaction);
        cmd.Parameters.AddWithValue(ids);
        await using var reader = await cmd.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            Guid id = reader.GetGuid(0);
            long cursorGeneration = reader.GetInt64(1);
            long cursorRevision = reader.GetInt64(2);
            if (runById.TryGetValue(id, out var existing) &&
                existing.TerminalOutcome is null &&
                existing.Run.Generation == cursorGeneration &&
                cursorRevision > existing.Revision)
            {
                runById[id] = ApplyCursorRow(existing, cursorRevision, reader, 3);
            }
        }

        return runById;
    }

    internal static async Task OverlayOpenRunCursorsAsync(
        NpgsqlDataSource dataSource,
        string schema,
        List<WorkflowRunDocument> runs,
        CancellationToken cancellationToken)
    {
        if (runs.Count == 0)
        {
            return;
        }

        var openIndicesById = new Dictionary<Guid, int>();
        for (int i = 0; i < runs.Count; i++)
        {
            if (runs[i].TerminalOutcome is null)
            {
                openIndicesById[runs[i].Id] = i;
            }
        }

        if (openIndicesById.Count == 0)
        {
            return;
        }

        await using var connection = await dataSource.OpenConnectionAsync(cancellationToken);
        if (!await EnsureCursorTableReadyAsync(dataSource, store: null, connection, transaction: null, schema, cancellationToken))
        {
            return;
        }

        await using var cmd = new NpgsqlCommand(
            $"""
             SELECT id, generation, revision, state::text, current_invocation, next_node, cursor_id, loop_iterations::text
             FROM {schema}.workflow_run_cursor
             WHERE id = ANY($1)
             """,
            connection);
        cmd.Parameters.AddWithValue(openIndicesById.Keys.ToArray());
        await using var reader = await cmd.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            Guid id = reader.GetGuid(0);
            long cursorGeneration = reader.GetInt64(1);
            long cursorRevision = reader.GetInt64(2);
            if (openIndicesById.TryGetValue(id, out int idx) &&
                runs[idx].Run.Generation == cursorGeneration &&
                cursorRevision > runs[idx].Revision)
            {
                runs[idx] = ApplyCursorRow(runs[idx], cursorRevision, reader, 3);
            }
        }
    }

    /// <remarks>An expired carrier may belong to a settled run or a later step. The cursor distinguishes those cases.</remarks>
    internal static async Task<(WorkflowVisitDocument? Visit, AllocatorCarrier? Carrier, bool RunSettled)> TryReconstructDirectVisitAsync(
        NpgsqlDataSource dataSource,
        NpgsqlTransaction transaction,
        IQuerySession query,
        string schema,
        DispatchAddress address,
        Guid workId,
        WorkflowActivationCatalog? catalog,
        DurableDispatchRoutes? routes,
        CancellationToken cancellationToken,
        bool carrierOnly = false)
    {
        if (catalog is null || routes is null)
        {
            return default;
        }

        string? payloadText;
        string? operationKey;
        DateTimeOffset deadline;
        DateTimeOffset admittedAt;
        await using (var intentCmd = new NpgsqlCommand(
            """
            SELECT payload, operation_key, deadline, admitted_at
            FROM bifrost_allocation.intent
            WHERE tenant = $1 AND invocation_id = $2 AND scope = $3 AND generation = $4 AND work_id = $5
            """,
            transaction.Connection,
            transaction))
        {
            intentCmd.Parameters.AddWithValue(address.Tenant);
            intentCmd.Parameters.AddWithValue(address.InvocationId);
            intentCmd.Parameters.AddWithValue(address.Scope);
            intentCmd.Parameters.AddWithValue(address.Generation);
            intentCmd.Parameters.AddWithValue(workId);
            await using var reader = await intentCmd.ExecuteReaderAsync(cancellationToken);
            if (!await reader.ReadAsync(cancellationToken) || await reader.IsDBNullAsync(0, cancellationToken) || await reader.IsDBNullAsync(3, cancellationToken))
            {
                return default;
            }

            payloadText = reader.GetString(0);
            operationKey = reader.GetString(1);
            deadline = await reader.GetFieldValueAsync<DateTimeOffset>(2, cancellationToken);
            admittedAt = await reader.GetFieldValueAsync<DateTimeOffset>(3, cancellationToken);
        }

        var candidateRunIds = new List<Guid>();
        foreach (var activation in catalog.Activations)
        {
            foreach (var wf in activation.Coordinator.Workflows)
            {
                var candidateIdentity = new WorkflowRunIdentity(address.Tenant, address.Scope, address.Generation, wf.Key, activation.Manifest.GraphDigest);
                candidateRunIds.Add(WorkflowRunDocument.Key(candidateIdentity));
            }
        }

        var runs = await query.LoadManyAsync<WorkflowRunDocument>(cancellationToken, candidateRunIds.Distinct());
        var scopedRuns = new List<WorkflowRunDocument>();
        foreach (var candidateRun in runs)
        {
            if (candidateRun.Run.Tenant == address.Tenant &&
                candidateRun.Run.Scope == address.Scope &&
                candidateRun.Run.Generation == address.Generation)
            {
                scopedRuns.Add(candidateRun);
            }
        }

        if (scopedRuns.Count == 0)
        {
            return default;
        }

        WorkflowRunDocument? matchedRun = null;
        Guid stepInvocation = address.InvocationId;
        Guid stepWorkId = workId;
        AllocatorCarrier? carrier = null;
        if (await EnsureCursorTableReadyAsync(dataSource, query.DocumentStore, transaction.Connection!, transaction, schema, cancellationToken))
        {
            bool carrierColumns = await EnsureCarrierCursorReadyAsync(dataSource, transaction, schema, cancellationToken);
            await using var cursorCmd = new NpgsqlCommand(
                carrierColumns
                    ? $"""
                       SELECT revision, state::text, current_invocation, next_node, cursor_id, loop_iterations::text,
                              carrier_work_id, step_work_id, step_payload, step_operation_key, step_deadline, id
                       FROM {schema}.workflow_run_cursor
                       WHERE id = ANY($1) AND generation = $2
                       """
                    : $"""
                       SELECT revision, state::text, current_invocation, next_node, cursor_id, loop_iterations::text, id
                       FROM {schema}.workflow_run_cursor
                       WHERE id = ANY($1) AND generation = $2
                       """,
                transaction.Connection,
                transaction);
            cursorCmd.Parameters.AddWithValue(scopedRuns.Select(run => run.Id).ToArray());
            cursorCmd.Parameters.AddWithValue(address.Generation);
            await using var cursorReader = await cursorCmd.ExecuteReaderAsync(cancellationToken);
            while (await cursorReader.ReadAsync(cancellationToken))
            {
                var runId = cursorReader.GetGuid(carrierColumns ? 11 : 6);
                int index = scopedRuns.FindIndex(run => run.Id == runId);
                matchedRun = scopedRuns[index];
                bool carriedByThisRow = carrierColumns &&
                    !await cursorReader.IsDBNullAsync(6, cancellationToken) &&
                    cursorReader.GetGuid(6) == workId;

                if (matchedRun.TerminalOutcome is not null)
                {
                    if (carriedByThisRow)
                    {
                        return (null, null, true);
                    }

                    continue;
                }

                long cursorRev = cursorReader.GetInt64(0);
                Guid? cursorActiveInvocation = await cursorReader.IsDBNullAsync(2, cancellationToken)
                    ? null
                    : cursorReader.GetGuid(2);
                if (cursorRev > matchedRun.Revision)
                {
                    scopedRuns[index] = matchedRun = ApplyCursorRow(matchedRun, cursorRev, cursorReader, 1);
                }

                if (carriedByThisRow &&
                    matchedRun.CurrentInvocation is null &&
                    matchedRun.NextNode is null)
                {
                    return (null, null, true);
                }

                if (carriedByThisRow &&
                    cursorRev >= matchedRun.Revision &&
                    matchedRun.CurrentInvocation is { } current &&
                    cursorActiveInvocation == current &&
                    current != address.InvocationId &&
                    !await cursorReader.IsDBNullAsync(7, cancellationToken) &&
                    !await cursorReader.IsDBNullAsync(8, cancellationToken) &&
                    !await cursorReader.IsDBNullAsync(9, cancellationToken) &&
                    !await cursorReader.IsDBNullAsync(10, cancellationToken))
                {
                    stepInvocation = current;
                    stepWorkId = cursorReader.GetGuid(7);
                    payloadText = cursorReader.GetString(8);
                    operationKey = cursorReader.GetString(9);
                    deadline = await cursorReader.GetFieldValueAsync<DateTimeOffset>(10, cancellationToken);
                    carrier = new AllocatorCarrier(address.InvocationId, workId);
                }
            }
        }

        matchedRun = scopedRuns.Find(run => run.CurrentInvocation == stepInvocation);
        if (matchedRun is null ||
            (carrierOnly && carrier is null) ||
            matchedRun.TerminalOutcome is not null ||
            matchedRun.CurrentInvocation != stepInvocation ||
            matchedRun.NextNode is not { } nodeName ||
            matchedRun.CursorId is not { } cursorId ||
            matchedRun.Run.ActivationId is not { } activationId ||
            catalog.Find(activationId) is not { } pinnedActivation ||
            pinnedActivation.FindWorkflow(matchedRun.Run.Workflow) is not { } table ||
            !table.Nodes.TryGetValue(nodeName, out var nodeDef) ||
            nodeDef.Dispatch is not { Job: var jobKey })
        {
            return default;
        }

        var jobContract = pinnedActivation.Coordinator.Jobs.FirstOrDefault(j => j.Key == jobKey);
        if (jobContract is null)
        {
            return default;
        }

        var executable = pinnedActivation.Manifest.GetExecutable(jobKey);
        var inputBytes = ImmutableArray.Create(Encoding.UTF8.GetBytes(payloadText));
        var reconstructedIntent = new DispatchIntent(
            matchedRun.Run,
            nodeName,
            cursorId,
            stepInvocation,
            jobKey,
            jobContract.InputSchema,
            jobContract.ResultSchema,
            operationKey,
            deadline,
            inputBytes)
        {
            Executable = executable,
            ExecutionTimeout = nodeDef.Timeout,
            AuthoredRetry = nodeDef.Retry,
        };

        var visitDoc = routes.CreateVisit(reconstructedIntent, workClass: matchedRun.WorkClass);
        MarkReconstructedElidedVisit(query.DocumentStore, stepInvocation);
        var linked = (visitDoc with { PendingReserved = true })
            .LinkReceipt(new AllocationReceipt(stepInvocation, stepWorkId, admittedAt)) with
            {
                WakeAt = null,
                WakeToken = null,
                CapacityRetry = false,
            };
        return (linked, carrier, false);
    }

    internal static async ValueTask<string?> ReadManifestJsonAsync(
        IQuerySession session,
        WorkflowRunDocument run,
        WorkflowActivationCatalog? catalog,
        CancellationToken cancellationToken)
    {
        if (!string.IsNullOrEmpty(run.ActivationManifest))
        {
            return run.ActivationManifest;
        }

        if (run.Run.ActivationId is not { } activationId)
        {
            return null;
        }

        if (catalog?.Find(activationId) is { } active)
        {
            return active.Manifest.CanonicalJson;
        }

        var stored = await session.LoadAsync<WorkflowActivationDocument>(activationId, cancellationToken);
        return stored?.CanonicalJson;
    }

    /// <summary>
    /// Compares a repeated start's state with the run's first state. A producer-started run keeps no seed document, so
    /// its first state is read from the producer delivery that started it, found from <paramref name="service"/>.
    /// </summary>
    internal static async ValueTask<bool> MatchesInitialStateAsync(
        IQuerySession session,
        WorkflowRunDocument existing,
        JsonElement candidateState,
        CancellationToken cancellationToken,
        string? service = null)
    {
        if (!string.IsNullOrEmpty(existing.InitialState))
        {
            return existing.InitialState == candidateState.GetRawText() ||
                JsonElement.DeepEquals(
                    JsonSerializer.Deserialize(existing.InitialState, DurableDefaultJsonContext.Default.JsonElement),
                    candidateState);
        }

        var seed = await session.LoadAsync<WorkflowRunSeedDocument>(existing.Id, cancellationToken);
        if (seed is not null)
        {
            return JsonElement.DeepEquals(seed.InitialState, candidateState);
        }

        if (existing.ProducerOrigin is not { } origin || service is null)
        {
            return false;
        }

        var job = new Bifrost.Contracts.JobKeyV1(service, existing.Run.Workflow.Name, existing.Run.Workflow.Version);
        var deliveryId = DurableStandaloneJobStore.DeliveryId(existing.Run.Tenant, "workflow", job, origin.DeliveryKey);
        var delivery = await session.LoadAsync<WorkflowDeliveryDocument>(deliveryId, cancellationToken);
        return delivery is not null && delivery.Run == existing.Run &&
            delivery.InitialState is { } initial && JsonElement.DeepEquals(initial, candidateState);
    }

    internal static WorkflowVisitDocument ReconcileVisit(
        WorkflowVisitDocument document,
        AllocationVisitSnapshot? observed,
        WorkflowRunDocument? run = null)
    {
        if (observed is null)
        {
            return document;
        }

        var visit = document.Visit;
        if (visit.WorkId is null && document.PendingReserved && observed.WorkId is { } grantedWorkId && grantedWorkId != Guid.Empty)
        {
            document = document with
            {
                Visit = visit with { Phase = DispatchPhase.AwaitingOutcome, WorkId = grantedWorkId },
                WakeAt = null,
                WakeToken = null,
                CapacityRetry = false,
            };
            visit = document.Visit;
        }

        if (visit.Phase == DispatchPhase.AwaitingOutcome &&
            observed.CurrentOutcome is { } receipt &&
            receipt.Outcome.Kind != AllocationOutcomeKind.ReviewRequired &&
            document.Origin is null &&
            document.ForkArm is null &&
            document.CompensationOf is null &&
            run is not null &&
            run.Run == visit.Intent.Run &&
            (run.TerminalOutcome is not null ||
             run.CurrentInvocation != visit.Intent.InvocationId ||
             run.CursorId != visit.Intent.CursorId))
        {
            document = document with
            {
                Visit = visit with
                {
                    Phase = DispatchPhase.Completed,
                    LastOutcomeRevision = Math.Max(visit.LastOutcomeRevision, receipt.Revision),
                },
            };
        }

        return document;
    }

    private static WorkflowRunDocument ApplyCursorRow(
        WorkflowRunDocument doc,
        long cursorRevision,
        NpgsqlDataReader reader,
        int stateColOffset)
    {
        using var parsedState = JsonDocument.Parse(reader.GetString(stateColOffset));
        JsonElement state = parsedState.RootElement.Clone();
        Guid? curInvocation = reader.IsDBNull(stateColOffset + 1) ? null : reader.GetGuid(stateColOffset + 1);
        string? nextNode = reader.IsDBNull(stateColOffset + 2) ? null : reader.GetString(stateColOffset + 2);
        Guid? cursorId = reader.IsDBNull(stateColOffset + 3) ? null : reader.GetGuid(stateColOffset + 3);
        ImmutableDictionary<string, int> loops = ImmutableDictionary<string, int>.Empty;
        if (!reader.IsDBNull(stateColOffset + 4))
        {
            string loopsText = reader.GetString(stateColOffset + 4);
            if (loopsText.Length > 2)
            {
                loops = JsonSerializer.Deserialize<ImmutableDictionary<string, int>>(loopsText) ?? ImmutableDictionary<string, int>.Empty;
            }
        }

        return doc with
        {
            Revision = cursorRevision,
            State = state,
            CurrentInvocation = curInvocation,
            NextNode = nextNode,
            CursorId = cursorId,
            LoopIterations = loops,
        };
    }
}
