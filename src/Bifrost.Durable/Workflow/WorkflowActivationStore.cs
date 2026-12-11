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
    private static readonly ConditionalWeakTable<NpgsqlDataSource, ConcurrentDictionary<string, bool>> ProbedCursorSchemas = new();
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
        ProbedCursorSchemas
            .GetValue(dataSource, static _ => new ConcurrentDictionary<string, bool>(StringComparer.Ordinal))[schema] = true;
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
            return ValueTask.FromResult(true);
        }

        if (dataSource is not null &&
            ProbedCursorSchemas.TryGetValue(dataSource, out var probed) &&
            probed.TryGetValue(schema, out bool exists))
        {
            return ValueTask.FromResult(exists);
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
        if (dataSource is not null)
        {
            ProbedCursorSchemas
                .GetValue(dataSource, static _ => new ConcurrentDictionary<string, bool>(StringComparer.Ordinal))[schema] = exists;
            if (exists)
            {
                MarkCursorTableReady(dataSource, store, schema);
            }
        }
        else if (exists && store is not null)
        {
            ReadyDocumentStores.GetValue(store, static _ => new object());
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
                 ADD COLUMN IF NOT EXISTS generation bigint NOT NULL DEFAULT 1;
             """,
            connection))
        {
            await tune.ExecuteNonQueryAsync(cancellationToken);
        }

        MarkCursorTableReady(dataSource, store, schema);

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
        if (doc is null || doc.TerminalOutcome is not null)
        {
            return doc;
        }

        bool cursorTableReady = await EnsureCursorTableReadyAsync(
            dataSource,
            store,
            context.Transaction.Connection!,
            context.Transaction,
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
            context.Transaction.Connection,
            context.Transaction);
        cmd.Parameters.AddWithValue(runId);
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

    internal static async Task<WorkflowVisitDocument?> TryReconstructDirectVisitAsync(
        NpgsqlDataSource dataSource,
        NpgsqlTransaction transaction,
        IQuerySession query,
        string schema,
        DispatchAddress address,
        Guid workId,
        WorkflowActivationCatalog? catalog,
        DurableDispatchRoutes? routes,
        CancellationToken cancellationToken)
    {
        if (catalog is null || routes is null)
        {
            return null;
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
                return null;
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
            return null;
        }

        if (matchedRun.TerminalOutcome is null &&
            await EnsureCursorTableReadyAsync(dataSource, query.DocumentStore, transaction.Connection!, transaction, schema, cancellationToken))
        {
            await using var cursorCmd = new NpgsqlCommand(
                $"""
                 SELECT revision, state::text, current_invocation, next_node, cursor_id, loop_iterations::text
                 FROM {schema}.workflow_run_cursor
                 WHERE id = $1 AND generation = $2
                 """,
                transaction.Connection,
                transaction);
            cursorCmd.Parameters.AddWithValue(matchedRun.Id);
            cursorCmd.Parameters.AddWithValue(matchedRun.Run.Generation);
            await using var cursorReader = await cursorCmd.ExecuteReaderAsync(cancellationToken);
            if (await cursorReader.ReadAsync(cancellationToken))
            {
                await using var cursorCmd = new NpgsqlCommand(
                    $"""
                     SELECT revision, state::text, current_invocation, next_node, cursor_id, loop_iterations::text, id
                     FROM {schema}.workflow_run_cursor
                     WHERE id = ANY($1)
                     """,
                    transaction.Connection,
                    transaction);
                cursorCmd.Parameters.AddWithValue(liveIds);
                await using var cursorReader = await cursorCmd.ExecuteReaderAsync(cancellationToken);
                while (await cursorReader.ReadAsync(cancellationToken))
                {
                    Guid cursorRunId = cursorReader.GetGuid(6);
                    int index = scopedRuns.FindIndex(run => run.Id == cursorRunId);
                    long cursorRev = cursorReader.GetInt64(0);
                    if (index >= 0 && cursorRev > scopedRuns[index].Revision)
                    {
                        scopedRuns[index] = ApplyCursorRow(scopedRuns[index], cursorRev, cursorReader, 1);
                    }
                }
            }
        }

        var matchedRun = scopedRuns.Find(run => run.CurrentInvocation == address.InvocationId);
        if (matchedRun is null)
        {
            return null;
        }

        if (matchedRun.CurrentInvocation != address.InvocationId ||
            matchedRun.NextNode is not { } nodeName ||
            matchedRun.CursorId is not { } cursorId ||
            matchedRun.Run.ActivationId is not { } activationId ||
            catalog.Find(activationId) is not { } pinnedActivation ||
            pinnedActivation.FindWorkflow(matchedRun.Run.Workflow) is not { } table ||
            !table.Nodes.TryGetValue(nodeName, out var nodeDef) ||
            nodeDef.Dispatch is not { Job: var jobKey })
        {
            return null;
        }

        var jobContract = pinnedActivation.Coordinator.Jobs.FirstOrDefault(j => j.Key == jobKey);
        if (jobContract is null)
        {
            return null;
        }

        var executable = pinnedActivation.Manifest.GetExecutable(jobKey);
        var inputBytes = ImmutableArray.Create(Encoding.UTF8.GetBytes(payloadText));
        var reconstructedIntent = new DispatchIntent(
            matchedRun.Run,
            nodeName,
            cursorId,
            address.InvocationId,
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
        MarkReconstructedElidedVisit(query.DocumentStore, address.InvocationId);
        return (visitDoc with { PendingReserved = true })
            .LinkReceipt(new AllocationReceipt(address.InvocationId, workId, admittedAt)) with
            {
                WakeAt = null,
                WakeToken = null,
                CapacityRetry = false,
            };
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
