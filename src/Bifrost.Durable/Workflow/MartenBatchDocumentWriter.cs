// =============================================================================
// <copyright file="MartenBatchDocumentWriter.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Collections.Concurrent;
using System.Runtime.CompilerServices;
using System.Collections.Immutable;
using System.Text.Json;
using Marten;
using Npgsql;
using NpgsqlTypes;

namespace Bifrost.Durable.Workflow;

/// <summary>
/// Collapses multi-row Marten document inserts and upserts on the hot workflow tables into one set-based
/// <c>UNNEST</c> statement per table within a single <see cref="NpgsqlBatch"/> round-trip.
/// </summary>
internal static class MartenBatchDocumentWriter
{
    private static readonly ConditionalWeakTable<IReadOnlyStoreOptions, ConcurrentDictionary<(Type Type, string Schema, string Table), bool>> PlainTables = new();

    internal static async Task FlushAsync(
        IDocumentStore store,
        IDocumentSession session,
        NpgsqlTransaction transaction,
        Dictionary<Guid, WorkflowRunDocument>? stagedRunCursors,
        CancellationToken cancellationToken)
    {
        if (store?.Options is not { } storeOptions)
        {
            return;
        }

        string schema = storeOptions.DatabaseSchemaName;
        var serializer = storeOptions.Serializer();
        bool cursorTableReady = WorkflowActivationStore.IsCursorTableReady(store);
        int minOps = cursorTableReady ? 1 : 2;
        Dictionary<Guid, WorkflowRunDocument>? effectiveRunCursors = stagedRunCursors;
        if (cursorTableReady)
        {
            foreach (var startedRun in session.PendingChanges.InsertsFor<WorkflowRunDocument>())
            {
                if (startedRun.TerminalOutcome is null && startedRun.Revision == 1)
                {
                    effectiveRunCursors ??= [];
                    if (!effectiveRunCursors.ContainsKey(startedRun.Id))
                    {
                        effectiveRunCursors[startedRun.Id] = startedRun;
                    }

                    if (startedRun.CurrentInvocation is { } firstInvId)
                    {
                        bool firstVisitElided = WorkflowActivationStore.TryConsumeDirectStartVisitElided(store, firstInvId) ||
                            WorkflowActivationStore.IsResidentContinuationVisitElided(store, firstInvId);
                        WorkflowActivationStore.StageResidentContinuation(
                            store,
                            firstInvId,
                            new ResidentContinuationSnapshot(
                                startedRun,
                                ImmutableArray<WorkflowVisitDocument>.Empty,
                                CurrentVisitElided: firstVisitElided));
                    }
                }
            }
        }

        NpgsqlBatch? batch = null;
        try
        {
            StageRunCursorTable(ref batch, transaction, schema, effectiveRunCursors);
            StageGuidTable<WorkflowRunDocument>(
                ref batch,
                storeOptions,
                serializer,
                session,
                transaction,
                schema,
                "mt_doc_workflowrundocument",
                minOps,
                idempotentInsert: false,
                static d => d.Id);
            StageGuidTable<WorkflowRunSeedDocument>(
                ref batch,
                storeOptions,
                serializer,
                session,
                transaction,
                schema,
                "mt_doc_workflowrunseeddocument",
                minOps,
                idempotentInsert: false,
                static d => d.Id);
            StageGuidTable<WorkflowVisitDocument>(
                ref batch,
                storeOptions,
                serializer,
                session,
                transaction,
                schema,
                "mt_doc_workflowvisitdocument",
                minOps,
                idempotentInsert: cursorTableReady,
                static d => d.Id);
            StageGuidTable<WorkflowDeliveryDocument>(
                ref batch,
                storeOptions,
                serializer,
                session,
                transaction,
                schema,
                "mt_doc_workflowdeliverydocument",
                minOps,
                idempotentInsert: false,
                static d => d.Id);
            StageStringTable<WorkflowResultDocument>(
                ref batch,
                storeOptions,
                serializer,
                session,
                transaction,
                schema,
                "mt_doc_workflowresultdocument",
                minOps,
                static d => d.Id);

            if (batch is not null)
            {
                await batch.ExecuteNonQueryAsync(cancellationToken);
            }
        }
        finally
        {
            if (batch is not null)
            {
                await batch.DisposeAsync();
            }
        }
    }

    /// <summary>
    /// Returns whether the host's Marten mapping for a document type is the plain table this writer targets: the default
    /// name in the store schema and no duplicated fields. A host mapping that moves the table or adds columns keeps the
    /// type on Marten's own save path, so the fast batch never writes rows that the mapped table cannot read.
    /// </summary>
    private static bool UsesPlainTable(IReadOnlyStoreOptions options, Type documentType, string schema, string tableName) =>
        PlainTables.GetValue(options, static _ => new()).GetOrAdd((documentType, schema, tableName), key =>
        {
            var mapping = options.FindOrResolveDocumentType(key.Type);
            return string.Equals(mapping.TableName.Schema, key.Schema, StringComparison.Ordinal) &&
                string.Equals(mapping.TableName.Name, key.Table, StringComparison.Ordinal) &&
                mapping is not Marten.Schema.DocumentMapping { DuplicatedFields.Count: > 0 };
        });

    private static void StageGuidTable<TDoc>(
        ref NpgsqlBatch? batch,
        IReadOnlyStoreOptions options,
        ISerializer serializer,
        IDocumentSession session,
        NpgsqlTransaction transaction,
        string schema,
        string tableName,
        int minOps,
        bool idempotentInsert,
        Func<TDoc, Guid> getId)
        where TDoc : notnull
    {
        if (!UsesPlainTable(options, typeof(TDoc), schema, tableName))
        {
            return;
        }

        var pending = session.PendingChanges;
        if (pending.DeletionsFor<TDoc>().Any())
        {
            return;
        }

        var inserts = pending.InsertsFor<TDoc>().ToList();
        var updates = pending.UpdatesFor<TDoc>().ToList();
        int totalOps = inserts.Count + updates.Count;
        if (totalOps < minOps)
        {
            return;
        }

        var insertIds = new HashSet<Guid>(inserts.Count);
        for (int i = 0; i < inserts.Count; i++)
        {
            if (!insertIds.Add(getId(inserts[i])))
            {
                return;
            }
        }

        var dedupedUpdates = new Dictionary<Guid, TDoc>(updates.Count);
        for (int i = 0; i < updates.Count; i++)
        {
            var doc = updates[i];
            Guid id = getId(doc);
            if (insertIds.Contains(id))
            {
                return;
            }

            dedupedUpdates[id] = doc;
        }

        int rowCount = inserts.Count + dedupedUpdates.Count;
        if (rowCount < minOps)
        {
            return;
        }

        var ids = new Guid[rowCount];
        var jsons = new string[rowCount];
        var versions = new Guid[rowCount];
        int cursor = 0;
        for (int i = 0; i < inserts.Count; i++)
        {
            var doc = inserts[i];
            ids[cursor] = getId(doc);
            jsons[cursor] = serializer.ToJson(doc);
            versions[cursor] = Guid.CreateVersion7();
            cursor++;
        }

        foreach (var (id, doc) in dedupedUpdates)
        {
            ids[cursor] = id;
            jsons[cursor] = serializer.ToJson(doc);
            versions[cursor] = Guid.CreateVersion7();
            cursor++;
        }

        for (int i = 0; i < inserts.Count; i++)
        {
            session.Eject(inserts[i]);
        }

        for (int i = 0; i < updates.Count; i++)
        {
            session.Eject(updates[i]);
        }

        string sql = dedupedUpdates.Count == 0
            ? idempotentInsert
                ? $"""
                   INSERT INTO {schema}.{tableName} (id, data, "mt_version", "mt_last_modified")
                   SELECT u.id, u.data::jsonb, u.ver, transaction_timestamp()
                   FROM unnest($1::uuid[], $2::text[], $3::uuid[]) AS u(id, data, ver)
                   ON CONFLICT (id) DO NOTHING
                   """
                : $"""
                   INSERT INTO {schema}.{tableName} (id, data, "mt_version", "mt_last_modified")
                   SELECT u.id, u.data::jsonb, u.ver, transaction_timestamp()
                   FROM unnest($1::uuid[], $2::text[], $3::uuid[]) AS u(id, data, ver)
                   """
            : $"""
               INSERT INTO {schema}.{tableName} (id, data, "mt_version", "mt_last_modified")
               SELECT u.id, u.data::jsonb, u.ver, transaction_timestamp()
               FROM unnest($1::uuid[], $2::text[], $3::uuid[]) AS u(id, data, ver)
               ON CONFLICT (id) DO UPDATE SET
                   data = excluded.data,
                   "mt_version" = excluded."mt_version",
                   "mt_last_modified" = excluded."mt_last_modified"
               """;

        batch ??= new NpgsqlBatch(transaction.Connection, transaction);
        var cmd = new NpgsqlBatchCommand(sql);
        cmd.Parameters.AddWithValue(ids);
        cmd.Parameters.AddWithValue(jsons);
        cmd.Parameters.AddWithValue(versions);
        batch.BatchCommands.Add(cmd);
    }

    private static void StageStringTable<TDoc>(
        ref NpgsqlBatch? batch,
        IReadOnlyStoreOptions options,
        ISerializer serializer,
        IDocumentSession session,
        NpgsqlTransaction transaction,
        string schema,
        string tableName,
        int minOps,
        Func<TDoc, string> getId)
        where TDoc : notnull
    {
        if (!UsesPlainTable(options, typeof(TDoc), schema, tableName))
        {
            return;
        }

        var pending = session.PendingChanges;
        if (pending.DeletionsFor<TDoc>().Any())
        {
            return;
        }

        var inserts = pending.InsertsFor<TDoc>().ToList();
        var updates = pending.UpdatesFor<TDoc>().ToList();
        int totalOps = inserts.Count + updates.Count;
        if (totalOps < minOps)
        {
            return;
        }

        var insertIds = new HashSet<string>(inserts.Count, StringComparer.Ordinal);
        for (int i = 0; i < inserts.Count; i++)
        {
            if (!insertIds.Add(getId(inserts[i])))
            {
                return;
            }
        }

        var dedupedUpdates = new Dictionary<string, TDoc>(updates.Count, StringComparer.Ordinal);
        for (int i = 0; i < updates.Count; i++)
        {
            var doc = updates[i];
            string id = getId(doc);
            if (insertIds.Contains(id))
            {
                return;
            }

            dedupedUpdates[id] = doc;
        }

        int rowCount = inserts.Count + dedupedUpdates.Count;
        if (rowCount < minOps)
        {
            return;
        }

        var ids = new string[rowCount];
        var jsons = new string[rowCount];
        var versions = new Guid[rowCount];
        int cursor = 0;
        for (int i = 0; i < inserts.Count; i++)
        {
            var doc = inserts[i];
            ids[cursor] = getId(doc);
            jsons[cursor] = serializer.ToJson(doc);
            versions[cursor] = Guid.CreateVersion7();
            cursor++;
        }

        foreach (var (id, doc) in dedupedUpdates)
        {
            ids[cursor] = id;
            jsons[cursor] = serializer.ToJson(doc);
            versions[cursor] = Guid.CreateVersion7();
            cursor++;
        }

        for (int i = 0; i < inserts.Count; i++)
        {
            session.Eject(inserts[i]);
        }

        for (int i = 0; i < updates.Count; i++)
        {
            session.Eject(updates[i]);
        }

        string sql = dedupedUpdates.Count == 0
            ? $"""
               INSERT INTO {schema}.{tableName} (id, data, "mt_version", "mt_last_modified")
               SELECT u.id, u.data::jsonb, u.ver, transaction_timestamp()
               FROM unnest($1::varchar[], $2::text[], $3::uuid[]) AS u(id, data, ver)
               """
            : $"""
               INSERT INTO {schema}.{tableName} (id, data, "mt_version", "mt_last_modified")
               SELECT u.id, u.data::jsonb, u.ver, transaction_timestamp()
               FROM unnest($1::varchar[], $2::text[], $3::uuid[]) AS u(id, data, ver)
               ON CONFLICT (id) DO UPDATE SET
                   data = excluded.data,
                   "mt_version" = excluded."mt_version",
                   "mt_last_modified" = excluded."mt_last_modified"
               """;

        batch ??= new NpgsqlBatch(transaction.Connection, transaction);
        var cmd = new NpgsqlBatchCommand(sql);
        cmd.Parameters.AddWithValue(ids);
        cmd.Parameters.AddWithValue(jsons);
        cmd.Parameters.AddWithValue(versions);
        batch.BatchCommands.Add(cmd);
    }

    private static void StageRunCursorTable(
        ref NpgsqlBatch? batch,
        NpgsqlTransaction transaction,
        string schema,
        Dictionary<Guid, WorkflowRunDocument>? stagedRunCursors)
    {
        if (stagedRunCursors is not { Count: > 0 })
        {
            return;
        }

        int count = stagedRunCursors.Count;
        var ids = new Guid[count];
        var generations = new long[count];
        var revisions = new long[count];
        var states = new string[count];
        var currentInvocations = new Guid?[count];
        var nextNodes = new string?[count];
        var cursorIds = new Guid?[count];
        var loopJsons = new string?[count];

        int idx = 0;
        foreach (var (id, doc) in stagedRunCursors)
        {
            ids[idx] = id;
            generations[idx] = doc.Run.Generation;
            revisions[idx] = doc.Revision;
            states[idx] = doc.State.GetRawText();
            currentInvocations[idx] = doc.CurrentInvocation;
            nextNodes[idx] = doc.NextNode;
            cursorIds[idx] = doc.CursorId;
            loopJsons[idx] = doc.LoopIterations.IsEmpty ? null : JsonSerializer.Serialize(doc.LoopIterations);
            idx++;
        }

        string sql = $"""
            INSERT INTO {schema}.workflow_run_cursor (id, generation, revision, state, current_invocation, next_node, cursor_id, loop_iterations)
            SELECT u.id, u.gen, u.rev, u.state::jsonb, u.cur_inv, u.next_node, u.cur_id, u.loops::jsonb
            FROM unnest($1::uuid[], $2::bigint[], $3::bigint[], $4::text[], $5::uuid[], $6::text[], $7::uuid[], $8::text[])
                AS u(id, gen, rev, state, cur_inv, next_node, cur_id, loops)
            ON CONFLICT (id) DO UPDATE SET
                generation = excluded.generation,
                revision = excluded.revision,
                state = excluded.state,
                current_invocation = excluded.current_invocation,
                next_node = excluded.next_node,
                cursor_id = excluded.cursor_id,
                loop_iterations = excluded.loop_iterations
            WHERE {schema}.workflow_run_cursor.generation < excluded.generation
               OR ({schema}.workflow_run_cursor.generation = excluded.generation
                   AND {schema}.workflow_run_cursor.revision < excluded.revision)
            """;

        batch ??= new NpgsqlBatch(transaction.Connection, transaction);
        var cmd = new NpgsqlBatchCommand(sql);
        cmd.Parameters.AddWithValue(ids);
        cmd.Parameters.AddWithValue(generations);
        cmd.Parameters.AddWithValue(revisions);
        cmd.Parameters.AddWithValue(states);
        cmd.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Uuid, Value = currentInvocations });
        cmd.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, Value = nextNodes });
        cmd.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Uuid, Value = cursorIds });
        cmd.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, Value = loopJsons });
        batch.BatchCommands.Add(cmd);
    }
}
