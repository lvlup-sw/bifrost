// =============================================================================
// <copyright file="MartenBatchDocumentWriter.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using Marten;
using Npgsql;

namespace Bifrost.Durable.Workflow;

/// <summary>
/// Collapses multi-row Marten document inserts and upserts on the hot workflow tables into one set-based
/// <c>UNNEST</c> statement per table within a single <see cref="NpgsqlBatch"/> round-trip.
/// </summary>
internal static class MartenBatchDocumentWriter
{
    private static readonly string RunDotNetType = typeof(WorkflowRunDocument).FullName!;
    private static readonly string VisitDotNetType = typeof(WorkflowVisitDocument).FullName!;
    private static readonly string DeliveryDotNetType = typeof(WorkflowDeliveryDocument).FullName!;
    private static readonly string ResultDotNetType = typeof(WorkflowResultDocument).FullName!;

    internal static async Task FlushAsync(
        IDocumentStore store,
        IDocumentSession session,
        NpgsqlTransaction transaction,
        CancellationToken cancellationToken)
    {
        string schema = store.Options.DatabaseSchemaName;
        var serializer = store.Options.Serializer();
        NpgsqlBatch? batch = null;
        try
        {
            StageGuidTable<WorkflowRunDocument>(
                ref batch,
                serializer,
                session,
                transaction,
                schema,
                "mt_doc_workflowrundocument",
                RunDotNetType,
                static d => d.Id);
            StageGuidTable<WorkflowVisitDocument>(
                ref batch,
                serializer,
                session,
                transaction,
                schema,
                "mt_doc_workflowvisitdocument",
                VisitDotNetType,
                static d => d.Id);
            StageGuidTable<WorkflowDeliveryDocument>(
                ref batch,
                serializer,
                session,
                transaction,
                schema,
                "mt_doc_workflowdeliverydocument",
                DeliveryDotNetType,
                static d => d.Id);
            StageStringTable<WorkflowResultDocument>(
                ref batch,
                serializer,
                session,
                transaction,
                schema,
                "mt_doc_workflowresultdocument",
                ResultDotNetType,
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

    private static void StageGuidTable<TDoc>(
        ref NpgsqlBatch? batch,
        ISerializer serializer,
        IDocumentSession session,
        NpgsqlTransaction transaction,
        string schema,
        string tableName,
        string dotNetType,
        Func<TDoc, Guid> getId)
        where TDoc : notnull
    {
        var pending = session.PendingChanges;
        if (pending.DeletionsFor<TDoc>().Any())
        {
            return;
        }

        var inserts = pending.InsertsFor<TDoc>().ToList();
        var updates = pending.UpdatesFor<TDoc>().ToList();
        int totalOps = inserts.Count + updates.Count;
        if (totalOps < 2)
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
        if (rowCount < 2)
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
            versions[cursor] = Guid.NewGuid();
            cursor++;
        }

        foreach (var (id, doc) in dedupedUpdates)
        {
            ids[cursor] = id;
            jsons[cursor] = serializer.ToJson(doc);
            versions[cursor] = Guid.NewGuid();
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
               INSERT INTO {schema}.{tableName} (id, data, "mt_version", "mt_dotnet_type", "mt_last_modified")
               SELECT u.id, u.data::jsonb, u.ver, $4, transaction_timestamp()
               FROM unnest($1::uuid[], $2::text[], $3::uuid[]) AS u(id, data, ver)
               """
            : $"""
               INSERT INTO {schema}.{tableName} (id, data, "mt_version", "mt_dotnet_type", "mt_last_modified")
               SELECT u.id, u.data::jsonb, u.ver, $4, transaction_timestamp()
               FROM unnest($1::uuid[], $2::text[], $3::uuid[]) AS u(id, data, ver)
               ON CONFLICT (id) DO UPDATE SET
                   data = excluded.data,
                   "mt_version" = excluded."mt_version",
                   "mt_dotnet_type" = excluded."mt_dotnet_type",
                   "mt_last_modified" = excluded."mt_last_modified"
               """;

        batch ??= new NpgsqlBatch(transaction.Connection, transaction);
        var cmd = new NpgsqlBatchCommand(sql);
        cmd.Parameters.AddWithValue(ids);
        cmd.Parameters.AddWithValue(jsons);
        cmd.Parameters.AddWithValue(versions);
        cmd.Parameters.AddWithValue(dotNetType);
        batch.BatchCommands.Add(cmd);
    }

    private static void StageStringTable<TDoc>(
        ref NpgsqlBatch? batch,
        ISerializer serializer,
        IDocumentSession session,
        NpgsqlTransaction transaction,
        string schema,
        string tableName,
        string dotNetType,
        Func<TDoc, string> getId)
        where TDoc : notnull
    {
        var pending = session.PendingChanges;
        if (pending.DeletionsFor<TDoc>().Any())
        {
            return;
        }

        var inserts = pending.InsertsFor<TDoc>().ToList();
        var updates = pending.UpdatesFor<TDoc>().ToList();
        int totalOps = inserts.Count + updates.Count;
        if (totalOps < 2)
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
        if (rowCount < 2)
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
            versions[cursor] = Guid.NewGuid();
            cursor++;
        }

        foreach (var (id, doc) in dedupedUpdates)
        {
            ids[cursor] = id;
            jsons[cursor] = serializer.ToJson(doc);
            versions[cursor] = Guid.NewGuid();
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
               INSERT INTO {schema}.{tableName} (id, data, "mt_version", "mt_dotnet_type", "mt_last_modified")
               SELECT u.id, u.data::jsonb, u.ver, $4, transaction_timestamp()
               FROM unnest($1::varchar[], $2::text[], $3::uuid[]) AS u(id, data, ver)
               """
            : $"""
               INSERT INTO {schema}.{tableName} (id, data, "mt_version", "mt_dotnet_type", "mt_last_modified")
               SELECT u.id, u.data::jsonb, u.ver, $4, transaction_timestamp()
               FROM unnest($1::varchar[], $2::text[], $3::uuid[]) AS u(id, data, ver)
               ON CONFLICT (id) DO UPDATE SET
                   data = excluded.data,
                   "mt_version" = excluded."mt_version",
                   "mt_dotnet_type" = excluded."mt_dotnet_type",
                   "mt_last_modified" = excluded."mt_last_modified"
               """;

        batch ??= new NpgsqlBatch(transaction.Connection, transaction);
        var cmd = new NpgsqlBatchCommand(sql);
        cmd.Parameters.AddWithValue(ids);
        cmd.Parameters.AddWithValue(jsons);
        cmd.Parameters.AddWithValue(versions);
        cmd.Parameters.AddWithValue(dotNetType);
        batch.BatchCommands.Add(cmd);
    }
}
