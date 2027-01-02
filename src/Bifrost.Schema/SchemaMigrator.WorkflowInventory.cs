// =============================================================================
// <copyright file="SchemaMigrator.WorkflowInventory.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using Npgsql;

namespace Bifrost.Schema;

/// <summary>Owns the version-dependent workflow table joins for deployment preflight.</summary>
public static partial class SchemaMigrator
{
    /// <summary>A logical restore must carry every open key with its original ordering and schema, and no extra keys.</summary>
    internal static async Task<bool> HasConsistentOpenRunsAsync(NpgsqlTransaction tx, int installed, CancellationToken cancellationToken)
    {
        if (installed < 26)
        {
            return true;
        }

        const string sql = """
            SELECT NOT EXISTS (
                SELECT 1
                FROM (
                    SELECT tenant, workflow_name, workflow_version, scope, service_schema, started_at
                    FROM bifrost_server.workflow_run
                    WHERE status IN ('Running', 'Waiting', 'Paused', 'ReviewRequired')
                ) AS active
                FULL JOIN bifrost_server.workflow_open_run_keys AS live USING (tenant, workflow_name, workflow_version, scope)
                WHERE active.tenant IS NULL OR live.tenant IS NULL OR active.service_schema <> live.service_schema
                   OR active.started_at <> live.started_at
            )
            """;
        await using var command = new NpgsqlCommand(sql, tx.Connection, tx);
        return await command.ExecuteScalarAsync(cancellationToken) is true;
    }

    /// <summary>Build the read-only projection for the migration level observed in the caller's snapshot.</summary>
    internal static string WorkflowInventoryQuery(int installed)
    {
        string state = installed < 2 ? "r.state_envelope" : "cp.state_envelope";
        string checkpoint = installed < 2 ? string.Empty : """
            LEFT JOIN LATERAL (
                SELECT c.state_envelope, c.staged_dispatch, c.revision FROM bifrost_server.workflow_checkpoint c
                WHERE c.run_id = r.run_id AND c.revision <= r.revision AND c.generation = r.generation
                ORDER BY c.revision DESC LIMIT 1
            ) cp ON true
            """;
        string staged = installed < 2 ? "r.staged_dispatch" : "coalesce(r.staged_dispatch, cp.staged_dispatch)";
        if (installed >= 24)
        {
            state = "NULLIF(cp.state_envelope, '')::jsonb";
            staged = "NULLIF(coalesce(r.staged_dispatch, cp.staged_dispatch), '')::jsonb";
        }

        string queue = installed < 4 ? "NULL::timestamptz" : "q.not_before";
        string deadline = installed < 5 ? queue :
            $"CASE WHEN a.approval_id IS NOT NULL THEN a.timeout_at WHEN s.cursor_id IS NOT NULL THEN s.timeout_at ELSE {queue} END";
        string timers = installed < 8 ? string.Empty : VisitJoin("bifrost_server.workflow_timer", "t");
        string waits = installed < 5 ? string.Empty : VisitJoin("bifrost_server.workflow_approval", "a") + VisitJoin("bifrost_server.workflow_signal_cursor", "s");
        string timeout = installed < 8 ? deadline : "coalesce(t.due_at, " + deadline + ")";
        string legacy = AdoptionTimestamp(installed);
        string sleeping = installed < 8 ? "false" : "t.timer_id IS NOT NULL";
        string changes = installed < 5 ? "" : "a.writer, s.writer, ";
        changes += installed < 8 ? "" : "t.writer, ";
        string signalSchema = installed < 5 ? "''::text" : "sig.payload_schema";
        return $$"""
            SELECT r.run_id, r.tenant, r.workflow_name, r.workflow_version, r.deployment_id, r.graph_digest, r.revision,
                   CASE WHEN r.status NOT IN ('Running', 'Waiting') THEN r.status
                        WHEN {{sleeping}} THEN 'Sleeping'
                        WHEN r.status='Waiting' THEN 'Waiting'
                        WHEN r.lease_id IS NOT NULL OR r.active_work_id IS NOT NULL THEN 'InFlight'
                        WHEN {{queue}} IS NOT NULL THEN 'Retrying'
                        WHEN q.pool IS NOT NULL THEN 'Queued' ELSE r.status END,
                   r.current_node, CASE WHEN {{state}} ? 'payload' AND jsonb_typeof({{state}}->'schemaId') = 'string'
                       THEN {{state}}->>'schemaId' END,
                   CASE WHEN jsonb_typeof({{state}}->'schemaVersion') = 'number' THEN {{state}}->>'schemaVersion'
                        WHEN NOT ({{state}} ?| ARRAY['schemaVersion','digest']) THEN '1' END,
                   coalesce(q.pool, slot.pool), to_char(coalesce({{timeout}}, CASE WHEN r.status='Running' THEN r.lease_expires_at END) AT TIME ZONE 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS.US"Z"'),
                   r.status, r.generation,
                   coalesce(messages.schemas, '[]'::jsonb)::text,
                   encode(sha256(convert_to(concat_ws('|', r.xmin, r.updated_at, r.lease_id, r.active_work_id, g.xmin, q.xmin, slot.xmin,
                       messages.fingerprint, {{changes}}{{state}}, {{staged}}), 'UTF8')), 'hex'),
                   {{StagedProjection(staged, state)}}, {{WaitProjection(installed)}},
                   CASE WHEN ({{staged}}) ? 'j' THEN ({{staged}})->>'r' END,
                   CASE WHEN r.status='Waiting' THEN {{legacy}} END, g.generation::text
            FROM bifrost_server.workflow_run r
            LEFT JOIN bifrost_allocation.generation g ON g.tenant = r.tenant AND g.scope =
                CASE WHEN r.service_schema = '' THEN 'wf:' || r.workflow_name || '@' || r.workflow_version::text || ':' || r.scope ELSE r.scope END
            {{checkpoint}}
            LEFT JOIN LATERAL (
                SELECT jsonb_agg(DISTINCT jsonb_build_object('Name', sig.signal_name, 'Schema', {{signalSchema}})) AS schemas,
                       string_agg(sig.xmin::text, ',' ORDER BY sig.deduplication_id) AS fingerprint
                FROM bifrost_server.workflow_signal sig
                WHERE (sig.tenant, sig.workflow_name, sig.workflow_version, sig.scope) =
                      (r.tenant, r.workflow_name, r.workflow_version, r.scope) AND NOT sig.consumed
            ) messages ON true
            LEFT JOIN bifrost_server.workflow_queue q ON (q.tenant, q.workflow_name, q.workflow_version, q.scope) =
                (r.tenant, r.workflow_name, r.workflow_version, r.scope)
            LEFT JOIN bifrost_server.workflow_slot slot ON slot.tenant = r.tenant AND slot.work_id = r.active_work_id
            {{waits}} {{timers}}
            WHERE r.status NOT IN ('Completed','Succeeded','Failed','Cancelled')
            ORDER BY r.tenant COLLATE "C", r.run_id
            """;
    }

    /// <summary>
    /// Preserve the original wait time between schema migration and first startup. A visit marker,
    /// carrier or composition record prevents a current wait from being mistaken for a legacy wait.
    /// Only the exact checkpoint that the server will read can establish adoption readiness.
    /// </summary>
    private static string AdoptionTimestamp(int installed)
    {
        const string Entered = "to_char(r.updated_at AT TIME ZONE 'UTC', 'YYYY-MM-DD\"T\"HH24:MI:SS.US\"Z\"')";
        return installed switch
        {
            < 2 => Entered,
            <= 3 => $"CASE WHEN cp.revision = r.revision THEN {Entered} END",
            < 8 => "NULL::text",
            _ => $$"""
                CASE WHEN r.service_schema = '' AND r.lease_id IS NULL AND r.active_work_id IS NULL
                    AND r.current_effect_scope IS NULL AND q.invocation_id IS NULL AND cp.revision = r.revision
                    AND NOT EXISTS (SELECT FROM bifrost_server.workflow_signal_cursor v WHERE
                        (v.tenant,v.workflow_name,v.workflow_version,v.scope,v.generation,v.revision) =
                        (r.tenant,r.workflow_name,r.workflow_version,r.scope,r.generation,r.revision))
                    AND NOT EXISTS (SELECT FROM bifrost_server.workflow_approval v WHERE
                        (v.tenant,v.workflow_name,v.workflow_version,v.scope,v.generation,v.revision) =
                        (r.tenant,r.workflow_name,r.workflow_version,r.scope,r.generation,r.revision))
                    AND NOT EXISTS (SELECT FROM bifrost_server.workflow_timer v WHERE
                        (v.tenant,v.workflow_name,v.workflow_version,v.scope,v.generation,v.revision) =
                        (r.tenant,r.workflow_name,r.workflow_version,r.scope,r.generation,r.revision))
                    AND NOT EXISTS (SELECT FROM bifrost_server.workflow_join_barrier b WHERE
                        (b.parent_run_id,b.generation,b.parent_revision) = (r.run_id,r.generation,r.revision))
                    AND NOT EXISTS (SELECT FROM bifrost_server.workflow_child_link l WHERE
                        (l.parent_run_id,l.parent_generation,l.parent_revision) = (r.run_id,r.generation,r.revision))
                    THEN {{Entered}} END
                """,
        };
    }

    /// <summary>Read both the original wire intent and the compact representation used for server checkpoints.</summary>
    private static string StagedProjection(string staged, string state)
    {
        string compact = $"({staged} ? 'j' AND NOT ({staged} ? 'jobName'))";
        return $$"""
            {{staged}} IS NOT NULL,
            CASE WHEN {{compact}} THEN {{staged}}->>'j' ELSE {{staged}}->>'jobName' END,
            CASE WHEN {{compact}} AND NOT ({{staged}} ? 'v') THEN '1'
                 WHEN {{compact}} THEN {{staged}}->>'v' ELSE {{staged}}->>'jobVersion' END,
            CASE WHEN {{compact}} THEN {{staged}}->>'s' ELSE {{staged}}->>'requestSchemaId' END,
            CASE WHEN {{compact}} THEN {{staged}}->>'u' ELSE {{staged}}->>'deadlineUtc' END,
            CASE WHEN {{compact}} THEN {{staged}}->>'o' ELSE {{staged}}->>'pool' END,
            coalesce(CASE WHEN {{compact}}
                THEN length({{staged}}->>'k') > 0 AND (
                     ({{staged}} ? 'q' AND NOT ({{staged}} ? 'r'))
                     OR (NOT ({{staged}} ? 'q') AND {{staged}}->>'r' IN ('s','p') AND {{state}} ? 'payload'
                         AND (NOT ({{state}} ? 'digest') OR {{state}}->>'encoding' = 'inline')))
                ELSE {{staged}} ? 'request' AND length({{staged}}->>'operationKey') > 0 END, false)
            """;
    }

    private static string WaitProjection(int installed)
    {
        if (installed < 5)
        {
            return "NULL::text, NULL::text, NULL::text, NULL::text, NULL::text, false";
        }

        string timer = installed < 8 ? "NULL::text" : "t.node_key";
        string repeatTimer = installed < 8 ? "false" : "t.visits > 1";
        string skew = installed < 8 ? "false" : """
            (t.timer_id IS NOT NULL AND (t.pool <> '' OR q.invocation_id IS NOT NULL) AND
             ((q.invocation_id, q.queue_kind, q.pool) IS DISTINCT FROM (t.timer_id, 2, t.pool)
              OR q.not_before IS NULL OR q.not_before < t.due_at
              OR (t.due_at > now() AND q.not_before <> t.due_at)))
            OR (s.timeout_at IS NOT NULL AND s.pool <> '' AND q.queue_kind IS DISTINCT FROM 6 AND
                ((q.invocation_id, q.queue_kind, q.pool) IS DISTINCT FROM (s.cursor_id, 4, s.pool)
                 OR q.not_before IS NULL OR q.not_before < s.timeout_at
                 OR (s.timeout_at > now() AND q.not_before <> s.timeout_at)))
            OR (a.timeout_at IS NOT NULL AND a.pool <> '' AND q.queue_kind IS DISTINCT FROM 6 AND
                ((q.invocation_id, q.queue_kind, q.pool) IS DISTINCT FROM (a.approval_id, 5, a.pool)
                 OR q.not_before IS NULL OR q.not_before < a.timeout_at
                 OR (a.timeout_at > now() AND q.not_before <> a.timeout_at)))
            """;
        return $$"""
            s.payload_schema, s.signal_name, a.required_grant, coalesce(s.node_key, a.node_key, {{timer}}),
            CASE WHEN s.cursor_id IS NOT NULL THEN 'Signal' WHEN a.approval_id IS NOT NULL THEN 'Approval'
                 WHEN {{timer}} IS NOT NULL THEN 'Sleep' END,
            coalesce(s.visits > 1 OR a.visits > 1 OR {{repeatTimer}}, false) OR num_nonnulls(s.cursor_id, a.approval_id, {{timer}}) > 1 OR {{skew}}
            """;
    }

    private static string VisitJoin(string table, string alias) => $"""
         LEFT JOIN LATERAL (
           SELECT v.*, v.xmin AS writer, count(*) OVER () AS visits
           FROM {table} v WHERE (v.tenant, v.workflow_name, v.workflow_version, v.scope, v.generation, v.revision) =
             (r.tenant, r.workflow_name, r.workflow_version, r.scope, r.generation, r.revision) AND v.status = 'Pending'
           LIMIT 1
         ) {alias} ON true

        """;
}
