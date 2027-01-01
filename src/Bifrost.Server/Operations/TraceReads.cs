using Bifrost.Contracts.Generated;
using Bifrost.Postgres;
using Bifrost.Services.Compilation;

namespace Bifrost.Server;

public sealed partial class OperationsStore
{
    /// <summary>Resolves the current trusted worker manifest per tenant. Absent means deployment state is unknown.</summary>
    public Func<string, ActivationManifest?>? CurrentDeployment { get; init; }

    internal async Task<RunTraceV1?> TraceAsync(string tenant, TraceQueryV1 query, CancellationToken token)
    {
        if ((query.RunId == null) == (query.Scope == null) || (query.RunId != null && !Guid.TryParseExact(query.RunId, "D", out _)) ||
            (query.Scope != null && !ValidText(query.Scope, 512))) throw new ArgumentException("Supply one run or scope.", nameof(query));
        await using var command = this.source.CreateCommand("""
            WITH RECURSIVE selected AS (
                SELECT run_id AS id, tenant, workflow_name, workflow_version, scope, generation, graph_digest
                FROM bifrost_server.workflow_run
                WHERE service_schema = $4 AND tenant = $1 AND
                    (run_id = nullif($2, '')::uuid OR scope = nullif($3, ''))
                ORDER BY generation DESC, run_id LIMIT 1),
            tree AS (
                SELECT id AS root_id, id AS run_id, tenant, workflow_name, workflow_version, scope, generation, ''::text COLLATE "C" AS path, ARRAY[id] AS seen FROM selected
                UNION ALL
                SELECT r.root_id, next_node.run_id, next_node.tenant, next_node.workflow_name, next_node.workflow_version,
                       next_node.scope, next_node.generation, next_node.path, next_node.seen
                FROM tree r
                CROSS JOIN LATERAL (
                    SELECT cw.run_id, c.parent_tenant AS tenant, c.child_workflow_name AS workflow_name,
                           c.child_workflow_version AS workflow_version, c.child_scope AS scope, c.child_generation AS generation,
                           r.path || c.parent_node || ' · ' || c.call_id::text || ' › ' AS path,
                           r.seen || c.call_id AS seen
                    FROM bifrost_server.workflow_child_link c
                    JOIN bifrost_server.workflow_run cw
                        ON cw.service_schema = $4
                        AND cw.tenant = c.parent_tenant
                        AND cw.workflow_name = c.child_workflow_name
                        AND cw.workflow_version = c.child_workflow_version
                        AND cw.scope = c.child_scope
                        AND cw.generation = c.child_generation
                    WHERE c.service_schema = $4
                      AND c.parent_run_id = r.run_id
                      AND c.parent_tenant = $1
                      AND NOT c.call_id = ANY(r.seen)
                    UNION ALL
                    SELECT aw.run_id, aw.tenant, aw.workflow_name, aw.workflow_version, aw.scope, aw.generation,
                           r.path || b.fork_node || ' · ' || b.barrier_id::text || ' → ' || b.join_node || ' › ' || ao.arm_index::text || ' › ' AS path,
                           r.seen || ao.run_id AS seen
                    FROM bifrost_server.workflow_join_barrier b
                    JOIN bifrost_server.workflow_arm_outcome ao
                        ON ao.barrier_id = b.barrier_id
                    JOIN bifrost_server.workflow_run aw
                        ON aw.run_id = ao.run_id
                    WHERE b.parent_run_id = r.run_id
                      AND NOT ao.run_id = ANY(r.seen)
                ) AS next_node
            ),
            recorded_visits AS (
                SELECT r.root_id, v.invocation_id,
                       doc.payload#>>'{Visit,Intent,Node}' AS node_key,
                       coalesce(doc.payload#>>'{Visit,Intent,Executable,Handler}', doc.payload#>>'{Visit,Intent,Job,Name}') AS role_name,
                       nullif(rtrim(r.path || coalesce(f.fork_node || ' · ' || f.barrier_id::text || ' → ' || f.join_node
                           || ' › ' || (doc.payload#>>'{ForkArm,Index}'),
                           (doc.payload#>>'{ForkArm,Fork}') || '/' || (doc.payload#>>'{ForkArm,Index}'), ''), ' ›'), '') AS branch_path,
                       l.launch_id, coalesce(l.launch_number, 0) AS attempt_num,
                       (l.payload->>'Failure' IS NOT NULL) AS failed,
                       doc.payload#>>'{Visit,Intent,Executable,HandlerDigest}' AS handler_digest
                FROM tree r
                JOIN bifrost_allocation.visit_record v ON v.service_schema = $4 AND v.tenant = r.tenant
                    AND v.scope = r.scope AND v.generation = r.generation
                JOIN LATERAL (SELECT convert_from(v.payload, 'UTF8')::jsonb AS payload OFFSET 0) AS doc
                    ON doc.payload#>>'{Visit,Intent,Run,Workflow,Name}' = r.workflow_name
                    AND (doc.payload#>>'{Visit,Intent,Run,Workflow,Version}')::int = r.workflow_version
                LEFT JOIN bifrost_server.workflow_join_barrier f ON f.service_schema = $4
                    AND f.barrier_id = nullif(doc.payload#>>'{ForkArm,Fork}', '')::uuid
                    AND f.tenant = r.tenant AND f.scope = r.scope AND f.generation = r.generation
                LEFT JOIN bifrost_allocation.supervisor_launch l ON l.service_schema = $4 AND l.work_id = v.work_id AND l.tenant = $1
            ),
            kernel_visits AS (
                SELECT r.root_id, dispatch.invocation_id, wc.node_key,
                       COALESCE(l.payload#>>'{Request,Executable,Handler}', NULLIF(wc.staged_dispatch, '')::jsonb->>'job', wc.node_key) AS role_name,
                       nullif(rtrim(r.path, ' ›'), '') AS branch_path,
                       l.launch_id,
                       COALESCE(l.launch_number, ae.attempt, 1) AS attempt_num,
                       (l.payload->>'Failure' IS NOT NULL) AS failed,
                       l.payload#>>'{Request,Executable,HandlerDigest}' AS handler_digest
                FROM tree r
                JOIN bifrost_server.workflow_checkpoint wc
                    ON wc.run_id = r.run_id AND wc.generation = r.generation AND wc.revision >= 1
                   AND wc.node_key IS NOT NULL
                CROSS JOIN LATERAL (
                    SELECT COALESCE(
                        CASE WHEN NULLIF(wc.staged_dispatch, '')::jsonb->>'i' ~ '^[0-9a-fA-F-]{32,36}$' THEN (NULLIF(wc.staged_dispatch, '')::jsonb->>'i')::uuid END,
                        CASE WHEN wc.effect_scope ~ '^[0-9a-f]{32}$' THEN wc.effect_scope::uuid END) AS invocation_id
                ) AS dispatch
                LEFT JOIN bifrost_allocation.supervisor_launch l
                    ON l.service_schema = $4 AND l.tenant = r.tenant AND l.scope = r.scope AND l.generation = r.generation
                   AND l.invocation_id = dispatch.invocation_id
                LEFT JOIN bifrost_server.workflow_attempt_event ae
                    ON l.launch_id IS NULL AND ae.run_id = wc.run_id AND ae.revision = wc.revision
                WHERE dispatch.invocation_id IS NOT NULL
                  AND NOT EXISTS (SELECT 1 FROM recorded_visits rv WHERE rv.invocation_id = dispatch.invocation_id)
            ),
            all_visits AS (
                SELECT * FROM recorded_visits
                UNION ALL
                SELECT * FROM kernel_visits
            )
            SELECT s.id, s.scope, s.graph_digest, v.invocation_id, v.node_key, v.role_name,
                   v.branch_path, v.launch_id, v.attempt_num, v.failed, v.handler_digest
            FROM selected s
            LEFT JOIN all_visits v ON v.root_id = s.id
            ORDER BY v.branch_path, v.invocation_id, v.attempt_num LIMIT 201
            """);
        PgParamBuilder.For(command.Parameters)
            .Text(tenant)
            .Text(query.RunId ?? "")
            .Text(query.Scope ?? "")
            .Text(this.service);
        await using var rows = await command.ExecuteReaderAsync(token);
        if (!await rows.ReadAsync(token)) return null;
        var current = this.CurrentDeployment?.Invoke(tenant);
        var visits = new List<VisitTraceV1>();
        var trace = new RunTraceV1
        {
            RunId = rows.GetGuid(0).ToString("D"), Scope = rows.GetString(1), Expected = rows.GetString(2),
            Observed = current?.GraphDigest, Visits = visits,
        };
        do
        {
            if (visits.Count == 200) return trace with { Truncated = true };
            if (PgRowReader.Over(rows).IsNull(3)) break;
            var role = rows.GetString(5);
            var digest = PgRowReader.Over(rows).StringOrNull(10);
            visits.Add(new()
            {
                InvocationId = rows.GetGuid(3).ToString("D"), Node = rows.GetString(4), Role = role,
                Branch = PgRowReader.Over(rows).StringOrNull(6),
                LaunchId = PgRowReader.Over(rows).IsNull(7) ? null : rows.GetGuid(7).ToString("D"),
                Attempt = rows.GetInt32(8), Failed = rows.GetBoolean(9),
                MissingBinding = IsMissingBinding(current, role, digest),
            });
        }
        while (await rows.ReadAsync(token));

        return trace;
    }

    private static bool? IsMissingBinding(ActivationManifest? current, string role, string? digest)
    {
        if (current is null || digest is null) return null;
        foreach (var worker in current.Workers)
        {
            if (worker.Handler == role && worker.HandlerDigest == digest) return false;
        }

        return true;
    }
}
