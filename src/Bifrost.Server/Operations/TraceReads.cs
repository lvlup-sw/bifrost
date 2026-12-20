using Bifrost.Contracts.Generated;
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
                SELECT run_id, scope, graph_digest, workflow_name, workflow_version, generation, deployment_id
                FROM bifrost_server.workflow_run_generations
                WHERE service_schema=$4 AND tenant=$1 AND (run_id=nullif($2,'')::uuid OR scope=nullif($3,''))
                ORDER BY generation DESC,run_id LIMIT 1),
            tree AS (
                SELECT s.run_id,s.scope,s.workflow_name,s.workflow_version,s.generation,s.deployment_id,''::text COLLATE "C" AS path,ARRAY[s.run_id] AS seen
                FROM selected s
                UNION ALL
                SELECT child.run_id,child.scope,child.workflow_name,child.workflow_version,child.generation,child.deployment_id,
                       r.path || edge.label || ' › ',r.seen || child.run_id
                FROM tree r
                CROSS JOIN LATERAL (
                    SELECT c.child_scope, c.child_workflow_name, c.child_workflow_version, c.child_generation,
                           c.parent_node || ' · ' || c.call_id::text AS label
                    FROM bifrost_server.workflow_child_link c
                    WHERE c.parent_run_id=r.run_id AND c.parent_tenant=$1 AND c.service_schema=$4
                    UNION ALL
                    SELECT b.scope || chr(31) || 'fork:' || replace(b.barrier_id::text,'-','') || ':' || arm.idx,
                           b.workflow_name,b.workflow_version,1,
                           b.fork_node || ' · ' || b.barrier_id::text || ' → ' || b.join_node || ' › ' || arm.idx
                    FROM bifrost_server.workflow_join_barrier b
                    CROSS JOIN generate_series(0,b.total_arms-1) AS arm(idx)
                    WHERE b.parent_run_id=r.run_id AND b.tenant=$1 AND b.service_schema=$4
                ) edge
                JOIN bifrost_server.workflow_run_generations child ON child.tenant=$1 AND child.service_schema=$4
                    AND child.scope=edge.child_scope AND child.workflow_name=edge.child_workflow_name
                    AND child.workflow_version=edge.child_workflow_version AND child.generation=edge.child_generation
                WHERE NOT child.run_id=ANY(r.seen)
            )
            SELECT s.run_id,s.scope,s.graph_digest,(v.staged_dispatch->>'i')::uuid,v.node_key,
                   coalesce(w.worker->>'handler',l.payload#>>'{Request,Executable,Handler}',v.node_key),
                   nullif(rtrim(r.path,' ›'),''),
                   l.launch_id,coalesce(l.launch_number,0),l.payload->>'Failure' IS NOT NULL,
                   coalesce(w.worker->>'handlerDigest',l.payload#>>'{Request,Executable,HandlerDigest}')
            FROM selected s CROSS JOIN tree r
            LEFT JOIN bifrost_server.workflow_checkpoint v ON v.run_id=r.run_id
                AND v.generation=r.generation
                AND v.node_key IS NOT NULL AND v.staged_dispatch ? 'i' AND NOT v.staged_dispatch ? 'control'
            LEFT JOIN bifrost_server.workflow_activation a ON a.service_schema=$4 AND a.activation_id=r.deployment_id
            LEFT JOIN LATERAL (
                SELECT entry AS worker FROM jsonb_array_elements(a.canonical_json::jsonb->'workers') WITH ORDINALITY AS x(entry, ordinal)
                WHERE ordinal=1+(v.staged_dispatch->>'wi')::integer
                   OR (NOT v.staged_dispatch ? 'wi' AND jsonb_array_length(a.canonical_json::jsonb->'workers')=1)
            ) w ON true
            LEFT JOIN bifrost_allocation.intent i ON i.tenant=$1 AND i.scope=r.scope AND i.generation=r.generation
                AND i.invocation_id=(v.staged_dispatch->>'i')::uuid
            LEFT JOIN bifrost_allocation.supervisor_launch l ON l.service_schema=$4 AND l.work_id=i.work_id AND l.tenant=$1
            WHERE v.node_key IS NOT NULL OR NOT EXISTS (SELECT 1 FROM tree WHERE path <> '')
            ORDER BY 7,v.revision,9 LIMIT 201
            """);
        command.Parameters.AddWithValue(tenant);
        command.Parameters.AddWithValue(query.RunId ?? "");
        command.Parameters.AddWithValue(query.Scope ?? "");
        command.Parameters.AddWithValue(this.service);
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
            if (await rows.IsDBNullAsync(3, token)) break;
            var role = rows.GetString(5);
            var digest = await rows.IsDBNullAsync(10, token) ? null : rows.GetString(10);
            visits.Add(new()
            {
                InvocationId = rows.GetGuid(3).ToString("D"), Node = rows.GetString(4), Role = role,
                Branch = await rows.IsDBNullAsync(6, token) ? null : rows.GetString(6),
                LaunchId = await rows.IsDBNullAsync(7, token) ? null : rows.GetGuid(7).ToString("D"),
                Attempt = rows.GetInt32(8), Failed = rows.GetBoolean(9),
                MissingBinding = current is null || digest is null ? null :
                    !current.Workers.Any(w => w.Handler == role && w.HandlerDigest == digest),
            });
        }
        while (await rows.ReadAsync(token));

        return trace;
    }
}
