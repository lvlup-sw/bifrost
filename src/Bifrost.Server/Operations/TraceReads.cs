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
                SELECT run_id AS id,payload->'Run' AS run FROM bifrost_allocation.coordinator_record
                WHERE service_schema=$4 AND record_kind='run' AND tenant=$1 AND
                    (run_id=nullif($2,'')::uuid OR scope=nullif($3,''))
                ORDER BY (payload#>>'{Run,Generation}')::bigint DESC,run_id LIMIT 1),
            tree AS (
                SELECT id,run,''::text AS path,ARRAY[id] AS seen FROM selected
                UNION ALL
                SELECT r.id,c.payload->'Child',r.path || (c.payload->>'ParentNode') || ' · ' || c.record_id::uuid::text || ' › ',
                    r.seen || c.record_id::uuid
                FROM tree r JOIN bifrost_allocation.coordinator_record c
                    ON c.service_schema=$4 AND c.record_kind='child_call' AND c.payload->'Parent'=r.run
                WHERE c.payload#>>'{Child,Tenant}'=$1 AND NOT c.record_id::uuid=ANY(r.seen)
            )
            SELECT r.id,s.run->>'Scope',s.run->>'GraphDigest',v.invocation_id,v.payload#>>'{Visit,Intent,Node}',
                   coalesce(v.payload#>>'{Visit,Intent,Executable,Handler}',v.payload#>>'{Visit,Intent,Job,Name}'),
                   nullif(rtrim(r.path || coalesce((f.payload->>'Fork') || ' · ' || f.record_id::uuid::text || ' → ' || (f.payload->>'Join')
                       || ' › ' || (f.payload->'Arms'->((v.payload#>>'{ForkArm,Index}')::int)->>'Label'),
                       (v.payload#>>'{ForkArm,Fork}')||'/'||(v.payload#>>'{ForkArm,Index}'),''),' ›'),''),
                   l.launch_id,coalesce(l.launch_number,0),l.payload->>'Failure' IS NOT NULL,
                   v.payload#>>'{Visit,Intent,Executable,HandlerDigest}'
            FROM tree r JOIN selected s ON s.id=r.id
            LEFT JOIN bifrost_allocation.visit_record v ON v.service_schema=$4 AND v.tenant=$1
                AND v.payload#>'{Visit,Intent,Run}'=r.run
            LEFT JOIN bifrost_allocation.coordinator_record f ON f.service_schema=$4 AND f.record_kind='fork'
                AND f.record_id=replace(v.payload#>>'{ForkArm,Fork}','-','') AND f.payload->'Run'=r.run
            LEFT JOIN bifrost_allocation.supervisor_launch l ON l.service_schema=$4 AND l.work_id=v.work_id AND l.tenant=$1
            WHERE v.invocation_id IS NOT NULL OR NOT EXISTS (SELECT 1 FROM tree WHERE path <> '')
            ORDER BY 7,v.invocation_id,9 LIMIT 201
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
