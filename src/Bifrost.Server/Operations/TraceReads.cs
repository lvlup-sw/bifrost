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
        await using var command = this.source.CreateCommand($$"""
            WITH RECURSIVE selected AS (
                SELECT id,data->'Run' AS run FROM {{this.schema}}.mt_doc_workflowrundocument
                WHERE data#>>'{Run,Tenant}'=$1 AND
                    (id=nullif($2,'')::uuid OR data#>>'{Run,Scope}'=nullif($3,''))
                ORDER BY (data#>>'{Run,Generation}')::bigint DESC,id LIMIT 1),
            tree AS (
                SELECT id,run,''::text AS path,ARRAY[id] AS seen FROM selected
                UNION ALL
                SELECT r.id,c.data->'Child',r.path || (c.data->>'ParentNode') || ' · ' || c.id::text || ' › ',r.seen || c.id
                FROM tree r JOIN {{this.schema}}.mt_doc_workflowchildcalldocument c ON c.data->'Parent'=r.run
                WHERE c.data#>>'{Child,Tenant}'=$1 AND NOT c.id=ANY(r.seen)
            )
            SELECT r.id,s.run->>'Scope',s.run->>'GraphDigest',v.id,v.data#>>'{Visit,Intent,Node}',
                   coalesce(v.data#>>'{Visit,Intent,Executable,Handler}',v.data#>>'{Visit,Intent,Job,Name}'),
                   nullif(rtrim(r.path || coalesce((f.data->>'Fork') || ' · ' || f.id::text || ' → ' || (f.data->>'Join')
                       || ' › ' || (f.data->'Arms'->((v.data#>>'{ForkArm,Index}')::int)->>'Label'),
                       (v.data#>>'{ForkArm,Fork}')||'/'||(v.data#>>'{ForkArm,Index}'),''),' ›'),''),
                   l.id,coalesce((l.data->>'Number')::integer,0),l.data->>'Failure' IS NOT NULL,
                   v.data#>>'{Visit,Intent,Executable,HandlerDigest}'
            FROM tree r JOIN selected s ON s.id=r.id LEFT JOIN {{this.schema}}.mt_doc_workflowvisitdocument v ON v.data#>'{Visit,Intent,Run}'=r.run
            LEFT JOIN {{this.schema}}.mt_doc_workflowforkdocument f ON f.id=(v.data#>>'{ForkArm,Fork}')::uuid AND f.data->'Run'=r.run
            LEFT JOIN {{this.schema}}.mt_doc_workflowsupervisorlaunch l ON l.data->>'WorkId'=v.data#>>'{Visit,WorkId}'
                AND l.data#>>'{Request,Address,Tenant}'=$1
            WHERE v.id IS NOT NULL OR NOT EXISTS (SELECT 1 FROM tree WHERE path <> '')
            ORDER BY 7,v.id,9 LIMIT 201
            """);
        command.Parameters.AddWithValue(tenant);
        command.Parameters.AddWithValue(query.RunId ?? "");
        command.Parameters.AddWithValue(query.Scope ?? "");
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
