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
            WITH selected AS (
                SELECT id,data->'Run' AS run FROM {{this.schema}}.mt_doc_workflowrundocument
                WHERE data#>>'{Run,Tenant}'=$1 AND
                    (id=nullif($2,'')::uuid OR data#>>'{Run,Scope}'=nullif($3,''))
                ORDER BY (data#>>'{Run,Generation}')::bigint DESC,id LIMIT 1)
            SELECT r.id,r.run->>'Scope',r.run->>'GraphDigest',v.id,v.data#>>'{Visit,Intent,Node}',
                   coalesce(v.data#>>'{Visit,Intent,Executable,Handler}',v.data#>>'{Visit,Intent,Job,Name}'),
                   (v.data#>>'{ForkArm,Fork}')||'/'||(v.data#>>'{ForkArm,Index}'),
                   l.id,coalesce((l.data->>'Number')::integer,0),l.data->>'Failure' IS NOT NULL,
                   v.data#>>'{Visit,Intent,Executable,HandlerDigest}'
            FROM selected r LEFT JOIN {{this.schema}}.mt_doc_workflowvisitdocument v ON v.data#>'{Visit,Intent,Run}'=r.run
            LEFT JOIN {{this.schema}}.mt_doc_workflowsupervisorlaunch l ON l.data->>'WorkId'=v.data#>>'{Visit,WorkId}'
                AND l.data#>>'{Request,Address,Tenant}'=$1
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
