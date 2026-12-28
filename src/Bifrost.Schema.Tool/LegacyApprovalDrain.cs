using Bifrost.Schema.Postgres;
using Npgsql;

namespace Bifrost.Schema.Tool;

internal static class LegacyApprovalDrain
{
    /// <summary>The old approval row does not name its successor. Refuse ambiguous multi-visit lineages.</summary>
    internal static async Task<object> VerifyAsync(NpgsqlConnection connection, string schema, Guid run, Guid cursor,
        string graphDigest, CancellationToken cancellationToken)
    {
        if (run == Guid.Empty || cursor == Guid.Empty || string.IsNullOrWhiteSpace(schema) || System.Text.Encoding.UTF8.GetByteCount(schema) > 63 ||
            graphDigest.Length != 64 || !graphDigest.All(char.IsAsciiHexDigit))
        {
            throw new ArgumentException("Supply the original document schema, run ID, approval cursor ID and SHA-256 graph digest.");
        }

        using var commands = new NpgsqlCommandBuilder();
        var documents = commands.QuoteIdentifier(schema);
        await using var transaction = await connection.BeginTransactionAsync(System.Data.IsolationLevel.RepeatableRead, cancellationToken);
        await using var readOnly = new NpgsqlCommand("SET TRANSACTION READ ONLY", connection, transaction);
        await readOnly.ExecuteNonQueryAsync(cancellationToken);

        await using var query = new NpgsqlCommand($$"""
            SELECT i.tenant, i.generation_scope, i.generation, i.pool, i.operation_key, i.invocation_id,
                   i.work_id, o.revision, coalesce(i.allocation_namespace, 'bifrost_durable'),
                   a.data->>'Outcome', (r.data->>'Revision')::bigint, (r.data->>'TerminalOutcome')::int
            FROM {{documents}}.mt_doc_workflowrundocument r
            JOIN {{documents}}.mt_doc_workflowapprovaldocument a ON a.id=$2 AND a.data->'Run'=r.data->'Run'
            JOIN bifrost_durable.workflow_intent i
              ON i.tenant=r.data#>>'{Run,Tenant}' AND i.generation_scope=r.data#>>'{Run,Scope}'
             AND i.generation=(r.data#>>'{Run,Generation}')::bigint
            JOIN {{documents}}.mt_doc_workflowvisitdocument v ON v.id=i.invocation_id
             AND v.data#>'{Visit,Intent,Run}'=r.data->'Run'
            JOIN bifrost_durable.workflow_outcome o ON o.tenant=i.tenant AND o.work_id=i.work_id
             AND o.revision=(v.data#>>'{Visit,LastOutcomeRevision}')::bigint
            WHERE r.id=$1 AND r.data->>'Id'=r.id::text AND a.data->>'Id'=a.id::text
              AND r.data#>>'{Run,GraphDigest}'=$3 AND a.data->>'DecidedAt' IS NOT NULL
              AND (a.data->>'Outcome')::int IN (1,2) AND a.data->'Deadline'='null'::jsonb
              AND r.data->'ParentCallId'='null'::jsonb AND r.data->'AdmissionOverloadId'='null'::jsonb
              AND r.data->'NextNode'='null'::jsonb AND r.data->'CursorId'='null'::jsonb
              AND (r.data->>'TerminalOutcome')::int IN (0,1,2)
              AND r.data->>'FirstInvocation'=i.invocation_id::text AND r.data->>'LastTerminalInvocation'=i.invocation_id::text
              AND v.data#>>'{Visit,Intent,InvocationId}'=i.invocation_id::text
              AND v.data#>>'{Visit,Intent,OperationKey}'=i.operation_key AND v.data#>>'{Visit,WorkId}'=i.work_id::text
              AND (v.data#>>'{Visit,Phase}')::int=3 AND o.state IN (3,4,6)
              AND NOT EXISTS (SELECT FROM bifrost_durable.workflow_outcome newer
                               WHERE newer.tenant=i.tenant AND newer.work_id=i.work_id AND newer.revision>o.revision)
              AND NOT EXISTS (SELECT FROM bifrost_durable.workflow_intent other
                               WHERE (other.tenant,other.generation_scope,other.generation)=(i.tenant,i.generation_scope,i.generation)
                                 AND other.invocation_id<>i.invocation_id)
              AND NOT EXISTS (SELECT FROM {{documents}}.mt_doc_workflowapprovaldocument other
                               WHERE other.data->'Run'=r.data->'Run' AND other.id<>a.id)
              AND NOT EXISTS (SELECT FROM {{documents}}.mt_doc_workflowvisitdocument other
                               WHERE other.data#>'{Visit,Intent,Run}'=r.data->'Run' AND other.id<>v.id)
            """, connection, transaction);
        PgParamBuilder.For(query.Parameters)
            .Uuid(run)
            .Uuid(cursor)
            .Text(graphDigest);
        await using var reader = await query.ExecuteReaderAsync(cancellationToken);
        if (!await reader.ReadAsync(cancellationToken))
        {
            throw new InvalidOperationException("The selected legacy approval has no unambiguous settled run, visit and inbox outcome.");
        }

        var receipt = new
        {
            RunId = run, ApprovalCursor = cursor, GraphDigest = graphDigest,
            Tenant = reader.GetString(0), Scope = reader.GetString(1), Generation = reader.GetInt64(2),
            Pool = reader.GetString(3), OperationKey = reader.GetString(4), InvocationId = reader.GetGuid(5),
            WorkId = reader.GetGuid(6), WorkRevision = reader.GetInt64(7), SourceSchema = reader.GetString(8),
            Decision = reader.GetString(9) == "1" ? "approved" : "rejected", RunRevision = reader.GetInt64(10),
            TerminalOutcome = reader.GetInt32(11),
        };
        await reader.CloseAsync();
        await FencedCommit.CommitOnceAsync(transaction, cancellationToken);
        return receipt;
    }
}
