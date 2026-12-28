using System.Collections.Concurrent;
using System.Text.Json;
using Bifrost.Contracts.Generated;
using Bifrost.Durable.Allocation;
using Bifrost.Durable.Workflow;
using Bifrost.Postgres;
using Npgsql;

namespace Bifrost.Server;

/// <summary>Host policy for a dedicated physical pool. Only allow standalone replay with authoritative proof of no effects.</summary>
public sealed record OperatorQueuePolicy
{
    /// <summary>Immutable environment identity shared by replicas.</summary>
    public required Guid Environment { get; init; }

    /// <summary>Only this tenant may enqueue work in the pool.</summary>
    public required string Tenant { get; init; }

    /// <summary>Physical allocator pool dedicated to this environment.</summary>
    public required string Pool { get; init; }

    /// <summary>Initial display name, preserved across registration after a rename.</summary>
    public required string Label { get; init; }

    /// <summary>Allows removal of inactive development work when explicitly enabled.</summary>
    public bool Development { get; init; }

    /// <summary>Standalone allocator limits. Omit for workflow pools, where raw cancellation and replacement are prohibited.</summary>
    public AllocationLimits? Standalone { get; init; }

    /// <summary>Recheck the actor's current access to an individual work ID before applying a decision.</summary>
    public Func<string, Guid, bool>? Allows { get; init; }

    /// <summary>Checks the immutable failed work ID against the host's trusted effect-free registry. Defaults to deny.</summary>
    public Func<Guid, bool>? ProvenEffectFree { get; init; }
}

public sealed partial class OperationsStore
{
    private readonly ConcurrentDictionary<Guid, OperatorQueuePolicy> queues = new();

    /// <summary>Registers a dedicated queue on this replica after allocator migration 50. Re-registration preserves edits.</summary>
    public async Task RegisterQueueAsync(OperatorQueuePolicy queue, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(queue);
        if (queue.Environment == Guid.Empty || !ValidText(queue.Tenant, 256) || !ValidText(queue.Pool, 256) ||
            !ValidText(queue.Label, 128)) throw new ArgumentException("Invalid queue.", nameof(queue));
        await using var dbScope = await WorkflowConnectionScope.OpenAsync(this.source, cancellationToken);
        var db = dbScope.Connection;
        await using var tx = await db.BeginTransactionAsync(cancellationToken);
        await using var ddl = QueueSql(tx, $"""
            CREATE TABLE IF NOT EXISTS {this.schema}.operator_batch (
                id uuid PRIMARY KEY DEFAULT gen_random_uuid(), environment uuid NOT NULL, actor text NOT NULL,
                request uuid NOT NULL, binding text NOT NULL, expires timestamptz NOT NULL DEFAULT now()+interval '15 minutes',
                complete boolean NOT NULL DEFAULT false, UNIQUE(environment,actor,request));
            CREATE TABLE IF NOT EXISTS {this.schema}.operator_member (
                batch uuid NOT NULL REFERENCES {this.schema}.operator_batch, work uuid NOT NULL,
                scope text NOT NULL, revision bigint NOT NULL, kind smallint NOT NULL,
                decision uuid NOT NULL DEFAULT gen_random_uuid(), result text, successor uuid, decided_at timestamptz,
                PRIMARY KEY(batch,work));
            CREATE TABLE IF NOT EXISTS {this.schema}.operator_resolution (
                environment uuid NOT NULL, work uuid NOT NULL, revision bigint NOT NULL,
                batch uuid NOT NULL REFERENCES {this.schema}.operator_batch, PRIMARY KEY(environment,work,revision));
            """);
        await ddl.ExecuteNonQueryAsync(cancellationToken);
        await using var ownership = QueueSql(tx, """
            SELECT EXISTS (SELECT FROM bifrost_allocation.intent WHERE pool=$1 AND tenant<>$2)
            """, queue.Pool, queue.Tenant);
        if (await ownership.ExecuteScalarAsync(cancellationToken) is true)
            throw new InvalidOperationException("Shared pools cannot be managed.");
        await using var register = QueueSql(tx, """
            INSERT INTO bifrost_allocation.operator_queue AS q(pool,tenant,deployment,environment,label,development)
            VALUES ($1,$2,$3,$4,$5,$6) ON CONFLICT(pool) DO UPDATE SET pool=excluded.pool
            WHERE (q.tenant,q.deployment,q.environment,q.development) =
                (excluded.tenant,excluded.deployment,excluded.environment,excluded.development)
            """, queue.Pool, queue.Tenant, this.schema.Sql, queue.Environment, queue.Label, queue.Development);
        if (await register.ExecuteNonQueryAsync(cancellationToken) != 1)
            throw new InvalidOperationException("Queue ownership mismatch.");
        await FencedCommit.CommitOnceAsync(tx, cancellationToken);
        this.queues[queue.Environment] = queue;
    }

    private static NpgsqlCommand QueueSql(NpgsqlTransaction tx, string sql, params object[] args) =>
        BindQueueParameters(new NpgsqlCommand(sql, tx.Connection, tx), args);

    private static NpgsqlCommand BindQueueParameters(NpgsqlCommand command, object[] args)
    {
        try
        {
            var parameters = PgParamBuilder.For(command.Parameters);
            foreach (var value in args) parameters.Dynamic(value);
            return command;
        }
        catch
        {
            command.Dispose();
            throw;
        }
    }

    internal async Task<QueueResultV1?> QueueAsync(string tenant, string actor, QueueCommandV1 query,
        DurableWorkReruns? reruns, CancellationToken token)
    {
        if (!Guid.TryParseExact(query.Environment, "D", out var env) ||
            !this.queues.TryGetValue(env, out var queue) || tenant != queue.Tenant) return null;
        var control = query.Action is "Pause" or "Resume" or "Rename";
        var read = query.Action == "Status";
        if ((!read && !control && query.Action is not ("Clear" or "Retry" or "Purge" or "Remove")) ||
            (query.Action == "Remove" && !queue.Development) ||
            (query.Action is "Purge" or "Remove" && queue.Standalone is null) ||
            (query.Scope != null && !ValidText(query.Scope, 256)) ||
            (query.WorkId != null && !Guid.TryParseExact(query.WorkId, "D", out _)) ||
            (control && (query.Scope != null || query.WorkId != null)) ||
            (query.Action == "Rename" ? !ValidText(query.Label, 128) : query.Label != null))
            throw new ArgumentException("Unsupported queue command.", nameof(query));

        await using var dbScope = await WorkflowConnectionScope.OpenAsync(this.source, token);
        var db = dbScope.Connection;
        await using var tx = await db.BeginTransactionAsync(token);
        const string Revision = "SELECT revision FROM bifrost_allocation.operator_queue WHERE environment=$1 AND tenant=$2 AND deployment=$3 AND pool=$4";
        await using var gate = QueueSql(tx, control ? Revision + " FOR UPDATE" : Revision + " FOR SHARE", env, tenant, this.schema.Sql, queue.Pool);
        if (await gate.ExecuteScalarAsync(token) is not int revision) return null;
        if (read) return await this.QueueResultAsync(tx, queue, query, null, token);
        if (!ValidText(actor, 256) || !ValidText(query.Reason, 512) ||
            !Guid.TryParseExact(query.RequestId, "D", out var key) || key == Guid.Empty || query.Revision is null)
            throw new ArgumentException("Reason, revision and request ID required.", nameof(query));

        var binding = JsonSerializer.Serialize(query with { Confirmation = null }, OperationsHttpJson.Default.QueueCommandV1);
        var preview = query.Confirmation is null;
        var fresh = false;
        if (preview)
        {
            await using var create = QueueSql(tx, $"""
                INSERT INTO {this.schema}.operator_batch(environment,actor,request,binding) VALUES ($1,$2,$3,$4)
                ON CONFLICT DO NOTHING
                """, env, actor, key, binding);
            fresh = await create.ExecuteNonQueryAsync(token) == 1;
        }

        await using var find = QueueSql(tx, $"""
            SELECT id,complete,expires>clock_timestamp() FROM {this.schema}.operator_batch
            WHERE environment=$1 AND actor=$2 AND request=$3 AND binding=$4 FOR UPDATE
            """, env, actor, key, binding);
        Guid batch;
        bool complete;
        await using (var row = await find.ExecuteReaderAsync(token))
        {
            if (!await row.ReadAsync(token)) throw new ArgumentException("Unknown selection.", nameof(query));
            batch = row.GetGuid(0);
            complete = row.GetBoolean(1);
            if ((!preview && query.Confirmation != batch.ToString("D")) || (!complete && (!row.GetBoolean(2) || query.Revision != revision)))
                throw new ArgumentException("Expired or stale selection.", nameof(query));
        }

        if (fresh && !control)
        {
            await using var freeze = QueueSql(tx, $"""
                INSERT INTO {this.schema}.operator_member(batch,work,scope,revision,kind)
                SELECT $1,i.work_id,i.scope,i.revision,coalesce(i.outcome_kind,0)
                FROM bifrost_allocation.intent i
                WHERE i.tenant=$2 AND i.pool=$3 AND i.work_id IS NOT NULL AND i.pruned_at IS NULL
                  AND ($4='' OR i.scope=$4) AND ($5='' OR i.work_id::text=$5)
                  AND (CASE WHEN $6 THEN i.outcome_kind IS NULL AND i.lease_id IS NULL
                       ELSE i.outcome_kind IN (2,4) AND NOT EXISTS (SELECT FROM {this.schema}.operator_resolution r
                         WHERE r.environment=$7 AND r.work=i.work_id AND r.revision=i.revision) END)
                LIMIT 10001
                """, batch, tenant, queue.Pool, query.Scope ?? "", query.WorkId ?? "", query.Action is "Purge" or "Remove", env);
            if (await freeze.ExecuteNonQueryAsync(token) > 10000)
                throw new ArgumentException("Narrow the selection to 10,000 jobs.", nameof(query));
        }

        if (!preview && !complete)
        {
            if (control)
            {
                await using var change = QueueSql(tx, """
                    UPDATE bifrost_allocation.operator_queue SET revision=revision+1,
                        paused=CASE $2 WHEN 'Pause' THEN true WHEN 'Resume' THEN false ELSE paused END,
                        label=coalesce(nullif($3,''),label) WHERE environment=$1
                    """, env, query.Action, query.Label ?? "");
                await ExecuteChangeAsync(token, change);
            }
            else
            {
                await this.ApplyMembersAsync(tx, queue, actor, query, batch, reruns, token);
            }

            await using var finish = QueueSql(tx, $"""
                UPDATE {this.schema}.operator_batch SET complete=true WHERE id=$1 AND
                    NOT EXISTS (SELECT FROM {this.schema}.operator_member WHERE batch=$1 AND result IS NULL)
                """, batch);
            await finish.ExecuteNonQueryAsync(token);
        }

        var result = await this.QueueResultAsync(tx, queue, query, batch, token);
        await FencedCommit.CommitOnceAsync(tx, token);
        return result;

        static async ValueTask ExecuteChangeAsync(CancellationToken token, NpgsqlCommand change)
        {
            try
            {
                await change.ExecuteNonQueryAsync(token);
            }
            catch (PostgresException error) when (error.SqlState == PostgresErrorCodes.UniqueViolation)
            {
                throw new ArgumentException("Name already in use.", nameof(query), error);
            }
        }
    }
}
