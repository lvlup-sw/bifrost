using System.Text.Json;

using Bifrost.Concurrency;
using Bifrost.Postgres;
using Bifrost.Transport;
using Npgsql;

namespace Bifrost.Durable.Workflow.Recovery;

/// <summary>Single-generation authority to settle one recovery batch for a trusted partition.</summary>
public sealed record RecoveryLease(string Tenant, string Partition, string Revision, long Generation,
    Guid Token, DateTimeOffset ExpiresAt);

/// <summary>Fences a control batch and limits consecutive abandoned attempts of the same revision.</summary>
/// <remarks>Use a stable partition name and immutable revision. All effects must enlist in the settlement transaction.</remarks>
public sealed class RecoveryPartition
{
    private readonly NpgsqlDataSource source;
    private readonly string tenant;
    private readonly string partition;

    /// <summary>Creates a control partition on a trusted workload store.</summary>
    public RecoveryPartition(NpgsqlDataSource source, string tenant, string partition)
    {
        ArgumentNullException.ThrowIfNull(source);
        ArgumentException.ThrowIfNullOrWhiteSpace(tenant);
        ArgumentException.ThrowIfNullOrWhiteSpace(partition);
        this.source = source;
        this.tenant = tenant;
        this.partition = partition;
    }

    /// <summary>Creates the control and recovery attempt journals before starting workers.</summary>
    public async Task InstallAsync(CancellationToken cancellationToken = default)
    {
        await using var install = this.source.CreateCommand("""
            SELECT pg_advisory_xact_lock(581002);
            CREATE SCHEMA IF NOT EXISTS bifrost_partition;
            CREATE TABLE IF NOT EXISTS bifrost_partition.owner(
                tenant text NOT NULL, partition text NOT NULL, generation bigint NOT NULL DEFAULT 0,
                revision text, token uuid, expires_at timestamptz, PRIMARY KEY(tenant, partition));
            CREATE TABLE IF NOT EXISTS bifrost_partition.revision(
                tenant text NOT NULL, partition text NOT NULL, revision text NOT NULL,
                attempts integer NOT NULL, ceiling integer NOT NULL, last_attempt timestamptz NOT NULL,
                PRIMARY KEY(tenant, partition, revision));
            CREATE TABLE IF NOT EXISTS bifrost_partition.definition(
                tenant text NOT NULL, partition text NOT NULL, revision text NOT NULL, compiled jsonb NOT NULL,
                PRIMARY KEY(tenant, partition));
            CREATE TABLE IF NOT EXISTS bifrost_partition.release(
                tenant text NOT NULL, partition text NOT NULL, revision text NOT NULL, generation bigint NOT NULL,
                actor text NOT NULL, reason text NOT NULL, released_at timestamptz NOT NULL DEFAULT clock_timestamp(),
                PRIMARY KEY(tenant, partition, generation));
            """);
        await install.ExecuteNonQueryAsync(cancellationToken);
    }

    /// <summary>Reserves a durable attempt before starting fallible work. Returns null when busy or quarantined.</summary>
    public async Task<RecoveryLease?> AcquireAsync(string revision, TimeSpan duration, int maxAttempts,
        CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(revision);
        ArgumentOutOfRangeException.ThrowIfLessThan(duration, TimeSpan.FromMilliseconds(1));
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(maxAttempts);
        await using var connectionScope = await WorkflowConnectionScope.OpenAsync(this.source, cancellationToken);
        await using var tx = await connectionScope.Connection.BeginTransactionAsync(cancellationToken);
        await using var ensure = this.Command(tx, """
            INSERT INTO bifrost_partition.owner(tenant, partition) VALUES ($1, $2) ON CONFLICT DO NOTHING
            """);
        await ensure.ExecuteNonQueryAsync(cancellationToken);
        var id = Guid.NewGuid();
        await using var take = this.Command(tx, """
            UPDATE bifrost_partition.owner SET generation=generation+1, token=$3, expires_at=clock_timestamp()+$4, revision=$5
            WHERE tenant=$1 AND partition=$2 AND (token IS NULL OR expires_at <= clock_timestamp())
            RETURNING generation, expires_at
            """);
        PgParamBuilder.For(take.Parameters)
            .Uuid(id)
            .Interval(duration)
            .Text(revision);
        RecoveryLease lease;
        await using (var row = await take.ExecuteReaderAsync(cancellationToken))
        {
            if (!await row.ReadAsync(cancellationToken))
            {
                return null;
            }

            lease = new(this.tenant, this.partition, revision, row.GetInt64(0), id, row.GetDateTime(1));
        }

        await using var budget = this.Command(tx, """
            INSERT INTO bifrost_partition.revision AS r(tenant, partition, revision, attempts, ceiling, last_attempt)
            VALUES ($1,$2,$3,1,$4,clock_timestamp())
            ON CONFLICT (tenant,partition,revision) DO UPDATE
            SET attempts=r.attempts+1, last_attempt=clock_timestamp()
            WHERE r.attempts < r.ceiling AND r.ceiling=$4
            """);
        PgParamBuilder.For(budget.Parameters)
            .Text(revision)
            .Int(maxAttempts);
        if (await budget.ExecuteNonQueryAsync(cancellationToken) != 1)
        {
            return null;
        }

        await FencedCommit.CommitOnceAsync(tx, cancellationToken);
        return lease;
    }

    /// <summary>Returns true once the revision has exhausted its attempts and no live owner remains.</summary>
    public async Task<bool> IsQuarantinedAsync(string revision, CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(revision);
        await using var query = this.source.CreateCommand("""
            SELECT r.attempts >= r.ceiling AND (o.revision IS DISTINCT FROM r.revision OR o.token IS NULL OR o.expires_at <= clock_timestamp())
            FROM bifrost_partition.revision r JOIN bifrost_partition.owner o USING (tenant,partition)
            WHERE tenant=$1 AND partition=$2 AND r.revision=$3
            """);
        PgParamBuilder.For(query.Parameters)
            .Text(this.tenant)
            .Text(this.partition)
            .Text(revision);
        return await query.ExecuteScalarAsync(cancellationToken) is true;
    }

    /// <summary>Waits for the previous owner to expire or finish. Returns null on quarantine.</summary>
    /// <remarks>Use the same budget on every replica and a cancellation deadline for the wait.</remarks>
    public async Task<RecoveryLease?> WaitForLeaseAsync(string revision, TimeSpan duration, int maxAttempts,
        CancellationToken cancellationToken)
    {
        while (true)
        {
            var lease = await this.AcquireAsync(revision, duration, maxAttempts, cancellationToken);
            if (lease is not null || await this.IsQuarantinedAsync(revision, cancellationToken))
            {
                return lease;
            }

            await RetryTiming.WaitAsync(50, 151, cancellationToken);
        }
    }

    /// <summary>Reopens an exhausted revision once, with a trusted operator identity and the last failed lease.</summary>
    public async Task<bool> ReleaseQuarantineAsync(RecoveryLease failed, string actor, string reason,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(failed);
        ArgumentException.ThrowIfNullOrWhiteSpace(actor);
        ArgumentException.ThrowIfNullOrWhiteSpace(reason);
        if (failed.Tenant != this.tenant || failed.Partition != this.partition)
        {
            return false;
        }

        await using var sql = this.source.CreateCommand("""
            WITH locked AS (
                SELECT * FROM bifrost_partition.owner WHERE tenant=$1 AND partition=$2 AND revision=$3
                    AND generation=$4 AND token=$5 AND expires_at <= clock_timestamp() FOR UPDATE
            ), cleared AS (
                DELETE FROM bifrost_partition.revision r USING locked o
                WHERE r.tenant=o.tenant AND r.partition=o.partition AND r.revision=o.revision AND r.attempts>=r.ceiling
                RETURNING r.tenant,r.partition,r.revision
            )
            INSERT INTO bifrost_partition.release(tenant,partition,revision,generation,actor,reason)
            SELECT tenant,partition,revision,$4,$6,$7 FROM cleared
            """);
        PgParamBuilder.For(sql.Parameters)
            .Text(this.tenant)
            .Text(this.partition)
            .Text(failed.Revision)
            .BigInt(failed.Generation)
            .Uuid(failed.Token)
            .Text(actor)
            .Text(reason);
        return await sql.ExecuteNonQueryAsync(cancellationToken) == 1;
    }

    /// <summary>Compiles an immutable revision outside the transaction and promotes it only under a live fence.</summary>
    /// <remarks>Run the compiler in the isolated loader. Exceptions leave the previous deployment intact.</remarks>
    public async Task<bool> LoadDefinitionAsync(RecoveryLease lease, Func<string, CancellationToken, Task<JsonElement>> compile,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(lease);
        ArgumentNullException.ThrowIfNull(compile);
        if (lease.Tenant != this.tenant || lease.Partition != this.partition)
        {
            return false;
        }

        var body = await compile(lease.Revision, cancellationToken);
        if (body.ValueKind != JsonValueKind.Object)
        {
            throw new JsonException("Expected a compiled definition.");
        }

        return await this.SettleCoreAsync(lease, (Owner: this, Revision: lease.Revision, Body: body), static async (state, tx, ct) =>
        {
            await using var write = state.Owner.Command(tx, """
                INSERT INTO bifrost_partition.definition(tenant,partition,revision,compiled) VALUES ($1,$2,$3,$4::jsonb)
                ON CONFLICT(tenant,partition) DO UPDATE SET revision=excluded.revision,compiled=excluded.compiled
                """);
            PgParamBuilder.For(write.Parameters)
                .Text(state.Revision)
                .Text(state.Body.GetRawText());
            await write.ExecuteNonQueryAsync(ct);
        }, cancellationToken);
    }

    /// <summary>Reads the last successfully promoted definition during rollout or quarantine.</summary>
    public async Task<JsonElement?> ReadDefinitionAsync(CancellationToken cancellationToken = default)
    {
        await using var read = this.source.CreateCommand("""
            SELECT compiled::text FROM bifrost_partition.definition WHERE tenant=$1 AND partition=$2
            """);
        PgParamBuilder.For(read.Parameters)
            .Text(this.tenant)
            .Text(this.partition);
        return await read.ExecuteScalarAsync(cancellationToken) is string body ? JsonSerializer.Deserialize<JsonElement>(body) : null;
    }

    /// <summary>Commits the decisions and releases the lease together. Stale writes are rolled back.</summary>
    public async Task<bool> SettleAsync(RecoveryLease lease, Func<NpgsqlTransaction, CancellationToken, Task> decide,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(lease);
        ArgumentNullException.ThrowIfNull(decide);
        return await this.SettleCoreAsync(lease, decide, static (callback, tx, token) => callback(tx, token), cancellationToken);
    }

    private async Task<bool> SettleCoreAsync<TState>(RecoveryLease lease, TState state,
        Func<TState, NpgsqlTransaction, CancellationToken, Task> decide, CancellationToken cancellationToken)
    {
        if (lease.Tenant != this.tenant || lease.Partition != this.partition)
        {
            return false;
        }

        await using var connectionScope = await WorkflowConnectionScope.OpenAsync(this.source, cancellationToken);
        await using var tx = await connectionScope.Connection.BeginTransactionAsync(cancellationToken);
        const string fence = """
            WHERE tenant=$1 AND partition=$2 AND generation=$3 AND token=$4 AND revision=$5 AND expires_at > clock_timestamp()
            """;
        await using var check = this.Command(tx, "SELECT 1 FROM bifrost_partition.owner " + fence + " FOR UPDATE");
        PgParamBuilder.For(check.Parameters)
            .BigInt(lease.Generation)
            .Uuid(lease.Token)
            .Text(lease.Revision);
        if (await check.ExecuteScalarAsync(cancellationToken) is null)
        {
            return false;
        }

        await decide(state, tx, cancellationToken);
        await using var finish = this.Command(tx, "UPDATE bifrost_partition.owner SET token=NULL, expires_at=NULL " + fence);
        PgParamBuilder.For(finish.Parameters)
            .BigInt(lease.Generation)
            .Uuid(lease.Token)
            .Text(lease.Revision);
        if (await finish.ExecuteNonQueryAsync(cancellationToken) != 1)
        {
            return false;
        }

        await using var reset = this.Command(tx, """
            DELETE FROM bifrost_partition.revision WHERE tenant=$1 AND partition=$2 AND revision=$3
            """);
        PgParamBuilder.For(reset.Parameters).Text(lease.Revision);
        await reset.ExecuteNonQueryAsync(cancellationToken);
        await FencedCommit.CommitOnceAsync(tx, cancellationToken);
        return true;
    }

    private NpgsqlCommand Command(NpgsqlTransaction tx, string sql)
    {
        using var setup = ResourceAcquisition.Own(new NpgsqlCommand(sql, tx.Connection, tx));
        var command = setup.Value;
        PgParamBuilder.For(command.Parameters)
            .Text(this.tenant)
            .Text(this.partition);
        return setup.Transfer();
    }
}
