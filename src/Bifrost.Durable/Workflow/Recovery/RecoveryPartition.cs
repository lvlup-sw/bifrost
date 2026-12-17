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
        await using var db = await this.source.OpenConnectionAsync(cancellationToken);
        await using var tx = await db.BeginTransactionAsync(cancellationToken);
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
        take.Parameters.AddWithValue(id);
        take.Parameters.AddWithValue(duration);
        take.Parameters.AddWithValue(revision);
        RecoveryLease lease;
        await using (var row = await take.ExecuteReaderAsync(cancellationToken))
        {
            if (!await row.ReadAsync(cancellationToken)) return null;
            lease = new(this.tenant, this.partition, revision, row.GetInt64(0), id, row.GetDateTime(1));
        }

        await using var budget = this.Command(tx, """
            INSERT INTO bifrost_partition.revision AS r(tenant, partition, revision, attempts, ceiling, last_attempt)
            VALUES ($1,$2,$3,1,$4,clock_timestamp())
            ON CONFLICT (tenant,partition,revision) DO UPDATE
            SET attempts=r.attempts+1, last_attempt=clock_timestamp()
            WHERE r.attempts < r.ceiling AND r.ceiling=$4
            """);
        budget.Parameters.AddWithValue(revision);
        budget.Parameters.AddWithValue(maxAttempts);
        if (await budget.ExecuteNonQueryAsync(cancellationToken) != 1) return null;
        await tx.CommitAsync(cancellationToken);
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
        query.Parameters.AddWithValue(this.tenant);
        query.Parameters.AddWithValue(this.partition);
        query.Parameters.AddWithValue(revision);
        return await query.ExecuteScalarAsync(cancellationToken) is true;
    }

    /// <summary>Commits the decisions and releases the lease together. Stale writes are rolled back.</summary>
    public async Task<bool> SettleAsync(RecoveryLease lease, Func<NpgsqlTransaction, CancellationToken, Task> decide,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(lease);
        ArgumentNullException.ThrowIfNull(decide);
        if (lease.Tenant != this.tenant || lease.Partition != this.partition) return false;
        await using var db = await this.source.OpenConnectionAsync(cancellationToken);
        await using var tx = await db.BeginTransactionAsync(cancellationToken);
        const string fence = """
            WHERE tenant=$1 AND partition=$2 AND generation=$3 AND token=$4 AND revision=$5 AND expires_at > clock_timestamp()
            """;
        await using var check = this.Command(tx, "SELECT 1 FROM bifrost_partition.owner " + fence + " FOR UPDATE");
        check.Parameters.AddWithValue(lease.Generation);
        check.Parameters.AddWithValue(lease.Token);
        check.Parameters.AddWithValue(lease.Revision);
        if (await check.ExecuteScalarAsync(cancellationToken) is null) return false;
        await decide(tx, cancellationToken);
        await using var finish = this.Command(tx, "UPDATE bifrost_partition.owner SET token=NULL, expires_at=NULL " + fence);
        finish.Parameters.AddWithValue(lease.Generation);
        finish.Parameters.AddWithValue(lease.Token);
        finish.Parameters.AddWithValue(lease.Revision);
        if (await finish.ExecuteNonQueryAsync(cancellationToken) != 1) return false;
        await using var reset = this.Command(tx, """
            DELETE FROM bifrost_partition.revision WHERE tenant=$1 AND partition=$2 AND revision=$3
            """);
        reset.Parameters.AddWithValue(lease.Revision);
        await reset.ExecuteNonQueryAsync(cancellationToken);
        await tx.CommitAsync(cancellationToken);
        return true;
    }

    private NpgsqlCommand Command(NpgsqlTransaction tx, string sql)
    {
        var command = new NpgsqlCommand(sql, tx.Connection, tx);
        command.Parameters.AddWithValue(this.tenant);
        command.Parameters.AddWithValue(this.partition);
        return command;
    }
}
