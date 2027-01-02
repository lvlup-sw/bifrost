using Bifrost.Postgres;
using Npgsql;

namespace Bifrost.Durable.RabbitMQ;

/// <summary>Commits a receiver effect and its optional deduplication receipt before the caller acknowledges the broker.</summary>
public sealed class DeliveryReceiver
{
    internal const string InstallSql = """
            CREATE SCHEMA IF NOT EXISTS bifrost_producer;
            CREATE TABLE IF NOT EXISTS bifrost_producer.inbox (
                tenant text NOT NULL, delivery_id uuid NOT NULL, received_at timestamptz NOT NULL DEFAULT clock_timestamp(),
                PRIMARY KEY(tenant, delivery_id));
            CREATE TABLE IF NOT EXISTS bifrost_producer.receiver_checkpoint (
                tenant text NOT NULL, ordering_key text NOT NULL, position bigint NOT NULL DEFAULT 0,
                PRIMARY KEY(tenant, ordering_key));
            CREATE TABLE IF NOT EXISTS bifrost_producer.ordered_receipt (
                tenant text NOT NULL, delivery_id uuid NOT NULL, ordering_key text NOT NULL,
                position bigint NOT NULL, digest bytea NOT NULL,
                PRIMARY KEY(tenant, delivery_id), UNIQUE(tenant, ordering_key, position));
            """;

    private readonly NpgsqlDataSource source;
    private readonly string tenant;
    private readonly bool deduplicate;
    internal bool Deduplicates => this.deduplicate;

    /// <summary>Configures one trusted tenant and one receiver database.</summary>
    public DeliveryReceiver(NpgsqlDataSource source, string tenant, bool deduplicate)
    {
        ArgumentNullException.ThrowIfNull(source);
        ArgumentException.ThrowIfNullOrWhiteSpace(tenant);
        this.source = source;
        this.tenant = tenant;
        this.deduplicate = deduplicate;
    }

    /// <summary>Installs the receiver ledger on an independent PostgreSQL database.</summary>
    public async Task InstallAsync(CancellationToken cancellationToken = default)
    {
        await using var install = this.source.CreateCommand("SELECT pg_advisory_xact_lock(581001);" + InstallSql);
        await install.ExecuteNonQueryAsync(cancellationToken);
    }

    /// <summary>Runs an effect in the inbox transaction. Returns false for an already applied deduplicated delivery.</summary>
    /// <exception cref="DeliveryGapException">A predecessor is outstanding. Requeue the message without acknowledging it.</exception>
    public async Task<bool> ApplyAsync(ProducerDelivery delivery, Func<NpgsqlTransaction, Task> apply, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(delivery);
        ArgumentNullException.ThrowIfNull(apply);
        ArgumentOutOfRangeException.ThrowIfEqual(delivery.DeliveryId, Guid.Empty);
        if (delivery.Tenant != this.tenant)
        {
            throw new UnauthorizedAccessException("Delivery belongs to another tenant.");
        }

        if (delivery.PartitionSequence is not null)
        {
            if (!this.deduplicate) throw new InvalidOperationException("Ordered delivery requires a deduplicating receiver.");
            ArgumentOutOfRangeException.ThrowIfNegativeOrZero(delivery.PartitionSequence.Value);
        }

        await using var connectionScope = await WorkflowConnectionScope.OpenAsync(this.source, cancellationToken);
        var connection = connectionScope.Connection;
        await using var transaction = await connection.BeginTransactionAsync(cancellationToken);
        if (delivery.PartitionSequence is { } sequence &&
            !await StagePositionAsync(transaction, delivery, sequence, cancellationToken))
        {
            return false;
        }

        if (this.deduplicate)
        {
            await using var insert = new NpgsqlCommand("""
                INSERT INTO bifrost_producer.inbox(tenant, delivery_id) VALUES ($1, $2) ON CONFLICT DO NOTHING
                """, connection, transaction);
            PgParamBuilder.For(insert.Parameters)
                .Text(this.tenant)
                .Uuid(delivery.DeliveryId);
            if (await insert.ExecuteNonQueryAsync(cancellationToken) == 0)
            {
                if (delivery.PartitionSequence.HasValue) throw new InvalidOperationException("Delivery already applied without a position.");
                return false;
            }
        }

        await apply(transaction);
        await FencedCommit.CommitOnceAsync(transaction, cancellationToken);
        return true;
    }

    private static async Task<bool> StagePositionAsync(NpgsqlTransaction tx, ProducerDelivery delivery,
        long sequence, CancellationToken token)
    {
        await using var create = new NpgsqlCommand("""
            INSERT INTO bifrost_producer.receiver_checkpoint(tenant, ordering_key)
            VALUES ($1,$2) ON CONFLICT DO NOTHING
            """, tx.Connection, tx);
        PgParamBuilder.For(create.Parameters)
            .Text(delivery.Tenant)
            .Text(delivery.OrderingKey);
        await create.ExecuteNonQueryAsync(token);
        await using var read = new NpgsqlCommand("""
            SELECT position FROM bifrost_producer.receiver_checkpoint
            WHERE tenant=$1 AND ordering_key=$2 FOR UPDATE
            """, tx.Connection, tx);
        PgParamBuilder.For(read.Parameters)
            .Text(delivery.Tenant)
            .Text(delivery.OrderingKey);
        var last = (long)(await read.ExecuteScalarAsync(token))!;
        using var digestWriter = Bifrost.Buffers.PooledJsonWriterScope.RentDefaultEscaping();
        System.Text.Json.JsonSerializer.Serialize(digestWriter.Writer, delivery);
        var digest = Bifrost.Buffers.Utf8Sha256.Digest(digestWriter.WrittenSpan);
        if (sequence <= last)
        {
            await using var check = new NpgsqlCommand("""
                SELECT digest=$5 FROM bifrost_producer.ordered_receipt
                WHERE tenant=$1 AND delivery_id=$2 AND ordering_key=$3 AND position=$4
                """, tx.Connection, tx);
            PgParamBuilder.For(check.Parameters)
                .Text(delivery.Tenant)
                .Uuid(delivery.DeliveryId)
                .Text(delivery.OrderingKey)
                .BigInt(sequence)
                .Bytea(digest);
            if (await check.ExecuteScalarAsync(token) is true) return false;
            throw new InvalidOperationException("Ordered position already has a different receipt.");
        }

        if (sequence != last + 1) throw new DeliveryGapException();
        await using var stage = new NpgsqlCommand("""
            WITH moved AS (
                UPDATE bifrost_producer.receiver_checkpoint SET position=$4
                WHERE tenant=$1 AND ordering_key=$3 RETURNING position
            )
            INSERT INTO bifrost_producer.ordered_receipt(tenant, delivery_id, ordering_key, position, digest)
            SELECT $1, $2, $3, position, $5 FROM moved
            """, tx.Connection, tx);
        PgParamBuilder.For(stage.Parameters)
            .Text(delivery.Tenant)
            .Uuid(delivery.DeliveryId)
            .Text(delivery.OrderingKey)
            .BigInt(sequence)
            .Bytea(digest);
        await stage.ExecuteNonQueryAsync(token);
        return true;
    }
}

/// <summary>A strictly ordered delivery arrived before its predecessor committed at this receiver.</summary>
public sealed class DeliveryGapException() : InvalidOperationException("An earlier delivery is still pending.");
