using System.Security.Claims;

using Bifrost.Postgres;
using Npgsql;
using RabbitMQ.Client.Exceptions;

namespace Bifrost.Durable.RabbitMQ;

/// <summary>Claims the oldest outstanding delivery per ordering key in one trusted tenant store.</summary>
[Bifrost.Conventions.ProviderCapability(
    "ordered-delivery",
    RequiredMember = nameof(DispatchOneAsync),
    TestBinding = "Bifrost.Durable.Tests.ProducerTests")]
public sealed class DeliveryWorker
{
    private readonly NpgsqlDataSource source;
    private readonly string tenant;
    private readonly ConfirmedPublisher publisher;
    private readonly int maxAttempts;
    private readonly TimeSpan retryDelay;
    private readonly TimeSpan leaseDuration;

    /// <summary>Creates an independently driven worker with bounded attempts and reclaimable leases.</summary>
    public DeliveryWorker(NpgsqlDataSource source, string tenant, ConfirmedPublisher publisher, int maxAttempts,
        TimeSpan retryDelay, TimeSpan leaseDuration)
    {
        ArgumentNullException.ThrowIfNull(source);
        ArgumentException.ThrowIfNullOrWhiteSpace(tenant);
        ArgumentNullException.ThrowIfNull(publisher);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(maxAttempts);
        ArgumentOutOfRangeException.ThrowIfLessThan(retryDelay, TimeSpan.Zero);
        ArgumentOutOfRangeException.ThrowIfLessThanOrEqual(leaseDuration, TimeSpan.Zero);
        this.source = source;
        this.tenant = tenant;
        this.publisher = publisher;
        this.maxAttempts = maxAttempts;
        this.retryDelay = retryDelay;
        this.leaseDuration = leaseDuration;
    }

    /// <summary>Installs release history and optional receiver deduplication after the producer schema.</summary>
    public async Task InstallAsync(CancellationToken cancellationToken = default)
    {
        await using var command = this.source.CreateCommand("""
            SELECT pg_advisory_xact_lock(581001);
            ALTER TABLE bifrost_producer.delivery ADD COLUMN IF NOT EXISTS partition_sequence bigint;
            CREATE INDEX IF NOT EXISTS producer_delivered_retention
                ON bifrost_producer.delivery (tenant, eligible_at, sequence) WHERE state = 'delivered';
            CREATE TABLE IF NOT EXISTS bifrost_producer.release (
                id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY, tenant text NOT NULL, delivery_id uuid NOT NULL,
                actor text NOT NULL, reason text NOT NULL, attempts integer NOT NULL, released_at timestamptz NOT NULL DEFAULT clock_timestamp());
            """ + DeliveryReceiver.InstallSql);
        await command.ExecuteNonQueryAsync(cancellationToken);
    }

    /// <summary>Processes at most one eligible head. Returns false when no work was claimed.</summary>
    public async Task<bool> DispatchOneAsync(CancellationToken cancellationToken = default)
    {
        var lease = Guid.NewGuid();
        var message = await this.ClaimAsync(lease, cancellationToken);
        if (message is null)
        {
            return false;
        }

        var delivered = false;
        try
        {
            await this.publisher.SendAsync(message, cancellationToken);
            delivered = true;
        }
        catch (Exception error) when (error is RabbitMQClientException or IOException or TimeoutException or InvalidOperationException)
        {
            delivered = false;
        }

        await using var settle = this.source.CreateCommand("""
            UPDATE bifrost_producer.delivery SET
                state = CASE WHEN $3 THEN 'delivered' WHEN attempts >= $4 THEN 'quarantined' ELSE 'pending' END,
                eligible_at = clock_timestamp() + $5, lease_id = NULL, lease_until = NULL
            WHERE tenant = $1 AND lease_id = $2 AND state = 'inflight' AND delivery_id = $6
            """);
        PgParamBuilder.For(settle.Parameters)
            .Text(this.tenant)
            .Uuid(lease)
            .Bool(delivered)
            .Int(this.maxAttempts)
            .Interval(this.retryDelay)
            .Uuid(message.DeliveryId);
        await settle.ExecuteNonQueryAsync(cancellationToken);
        return true;
    }

    /// <summary>Removes at most one batch of confirmed payloads. Keeps command, inbox and operator evidence.</summary>
    /// <remarks>The retention interval starts after settlement plus the worker retry delay.</remarks>
    public async Task<int> PruneDeliveredAsync(TimeSpan retention, int batchSize, CancellationToken cancellationToken = default)
    {
        ArgumentOutOfRangeException.ThrowIfLessThan(retention, TimeSpan.Zero);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(batchSize);
        await using var command = this.source.CreateCommand("""
            WITH expired AS (
                SELECT sequence FROM bifrost_producer.delivery
                WHERE tenant = $1 AND state = 'delivered' AND eligible_at <= statement_timestamp() - $2
                ORDER BY eligible_at, sequence LIMIT $3 FOR UPDATE SKIP LOCKED
            )
            DELETE FROM bifrost_producer.delivery d USING expired
            WHERE d.sequence = expired.sequence AND d.tenant = $1 AND d.state = 'delivered'
            """);
        PgParamBuilder.For(command.Parameters)
            .Text(this.tenant)
            .Interval(retention)
            .Int(batchSize);
        return await command.ExecuteNonQueryAsync(cancellationToken);
    }

    /// <summary>Returns a quarantined head to the eligible set and records the actor and reason atomically.</summary>
    public async Task ReleaseAsync(ClaimsPrincipal actor, Guid deliveryId, string reason, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(actor);
        ArgumentException.ThrowIfNullOrWhiteSpace(reason);
        var identity = actor.Identity as ClaimsIdentity;
        if (identity?.IsAuthenticated != true || !identity.HasClaim("bifrost", "delivery.release") ||
            identity.FindFirst("tenant")?.Value != this.tenant || identity.FindFirst(ClaimTypes.NameIdentifier)?.Value is not { Length: > 0 } name)
        {
            throw new UnauthorizedAccessException("A tenant delivery release grant is required.");
        }

        await using var command = this.source.CreateCommand("""
            WITH held AS (
                SELECT tenant, delivery_id, attempts FROM bifrost_producer.delivery
                WHERE tenant = $1 AND delivery_id = $2 AND state = 'quarantined' FOR UPDATE
            ), released AS (
                UPDATE bifrost_producer.delivery d SET state = 'pending', attempts = 0, eligible_at = clock_timestamp()
                FROM held WHERE d.delivery_id = held.delivery_id RETURNING held.tenant, held.delivery_id, held.attempts
            )
            INSERT INTO bifrost_producer.release(tenant, delivery_id, attempts, actor, reason)
            SELECT tenant, delivery_id, attempts, $3, $4 FROM released
            """);
        PgParamBuilder.For(command.Parameters)
            .Text(this.tenant)
            .Uuid(deliveryId)
            .Text(name)
            .Text(reason);
        if (await command.ExecuteNonQueryAsync(cancellationToken) != 1)
        {
            throw new InvalidOperationException("No quarantined delivery was released.");
        }
    }

    private async Task<ProducerDelivery?> ClaimAsync(Guid lease, CancellationToken cancellationToken)
    {
        await using var command = this.source.CreateCommand("""
            WITH candidate AS (
                SELECT d.sequence FROM bifrost_producer.delivery d
                WHERE d.tenant = $1 AND ((d.state = 'pending' AND d.eligible_at <= now())
                    OR (d.state = 'inflight' AND d.lease_until <= now()))
                AND NOT EXISTS (
                    SELECT 1 FROM bifrost_producer.delivery older WHERE older.tenant = d.tenant
                    AND older.ordering_key = d.ordering_key AND older.sequence < d.sequence AND older.state <> 'delivered')
                ORDER BY d.sequence LIMIT 1 FOR UPDATE SKIP LOCKED
            )
            UPDATE bifrost_producer.delivery d SET
                state = CASE WHEN attempts >= $4 THEN 'quarantined' ELSE 'inflight' END,
                attempts = CASE WHEN attempts >= $4 THEN attempts ELSE attempts + 1 END,
                lease_id = CASE WHEN attempts < $4 THEN $2 END,
                lease_until = CASE WHEN attempts < $4 THEN clock_timestamp() + $3 END
            FROM candidate WHERE d.sequence = candidate.sequence
            RETURNING delivery_id, command_id, tenant, ordering_key, destination, origin, payload, occurrence, policy_revision, lease_id, partition_sequence
            """);
        PgParamBuilder.For(command.Parameters)
            .Text(this.tenant)
            .Uuid(lease)
            .Interval(this.leaseDuration)
            .Int(this.maxAttempts);
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        if (!await reader.ReadAsync(cancellationToken) || PgRowReader.Over(reader).IsNull(9))
        {
            return null;
        }

        return new ProducerDelivery(reader.GetGuid(0), reader.GetGuid(1), reader.GetString(2), reader.GetString(3),
            reader.GetString(4), reader.GetString(5), reader.GetString(6), PgRowReader.Over(reader).StringOrNull(7),
            PgRowReader.Over(reader).Int64OrNull(8))
        {
            PartitionSequence = PgRowReader.Over(reader).Int64OrNull(10),
        };
    }
}
