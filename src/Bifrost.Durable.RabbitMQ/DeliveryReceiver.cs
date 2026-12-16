using Npgsql;

namespace Bifrost.Durable.RabbitMQ;

/// <summary>Commits a receiver effect and its optional deduplication receipt before the caller acknowledges the broker.</summary>
public sealed class DeliveryReceiver
{
    private readonly NpgsqlDataSource source;
    private readonly string tenant;
    private readonly bool deduplicate;

    /// <summary>Configures one trusted tenant and one receiver database.</summary>
    public DeliveryReceiver(NpgsqlDataSource source, string tenant, bool deduplicate)
    {
        ArgumentNullException.ThrowIfNull(source);
        ArgumentException.ThrowIfNullOrWhiteSpace(tenant);
        this.source = source;
        this.tenant = tenant;
        this.deduplicate = deduplicate;
    }

    /// <summary>Runs an effect in the inbox transaction. Returns false for an already applied deduplicated delivery.</summary>
    public async Task<bool> ApplyAsync(ProducerDelivery delivery, Func<NpgsqlTransaction, Task> apply, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(delivery);
        ArgumentNullException.ThrowIfNull(apply);
        ArgumentOutOfRangeException.ThrowIfEqual(delivery.DeliveryId, Guid.Empty);
        if (delivery.Tenant != this.tenant)
        {
            throw new UnauthorizedAccessException("Delivery belongs to another tenant.");
        }

        await using var connection = await this.source.OpenConnectionAsync(cancellationToken);
        await using var transaction = await connection.BeginTransactionAsync(cancellationToken);
        if (this.deduplicate)
        {
            await using var insert = new NpgsqlCommand("""
                INSERT INTO bifrost_producer.inbox(tenant, delivery_id) VALUES ($1, $2) ON CONFLICT DO NOTHING
                """, connection, transaction);
            insert.Parameters.AddWithValue(this.tenant);
            insert.Parameters.AddWithValue(delivery.DeliveryId);
            if (await insert.ExecuteNonQueryAsync(cancellationToken) == 0)
            {
                return false;
            }
        }

        await apply(transaction);
        await transaction.CommitAsync(cancellationToken);
        return true;
    }
}
