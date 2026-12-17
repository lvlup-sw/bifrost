using System.Security.Claims;
using System.Text.Json;
using Bifrost.Durable.EntityFrameworkCore;
using Bifrost.Durable.RabbitMQ;
using Microsoft.EntityFrameworkCore;
using Npgsql;
using Wolverine;

namespace Bifrost.Scenarios.GettingStarted;

internal static class OrderProducer
{
    internal sealed record Order(string CustomerKey);

    internal static async Task CreateAsync(ProducerDirectory producers, ClaimsPrincipal user, string authenticatedTenant,
        Guid commandId, Order order, Func<NpgsqlConnection, DbContext> openOrders, CancellationToken cancellationToken)
    {
        #region ef-producer
        var store = producers.Resolve(user);
        await store.ExecuteAsync(authenticatedTenant, commandId, async session =>
        {
            await using var orders = openOrders(session.Connection);
            await session.EnlistAsync(orders, cancellationToken);
            orders.Add(order);
            await orders.SaveChangesAsync(cancellationToken);
            await session.PublishAsync(orders, new ProducerEvent(
                "order-created", order.CustomerKey, "checkout", JsonSerializer.Serialize(order)), cancellationToken);
        }, cancellationToken);
        #endregion
    }

    internal static void Configure(WolverineOptions options, Uri brokerUri)
    {
        #region producer-rabbit
        options.UseProducerRabbitMq(brokerUri, ["order-created"]);
        #endregion
    }
}
