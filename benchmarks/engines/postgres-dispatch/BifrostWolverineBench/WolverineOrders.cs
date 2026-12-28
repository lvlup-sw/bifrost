using System.Text.Json;
using System.Text.Json.Serialization;

using Bifrost.Durable.Wolverine;
using Bifrost.Durable.Workflow;
using Bifrost.Execution;
using Bifrost.Services;

using BifrostWorkflowBench;

using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;

using Wolverine;
using Wolverine.Postgresql;

namespace BifrostWolverineBench;

/// <summary>Tells the load that the last handler of a run returned. Wolverine generates code for the handler, so its parameters are public.</summary>
public sealed class OrderReturn(Action<int> returned)
{
    public void Returned(int order) => returned(order);
}

/// <summary>Writes the outbox row in the transaction that records the message as handled.</summary>
public static class OrderProcessedHandler
{
    public static async Task Handle(OrderProcessed message, Envelope envelope, WorkflowTransactions transactions, OrderReturn last, CancellationToken cancellationToken)
    {
        await transactions.ExecuteAsync(ExecutionTransaction.Resume, message.EmissionId, envelope, async (context, token) =>
        {
            if (await WorkflowEmissionReceipt.ReadCurrentAsync(context, message.EmissionId, envelope.Body, token) is null)
            {
                throw new InvalidOperationException($"The message {message.EmissionId} has no receipt.");
            }

            await OrderWork.WriteOutboxAsync(context.Transaction, message, token);
            return true;
        }, cancellationToken);
        last.Returned(message.Order);
    }
}

/// <summary>
/// The messages go through the durable outbox, a PostgreSQL queue and the durable inbox of Wolverine. An idle queue listener polls at the
/// interval of the scheduled jobs, which is 5 s by default. It gets the poll of the profile, as the other engines with a queue do.
/// </summary>
internal sealed class WolverineOrders : OrderWork
{
    private const string Queue = "bench_orders";

    public override IEnumerable<(string Kind, string Count)> MoreOpenWork =>
    [
        ("envelope that is not sent", $"SELECT count(*) FROM {SuiteHost.Schemas.Messages}.wolverine_outgoing_envelopes"),
        ("envelope that is not handled", $"SELECT count(*) FROM {SuiteHost.Schemas.Messages}.wolverine_incoming_envelopes WHERE status <> 'Handled'"),
        ("dead envelope", $"SELECT count(*) FROM {SuiteHost.Schemas.Messages}.wolverine_dead_letters"),
    ];

    protected override Task<IHostBuilder> ComposeMessagesAsync(SuiteHost host, IHostBuilder builder) => Task.FromResult(builder.UseWolverine(options =>
    {
        options.Durability.Mode = DurabilityMode.Solo;
        options.Durability.ScheduledJobPollingTime = TimeSpan.FromMilliseconds(host.Cell.Load.ClientPollMs);
        options.Durability.MessageIdentity = MessageIdentity.IdAndDestination;
        options.UseSystemTextJsonForSerialization(json =>
        {
            json.PropertyNamingPolicy = JsonNamingPolicy.CamelCase;
            json.DefaultIgnoreCondition = JsonIgnoreCondition.Never;
        });
        host.AddEngine(options.Services, bifrost => bifrost.UsePostgres(options, host.Pool, SuiteHost.Schemas));
        AddMessage(options.Services);
        options.Services.AddSingleton(new OrderReturn(host.Cell.Load.RunReturned));
        options.AddBifrostWolverineMessaging();
        options.PublishMessage<OrderProcessed>().ToPostgresqlQueue(Queue).UseDurableOutbox();
        options.ListenToPostgresqlQueue(Queue).UseDurableInbox();
        options.Discovery.DisableConventionalDiscovery().IncludeType(typeof(OrderProcessedHandler));
    }));
}
