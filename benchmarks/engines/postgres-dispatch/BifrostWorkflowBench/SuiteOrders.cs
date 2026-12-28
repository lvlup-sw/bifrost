using System.Text.Json;
using System.Text.Json.Serialization;

using Bifrost.Postgres;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;

using Npgsql;

using Bifrost.Contracts;
using Bifrost.Durable.Workflow;
using Bifrost.Durable.Workflow.Supervisor;
using Bifrost.Execution;
using Bifrost.Services;
using Bifrost.Services.Routes;

using PostgresDispatchBench;

// Benchmark graphs intentionally use simplified non-review terminal edges.
#pragma warning disable BF113

namespace BifrostWorkflowBench;

/// <summary>The message that a finished run leaves for the application.</summary>
public sealed record OrderProcessed(Guid EmissionId, string Scope, int Order, int Amount) : IWorkflowTerminalMessage;

[Bifrost.Services.Service("bench-orders")]
[IncludesWorkflow<OrderFlow>]
internal static partial class OrderService
{
    public static Pool Work { get; } = new(SuiteHost.PoolKey);

    public static MessageContract<OrderProcessed> Processed { get; } = new("bench.order-processed.v1", 1);

    public static Job<StepInput, int> Process { get; } = new("process", 1) { InputSchema = SuiteHost.InputSchema, ResultSchema = SuiteHost.NumberSchema, Pool = Work, HandlerKey = "bench.process", Recovery = JobRecovery.Idempotent };

    [Binding("bench.order-processed")]
    internal static OrderProcessed Message(RunState state, CompletionReceipt receipt) => new(receipt.EmissionId, receipt.Scope, state.Run, state.Value);
}

[Workflow("order", 1, "bench.run.v1")]
internal sealed class OrderFlow : Workflow<RunState>
{
    public override WorkflowPlan<RunState> Flow =>
    [
        Dispatch("process", OrderService.Process, static s => new StepInput(s.Run, s.Value), static s => s.Deadline, static (s, r) => s with { Value = r }),
        Emit("processed", OrderService.Processed, OrderService.Message),
    ];
}

[JsonSourceGenerationOptions(PropertyNamingPolicy = JsonKnownNamingPolicy.CamelCase)]
[JsonSerializable(typeof(StepInput))]
[JsonSerializable(typeof(RunState))]
[JsonSerializable(typeof(OrderProcessed))]
[JsonSerializable(typeof(CompletionReceipt))]
[JsonSerializable(typeof(DateTimeOffset))]
[JsonSerializable(typeof(int))]
internal sealed partial class OrderJson : JsonSerializerContext;

/// <summary>
/// One transaction inserts an order and starts its run. The commit that ends the run also stores the message of the run, and
/// the engine then relays the message to the outbox table of the application. Subclasses put a transport between the two.
/// The tables have no column for an identity of the engine, so a run and its rows share the index of the run.
/// </summary>
internal class OrderWork : SuiteWork
{
    /// <summary>The indexes of the runs that are not measured start here, because the warm-up and the cell share the tables.</summary>
    private const int FirstWarm = 1_000_000;

    private static readonly SuiteService Shared = new(
        OrderService.CompiledService, OrderJson.Default.Options, new OrderServiceContinuationBindings(OrderJson.Default.Options).Activate);

    private Dictionary<int, long> _writtenNs = [];

    public override SuiteService Service => Shared;

    public override string AlsoFinished =>
        $"EXISTS (SELECT FROM bench_outbox WHERE order_id = split_part(scope, '-', 2)::int + CASE WHEN scope LIKE '{SuiteDriver.Warm}%' THEN {FirstWarm} ELSE 0 END)";

    public override async Task<IHostBuilder> ComposeAsync(SuiteHost host, IHostBuilder builder)
    {
        await host.ExecuteAsync(SuiteOutbox.Tables);
        return await ComposeMessagesAsync(host, builder);
    }

    /// <summary>The step is not the last handler of its run. The writer of the outbox row is.</summary>
    public override void Bind(SuiteHost host, DurableWorkerHandlerBuilder worker) =>
        host.Step(worker, OrderService.Jobs.ProcessV1, "process", static input => SuiteOutbox.Amount(input.Run));

    public override Task StartAsync(SuiteHost host, string scope, int run, DateTimeOffset due) =>
        StartAsync(host, scope, scope.StartsWith(SuiteDriver.Warm, StringComparison.Ordinal) ? FirstWarm + run : run, commit: true);

    public override IEnumerable<WantRun> Want(int run) => [new(string.Empty, "order", "Succeeded", SuiteOutbox.Amount(run), "start process end", "process")];

    /// <summary>The receipts of the engine link each run with its message, and the message has the order of the outbox row.</summary>
    public override async Task<Action<SuiteRow>> CensusAsync(SuiteHost host, IReadOnlyList<StoredRun> runs)
    {
        (int Run, int Amount)[] orders = [.. Runs(host.Cell.Load).Select(run => (run, SuiteOutbox.Amount(run)))];
        SuiteCensus.Same("orders", orders, await host.ReadAsync($"SELECT order_id, amount FROM bench_order WHERE order_id < {FirstWarm}", Order));
        SuiteCensus.Same("outbox rows", orders, await host.ReadAsync($"SELECT order_id, amount FROM bench_outbox WHERE order_id < {FirstWarm}", Order));
        SuiteCensus.Same("relayed messages", orders.Select(order => ($"{SuiteDriver.Run}{order.Run}", order.Run, order.Amount)), await host.ReadAsync(
            $"""
            SELECT scope, (m.message->>'order')::int, (m.message->>'amount')::int
            FROM bifrost_server.workflow_emission_receipt CROSS JOIN LATERAL (SELECT (payload->>'payload')::jsonb AS message) m
            WHERE relay_state = 1 AND scope LIKE '{SuiteDriver.Run}%'
            """,
            row => (row.GetString(0), row.GetInt32(1), row.GetInt32(2))));
        _writtenNs = (await host.ReadAsync($"SELECT order_id, {SuiteHost.Ns("written_at")} FROM bench_outbox WHERE order_id < {FirstWarm}",
            row => (Run: row.GetInt32(0), WrittenNs: row.GetInt64(1)))).ToDictionary(row => row.Run, row => row.WrittenNs);
        return static _ => { };
    }

    public override void Measure(SuiteHost host, SuiteRow row, IReadOnlyCollection<RunTimes> runs) => SuiteOutbox.Set(row, host.Cell.Load, runs, _writtenNs);

    /// <summary>A start that rolls back must leave neither the order nor the run.</summary>
    public override async Task<string> ProbeAsync(SuiteHost host)
    {
        await StartAsync(host, "rollback-0", -1, commit: false);
        SuiteCensus.Equal("rows of a start that rolled back", 0, await host.CountAsync("""
            SELECT (SELECT count(*) FROM bench_order WHERE order_id = -1) + (SELECT count(*) FROM bifrost_server.workflow_run WHERE scope = 'rollback-0')
            """));
        return ", and a start that rolled back left no order and no run";
    }

    /// <summary>Adds the transport of the messages. This one writes the outbox row in the transaction that settles the message.</summary>
    protected virtual Task<IHostBuilder> ComposeMessagesAsync(SuiteHost host, IHostBuilder builder) => Task.FromResult(builder.ConfigureServices(services =>
    {
        services.AddSingleton<ITerminalOutboxEmitter>(new TransactionalEmitter(
            new Uri("postgresql://bench/bench_outbox"),
            async (transaction, message, _, cancellationToken) =>
            {
                await WriteOutboxAsync(transaction, (OrderProcessed)message, cancellationToken);
                host.Cell.Load.RunReturned(((OrderProcessed)message).Order);
            }));
        AddMessage(services);
        host.AddEngine(services, bifrost => bifrost.UsePostgres(host.Pool, SuiteHost.Schemas));
    }));

    protected static void AddMessage(IServiceCollection services) =>
        services.AddWorkflowTerminalMessage(OrderService.Processed.Schema, OrderService.Processed.Version, SuiteHost.Digest, OrderJson.Default.OrderProcessed);

    /// <summary>Writes the outbox row of one message. A second row for the same message fails.</summary>
    internal static async Task WriteOutboxAsync(NpgsqlTransaction transaction, OrderProcessed message, CancellationToken cancellationToken)
    {
        await using var insert = new NpgsqlCommand(SuiteOutbox.InsertOutbox, transaction.Connection, transaction)
        {
            Parameters = { new() { Value = message.Order }, new() { Value = message.Amount } },
        };
        await insert.ExecuteNonQueryAsync(cancellationToken);
    }

    private static (int Order, int Amount) Order(NpgsqlDataReader row) => (row.GetInt32(0), row.GetInt32(1));

    private static Task<bool> StartAsync(SuiteHost host, string scope, int run, bool commit) => host.Clients.CallAsync(async () =>
    {
        await using var connectionScope = await WorkflowConnectionScope.OpenAsync(host.Pool);
        var connection = connectionScope.Connection;
        await using NpgsqlTransaction transaction = await connection.BeginTransactionAsync();
        await using (var insert = new NpgsqlCommand(SuiteOutbox.InsertOrder, connection, transaction)
        {
            Parameters = { new() { Value = run }, new() { Value = SuiteOutbox.Amount(run) } },
        })
        {
            await insert.ExecuteNonQueryAsync();
        }

        var lease = host.RentClientScope();
        try
        {
            (WorkflowStartResult result, CallerTransactionCommit started) = await lease.DurableClient
                .StartWorkflowAsync(OrderService.Workflows.OrderV1, new RunState(run, host.Deadline, 0), scope, transaction);
            if (result is WorkflowStartResult.Rejected rejected)
            {
                throw new InvalidOperationException($"The start of {scope} was rejected: {rejected.Reason}.");
            }

            if (commit)
            {
                await FencedCommit.CommitOnceAsync(transaction);
                await started.AfterCommitAsync();
            }
            else
            {
                await transaction.RollbackAsync();
            }

            return commit;
        }
        finally
        {
            host.ReturnClientScope(lease);
        }
    });

    /// <summary>An emitter that writes only in the transaction of the relay, so nothing is left to flush.</summary>
    protected sealed class TransactionalEmitter(Uri destination, Func<NpgsqlTransaction, IWorkflowTerminalMessage, ReadOnlyMemory<byte>, CancellationToken, Task> stage) : ITerminalOutboxEmitter, IOutboxFlushHandle
    {
        public Uri ValidateRoute(Type messageType, string schema) => destination;

        public Task ConfigureTransportAsync(CancellationToken cancellationToken = default) => Task.CompletedTask;

        public Task StageInContextAsync(WorkflowTransactionContext context, IWorkflowTerminalMessage message, Uri expectedDestination,
            ReadOnlyMemory<byte> expectedBodyUtf8, CancellationToken cancellationToken = default) => stage(context.Transaction, message, expectedBodyUtf8, cancellationToken);

        public async Task<IOutboxFlushHandle> StageInTransactionAsync(NpgsqlTransaction transaction, IWorkflowTerminalMessage message, Uri expectedDestination,
            ReadOnlyMemory<byte> expectedBodyUtf8, Func<ValueTask>? observeEnvelopeStaged = null, CancellationToken cancellationToken = default)
        {
            await stage(transaction, message, expectedBodyUtf8, cancellationToken);
            await (observeEnvelopeStaged?.Invoke() ?? ValueTask.CompletedTask);
            return this;
        }

        public Task FlushAsync(CancellationToken cancellationToken = default) => Task.CompletedTask;
    }
}

#pragma warning restore BF113
