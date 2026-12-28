using System.Diagnostics;
using System.Text;
using System.Text.Json;

using Bifrost.Durable.EntityFrameworkCore;
using Bifrost.Durable.RabbitMQ;
using Bifrost.Durable.Workflow;
using Bifrost.Services;

using BifrostWorkflowBench;

using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;

using Npgsql;

using PostgresDispatchBench;

using RabbitMQ.Client;
using RabbitMQ.Client.Exceptions;

using Wolverine;
using Wolverine.Runtime;

namespace BifrostWolverineBench;

/// <summary>
/// The messages go through the producer outbox of Bifrost, a RabbitMQ queue and the deduplicating receiver of Bifrost. Bifrost
/// has no emitter for its producer outbox, so this arm has its own.
/// </summary>
internal sealed class RabbitOrders(SuiteSettings store) : OrderWork
{
    private const string Queue = "bench-orders";
    private const string User = "bench";
    private const string Loopback = "127.0.0.1";
    private const int Publishers = 8;

    private readonly string _engine = store.Text("container_engine");
    private string? _container;

    public override string Store => "rabbitmq+postgres";

    public override Func<Task<long>> OtherStoresCpuNs => () => SuiteContainer.CpuNsAsync(_engine, _container ?? throw new InvalidOperationException("RabbitMQ container is not running."));

    /// <summary>A publisher marks a message after the broker confirmed it, which can be later than the outbox row.</summary>
    public override IEnumerable<(string Kind, string Count)> MoreOpenWork => [("message without a confirm", "SELECT count(*) FROM bifrost_producer.delivery WHERE state <> 'delivered'")];

    public override async ValueTask DisposeAsync()
    {
        if (_container is { } container)
        {
            await ContainerAsync("rm", "-f", "-v", container);
        }
    }

    /// <summary>
    /// The broker uses the network of the host with free ports of the loopback address. The plugin for metrics is off, because it
    /// would listen on a fixed port of all addresses.
    /// </summary>
    protected override async Task<IHostBuilder> ComposeMessagesAsync(SuiteHost host, IHostBuilder builder)
    {
        int port;
        int epmdPort;
        int distPort;
        using (var l1 = new System.Net.Sockets.TcpListener(System.Net.IPAddress.Loopback, 0))
        using (var l2 = new System.Net.Sockets.TcpListener(System.Net.IPAddress.Loopback, 0))
        using (var l3 = new System.Net.Sockets.TcpListener(System.Net.IPAddress.Loopback, 0))
        {
            l1.Start();
            l2.Start();
            l3.Start();
            port = ((System.Net.IPEndPoint)l1.LocalEndpoint).Port;
            epmdPort = ((System.Net.IPEndPoint)l2.LocalEndpoint).Port;
            distPort = ((System.Net.IPEndPoint)l3.LocalEndpoint).Port;
        }

        string[] settings =
        [
            $"RABBITMQ_DEFAULT_USER={User}", $"RABBITMQ_DEFAULT_PASS={User}", "RABBITMQ_NODENAME=rabbit@localhost",
            $"RABBITMQ_NODE_IP_ADDRESS={Loopback}", $"RABBITMQ_NODE_PORT={port}",
            $"ERL_EPMD_ADDRESS={Loopback}", $"ERL_EPMD_PORT={epmdPort}", $"RABBITMQ_DIST_PORT={distPort}",
            "RABBITMQ_SERVER_ADDITIONAL_ERL_ARGS=-kernel inet_dist_use_interface {127,0,0,1}", "RABBITMQ_ENABLED_PLUGINS_FILE=/dev/null",
        ];
        string directory = Path.Combine(store.Text("data_dir"), $"rabbitmq-{Guid.NewGuid():N}");
        Directory.CreateDirectory(directory);
        int memoryGb = host.Cell.Profile.Int("contract.store_memory_gb");
        string storeCpus = store.Text("store_cpus");
        string[] baseArgs =
        [
            "run", "-d", $"--memory={memoryGb}g", $"--memory-swap={memoryGb}g", "--network=host", "--label", $"bifrost-bench={store.Text("session")}",
            "-v", $"{directory}:/var/lib/rabbitmq:Z",
        ];
        string[] tailArgs = [.. settings.SelectMany(setting => (string[])["-e", setting]), store.Text("images.rabbitmq")];
        try
        {
            _container = await ContainerAsync([.. baseArgs, $"--cpuset-cpus={storeCpus}", .. tailArgs]);
        }
        catch (InvalidOperationException)
        {
            int cpuCount = storeCpus.Split(',').Sum(static part =>
            {
                string[] bounds = part.Split('-');
                return bounds.Length == 2
                    ? int.Parse(bounds[1], System.Globalization.CultureInfo.InvariantCulture) - int.Parse(bounds[0], System.Globalization.CultureInfo.InvariantCulture) + 1
                    : 1;
            });
            _container = await ContainerAsync([.. baseArgs, $"--cpus={cpuCount}", .. tailArgs]);
        }

        var broker = new Uri($"amqp://{User}:{User}@{Loopback}:{port}");
        await DeclareQueueAsync(broker, host.Deadline);
        await new ProducerStore(SuiteHost.Tenant, host.Pool, typeof(DbContext)).InstallAsync();
        return builder.ConfigureServices(services =>
        {
            services.AddHostedService(_ => new Transport(host.Pool, broker, host.Cell.Load));
            services.AddSingleton<ITerminalOutboxEmitter>(new TransactionalEmitter(new Uri($"rabbitmq://queue/{Queue}"), StageAsync));
            AddMessage(services);
            host.AddEngine(services, bifrost => bifrost.UsePostgres(host.Pool, SuiteHost.Schemas));
        });
    }

    /// <summary>Stores one command and its one delivery. A second one for the same message fails the relay.</summary>
    private static async Task StageAsync(NpgsqlTransaction transaction, IWorkflowTerminalMessage message, ReadOnlyMemory<byte> body, CancellationToken cancellationToken)
    {
        await using var insert = new NpgsqlCommand("""
            WITH command AS (INSERT INTO bifrost_producer.command (tenant, command_id) VALUES ($1, $2) RETURNING tenant, command_id)
            INSERT INTO bifrost_producer.delivery (tenant, command_id, delivery_id, ordering_key, destination, origin, payload)
            SELECT tenant, command_id, command_id, command_id::text, $3, 'bench', $4 FROM command
            """, transaction.Connection, transaction)
        {
            Parameters = { new() { Value = SuiteHost.Tenant }, new() { Value = message.EmissionId }, new() { Value = Queue }, new() { Value = Encoding.UTF8.GetString(body.Span) } },
        };
        await insert.ExecuteNonQueryAsync(cancellationToken);
    }

    private static async Task DeclareQueueAsync(Uri broker, DateTimeOffset deadline)
    {
        while (true)
        {
            try
            {
                await using IConnection connection = await new ConnectionFactory { Uri = broker }.CreateConnectionAsync();
                await using IChannel channel = await connection.CreateChannelAsync();
                await channel.QueueDeclareAsync(Queue, durable: true, exclusive: false, autoDelete: false);
                return;
            }
            catch (Exception error) when (error is BrokerUnreachableException or OperationInterruptedException or IOException && DateTimeOffset.UtcNow < deadline)
            {
                await Task.Delay(TimeSpan.FromMilliseconds(200));
            }
        }
    }

    private async Task<string> ContainerAsync(params string[] arguments)
    {
        using Process process = Process.Start(new ProcessStartInfo(_engine, arguments) { RedirectStandardOutput = true, RedirectStandardError = true })
            ?? throw new InvalidOperationException($"Failed to start {_engine}.");
        Task<string> stdoutTask = process.StandardOutput.ReadToEndAsync();
        Task<string> stderrTask = process.StandardError.ReadToEndAsync();
        await process.WaitForExitAsync();
        string output = await stdoutTask;
        string stderr = await stderrTask;
        return process.ExitCode == 0 ? output.Trim() : throw new InvalidOperationException($"{_engine} {arguments[0]} ended with exit code {process.ExitCode}: {stderr.Trim()}");
    }

    /// <summary>Publishes with confirms from the producer outbox and applies each message to the outbox of the application.</summary>
    private sealed class Transport(NpgsqlDataSource pool, Uri broker, SuiteLoad load) : BackgroundService
    {
        protected override async Task ExecuteAsync(CancellationToken stoppingToken)
        {
            using IHost sender = Host.CreateDefaultBuilder().ConfigureLogging(logging => logging.ClearProviders()).UseWolverine(options =>
            {
                options.Discovery.DisableConventionalDiscovery();
                options.UseProducerRabbitMq(broker, [Queue]);
            }).Build();
            await sender.StartAsync(stoppingToken);
            await using (var publisher = new ConfirmedPublisher(sender.Services.GetRequiredService<IWolverineRuntime>(), [Queue]))
            {
                var worker = new DeliveryWorker(pool, SuiteHost.Tenant, publisher, 5, TimeSpan.FromMilliseconds(100), TimeSpan.FromSeconds(30));
                await worker.InstallAsync(stoppingToken);
                var subscription = new DeliverySubscription(broker, Queue, new DeliveryReceiver(pool, SuiteHost.Tenant, deduplicate: true), TimeSpan.FromSeconds(5));
                await Task.WhenAll([
                    subscription.RunAsync(
                        async (delivery, transaction, cancellationToken) =>
                        {
                            OrderProcessed message = JsonSerializer.Deserialize(delivery.Payload, OrderJson.Default.OrderProcessed)
                                ?? throw new InvalidOperationException("RabbitMQ delivery payload deserialized to null.");
                            await WriteOutboxAsync(transaction, message, cancellationToken);
                            load.RunReturned(message.Order);
                        },
                        static () => true,
                        stoppingToken),
                    .. Enumerable.Range(0, Publishers).Select(_ => PublishAsync(worker, stoppingToken))]);
            }

            await sender.StopAsync(CancellationToken.None);
        }

        private async Task PublishAsync(DeliveryWorker worker, CancellationToken stoppingToken)
        {
            while (!stoppingToken.IsCancellationRequested)
            {
                if (!await worker.DispatchOneAsync(CancellationToken.None))
                {
                    await Task.Delay(load.ClientPollMs, stoppingToken).ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
                }
            }
        }
    }
}
