using System.Diagnostics;
using System.Net;
using System.Net.Sockets;
using System.Text.Json;
using System.Xml.Linq;

using Bifrost.Durable.Hosting;
using Bifrost.Durable.RabbitMQ;

using Bifrost.Postgres;
using Npgsql;
using RabbitMQ.Client;
using RabbitMQ.Client.Exceptions;
using Wolverine.Runtime;

using Microsoft.Extensions.DependencyInjection;

namespace Bifrost.Durable.Tests;

public sealed partial class ProducerTests
{
    [Test]
    [Property("Consumer", "116")]
    [RequiresBroker]
    public async Task SenderRetriesInitialization()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(45));
        var token = timeout.Token;
        await using var db = await WorkflowTransactionTests.OwnedDatabase.CreateAsync(token);
        await using var source = BifrostNpgsqlDataSourceDefaults.CreatePooled(db.ConnectionString);
        var store = await CreateStoreAsync(source);
        var queue = "initialize-" + Guid.NewGuid().ToString("N");
        var pending = await EnqueueAsync(store, "red", queue, "key", "payload");
        await using var connection = await BrokerAsync();
        await using var broker = await connection.CreateChannelAsync(cancellationToken: token);
        await broker.QueueDeclareAsync(queue, true, false, false, cancellationToken: token);
        try
        {
            using var offline = new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp);
            offline.Bind(new IPEndPoint(IPAddress.Loopback, 0));
            var absent = new UriBuilder(BrokerAddress) { Port = ((IPEndPoint)(offline.LocalEndPoint ?? throw new InvalidOperationException("Expected non-null value."))).Port }.Uri;
            var route = new RouteInitializer();
            var times = new List<long>();
            var opening = route.OpenAsync(async ct =>
            {
                times.Add(Stopwatch.GetTimestamp());
                var factory = new ConnectionFactory { Uri = route.Failures < 3 ? absent : BrokerAddress, AutomaticRecoveryEnabled = false };
                await using var probe = await factory.CreateConnectionAsync(ct);
                await using var channel = await probe.CreateChannelAsync(cancellationToken: ct);
                await channel.QueueDeclarePassiveAsync(queue, ct);
                return await StartSenderAsync(queue);
            }, e => e is BrokerUnreachableException, token);
            await Assert.ThrowsAsync<InvalidOperationException>(() => OpenConcurrentlyAsync(route));
            using var host = await opening;
            await Assert.That(route.Failures).IsEqualTo(3);
            await Assert.That(times.Count).IsEqualTo(4);
            for (int attempt = 0; attempt < 3; attempt++)
            {
                var delay = Stopwatch.GetElapsedTime(times[attempt], times[attempt + 1]);
                await Assert.That(delay.TotalMilliseconds).IsGreaterThan((double)((50 << attempt) - 5));
                await Assert.That(delay.TotalSeconds).IsLessThan(5d);
            }

            await using var sender = new ConfirmedPublisher(host.Services.GetRequiredService<IWolverineRuntime>(), [queue]);
            var worker = new DeliveryWorker(source, "red", sender, 3, TimeSpan.Zero, TimeSpan.FromSeconds(20));
            await worker.InstallAsync(token);
            await Assert.That(await worker.DispatchOneAsync(token)).IsTrue();
            await Assert.That(await worker.DispatchOneAsync(token)).IsFalse();
            var message = (await broker.BasicGetAsync(queue, false, token)) ?? throw new InvalidOperationException("Expected non-null value.");
            await Assert.That((JsonSerializer.Deserialize<ProducerDelivery>(message.Body.Span) ?? throw new InvalidOperationException("Expected non-null value.")).DeliveryId).IsEqualTo(pending);
            await broker.BasicAckAsync(message.DeliveryTag, false, token);
            await Assert.That(await AttemptsAsync(source)).IsEqualTo(1L);
            await Assert.That(await StatesAsync(source)).IsEqualTo("delivered");
            await host.StopAsync(token);
        }
        finally
        {
            await broker.QueueDeleteAsync(queue);
        }

        Task<int> OpenConcurrentlyAsync(RouteInitializer route) =>
            route.OpenAsync(_ => Task.FromResult(1), _ => true, token);
    }

    [Test]
    [Property("Consumer", "103")]
    public async Task LongPollRestartsAfterDisconnect()
    {
        var address = Environment.GetEnvironmentVariable("BIFROST_ELASTICMQ_URL");
        if (string.IsNullOrEmpty(address)) Skip.Test("Provide a local ElasticMQ fixture.");
        var endpoint = new Uri(address!);
        if (!endpoint.IsLoopback) throw new InvalidOperationException("Local fixture required.");
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(45));
        var token = timeout.Token;
        var name = "recover-" + Guid.NewGuid().ToString("N");
        using var control = new HttpClient { BaseAddress = endpoint };
        var cuts = System.Threading.Channels.Channel.CreateUnbounded<Socket>();
        using var handler = new SocketsHttpHandler
        {
            ConnectCallback = async (_, ct) =>
            {
                var socket = new Socket(SocketType.Stream, ProtocolType.Tcp);
                await socket.ConnectAsync(endpoint.Host, endpoint.Port, ct);
                cuts.Writer.TryWrite(socket);
                return new NetworkStream(socket, ownsSocket: true);
            },
        };
        using var consumer = new HttpClient(handler) { BaseAddress = endpoint };
        var route = new RouteInitializer();
        await SendRequestAsync(control, "CreateQueue", "QueueName", name, token);
        try
        {
            var receiving = ReceiveAsync();
            for (int i = 0; i < 2; i++)
            {
                using var socket = await cuts.Reader.ReadAsync(token);
                await Task.Delay(150, token);
                await Assert.That(receiving.IsCompleted).IsFalse();
                socket.Close();
            }

            await SendRequestAsync(control, "SendMessage", "MessageBody", "pending", token);
            await Assert.That(await receiving).IsEqualTo("pending");
            await Assert.That(route.Failures).IsEqualTo(2);
            var next = ReceiveAsync();
            await SendRequestAsync(control, "SendMessage", "MessageBody", "new", token);
            await Assert.That(await next).IsEqualTo("new");
            using var stop = CancellationTokenSource.CreateLinkedTokenSource(token);
            var retry = route.OpenAsync(_ => Task.FromException<int>(new HttpRequestException()), e => e is HttpRequestException, stop.Token);
            await stop.CancelAsync();
            await Assert.ThrowsAsync<OperationCanceledException>(() => retry.WaitAsync(token));
        }
        finally
        {
            await SendRequestAsync(control, "DeleteQueue", null, null, CancellationToken.None);
        }

        async Task<string> ReceiveAsync()
        {
            var message = await route.OpenAsync(async ct =>
            {
                while (true)
                {
                    var response = await SendRequestAsync(consumer, "ReceiveMessage", "WaitTimeSeconds", "3", ct);
                    if (response.Descendants().Any(x => x.Name.LocalName == "Message")) return response;
                }
            }, error => error is HttpRequestException, token);
            var receipt = message.Descendants().Single(x => x.Name.LocalName == "ReceiptHandle").Value;
            await SendRequestAsync(control, "DeleteMessage", "ReceiptHandle", receipt, token);
            return message.Descendants().Single(x => x.Name.LocalName == "Body").Value;
        }

        async Task<XElement> SendRequestAsync(HttpClient client, string action, string? field, string? value, CancellationToken ct)
        {
            var fields = new Dictionary<string, string> { ["Action"] = action, ["Version"] = "2012-11-05" };
            if (field is not null) fields[field] = value ?? throw new InvalidOperationException("Expected non-null value.");
            if (action == "ReceiveMessage") fields["VisibilityTimeout"] = "1";
            using var form = new FormUrlEncodedContent(fields);
            using var response = await client.PostAsync(action == "CreateQueue" ? "/" : "/000000000000/" + name, form, ct);
            response.EnsureSuccessStatusCode();
            return XElement.Parse(await response.Content.ReadAsStringAsync(ct));
        }
    }
}
