using System.Buffers.Binary;
using System.Diagnostics;
using System.Net;
using System.Net.Sockets;
using System.Globalization;
using System.Text.Json;

using Bifrost.Durable.EntityFrameworkCore;
using Bifrost.Durable.RabbitMQ;
using Bifrost.Postgres;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;
using Npgsql;
using RabbitMQ.Client;
using Wolverine.Runtime;

namespace Bifrost.Durable.Tests;

[Bifrost.Conventions.LockWaitTimingControl]
public sealed partial class ProducerTests
{
    private const string ProcessVariable = "BIFROST_PRODUCER_CRASH_CHILD";

    [Test]
    [Property("Consumer", "435")]
    [RequiresBroker]
    public async Task ApiCrashDoesNotLosePublish()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(90));
        var token = timeout.Token;
        if (Environment.GetEnvironmentVariable(ProcessVariable) is { } child)
        {
            await RunChildAsync(JsonSerializer.Deserialize<ProducerChild>(child) ?? throw new InvalidOperationException("Expected non-null value."), token);
            return;
        }

        await using var db = await WorkflowTransactionTests.OwnedDatabase.CreateAsync(token);
        await using var source = BifrostNpgsqlDataSourceDefaults.CreatePooled(db.ConnectionString);
        await CreateStoreAsync(source);
        await RecoverDeliveryAsync(db.ConnectionString, source, null, null, async (transaction, delivery) =>
        {
            await using var effect = new NpgsqlCommand("INSERT INTO entries(value) SELECT id FROM entries WHERE id = $1",
                transaction.Connection, transaction);
            PgParamBuilder.For(effect.Parameters).Int(int.Parse(delivery.Payload, CultureInfo.InvariantCulture));
            await Assert.That(await effect.ExecuteNonQueryAsync(token)).IsEqualTo(1);
        }, token);
        await Assert.That(await CountsAsync(source)).IsEqualTo("2/1/1");
    }

    internal static async Task RecoverDeliveryAsync(string database, NpgsqlDataSource source, Func<string, Task>? stage,
        Func<Task>? restart, Func<NpgsqlTransaction, ProducerDelivery, Task> apply, CancellationToken token, Func<Task>? beforeSettlement = null)
    {
        var queue = "cuts-" + Guid.NewGuid().ToString("N");
        await using var connection = await BrokerAsync();
        await using var receiver = await connection.CreateChannelAsync(cancellationToken: token);
        await receiver.QueueDeclareAsync(queue, true, false, false, cancellationToken: token);
        var children = new List<Process>();
        try
        {
            if (stage is null)
            {
                await HandleStartAsync(database, source, token, queue, children);
            }
            else
            {
                await stage(queue);
            }

            await Assert.That(await AttemptsAsync(source)).IsEqualTo(0L);
            await Assert.That(await receiver.MessageCountAsync(queue, token)).IsEqualTo(0u);
            var id = await DeliveryIdAsync(source);
            using var proxy = new TcpListener(IPAddress.Loopback, 0);
            proxy.Start();
            var confirm = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            using var forwarding = CancellationTokenSource.CreateLinkedTokenSource(token);
            var relay = WithholdConfirmAsync(proxy, confirm, forwarding.Token);
            var worker = Start("worker", ((IPEndPoint)proxy.LocalEndpoint).Port);
            await confirm.Task.WaitAsync(token);
            await WaitForAsync(worker, async () => await receiver.MessageCountAsync(queue, token) == 1, token);
            await Assert.That(await StatesAsync(source)).IsEqualTo("inflight");
            if (beforeSettlement is not null) await beforeSettlement();
            worker.Kill(entireProcessTree: true);
            await worker.WaitForExitAsync(token);
            await Assert.That(worker.ExitCode).IsNotEqualTo(0);
            await forwarding.CancelAsync();
            await relay;
            await Assert.That(await StatesAsync(source)).IsEqualTo("inflight");
            if (restart is not null) await restart();
            var recovery = Start("worker");
            await WaitForAsync(recovery, async () => await StatesAsync(source) == "delivered", token);
            await Assert.That(await AttemptsAsync(source)).IsEqualTo(2L);
            await Assert.That(await receiver.MessageCountAsync(queue, token)).IsEqualTo(2u);
            var inbox = new DeliveryReceiver(source, "red", true);
            for (var i = 0; i < 2; i++)
            {
                await ProcessReceiverAsync(apply, token, queue, receiver, id, inbox, i);
            }
        }
        finally
        {
            foreach (var process in children)
            {
                ProcessProcess(process);

                await process.WaitForExitAsync();
                process.Dispose();
            }

            await receiver.QueueDeleteAsync(queue);
        }

        Process Start(string role, int? port = null)
        {
            var start = new ProcessStartInfo("dotnet") { UseShellExecute = false };
            start.ArgumentList.Add(typeof(ProducerTests).Assembly.Location);
            start.ArgumentList.Add("--treenode-filter");
            start.ArgumentList.Add("/*/*/ProducerTests/" + nameof(ApiCrashDoesNotLosePublish));
            start.Environment[ProcessVariable] = JsonSerializer.Serialize(new ProducerChild(role, database, queue));
            if (port.HasValue)
            {
                start.Environment["BIFROST_RABBITMQ_TEST_URI"] = new UriBuilder(BrokerAddress) { Port = port.Value }.Uri.AbsoluteUri;
            }

            var process = Bifrost.Tests.Shared.AsyncResourceStack.StartTrackedProcess(start) ?? throw new InvalidOperationException("Expected non-null value.");
            children.Add(process);
            return process;
        }

        static void ProcessProcess(Process process)
        {
            if (!process.HasExited)
            {
                process.Kill(entireProcessTree: true);
            }
        }

        async ValueTask HandleStartAsync(
            string database,
            NpgsqlDataSource source,
            CancellationToken token,
            string? queue,
            List<Process>? children)
        {
            var writer = Start("writer");
            await WaitForAsync(writer, async () => await CountsAsync(source) == "1/1/1", token);
            writer.Kill(entireProcessTree: true);
            await writer.WaitForExitAsync(token);
            await Assert.That(writer.ExitCode).IsNotEqualTo(0);
        }

        static async ValueTask ProcessReceiverAsync(
            Func<NpgsqlTransaction, ProducerDelivery, Task> apply,
            CancellationToken token,
            string queue,
            IChannel receiver,
            Guid id,
            DeliveryReceiver inbox,
            int i)
        {
            var message = await receiver.BasicGetAsync(queue, false, token);
            var delivery = JsonSerializer.Deserialize<ProducerDelivery>((message ?? throw new InvalidOperationException("Expected non-null value.")).Body.Span) ?? throw new InvalidOperationException("Expected non-null value.");
            await Assert.That(delivery.DeliveryId).IsEqualTo(id);
            var applied = await inbox.ApplyAsync(delivery, async transaction =>
            {
                await apply(transaction, delivery);
            }, token);
            await Assert.That(applied).IsEqualTo(i == 0);
            await receiver.BasicAckAsync(message.DeliveryTag, false, token);
        }
    }

    // Stop at the broker's AMQP basic.ack frame. No confirmation or settlement command can reach the publishing child.
    private static async Task WithholdConfirmAsync(TcpListener proxy, TaskCompletionSource confirm, CancellationToken token)
    {
        using var downstream = await proxy.AcceptTcpClientAsync(token);
        using var upstream = new TcpClient();
        await upstream.ConnectAsync(BrokerAddress.Host, BrokerAddress.Port > 0 ? BrokerAddress.Port : 5672, token);
        var client = downstream.GetStream();
        var broker = upstream.GetStream();
        var requests = client.CopyToAsync(broker, token);
        try
        {
            await HandleReadExactlyAsync(confirm, token, client, broker, requests);
        }
        catch (Exception error) when (error is IOException or OperationCanceledException)
        {
            if (confirm.Task.IsCompletedSuccessfully)
            {
                return;
            }

            confirm.TrySetException(error);
            throw;
        }

        static async ValueTask HandleReadExactlyAsync(
            TaskCompletionSource confirm,
            CancellationToken token,
            NetworkStream client,
            NetworkStream broker,
            Task requests)
        {
            var header = new byte[7];
            while (true)
            {
                await broker.ReadExactlyAsync(header, token);
                var size = BinaryPrimitives.ReadUInt32BigEndian(header.AsSpan(3));
                ArgumentOutOfRangeException.ThrowIfGreaterThan(size, 16_777_216u);
                var frame = new byte[size + 1];
                await broker.ReadExactlyAsync(frame, token);
                if (header[0] == 1 && size >= 4 && BinaryPrimitives.ReadUInt32BigEndian(frame) == 0x003C0050)
                {
                    confirm.SetResult();
                    break;
                }

                await client.WriteAsync(header, token);
                await client.WriteAsync(frame, token);
            }

            await requests;
        }
    }

    private static async Task WaitForAsync(Process process, Func<Task<bool>> predicate, CancellationToken token)
    {
        while (!await predicate())
        {
            if (process.HasExited)
            {
                throw new InvalidOperationException($"Producer child exited unexpectedly ({process.ExitCode}).");
            }

            await Task.Delay(30, token);
        }
    }

    private static async Task RunChildAsync(ProducerChild child, CancellationToken token)
    {
        await using var source = BifrostNpgsqlDataSourceDefaults.CreatePooled(child.Connection);
        if (child.Role == "writer")
        {
            var builder = WebApplication.CreateBuilder();
            builder.WebHost.UseUrls("http://127.0.0.1:0");
            await using var app = builder.Build();
            app.MapPost("/orders", async () => await Store(source).ExecuteAsync("red", Guid.NewGuid(), PublishOrderAsync, token));
            await Bifrost.Tests.Shared.AsyncResourceStack.StartWebApplicationAsync(app, token);
            using var client = new HttpClient { BaseAddress = new Uri(app.Urls.Single()) };
            using var response = await client.PostAsync(new Uri("/orders", UriKind.Relative), null, token);
            response.EnsureSuccessStatusCode();
            await Bifrost.Tests.Shared.DeterministicLatch.WaitUntilCanceledAsync(token);
            return;
        }

        using var host = await StartSenderAsync(child.Queue);
        await using var sender = new ConfirmedPublisher(host.Services.GetRequiredService<IWolverineRuntime>(), [child.Queue]);
        var worker = new DeliveryWorker(source, "red", sender, 3, TimeSpan.Zero, TimeSpan.FromSeconds(2));
        await worker.InstallAsync(token);
        while (!await worker.DispatchOneAsync(token))
        {
            await Task.Delay(50, token);
        }

        await Bifrost.Tests.Shared.DeterministicLatch.WaitUntilCanceledAsync(token);

        async Task PublishOrderAsync(ProducerSession session)
        {
            await using var orders = new Orders(session.Connection);
            await session.EnlistAsync(orders, token);
            var entity = new Entry { Value = 7 };
            orders.Add(entity);
            await orders.SaveChangesAsync(token);
            await session.PublishAsync(orders, new ProducerEvent(child.Queue, "order", "api", entity.Id.ToString(CultureInfo.InvariantCulture)), token);
        }
    }

    private sealed record ProducerChild(string Role, string Connection, string Queue);
}
