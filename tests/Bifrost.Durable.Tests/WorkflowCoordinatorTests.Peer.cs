using System.Net;
using System.Net.Sockets;

using Bifrost.Durable.Workflow.Effects;
using Bifrost.Postgres;
using Npgsql;

namespace Bifrost.Durable.Tests;

public sealed partial class WorkflowCoordinatorTests
{
    // Break only this worker's dedicated session. Its socket is still open when the peer fences it.
    [Test]
    [Property("Consumer", "268")]
    public async Task PeerOwnsOneConnection()
    {
        using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(35));
        var token = deadline.Token;
        await using var host = await Fixture.StartAsync(effects: true, connectionString: CommandConnection);
        var authority = await host.Effects.GetProviderAuthorityAsync(token);
        var name = "peer-" + Guid.NewGuid().ToString("N");
        await using var left = BifrostNpgsqlDataSourceDefaults.CreatePooled(new NpgsqlConnectionStringBuilder(CommandConnection) { Pooling = false, ApplicationName = name }.ConnectionString);
        await using var right = BifrostNpgsqlDataSourceDefaults.CreatePooled(new NpgsqlConnectionStringBuilder(CommandConnection) { Pooling = false }.ConnectionString);
        using var slow = new LoopbackPeer();
        using var healthy = new LoopbackPeer();
        Task<DurablePeerMailbox?> OpenAsync(NpgsqlDataSource store) =>
            DurablePeerMailbox.TryOpenAsync(store, authority, name, 1, slow.ConnectAsync, token);

        await using var pooled = BifrostNpgsqlDataSourceDefaults.CreatePooled(new NpgsqlConnectionStringBuilder(CommandConnection) { Pooling = true }.ConnectionString);
        await Assert.ThrowsAsync<ArgumentException>(() => OpenAsync(pooled));
        var owners = await Task.WhenAll(OpenAsync(left), OpenAsync(right));
        await Assert.That(owners.Count(o => o is not null)).IsEqualTo(1);
        await using var owner = owners.Single(o => o is not null)!;
        await using var other = (await DurablePeerMailbox.TryOpenAsync(right, authority, name + "-other", 1, healthy.ConnectAsync, token))!;
        var started = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var first = owner.ExchangeAsync<int>(async (stream, ct) =>
        {
            started.SetResult();
            await release.Task.WaitAsync(ct);
            return await slow.RoundTripAsync(stream, ct);
        }, token);
        await started.Task.WaitAsync(token);
        var second = owner.ExchangeAsync<int>(slow.RoundTripAsync, token);
        await Assert.ThrowsAsync<InvalidOperationException>(() => owner.ExchangeAsync<int>(slow.RoundTripAsync, token));
        await Assert.That(await other.ExchangeAsync<int>(healthy.RoundTripAsync, token)).IsEqualTo(42);
        await Assert.That(await OpenAsync(left)).IsNull();
        release.SetResult();
        await Assert.That(await first).IsEqualTo(42);
        await Assert.That(await second).IsEqualTo(42);
        await Assert.That(slow.Generations.Count).IsEqualTo(1);

        slow.Disconnect();
        await Assert.ThrowsAsync<EndOfStreamException>(() => owner.ExchangeAsync<int>(async (stream, ct) =>
        {
            await stream.ReadExactlyAsync(new byte[1], ct);
            return 0;
        }, token));
        await Assert.That(await owner.ExchangeAsync<int>(slow.RoundTripAsync, token)).IsEqualTo(42);
        await owner.DisposeAsync();
        await using var replacement = (await OpenAsync(left))!;
        await Assert.That(await replacement.ExchangeAsync<int>(slow.RoundTripAsync, token)).IsEqualTo(42);

        await using var kill = right.CreateCommand("""
            SELECT pg_terminate_backend(pid,5000) FROM pg_stat_activity
            WHERE application_name=$1 AND query LIKE 'SELECT pg_current_xact_id()%'
            """);
        PgParamBuilder.For(kill.Parameters).Text(name);
        await Assert.That((bool)(await kill.ExecuteScalarAsync(token))!).IsTrue();
        await using var next = (await OpenAsync(right))!;
        await Assert.That(await next.ExchangeAsync<int>(slow.RoundTripAsync, token)).IsEqualTo(42);
        await Assert.ThrowsAsync<NpgsqlException>(() => replacement.ExchangeAsync<int>(slow.RoundTripAsync, token));
        await Assert.That(slow.Generations.Count).IsEqualTo(4);
        await Assert.That(slow.Generations.Distinct().Order().SequenceEqual(slow.Generations)).IsTrue();
        await Assert.That(slow.Retired).IsEqualTo(2);
        await Assert.That(await other.ExchangeAsync<int>(healthy.RoundTripAsync, token)).IsEqualTo(42);
        await Assert.That(healthy.Generations.Count).IsEqualTo(1);
    }

    private sealed class LoopbackPeer : IDisposable
    {
        private readonly TcpListener listener = new(IPAddress.Loopback, 0);
        private TcpClient? active;

        internal LoopbackPeer() => this.listener.Start();

        internal List<long> Generations { get; } = [];

        internal int Retired { get; private set; }

        internal async ValueTask<Stream> ConnectAsync(long generation, CancellationToken token)
        {
            var client = new TcpClient();
            await client.ConnectAsync((IPEndPoint)this.listener.LocalEndpoint, token);
            var stream = client.GetStream();
            await stream.WriteAsync(BitConverter.GetBytes(generation), token);
            var accepted = await this.listener.AcceptTcpClientAsync(token);
            var bytes = new byte[8];
            await accepted.GetStream().ReadExactlyAsync(bytes, token);
            var read = BitConverter.ToInt64(bytes);
            lock (this.Generations)
            {
                if (read <= this.Generations.LastOrDefault()) throw new InvalidOperationException("Stale generation.");
                if (this.active is not null)
                {
                    this.active.Dispose();
                    ++this.Retired;
                }

                this.active = accepted;
                this.Generations.Add(read);
            }

            await accepted.GetStream().WriteAsync(new byte[] { 1 }, token);
            await stream.ReadExactlyAsync(bytes.AsMemory(0, 1), token);
            if (bytes[0] != 1) throw new IOException("Missing acknowledgement.");
            return stream;
        }

        internal async ValueTask<int> RoundTripAsync(Stream stream, CancellationToken token)
        {
            var remote = (this.active ?? throw new InvalidOperationException("Expected non-null value.")).GetStream();
            var bytes = new byte[1];
            await stream.WriteAsync(new byte[] { 42 }, token);
            await remote.ReadExactlyAsync(bytes, token);
            await remote.WriteAsync(bytes, token);
            await stream.ReadExactlyAsync(bytes, token);
            return bytes[0];
        }

        internal void Disconnect()
        {
            this.active?.Dispose();
            this.active = null;
        }

        public void Dispose()
        {
            this.Disconnect();
            this.listener.Stop();
        }
    }
}
