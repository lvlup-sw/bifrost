using System.Net;
using System.Net.Sockets;

using Npgsql;

namespace Bifrost.Durable.Tests;

// Count request/response turns on each connection without inspecting the contents of the stream.
// A single request can span multiple TCP reads. Only the first after a server reply starts a new turn.
[Bifrost.Conventions.LockWaitTimingControl]
internal sealed class DatabaseRoundTrips : IAsyncDisposable
{
    private readonly TcpListener listener = new(IPAddress.Loopback, 0);
    private readonly CancellationTokenSource stopping = new();
    private readonly Task relay;
    private readonly TimeSpan delay;
    private int count;

    internal DatabaseRoundTrips(NpgsqlConnectionStringBuilder settings, TimeSpan delay = default)
    {
        this.delay = delay;
        var host = settings.Host!;
        int port = settings.Port;
        this.listener.Start();
        settings.Host = IPAddress.Loopback.ToString();
        settings.Port = ((IPEndPoint)this.listener.LocalEndpoint).Port;
        this.relay = Task.Run(() => this.RunAsync(host, port, this.stopping.Token));
    }

    internal int Count => Volatile.Read(ref this.count);

    public async ValueTask DisposeAsync()
    {
        await this.stopping.CancelAsync();
        this.listener.Stop();
        try
        {
            await this.relay.WaitAsync(TimeSpan.FromSeconds(10));
        }
        finally
        {
            this.stopping.Dispose();
        }
    }

    private async Task RunAsync(string host, int port, CancellationToken ct)
    {
        var active = new List<Task>();
        try
        {
            while (!ct.IsCancellationRequested)
                active.Add(this.BridgeAsync(await this.listener.AcceptTcpClientAsync(ct), host, port, ct));
        }
        catch (OperationCanceledException) when (ct.IsCancellationRequested)
        {
        }

        await Task.WhenAll(active);
    }

    // The other endpoint sees EOF. Product callers still have to reconcile every receipt.
    private async Task BridgeAsync(TcpClient client, string host, int port, CancellationToken ct)
    {
        using var inbound = client;
        using var server = new TcpClient();
        await server.ConnectAsync(host, port, ct);
        inbound.NoDelay = server.NoDelay = true;
        using var stop = CancellationTokenSource.CreateLinkedTokenSource(ct);
        int sending = 0;
        await Task.WhenAll(CopyAsync(inbound.GetStream(), server.GetStream(), 1), CopyAsync(server.GetStream(), inbound.GetStream(), 0));

        async Task CopyAsync(Stream from, Stream to, int direction)
        {
            var buffer = new byte[32768];
            try
            {
                while (await from.ReadAsync(buffer, stop.Token) is > 0 and var bytes)
                {
                    await ProcessInterlockedAsync(to, direction, buffer, bytes, stop);
                }
            }
            catch (OperationCanceledException) when (stop.IsCancellationRequested)
            {
            }
            catch (IOException)
            {
            }
            finally
            {
                await stop.CancelAsync();
            }

            async ValueTask ProcessInterlockedAsync(
                Stream to,
                int direction,
                byte[] buffer,
                int bytes,
                CancellationTokenSource stop)
            {
                if (Interlocked.Exchange(ref sending, direction) == 0 && direction == 1)
                    Interlocked.Increment(ref this.count);
                if (this.delay > TimeSpan.Zero)
                    await Task.Delay(this.delay, stop.Token);
                await to.WriteAsync(buffer.AsMemory(0, bytes), stop.Token);
            }
        }
    }
}
