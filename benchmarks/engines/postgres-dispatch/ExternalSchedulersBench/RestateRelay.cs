using System.Collections.Concurrent;
using System.Net;
using System.Net.Sockets;

namespace ExternalSchedulersBench;

/// <summary>
/// Minimal TCP relay in front of an SDK endpoint. The baseline preflight injects a deterministic delay on server-to-SDK
/// packets, so BarrierProbe can distinguish a real RunCompletionNotification wait from fire-and-forget pipelining. The
/// suite cells that kill a worker keep one deployment URL and send its connections to the next worker process.
/// </summary>
internal sealed class RestateRelay : IAsyncDisposable
{
    private readonly TcpListener listener;
    private readonly CancellationTokenSource cts = new();
    private readonly ConcurrentDictionary<TcpClient, bool> open = new();
    private readonly Task acceptLoop;
    private int delayServerToSdkMs;
    private int targetPort;

    private RestateRelay(TcpListener listener, int targetPort)
    {
        this.listener = listener;
        this.targetPort = targetPort;
        this.ListenPort = ((IPEndPoint)listener.LocalEndpoint).Port;
        this.acceptLoop = Task.Run(this.AcceptLoopAsync);
    }

    public int ListenPort { get; }

    public int DelayServerToSdkMs
    {
        get => Volatile.Read(ref this.delayServerToSdkMs);
        set => Volatile.Write(ref this.delayServerToSdkMs, value);
    }

    public static RestateRelay Start(int targetPort)
    {
        var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        return new RestateRelay(listener, targetPort);
    }

    /// <summary>Sends new connections to another endpoint. Open connections stay until their endpoint dies or <see cref="CloseConnections"/>.</summary>
    public void Retarget(int port) => Volatile.Write(ref this.targetPort, port);

    public void CloseConnections()
    {
        foreach (TcpClient connection in this.open.Keys)
        {
            connection.Dispose();
        }
    }

    public async ValueTask DisposeAsync()
    {
        await this.cts.CancelAsync();
        this.listener.Stop();
        await this.acceptLoop;
        this.cts.Dispose();
    }

    private async Task AcceptLoopAsync()
    {
        try
        {
            while (!this.cts.IsCancellationRequested)
            {
                var inbound = await this.listener.AcceptTcpClientAsync(this.cts.Token);
                _ = Task.Run(() => this.PumpConnectionAsync(inbound));
            }
        }
        catch (Exception fault) when (fault is OperationCanceledException or ObjectDisposedException)
        {
        }
    }

    /// <summary>When one end closes the connection, the server opens a new one.</summary>
    private async Task PumpConnectionAsync(TcpClient inbound)
    {
        using (inbound)
        using (var outbound = new TcpClient())
        {
            this.open.TryAdd(inbound, true);
            try
            {
                await outbound.ConnectAsync(IPAddress.Loopback, Volatile.Read(ref this.targetPort), this.cts.Token);
                inbound.NoDelay = outbound.NoDelay = true;
                var inStream = inbound.GetStream();
                var outStream = outbound.GetStream();
                var serverToSdk = this.CopyAsync(inStream, outStream, applyDelay: true);
                var sdkToServer = this.CopyAsync(outStream, inStream, applyDelay: false);
                await await Task.WhenAny(serverToSdk, sdkToServer);
            }
            catch (Exception fault) when (fault is IOException or SocketException or ObjectDisposedException or InvalidOperationException or OperationCanceledException)
            {
            }
            finally
            {
                this.open.TryRemove(inbound, out _);
            }
        }
    }

    private async Task CopyAsync(Stream src, Stream dst, bool applyDelay)
    {
        byte[] buf = new byte[16384];
        while (true)
        {
            int n = await src.ReadAsync(buf, this.cts.Token);
            if (n <= 0)
            {
                break;
            }

            if (applyDelay)
            {
                int delay = this.DelayServerToSdkMs;
                if (delay > 0)
                {
                    await Task.Delay(delay, this.cts.Token);
                }
            }

            await dst.WriteAsync(buf.AsMemory(0, n), this.cts.Token);
        }
    }
}
