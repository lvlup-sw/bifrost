// =============================================================================
// <copyright file="LoopbackWorkerLink.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Collections.Concurrent;
using System.Net;
using System.Net.Sockets;

namespace Bifrost.Server.Tests;

/// <summary>
/// A TCP link to the loopback worker. Drop both ends of established connections and hold new connections until
/// restoration. The timing control simulates link latency per forwarded buffer. No protocol bytes are logged.
/// </summary>
[Bifrost.Conventions.LockWaitTimingControl]
internal sealed class LoopbackWorkerLink : IAsyncDisposable
{
    private readonly TcpListener listener = new(IPAddress.Loopback, 0);
    private readonly CancellationTokenSource stop = new();
    private readonly ConcurrentDictionary<int, (TcpClient Downstream, TcpClient Upstream)> active = new();
    private readonly int port;
    private readonly Task listening;
    private int jitter;
    private TaskCompletionSource? paused;
    private int connection;
    private long delays;

    internal LoopbackWorkerLink(Uri target, int jitter = 0)
    {
        if (!target.IsLoopback || jitter is < 0 or > 1000)
        {
            throw new ArgumentException("Expected the isolated loopback worker and 0 to 1000 ms jitter.");
        }

        this.port = target.Port;
        this.jitter = jitter;
        this.listener.Start();
        this.Address = new Uri($"http://127.0.0.1:{((IPEndPoint)this.listener.LocalEndpoint).Port}");
        this.listening = this.ListenAsync(this.stop.Token);
    }

    internal Uri Address { get; }
    internal int Connections => Volatile.Read(ref this.connection);
    internal long DelayedBuffers => Interlocked.Read(ref this.delays);

    internal void StopDelaying() => Volatile.Write(ref this.jitter, 0);

    internal int Disconnect()
    {
        Volatile.Write(ref this.paused, new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously));
        int count = 0;
        foreach (var pair in this.active.Values)
        {
            pair.Upstream.Dispose();
            pair.Downstream.Dispose();
            count++;
        }

        return count;
    }

    internal void Restore() => Interlocked.Exchange(ref this.paused, null)?.TrySetResult();

    public async ValueTask DisposeAsync()
    {
        await this.stop.CancelAsync();
        this.Restore();
        this.listener.Stop();
        await this.listening.WaitAsync(TimeSpan.FromSeconds(10));
        this.stop.Dispose();
    }

    private async Task ListenAsync(CancellationToken token)
    {
        var links = new List<Task>();
        try
        {
            while (!token.IsCancellationRequested)
            {
                var client = await this.listener.AcceptTcpClientAsync(token);
                links.Add(this.BridgeAsync(client, token));
            }
        }
        catch (OperationCanceledException) when (token.IsCancellationRequested)
        {
        }
        catch (SocketException) when (token.IsCancellationRequested)
        {
        }
        finally
        {
            await Task.WhenAll(links);
        }
    }

    private async Task BridgeAsync(TcpClient client, CancellationToken token)
    {
        using var downstream = client;
        using var upstream = new TcpClient();
        using var lifetime = CancellationTokenSource.CreateLinkedTokenSource(token);
        int id = Interlocked.Increment(ref this.connection);
        try
        {
            if (Volatile.Read(ref this.paused) is { } gate)
            {
                await gate.Task.WaitAsync(token);
            }

            await upstream.ConnectAsync(IPAddress.Loopback, this.port, token);
            upstream.NoDelay = downstream.NoDelay = true;
            upstream.LingerState = downstream.LingerState = new LingerOption(true, 0);
            var input = downstream.GetStream();
            var output = upstream.GetStream();
            this.active.TryAdd(id, (downstream, upstream));
            if (Volatile.Read(ref this.paused) is not null)
            {
                return;
            }

            await Task.WhenAll(this.ForwardAsync(input, output, lifetime, id * 2),
                this.ForwardAsync(output, input, lifetime, (id * 2) + 1));
        }
        catch (OperationCanceledException) when (token.IsCancellationRequested || lifetime.IsCancellationRequested)
        {
        }
        catch (Exception ex) when (ex is IOException or ObjectDisposedException or SocketException)
        {
            Console.WriteLine($"worker link {id} closed {ex.GetType().Name} at {DateTimeOffset.UtcNow:O}");
        }
        finally
        {
            this.active.TryRemove(id, out _);
        }
    }

    private async Task ForwardAsync(Stream source, Stream destination, CancellationTokenSource lifetime, int direction)
    {
        var random = new Random(752 + direction);
        var buffer = new byte[32768];
        try
        {
            while (await source.ReadAsync(buffer, lifetime.Token) is > 0 and var count)
            {
                await this.DelayBufferAsync(random, lifetime.Token);
                await destination.WriteAsync(buffer.AsMemory(0, count), lifetime.Token);
            }
        }
        finally
        {
            await lifetime.CancelAsync();
        }
    }

    private Task DelayBufferAsync(Random random, CancellationToken token)
    {
        int maximum = Volatile.Read(ref this.jitter);
        if (maximum == 0)
        {
            return Task.CompletedTask;
        }

        Interlocked.Increment(ref this.delays);
        return Task.Delay(random.Next(1, maximum + 1), token);
    }
}
