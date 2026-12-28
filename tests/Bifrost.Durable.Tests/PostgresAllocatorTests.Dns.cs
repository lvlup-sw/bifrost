using System.Buffers.Binary;
using System.Diagnostics;
using System.Net;
using System.Net.Sockets;

using Bifrost.Durable.Allocation;

using Bifrost.Postgres;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Npgsql;

namespace Bifrost.Durable.Tests;

[Bifrost.Conventions.LockWaitTimingControl]
public sealed partial class PostgresAllocatorTests
{
    // Only loopback exists in this private network namespace. Both the resolver settings
    // and the trust-authenticated throwaway database disappear with the containers.
    [Test]
    [RequiresP1Probe]
    public async Task PollingRecoversAfterDnsLoss()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromMinutes(2));
        var ct = timeout.Token;
        if (Environment.GetEnvironmentVariable("BIFROST_DNS_CHILD") == "1")
        {
            await this.WithdrawRecordAsync(ct);
            return;
        }

        var store = "bifrost-dns-" + Guid.NewGuid().ToString("N");
        var worker = store + "-worker";
        try
        {
            await PodmanAsync(ct, "run", "-d", "--network=none", "--name", store, "-e", "POSTGRES_HOST_AUTH_METHOD=trust",
                "docker.io/library/postgres:16");
            await PodmanAsync(ct, "create", "--network=container:" + store, "--name", worker,
                "-e", "BIFROST_DNS_CHILD=1", "-e", DatabaseVariable + "=Host=127.0.0.1;Username=postgres;Database=postgres",
                "mcr.microsoft.com/dotnet/sdk:10.0", "sh", "-ec",
                "printf 'nameserver 127.0.0.1\\noptions timeout:1 attempts:1\\n' > /etc/resolv.conf; " +
                "exec dotnet /test/Bifrost.Durable.Tests.dll --treenode-filter '/*/*/PostgresAllocatorTests/PollingRecoversAfterDnsLoss'");
            await PodmanAsync(ct, "cp", AppContext.BaseDirectory.TrimEnd('/'), worker + ":/test");
            await PodmanAsync(ct, "exec", store, "sh", "-ec", "until pg_isready -h 127.0.0.1 -U postgres; do sleep .2; done");
            var output = await PodmanAsync(ct, "start", "--attach", worker);
            if (!output.Contains("succeeded: 1", StringComparison.Ordinal))
                throw new InvalidOperationException(output);
        }
        finally
        {
            using var cleanup = new CancellationTokenSource(TimeSpan.FromSeconds(25));
            await PodmanAsync(cleanup.Token, "rm", "-f", "-v", "--ignore", worker);
            await PodmanAsync(cleanup.Token, "rm", "-f", "-v", "--ignore", store);
        }
    }

    private static async Task<string> PodmanAsync(CancellationToken token, params string[] args)
    {
        var info = new ProcessStartInfo("podman") { RedirectStandardOutput = true, RedirectStandardError = true };
        foreach (var arg in args) info.ArgumentList.Add(arg);
        using var process = Bifrost.Tests.Shared.AsyncResourceStack.StartTrackedProcess(info) ?? throw new InvalidOperationException("Expected non-null value.");
        using var kill = token.Register(() => { if (!process.HasExited) process.Kill(); });
        var output = process.StandardOutput.ReadToEndAsync(token);
        var errors = process.StandardError.ReadToEndAsync(token);
        await process.WaitForExitAsync(token);
        var result = await output + await errors;
        if (process.ExitCode != 0) throw new InvalidOperationException(result);
        return result;
    }

    private async Task WithdrawRecordAsync(CancellationToken ct)
    {
        using var resolver = new UdpClient(new IPEndPoint(IPAddress.Loopback, 53));
        using var stop = CancellationTokenSource.CreateLinkedTokenSource(ct);
        int unavailable = 0, refused = 0, resolved = 0, handled = 0;
        var serving = ServeAsync(stop.Token);
        try
        {
            var config = new NpgsqlConnectionStringBuilder(Environment.GetEnvironmentVariable(DatabaseVariable)) { Pooling = false };
            await using var adminScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(config.ConnectionString, ct);
            var admin = adminScope.Connection;
            await using (var tx = await admin.BeginTransactionAsync(ct))
            {
                await this.allocator.InitializeAsync(tx, ct);
                await this.allocator.SetGenerationAsync(tx, "tenant", DrainPool, 1, ct);
                await FencedCommit.CommitOnceAsync(tx, ct);
            }

            config.ApplicationName = "dns-poller";
            config.Host = "p1-store.test";
            var builder = Host.CreateApplicationBuilder();
            builder.Logging.ClearProviders();
            builder.Services.AddSingleton(_ => BifrostNpgsqlDataSourceDefaults.CreatePooled(config.ConnectionString));
            builder.Services.AddBifrostPostgresWorkDispatcher(DrainPool, DrainLimits, (_, _, _) =>
            {
                Interlocked.Increment(ref handled);
                return ValueTask.FromResult(Success);
            }, options =>
            {
                options.WorkerCount = 1;
                options.EnableListenNotifyWake = false;
                options.PollDelay = TimeSpan.FromMilliseconds(40);
            });
            using var host = builder.Build();
            await host.StartAsync(ct);
            var dispatcher = host.Services.GetRequiredKeyedService<PostgresWorkDispatcher>(DrainPool);
            var requests = DrainRequests(2);
            await EnqueueAsync(requests[0]);
            while (dispatcher.CompletedCount < 1) await Task.Delay(25, ct);
            Volatile.Write(ref unavailable, 1);
            await using var sever = new NpgsqlCommand(
                "SELECT pg_terminate_backend(pid, 3000) FROM pg_stat_activity WHERE application_name='dns-poller'", admin);
            await sever.ExecuteNonQueryAsync(ct);
            while (Volatile.Read(ref refused) == 0) await Task.Delay(25, ct);
            await EnqueueAsync(requests[1]);
            await Task.Delay(TimeSpan.FromSeconds(2), ct);
            await Assert.That(Volatile.Read(ref refused) is > 0 and <= 20).IsTrue();
            await Assert.That(Volatile.Read(ref handled)).IsEqualTo(1);
            var before = Volatile.Read(ref resolved);
            Volatile.Write(ref unavailable, 0);
            using var recovery = CancellationTokenSource.CreateLinkedTokenSource(ct);
            recovery.CancelAfter(TimeSpan.FromSeconds(12));
            while (dispatcher.CompletedCount < 2) await Task.Delay(25, recovery.Token);
            await Assert.That(Volatile.Read(ref resolved)).IsGreaterThan(before);
            await host.StopAsync(ct);
            await Assert.That(Volatile.Read(ref handled)).IsEqualTo(2);
            await using var check = new NpgsqlCommand(
                "SELECT count(*) FROM bifrost_allocation.intent WHERE outcome_kind=1 AND lease_id IS NULL", admin);
            await Assert.That(await check.ExecuteScalarAsync(ct)).IsEqualTo(2L);

            async Task EnqueueAsync(AllocationRequest request)
            {
                await using var tx = await admin.BeginTransactionAsync(ct);
                await this.allocator.RecordWorkflowIntentAsync(tx, request, DrainPending, 0, DrainLimits, ct);
                await FencedCommit.CommitOnceAsync(tx, ct);
            }
        }
        finally
        {
            await stop.CancelAsync();
            try
            {
                await serving;
            }
            catch (OperationCanceledException) when (stop.IsCancellationRequested)
            {
            }
        }

        async Task ServeAsync(CancellationToken token)
        {
            while (true)
            {
                var query = await resolver.ReceiveAsync(token);
                var packet = query.Buffer;
                ReadOnlyMemory<byte> name = "\u0008p1-store\u0004test\0"u8.ToArray();
                var end = 12 + name.Length + 4;
                if (packet.Length < end || !packet.AsSpan(12, name.Length).SequenceEqual(name.Span)) continue;
                bool missing = Volatile.Read(ref unavailable) != 0;
                bool ipv4 = BinaryPrimitives.ReadUInt16BigEndian(packet.AsSpan(end - 4)) == 1;
                bool answer = !missing && ipv4;
                var reply = new byte[end + (answer ? 16 : 0)];
                packet.AsSpan(0, end).CopyTo(reply);
                reply[2] = 0x81;
                reply[3] = missing ? (byte)0x83 : (byte)0x80;
                reply.AsSpan(6, 6).Clear();
                if (answer)
                {
                    reply[7] = 1;
                    byte[] record = [192, 12, 0, 1, 0, 1, 0, 0, 0, 0, 0, 4, 127, 0, 0, 1];
                    record.CopyTo(reply, end);
                    Interlocked.Increment(ref resolved);
                }
                else if (ipv4)
                {
                    Interlocked.Increment(ref refused);
                }

                await resolver.SendAsync(reply, query.RemoteEndPoint, token);
            }
        }
    }
}
