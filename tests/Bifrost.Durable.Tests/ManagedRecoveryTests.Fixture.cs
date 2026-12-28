using System.Net;
using System.Net.Sockets;

using Bifrost.Postgres;
using Npgsql;

using Bifrost.Durable.Workflow.Recovery;
using Bifrost.Schema;

namespace Bifrost.Durable.Tests;

/// <summary>Disposable databases on two PostgreSQL clusters and a switchable TCP route for managed recovery tests.</summary>
internal static class ManagedRecoveryFixture
{
    internal const string PrimaryVariable = "BIFROST_ALLOCATION_TEST_CONN";
    internal const string StandbyVariable = "BIFROST_RECOVERY_CONTROL_TEST_CONN";

    internal static string Primary => Environment.GetEnvironmentVariable(PrimaryVariable)!;

    internal static string Standby => Environment.GetEnvironmentVariable(StandbyVariable)!;

    /// <summary>Creates a migrated workload database on the cluster and returns its connection string.</summary>
    /// <remarks>Pass the same name on two clusters so one routed connection string reaches either database.</remarks>
    internal static async Task<string> CreateDatabaseAsync(string cluster, bool effects = false, string? name = null)
    {
        name ??= $"managed_{Guid.NewGuid():N}";
        await using (var admin = BifrostNpgsqlDataSourceDefaults.CreatePooled(cluster))
        await using (var create = admin.CreateCommand(Bifrost.Tests.Shared.AsyncResourceStack.CreateDatabaseSql(name)))
        {
            await create.ExecuteNonQueryAsync();
        }

        var connection = new NpgsqlConnectionStringBuilder(cluster) { Database = name, Pooling = false }.ConnectionString;
        await using var workload = BifrostNpgsqlDataSourceDefaults.CreatePooled(connection);
        await using var openScope = await WorkflowConnectionScope.OpenAsync(workload);
        var open = openScope.Connection;
        await using var transaction = await open.BeginTransactionAsync();
        await SchemaMigrator.ApplyAsync("allocator", SchemaMigrator.CurrentTarget("allocator"), transaction);
        if (effects)
        {
            await SchemaMigrator.ApplyAsync("effects", SchemaMigrator.CurrentTarget("effects"), transaction);
        }

        await FencedCommit.CommitOnceAsync(transaction);
        return connection;
    }

    /// <summary>Drops a database created by <see cref="CreateDatabaseAsync"/>.</summary>
    internal static async Task DropDatabaseAsync(string connection)
    {
        var builder = new NpgsqlConnectionStringBuilder(connection);
        var name = builder.Database ?? throw new InvalidOperationException("Missing test database name.");
        builder.Database = "postgres";
        await using var admin = BifrostNpgsqlDataSourceDefaults.CreatePooled(builder.ConnectionString);
        await using var drop = admin.CreateCommand($"DROP DATABASE IF EXISTS {PgIdentifier.Quote(name)} WITH (FORCE)");
        await drop.ExecuteNonQueryAsync();
    }

    /// <summary>Builds a gate with a private high-water directory and a short drain.</summary>
    internal static ManagedRecoveryRuntimeGate Gate(NpgsqlDataSource workload, string installation, string highWater,
        ManagedCommitAcknowledgment acknowledgment = ManagedCommitAcknowledgment.Synchronous, IEffectDestinationObserver? observer = null) =>
        new(workload, new ManagedRecoveryOptions
        {
            Installation = installation,
            Acknowledgment = acknowledgment,
            AutomaticFailover = true,
            RecoveryWindow = TimeSpan.FromDays(7),
            DrainTimeout = TimeSpan.FromSeconds(2),
            HighWaterDirectory = highWater,
            Observer = observer,
        });

    /// <summary>Gets a fresh directory for one host's high-water file.</summary>
    internal static string HighWaterDirectory() => Path.Combine(Path.GetTempPath(), $"bifrost-managed-{Guid.NewGuid():N}");

    /// <summary>Executes one SQL statement and returns its scalar result.</summary>
    internal static async Task<object?> ScalarAsync(string connection, string sql)
    {
        await using var dataSource = BifrostNpgsqlDataSourceDefaults.CreatePooled(connection);
        await using var command = dataSource.CreateCommand(sql);
        return await command.ExecuteScalarAsync();
    }

    /// <summary>Skips unless two disposable PostgreSQL clusters are configured.</summary>
    internal sealed class TwoClustersRequiredAttribute()
        : SkipAttribute($"Set {PrimaryVariable} and {StandbyVariable} to two disposable PostgreSQL clusters")
    {
        public override Task<bool> ShouldSkip(TestRegisteredContext testContext) =>
            Task.FromResult(string.IsNullOrWhiteSpace(Environment.GetEnvironmentVariable(PrimaryVariable)) ||
                string.IsNullOrWhiteSpace(Environment.GetEnvironmentVariable(StandbyVariable)));
    }

    /// <summary>A local TCP route that a test switches between servers, as a provider endpoint does on failover.</summary>
    internal sealed class Route : IAsyncDisposable
    {
        private readonly TcpListener listener = new(IPAddress.Loopback, 0);
        private readonly CancellationTokenSource stop = new();
        private readonly List<TcpClient> open = [];
        private readonly Lock sync = new();
        private readonly Task accepting;
        private DnsEndPoint target;

        internal Route(string connection)
        {
            this.target = EndPointOf(connection);
            this.listener.Start();
            this.accepting = this.AcceptAsync();
        }

        internal int Port => ((IPEndPoint)this.listener.LocalEndpoint).Port;

        /// <summary>Returns the connection string with its host and port replaced by this route.</summary>
        internal string Through(string connection) =>
            new NpgsqlConnectionStringBuilder(connection) { Host = "127.0.0.1", Port = this.Port, Pooling = false }.ConnectionString;

        /// <summary>Sends new sessions to another server and closes every open session.</summary>
        internal void SwitchTo(string connection)
        {
            lock (this.sync)
            {
                this.target = EndPointOf(connection);
                foreach (var client in this.open)
                {
                    client.Dispose();
                }

                this.open.Clear();
            }
        }

        public async ValueTask DisposeAsync()
        {
            await this.stop.CancelAsync();
            this.listener.Stop();
            this.SwitchTo("Host=127.0.0.1;Port=1");
            try
            {
#pragma warning disable VSTHRD003
                await this.accepting;
#pragma warning restore VSTHRD003
            }
            catch (OperationCanceledException)
            {
            }
            catch (SocketException)
            {
            }

            this.stop.Dispose();
        }

        private static DnsEndPoint EndPointOf(string connection)
        {
            var builder = new NpgsqlConnectionStringBuilder(connection);
            return new(builder.Host!, builder.Port);
        }

        private async Task AcceptAsync()
        {
            while (!this.stop.IsCancellationRequested)
            {
                var inbound = await this.listener.AcceptTcpClientAsync(this.stop.Token);
                DnsEndPoint destination;
                lock (this.sync)
                {
                    destination = this.target;
                }

                var outbound = new TcpClient();
                try
                {
                    await outbound.ConnectAsync(destination.Host, destination.Port, this.stop.Token);
                }
                catch (SocketException)
                {
                    inbound.Dispose();
                    outbound.Dispose();
                    continue;
                }

                lock (this.sync)
                {
                    this.open.Add(inbound);
                    this.open.Add(outbound);
                }

                _ = PumpAsync(inbound, outbound);
                _ = PumpAsync(outbound, inbound);
            }
        }

        private static async Task PumpAsync(TcpClient from, TcpClient to)
        {
            try
            {
                await from.GetStream().CopyToAsync(to.GetStream());
            }
            catch (Exception error) when (error is IOException or ObjectDisposedException or InvalidOperationException or SocketException)
            {
            }
            finally
            {
                from.Dispose();
                to.Dispose();
            }
        }
    }
}
