using System.Diagnostics;
using System.Text.Json;

using Bifrost.Durable.Allocation;
using Bifrost.Durable.Workflow.Recovery;
using Bifrost.Execution.Continuation;

using Bifrost.Postgres;
using Npgsql;

namespace Bifrost.Durable.Tests;

[PostgresAllocatorTests.SkipIfNoAllocationDatabase]
[Bifrost.Conventions.LockWaitTimingControl]
public sealed class RecoveryPartitionTests
{
    private const string Configuration = "BIFROST_TEST_PARTITION_CHILD";
    private static readonly TimeSpan Lease = TimeSpan.FromSeconds(3);

    [Test]
    [Property("Consumer", "100")]
    public async Task ControlPartitionChangesOwner()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(45));
        var token = timeout.Token;
        if (Environment.GetEnvironmentVariable(Configuration) is { } child)
        {
            await ProcessJsonSerializerAsync(token, child);
            return;
        }

        await using var db = await WorkflowTransactionTests.OwnedDatabase.CreateAsync(token);
        await using var source = BifrostNpgsqlDataSourceDefaults.CreatePooled(db.ConnectionString);
        var owner = new RecoveryPartition(source, "tenant", "control");
        await owner.InstallAsync(token);
        await using var pending = source.CreateCommand("""
            CREATE TABLE decisions(id int PRIMARY KEY, settlements int DEFAULT 0);
            INSERT INTO decisions(id) SELECT generate_series(1, 50)
            """);
        await pending.ExecuteNonQueryAsync(token);
        var original = await LoseOwnerAsync(db.ConnectionString, "control", "batch", token);
        await Assert.That(await owner.AcquireAsync("batch", Lease, 2, token)).IsNull();
        await WaitForExpiryAsync(source, original, token);
        var contenders = await Task.WhenAll(Enumerable.Range(0, 6).Select(_ =>
            new RecoveryPartition(source, "tenant", "control").AcquireAsync("batch", Lease, 2, token)));
        var successor = contenders.Single(x => x is not null) ?? throw new InvalidOperationException("Expected non-null value.");
        await Assert.That(successor.Generation).IsEqualTo(original.Generation + 1);
        await Assert.That(await owner.SettleAsync(original, SettleAsync, token)).IsFalse();
        await Assert.That(await owner.SettleAsync(successor with { Revision = "other" }, SettleAsync, token)).IsFalse();
        var results = await Task.WhenAll(owner.SettleAsync(successor, SettleAsync, token),
            owner.SettleAsync(successor, SettleAsync, token));
        await Assert.That(results.Count(x => x)).IsEqualTo(1);
        await using var check = source.CreateCommand("SELECT count(*) FROM decisions WHERE settlements=1");
        await Assert.That(await check.ExecuteScalarAsync(token)).IsEqualTo(50L);

        static async Task SettleAsync(NpgsqlTransaction tx, CancellationToken ct)
        {
            await using var sql = new NpgsqlCommand("UPDATE decisions SET settlements=settlements+1", tx.Connection, tx);
            await sql.ExecuteNonQueryAsync(ct);
        }

        static async ValueTask ProcessJsonSerializerAsync(CancellationToken token, string child)
        {
            var request = JsonSerializer.Deserialize<Child>(child) ?? throw new InvalidOperationException("Expected non-null value.");
            await using var store = BifrostNpgsqlDataSourceDefaults.CreatePooled(request.Database);
            var partition = new RecoveryPartition(store, "tenant", request.Partition);
            var acquired = (await partition.WaitForLeaseAsync(request.Revision,
                request.Partition == "control" ? Lease : TimeSpan.FromMilliseconds(350), 2, token)) ?? throw new InvalidOperationException("Expected non-null value.");
            if (request.Partition == "definitions")
            {
                try
                {
                    await partition.LoadDefinitionAsync(acquired, ParseAsync, token);
                    throw new InvalidOperationException("Bad definition unexpectedly loaded.");
                }
                catch (JsonException)
                {
                    await PublishAsync(acquired, request.Path, token);
                    Environment.Exit(17);
                }
            }

            if (request.Partition == "visit")
            {
                var first = new TaskCompletionSource();
                var second = new TaskCompletionSource();
                var blocked = Task.WhenAll(WaitAsync(first, second), WaitAsync(second, first));
                await PublishAsync(acquired, request.Path, token);
                await blocked.WaitAsync(token);
            }

            await PublishAsync(acquired, request.Path, token);
            if (request.Partition == "stalled")
            {
                while (!File.Exists(request.Path + ".resume")) await Task.Delay(10, token);
                if (await partition.SettleAsync(acquired, (_, _) => throw new InvalidOperationException("Stale write"), token))
                    throw new InvalidOperationException("Obsolete owner retained authority.");
                return;
            }

            await Bifrost.Tests.Shared.DeterministicLatch.WaitUntilCanceledAsync(token);
            return;
        }
    }

    private static Task<JsonElement> ParseAsync(string revision, CancellationToken token)
    {
        token.ThrowIfCancellationRequested();
        return Task.FromResult(JsonSerializer.Deserialize<JsonElement>(revision));
    }

    [Test]
    [Property("Consumer", "120")]
    public async Task DefinitionFaultIsQuarantined()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(45));
        var token = timeout.Token;
        await using var db = await WorkflowTransactionTests.OwnedDatabase.CreateAsync(token);
        await using var source = BifrostNpgsqlDataSourceDefaults.CreatePooled(db.ConnectionString);
        const string broken = "{broken";
        var partition = new RecoveryPartition(source, "tenant", "definitions");
        await partition.InstallAsync(token);
        var good = (await partition.AcquireAsync("""{"version":1}""", Lease, 2, token)) ?? throw new InvalidOperationException("Expected non-null value.");
        await Assert.That(await partition.LoadDefinitionAsync(good, ParseAsync, token)).IsTrue();
        for (int attempt = 0; attempt < 2; attempt++)
        {
            var old = await LoseOwnerAsync(db.ConnectionString, "definitions", broken, token);
            await WaitForExpiryAsync(source, old, token);
            await Assert.That(((await partition.ReadDefinitionAsync(token)) ?? throw new InvalidOperationException("Expected non-null value.")).GetProperty("version").GetInt32()).IsEqualTo(1);
        }

        await using var reopened = BifrostNpgsqlDataSourceDefaults.CreatePooled(db.ConnectionString);
        var peer = new RecoveryPartition(reopened, "tenant", "definitions");
        await Assert.That(await peer.IsQuarantinedAsync(broken, token)).IsTrue();
        await Assert.That(await peer.AcquireAsync(broken, Lease, 20, token)).IsNull();
        var fix = (await peer.AcquireAsync("""{"version":2}""", Lease, 2, token)) ?? throw new InvalidOperationException("Expected non-null value.");
        await Assert.That(await peer.LoadDefinitionAsync(fix, ParseAsync, token)).IsTrue();
        await Assert.That(await peer.LoadDefinitionAsync(good, ParseAsync, token)).IsFalse();
        await Assert.That(((await peer.ReadDefinitionAsync(token)) ?? throw new InvalidOperationException("Expected non-null value.")).GetProperty("version").GetInt32()).IsEqualTo(2);
        await Assert.That(await peer.IsQuarantinedAsync(broken, token)).IsTrue();
    }

    [Test]
    [Property("Consumer", "114")]
    public async Task StalledReplicaIsReplaced()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(45));
        var token = timeout.Token;
        await using var db = await WorkflowTransactionTests.OwnedDatabase.CreateAsync(token);
        await using var source = BifrostNpgsqlDataSourceDefaults.CreatePooled(db.ConnectionString);
        var partition = new RecoveryPartition(source, "tenant", "stalled");
        var other = new RecoveryPartition(source, "tenant", "unaffected");
        await partition.InstallAsync(token);
        await using var install = source.CreateCommand("CREATE TABLE progress(id bigint GENERATED ALWAYS AS IDENTITY)");
        await install.ExecuteNonQueryAsync(token);
        for (int cycle = 0; cycle < 2; cycle++)
        {
            await LoseOwnerAsync(db.ConnectionString, "stalled", "revision", token, async lost =>
            {
                await using var replacement = BifrostNpgsqlDataSourceDefaults.CreatePooled(db.ConnectionString);
                var peer = new RecoveryPartition(replacement, "tenant", "stalled");
                var waiting = peer.WaitForLeaseAsync("revision", Lease, 2, token);
                var independent = (await other.AcquireAsync("revision", Lease, 2, token)) ?? throw new InvalidOperationException("Expected non-null value.");
                await Assert.That(await other.SettleAsync(independent, AdvanceAsync, token)).IsTrue();
                var successor = (await waiting) ?? throw new InvalidOperationException("Expected non-null value.");
                await Assert.That(successor.Generation).IsGreaterThan(lost.Generation);
                await Assert.That(await peer.SettleAsync(successor, AdvanceAsync, token)).IsTrue();
            });
            var returned = (await partition.AcquireAsync("revision", Lease, 2, token)) ?? throw new InvalidOperationException("Expected non-null value.");
            await Assert.That(await partition.SettleAsync(returned, AdvanceAsync, token)).IsTrue();
        }

        await using var check = source.CreateCommand("SELECT count(*) FROM progress");
        await Assert.That(await check.ExecuteScalarAsync(token)).IsEqualTo(6L);

        static async Task AdvanceAsync(NpgsqlTransaction tx, CancellationToken ct)
        {
            await using var sql = new NpgsqlCommand("INSERT INTO progress DEFAULT VALUES", tx.Connection, tx);
            await sql.ExecuteNonQueryAsync(ct);
        }
    }

    private static async Task WaitAsync(TaskCompletionSource blocked, TaskCompletionSource signal)
    {
        await blocked.Task.WaitAsync(TimeSpan.FromMinutes(1));
        signal.SetResult();
    }

    private static async Task PublishAsync(RecoveryLease lease, string path, CancellationToken token)
    {
        await File.WriteAllTextAsync(path + ".tmp", JsonSerializer.Serialize(lease), token);
        File.Move(path + ".tmp", path);
    }

    private static async Task WaitForExpiryAsync(NpgsqlDataSource source, RecoveryLease owner, CancellationToken token)
    {
        await using var expired = source.CreateCommand("SELECT clock_timestamp() >= $1");
        PgParamBuilder.For(expired.Parameters).TimestampTz(owner.ExpiresAt);
        while (await expired.ExecuteScalarAsync(token) is not true) await Task.Delay(25, token);
    }

    internal static async Task<RecoveryLease> LoseOwnerAsync(string database, string name, string revision, CancellationToken token, Func<RecoveryLease, Task>? replace = null)
    {
        var directory = Directory.CreateTempSubdirectory("bifrost-control-");
        var path = Path.Combine(directory.FullName, "owner");
        var start = new ProcessStartInfo("dotnet")
        {
            UseShellExecute = false,
            ArgumentList =
            {
                typeof(RecoveryPartitionTests).Assembly.Location, "--treenode-filter",
                "/*/*/RecoveryPartitionTests/" + nameof(ControlPartitionChangesOwner),
            },
            Environment = { [Configuration] = JsonSerializer.Serialize(new Child(database, path, name, revision)) },
        };
        using var worker = Bifrost.Tests.Shared.AsyncResourceStack.StartTrackedProcess(start) ?? throw new InvalidOperationException("Expected non-null value.");
        try
        {
            while (!File.Exists(path))
            {
                if (worker.HasExited && !File.Exists(path)) throw new InvalidOperationException("Owner failed before acquisition.");
                await Task.Delay(15, token);
            }

            if (replace is not null)
            {
                await replace(JsonSerializer.Deserialize<RecoveryLease>(await File.ReadAllTextAsync(path, token)) ?? throw new InvalidOperationException("Expected non-null value."));
                await File.WriteAllTextAsync(path + ".resume", "resume", token);
            }
            else if (name != "definitions")
            {
                worker.Kill(entireProcessTree: true);
            }

            await worker.WaitForExitAsync(token);
            if (replace is not null) await Assert.That(worker.ExitCode).IsEqualTo(0);
            else if (name == "definitions") await Assert.That(worker.ExitCode).IsEqualTo(17);
            else await Assert.That(worker.ExitCode).IsNotEqualTo(0);
            return TestValue.Required(JsonSerializer.Deserialize<RecoveryLease>(await File.ReadAllTextAsync(path, token)));
        }
        finally
        {
            if (!worker.HasExited) worker.Kill(entireProcessTree: true);
            await worker.WaitForExitAsync();
            directory.Delete(recursive: true);
        }
    }

    private sealed record Child(string Database, string Path, string Partition, string Revision);
}
