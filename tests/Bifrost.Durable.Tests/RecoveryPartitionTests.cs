using System.Diagnostics;
using System.Text.Json;

using Bifrost.Durable.Workflow.Recovery;

using Npgsql;

namespace Bifrost.Durable.Tests;

[PostgresAllocatorTests.SkipIfNoAllocationDatabase]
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
            var request = JsonSerializer.Deserialize<Child>(child)!;
            await using var store = NpgsqlDataSource.Create(request.Database);
            var partition = new RecoveryPartition(store, "tenant", request.Partition);
            var acquired = (await partition.AcquireAsync(request.Revision,
                request.Partition == "control" ? Lease : TimeSpan.FromMilliseconds(350), 2, token))!;
            if (request.Partition == "definitions")
            {
                try
                {
                    using var definition = JsonDocument.Parse(request.Revision);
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
            await Task.Delay(Timeout.Infinite, token);
            return;
        }

        await using var db = await WorkflowTransactionTests.OwnedDatabase.CreateAsync(token);
        await using var source = NpgsqlDataSource.Create(db.ConnectionString);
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
        var successor = contenders.Single(x => x is not null)!;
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
    }

    [Test]
    [Property("Consumer", "111")]
    public Task EvictionLoopStops() => VerifyQuarantineAsync("visit", "stuck");

    [Test]
    [Property("Consumer", "120")]
    public Task DefinitionFaultIsQuarantined() => VerifyQuarantineAsync("definitions", "{broken");

    [Test]
    [Property("Consumer", "114")]
    public async Task StalledReplicaIsReplaced()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(45));
        var token = timeout.Token;
        await using var db = await WorkflowTransactionTests.OwnedDatabase.CreateAsync(token);
        await using var source = NpgsqlDataSource.Create(db.ConnectionString);
        var partition = new RecoveryPartition(source, "tenant", "stalled");
        var other = new RecoveryPartition(source, "tenant", "unaffected");
        await partition.InstallAsync(token);
        await using var install = source.CreateCommand("CREATE TABLE progress(id bigint GENERATED ALWAYS AS IDENTITY)");
        await install.ExecuteNonQueryAsync(token);
        for (int cycle = 0; cycle < 2; cycle++)
        {
            var lost = await LoseOwnerAsync(db.ConnectionString, "stalled", "revision", token);
            var independent = (await other.AcquireAsync("revision", Lease, 2, token))!;
            await Assert.That(await other.SettleAsync(independent, AdvanceAsync, token)).IsTrue();
            await WaitForExpiryAsync(source, lost, token);
            await using var replacement = NpgsqlDataSource.Create(db.ConnectionString);
            var peer = new RecoveryPartition(replacement, "tenant", "stalled");
            var successor = (await peer.AcquireAsync("revision", Lease, 2, token))!;
            await Assert.That(await partition.SettleAsync(lost, AdvanceAsync, token)).IsFalse();
            await Assert.That(await peer.SettleAsync(successor, AdvanceAsync, token)).IsTrue();
            var returned = (await partition.AcquireAsync("revision", Lease, 2, token))!;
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

    private static async Task VerifyQuarantineAsync(string name, string revision)
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(45));
        var token = timeout.Token;
        await using var db = await WorkflowTransactionTests.OwnedDatabase.CreateAsync(token);
        await using var source = NpgsqlDataSource.Create(db.ConnectionString);
        var partition = new RecoveryPartition(source, "tenant", name);
        await partition.InstallAsync(token);
        await using var create = source.CreateCommand("CREATE TABLE active(name text PRIMARY KEY, version int); INSERT INTO active VALUES ('candidate',1)");
        await create.ExecuteNonQueryAsync(token);
        for (int i = 0; i < 2; i++)
        {
            var old = await LoseOwnerAsync(db.ConnectionString, name, revision, token);
            await WaitForExpiryAsync(source, old, token);
            await Assert.That(await partition.IsQuarantinedAsync(revision, token)).IsEqualTo(i == 1);
        }

        await using var reopened = NpgsqlDataSource.Create(db.ConnectionString);
        var peer = new RecoveryPartition(reopened, "tenant", name);
        await Assert.That(await peer.AcquireAsync(revision, Lease, 2, token)).IsNull();
        await Assert.That(await peer.AcquireAsync(revision, Lease, 20, token)).IsNull();
        var other = new RecoveryPartition(reopened, "tenant", "unrelated");
        var healthy = (await other.AcquireAsync("healthy", Lease, 2, token))!;
        await Assert.That(await other.SettleAsync(healthy, async (tx, ct) =>
        {
            await using var insert = new NpgsqlCommand("INSERT INTO active VALUES ('other',1)", tx.Connection, tx);
            await insert.ExecuteNonQueryAsync(ct);
        }, token)).IsTrue();
        await using var check = source.CreateCommand("SELECT sum(version) FROM active");
        await Assert.That(await check.ExecuteScalarAsync(token)).IsEqualTo(2L);
        var fixedLease = (await peer.AcquireAsync("2", Lease, 2, token))!;
        await Assert.That(await peer.IsQuarantinedAsync(revision, token)).IsTrue();
        await Assert.That(await peer.SettleAsync(fixedLease, async (tx, ct) =>
        {
            using var definition = JsonDocument.Parse(fixedLease.Revision);
            await using var update = new NpgsqlCommand("UPDATE active SET version=$1 WHERE name='candidate'", tx.Connection, tx);
            update.Parameters.AddWithValue(definition.RootElement.GetInt32());
            await update.ExecuteNonQueryAsync(ct);
        }, token)).IsTrue();
        await Assert.That(await check.ExecuteScalarAsync(token)).IsEqualTo(3L);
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
        expired.Parameters.AddWithValue(owner.ExpiresAt);
        while (await expired.ExecuteScalarAsync(token) is not true) await Task.Delay(25, token);
    }

    private static async Task<RecoveryLease> LoseOwnerAsync(string database, string name, string revision, CancellationToken token)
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
        using var worker = Process.Start(start)!;
        try
        {
            while (!File.Exists(path))
            {
                if (worker.HasExited && !File.Exists(path)) throw new InvalidOperationException("Owner failed before acquisition.");
                await Task.Delay(15, token);
            }

            if (name != "definitions") worker.Kill(entireProcessTree: true);
            await worker.WaitForExitAsync(token);
            if (name == "definitions") await Assert.That(worker.ExitCode).IsEqualTo(17);
            else await Assert.That(worker.ExitCode).IsNotEqualTo(0);
            return JsonSerializer.Deserialize<RecoveryLease>(await File.ReadAllTextAsync(path, token))!;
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
