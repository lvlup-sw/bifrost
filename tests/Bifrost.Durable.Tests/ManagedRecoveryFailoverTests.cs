using System.Collections.Concurrent;

using Npgsql;

using Bifrost.Durable.Workflow.Recovery;
using static Bifrost.Durable.Tests.ManagedRecoveryFixture;

namespace Bifrost.Durable.Tests;

/// <summary>Switches a managed workload endpoint between two PostgreSQL clusters during a run, as a provider failover does.</summary>
[ManagedRecoveryFixture.TwoClustersRequired]
public sealed class ManagedRecoveryFailoverTests
{
    [Test]
    public async Task Failover_DuringARun_RenewsInProcessRefusesStaleSendsAndSendsNoEffectTwiceDifferently()
    {
        var name = $"managed_{Guid.NewGuid():N}";
        var primary = await CreateDatabaseAsync(Primary, name: name);
        var standby = await CreateDatabaseAsync(Standby, name: name);
        try
        {
            await using var route = new Route(primary);
            await using var workload = NpgsqlDataSource.Create(route.Through(primary));
            var host = Gate(workload, "failover", HighWaterDirectory());
            var follower = Gate(workload, "failover", HighWaterDirectory());
            var session = new RecoveryRuntimeSession(host, new RecoveryEpoch("failover", 1));
            var before = await host.StartAsync();
            await follower.StartAsync();
            await CopyEpochRowAsync(primary, standby);

            var destination = new ConcurrentDictionary<int, ConcurrentBag<string>>();
            var refused = 0;
            using var switched = new SemaphoreSlim(0);

            async Task SendAsync(int effect)
            {
                while (true)
                {
                    var epoch = session.Epoch;
                    try
                    {
                        await host.VerifySendAsync(epoch, CancellationToken.None);
                        destination.GetOrAdd(effect, _ => []).Add($"payload-{effect}");
                        return;
                    }
                    catch (RecoveryGateException)
                    {
                        Interlocked.Increment(ref refused);
                    }
                    catch (NpgsqlException)
                    {
                    }
                }
            }

            var senders = Enumerable.Range(0, 40).Select(async effect =>
            {
                if (effect == 20)
                {
                    await switched.WaitAsync();
                    switched.Release();
                }

                await SendAsync(effect);
            }).ToList();
            await Task.WhenAll(senders.Take(20));
            route.SwitchTo(standby);
            switched.Release();
            await Task.WhenAll(senders);

            await Assert.That(session.Epoch.Value).IsGreaterThan(before.Value);
            await Assert.That(host.RenewalCount).IsEqualTo(1L);
            await Assert.That(refused).IsGreaterThanOrEqualTo(1);
            await Assert.That(destination.Count).IsEqualTo(40);
            await Assert.That(destination.Values.All(payloads => payloads.Distinct().Count() == 1)).IsTrue();
            await Assert.That(await ScalarAsync(standby, "SELECT epoch FROM bifrost_allocation.managed_epoch")).IsEqualTo(session.Epoch.Value);

            await Assert.ThrowsAsync<RecoveryGateException>(() => follower.VerifySendAsync(before, CancellationToken.None));
            await Assert.That(follower.CurrentEpoch).IsEqualTo(session.Epoch);
            await follower.VerifySendAsync(session.Epoch, CancellationToken.None);
        }
        finally
        {
            await DropDatabaseAsync(primary);
            await DropDatabaseAsync(standby);
        }
    }

    [Test]
    public async Task Failover_PermitInFlight_StaleWriteIsRefusedAtCommit()
    {
        var name = $"managed_{Guid.NewGuid():N}";
        var primary = await CreateDatabaseAsync(Primary, name: name);
        var standby = await CreateDatabaseAsync(Standby, name: name);
        try
        {
            await using var route = new Route(primary);
            await using var workload = NpgsqlDataSource.Create(route.Through(primary));
            var host = Gate(workload, "in-flight", HighWaterDirectory());
            var epoch = await host.StartAsync();
            await CopyEpochRowAsync(primary, standby);
            var permit = await host.EnterAsync(epoch, new RecoveryScope("tenant", "scope"), RecoveryMutation.WorkflowWrite, Guid.NewGuid());
            route.SwitchTo(standby);

            var renewal = Task.Run(async () =>
            {
                while (true)
                {
                    try
                    {
                        await host.VerifySendAsync(epoch, CancellationToken.None);
                    }
                    catch (RecoveryGateException)
                    {
                        return;
                    }
                    catch (NpgsqlException)
                    {
                    }
                }
            });
            await Task.Delay(TimeSpan.FromMilliseconds(200));
            await Assert.That(renewal.IsCompleted).IsFalse();
            await using (var open = await workload.OpenConnectionAsync())
            await using (var transaction = await open.BeginTransactionAsync())
            {
                await PostgresRecoveryRuntimeGate.StageWorkloadReceiptAsync(transaction, permit, CancellationToken.None);
            }

            await permit.DisposeAsync();
            await renewal;
            await using var later = await workload.OpenConnectionAsync();
            await using var stale = await later.BeginTransactionAsync();
            await Assert.ThrowsAsync<RecoveryGateException>(() =>
                PostgresRecoveryRuntimeGate.StageWorkloadReceiptAsync(stale, permit, CancellationToken.None));
            await Assert.That(host.CurrentEpoch!.Value).IsEqualTo(epoch.Value + 1);
        }
        finally
        {
            await DropDatabaseAsync(primary);
            await DropDatabaseAsync(standby);
        }
    }

    private static async Task CopyEpochRowAsync(string from, string to)
    {
        await using var source = NpgsqlDataSource.Create(from);
        await using var read = source.CreateCommand("""
            SELECT installation, epoch, server_address, server_port, system_identifier, endpoint_generation,
                   acknowledgment, automatic_failover, recovery_window, require_lossless_failover, moved_at
            FROM bifrost_allocation.managed_epoch
            """);
        await using var reader = await read.ExecuteReaderAsync();
        await using var target = NpgsqlDataSource.Create(to);
        while (await reader.ReadAsync())
        {
            await using var write = target.CreateCommand("""
                INSERT INTO bifrost_allocation.managed_epoch
                    (installation, epoch, server_address, server_port, system_identifier, endpoint_generation,
                     acknowledgment, automatic_failover, recovery_window, require_lossless_failover, moved_at)
                VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11)
                """);
            for (int i = 0; i < reader.FieldCount; i++)
            {
                write.Parameters.Add(new NpgsqlParameter { Value = reader.GetValue(i) });
            }

            await write.ExecuteNonQueryAsync();
        }
    }
}
