using System.Collections.Concurrent;

using Bifrost.Postgres;
using Npgsql;

using Bifrost.Durable.Workflow.Recovery;
using static Bifrost.Durable.Tests.ManagedRecoveryFixture;

namespace Bifrost.Durable.Tests;

/// <summary>Switches a managed workload endpoint between two PostgreSQL clusters during a run, as a provider failover does.</summary>
[ManagedRecoveryFixture.TwoClustersRequired]
[Bifrost.Conventions.LockWaitTimingControl]
public sealed class ManagedRecoveryFailoverTests
{
    [Test]
    public async Task Failover_DuringARun_RenewsInProcessRefusesEverySendPreparedUnderTheOldEpoch()
    {
        var name = $"managed_{Guid.NewGuid():N}";
        var primary = await CreateDatabaseAsync(Primary, name: name);
        var standby = await CreateDatabaseAsync(Standby, name: name);
        try
        {
            await using var route = new Route(primary);
            await using var workload = BifrostNpgsqlDataSourceDefaults.CreatePooled(route.Through(primary));
            var host = Gate(workload, "failover", HighWaterDirectory());
            var follower = Gate(workload, "failover", HighWaterDirectory());
            var session = new RecoveryRuntimeSession(host, new RecoveryEpoch("failover", 1));
            var before = await host.StartAsync();
            await follower.StartAsync();
            await CopyEpochRowAsync(primary, standby);

            var destination = new ConcurrentDictionary<int, ConcurrentBag<long>>();
            var staleAttempts = 0;
            var refused = 0;

            async Task SendAsync(int effect, RecoveryEpoch? prepared)
            {
                for (int attempt = 0; attempt < 50; attempt++)
                {
                    var epoch = prepared ?? session.Epoch;
                    prepared = null;
                    try
                    {
                        await host.VerifySendAsync(epoch, CancellationToken.None);
                        destination.GetOrAdd(effect, _ => []).Add(epoch.Value);
                        return;
                    }
                    catch (RecoveryGateException)
                    {
                        Interlocked.Increment(ref refused);
                    }
                    catch (NpgsqlException)
                    {
                        await Task.Delay(TimeSpan.FromMilliseconds(20));
                    }
                }

                throw new InvalidOperationException($"Effect {effect} was not sent after 50 attempts.");
            }

            await Task.WhenAll(Enumerable.Range(0, 20).Select(effect => SendAsync(effect, null)));
            route.SwitchTo(standby);
            await Task.WhenAll(Enumerable.Range(20, 20).Select(effect =>
            {
                Interlocked.Increment(ref staleAttempts);
                return SendAsync(effect, before);
            }));

            await Assert.That(session.Epoch.Value).IsGreaterThan(before.Value);
            await Assert.That(host.RenewalCount).IsEqualTo(1L);
            await Assert.That(refused).IsGreaterThanOrEqualTo(staleAttempts);
            await Assert.That(destination.Count).IsEqualTo(40);
            await Assert.That(destination.Values.All(sends => sends.Count == 1)).IsTrue();
            await Assert.That(Enumerable.Range(0, 20).All(effect => destination[effect].Single() == before.Value)).IsTrue();
            await Assert.That(Enumerable.Range(20, 20).All(effect => destination[effect].Single() == session.Epoch.Value)).IsTrue();
            await Assert.That(await ScalarAsync(standby, "SELECT epoch FROM bifrost_allocation.managed_epoch")).IsEqualTo(session.Epoch.Value);

            await Assert.ThrowsAsync<RecoveryGateException>(() => follower.VerifySendAsync(before, CancellationToken.None));
            await Assert.That(follower.CurrentEpoch).IsEqualTo(session.Epoch);
            await follower.VerifySendAsync(session.Epoch, CancellationToken.None);
            if (RuntimeObservations.Directory is null)
            {
                return;
            }

            var current = (long)(await ScalarAsync(standby, "SELECT epoch FROM bifrost_allocation.managed_epoch"))!;
            RuntimeObservations.Save<int>("epochs",
            [
                [(int)before.Value, (int)current, (int)follower.CurrentEpoch!.Value, (int)host.RenewalCount],
                [.. destination.OrderBy(entry => entry.Key).Select(entry => (int)entry.Value.Single())],
            ]);
        }
        finally
        {
            await DropDatabaseAsync(primary);
            await DropDatabaseAsync(standby);
        }
    }

    [Test]
    public async Task Failover_PermitInFlight_StaleWriteIsRefusedAtCommitBeforeAndAfterRenewal()
    {
        var name = $"managed_{Guid.NewGuid():N}";
        var primary = await CreateDatabaseAsync(Primary, name: name);
        var standby = await CreateDatabaseAsync(Standby, name: name);
        try
        {
            await CreatePooledAsync(primary, standby);
        }
        finally
        {
            await DropDatabaseAsync(primary);
            await DropDatabaseAsync(standby);
        }

        static async ValueTask ProcessHostAsync(ManagedRecoveryRuntimeGate host, RecoveryEpoch epoch)
        {
            for (int attempt = 0; attempt < 200; attempt++)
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
                    await Task.Delay(TimeSpan.FromMilliseconds(20));
                }
            }

            throw new InvalidOperationException("The stale send was never refused.");
        }

        static async ValueTask CreatePooledAsync(string primary, string standby)
        {
            await using var route = new Route(primary);
            await using var workload = BifrostNpgsqlDataSourceDefaults.CreatePooled(route.Through(primary));
            var host = Gate(workload, "in-flight", HighWaterDirectory());
            var epoch = await host.StartAsync();
            await CopyEpochRowAsync(primary, standby);
            var permit = await host.EnterAsync(epoch, new RecoveryScope("tenant", "scope"), RecoveryMutation.WorkflowWrite, Guid.NewGuid());
            route.SwitchTo(standby);

            var renewal = Task.Run(async () =>
            {
                await ProcessHostAsync(host, epoch);
                return;
            });
            await Task.Delay(TimeSpan.FromMilliseconds(200));
            await Assert.That(renewal.IsCompleted).IsFalse();
            await using (var openScope = await WorkflowConnectionScope.OpenAsync(workload))
            await using (var transaction = await openScope.Connection.BeginTransactionAsync())
            {
                await Assert.ThrowsAsync<RecoveryGateException>(() =>
                    PostgresRecoveryRuntimeGate.StageWorkloadReceiptAsync(transaction, permit, CancellationToken.None));
            }

            await permit.DisposeAsync();
            await renewal;
            await using var laterScope = await WorkflowConnectionScope.OpenAsync(workload);
            var later = laterScope.Connection;
            await using var stale = await later.BeginTransactionAsync();
            await Assert.ThrowsAsync<RecoveryGateException>(() =>
                PostgresRecoveryRuntimeGate.StageWorkloadReceiptAsync(stale, permit, CancellationToken.None));
            await Assert.That(host.CurrentEpoch!.Value).IsEqualTo(epoch.Value + 1);
        }
    }

    private static async Task CopyEpochRowAsync(string from, string to)
    {
        await using var source = BifrostNpgsqlDataSourceDefaults.CreatePooled(from);
        await using var read = source.CreateCommand("""
            SELECT installation, epoch, server_address, server_port, system_identifier, endpoint_generation,
                   acknowledgment, automatic_failover, recovery_window, require_lossless_failover, moved_at
            FROM bifrost_allocation.managed_epoch
            """);
        await using var reader = await read.ExecuteReaderAsync();
        await using var target = BifrostNpgsqlDataSourceDefaults.CreatePooled(to);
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
