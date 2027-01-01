// =============================================================================
// <copyright file="ServerEmitAndEscrowWakeTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Diagnostics;
using Bifrost.Durable.Workflow.Kernel;
using Bifrost.Postgres;
using Bifrost.Tests.Shared;

namespace Bifrost.Server.Tests;

/// <summary>
/// Deterministic tests for PR 4.3 (#770): verifies <see cref="CapacityEscrowOutboxHostedService"/>
/// wakes immediately via <c>AsyncMonotonicWakeSignal</c> rather than stalling on
/// <see cref="BifrostServerOptions.R14RelayPollInterval"/>.
/// </summary>
public sealed class ServerEmitAndEscrowWakeTests
{
    [Test]
    public async Task CapacityEscrowOutboxHostedServiceWakesImmediatelyOnSignal(CancellationToken ct)
    {
        await using var dataSource = BifrostNpgsqlDataSourceDefaults.CreatePooled("Host=127.0.0.1;Port=1;Database=unused");
        var options = new BifrostServerOptions
        {
            R14RelayPollInterval = TimeSpan.FromSeconds(30),
        };
        using var httpClient = new HttpClient();
        using var relayClient = new CrossDomainHttpRelayClient(httpClient);
        var directoryCache = new BucketEpochDirectoryCache();
        using var service = new CapacityEscrowOutboxHostedService(dataSource, options, relayClient, directoryCache);

        await service.StartAsync(ct);
        try
        {
            await DeterministicLatch.PollUntilAsync(_ => Task.FromResult(service.PumpCount >= 1), TimeSpan.FromSeconds(5), ct);
            long before = service.PumpCount;
            var sw = Stopwatch.StartNew();
            service.NotifyEscrowActivity();
            await DeterministicLatch.PollUntilAsync(_ => Task.FromResult(service.PumpCount > before), TimeSpan.FromSeconds(2), ct);
            sw.Stop();

            await Assert.That(sw.Elapsed).IsLessThan(TimeSpan.FromMilliseconds(500)).Because(
                $"AsyncMonotonicWakeSignal must wake the R14 escrow relay immediately rather than waiting 30s (elapsed {sw.ElapsedMilliseconds} ms)");
        }
        finally
        {
            await service.StopAsync(CancellationToken.None);
        }
    }
}
