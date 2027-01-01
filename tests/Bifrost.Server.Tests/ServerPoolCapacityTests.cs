// =============================================================================
// <copyright file="ServerPoolCapacityTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using Bifrost.Durable.Allocation;
using Bifrost.Server;
using Microsoft.Extensions.DependencyInjection;

namespace Bifrost.Server.Tests;

/// <summary>
/// Verifies that <see cref="BifrostServerOptions.DefaultPoolPerTenantCapacity"/> and
/// <see cref="BifrostServerOptions.AddPool(string, Action{ServerPoolOptions})"/> propagate exact
/// <see cref="AllocationLimits.PerTenant"/> bounds to keyed <see cref="PostgresWorkDispatcher"/> instances (#770 PR 1.3).
/// </summary>
public sealed class ServerPoolCapacityTests
{
    [Test]
    public async Task AddBifrostServerPropagatesPerTenantCapacityToDispatchers()
    {
        var services = new ServiceCollection();
        services.AddBifrostServer("Host=localhost;Database=unused", options =>
        {
            options.UseInsecureDevelopmentDefaults();
            options.DefaultPoolCapacity = 64;
            options.DefaultPoolPerTenantCapacity = 8;
            options.AddPool("gpu", pool =>
            {
                pool.Capacity = 32;
                pool.PerTenantCapacity = 4;
            });
            options.AddPool("batch", 16);
        });

        await using var provider = services.BuildServiceProvider();
        var defaultDispatcher = provider.GetRequiredKeyedService<PostgresWorkDispatcher>("default");
        var gpuDispatcher = provider.GetRequiredKeyedService<PostgresWorkDispatcher>("gpu");
        var batchDispatcher = provider.GetRequiredKeyedService<PostgresWorkDispatcher>("batch");

        await Assert.That(defaultDispatcher.Limits.Pool).IsEqualTo(64);
        await Assert.That(defaultDispatcher.Limits.PerTenant).IsEqualTo(8);
        await Assert.That(gpuDispatcher.Limits.Pool).IsEqualTo(32);
        await Assert.That(gpuDispatcher.Limits.PerTenant).IsEqualTo(4);
        await Assert.That(batchDispatcher.Limits.Pool).IsEqualTo(16);
        await Assert.That(batchDispatcher.Limits.PerTenant).IsEqualTo(16);
    }
}
