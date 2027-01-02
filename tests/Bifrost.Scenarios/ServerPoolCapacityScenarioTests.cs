// =============================================================================
// <copyright file="ServerPoolCapacityScenarioTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using Bifrost.Durable.Allocation;
using Bifrost.Server;
using Microsoft.Extensions.DependencyInjection;

namespace Bifrost.Scenarios;

/// <summary>
/// Consumer scenario exercising <see cref="BifrostServerOptions.DefaultPoolPerTenantCapacity"/> and
/// <see cref="BifrostServerOptions.AddPool(string, Action{ServerPoolOptions})"/> for multi-tenant isolation (#770 PR 1.3).
/// </summary>
public sealed class ServerPoolCapacityScenarioTests
{
    [Test]
    public async Task ServerPoolOptionsConfigurePerTenantLimitsForDefaultAndAdditionalPools()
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
        var resolvedOptions = provider.GetRequiredService<BifrostServerOptions>();
        var defaultDispatcher = provider.GetRequiredKeyedService<PostgresWorkDispatcher>("default");
        var gpuDispatcher = provider.GetRequiredKeyedService<PostgresWorkDispatcher>("gpu");
        var batchDispatcher = provider.GetRequiredKeyedService<PostgresWorkDispatcher>("batch");

        await Assert.That(resolvedOptions.DefaultPoolCapacity).IsEqualTo(64);
        await Assert.That(resolvedOptions.DefaultPoolPerTenantCapacity).IsEqualTo(8);
        await Assert.That(resolvedOptions.AdditionalPools["gpu"]).IsEqualTo(32);
        await Assert.That(resolvedOptions.AdditionalPools["batch"]).IsEqualTo(16);
        await Assert.That(defaultDispatcher).IsNotNull();
        await Assert.That(gpuDispatcher).IsNotNull();
        await Assert.That(batchDispatcher).IsNotNull();
    }

    [Test]
    public async Task ServerPoolOptionsRejectInvalidOrInvertedPerTenantBounds()
    {
        var options = new BifrostServerOptions();
        await Assert.ThrowsAsync<ArgumentOutOfRangeException>(() =>
        {
            options.DefaultPoolPerTenantCapacity = 0;
            return Task.CompletedTask;
        });

        await Assert.ThrowsAsync<ArgumentOutOfRangeException>(() =>
        {
            options.AddPool("invalid-inverted", pool =>
            {
                pool.Capacity = 8;
                pool.PerTenantCapacity = 16;
            });
            return Task.CompletedTask;
        });

        var invertedServices = new ServiceCollection();
        await Assert.ThrowsAsync<ArgumentOutOfRangeException>(() =>
        {
            invertedServices.AddBifrostServer("Host=localhost;Database=unused", opts =>
            {
                opts.UseInsecureDevelopmentDefaults();
                opts.DefaultPoolCapacity = 8;
                opts.DefaultPoolPerTenantCapacity = 16;
            });
            return Task.CompletedTask;
        });
    }
}
