// =============================================================================
// <copyright file="ServiceCollectionExtensionsTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using Microsoft.Extensions.Logging.Abstractions;

using Strategos.Infrastructure.Configuration;
using Strategos.Infrastructure.Extensions;

using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Options;

namespace Strategos.Infrastructure.Tests.Extensions;

/// <summary>
/// Tests for the <see cref="ServiceCollectionExtensions"/> class.
/// </summary>
/// <remarks>
/// Tests verify that DI extension methods correctly register infrastructure services.
/// </remarks>
[Property("Category", "Unit")]
public sealed class ServiceCollectionExtensionsTests
{
    // =========================================================================
    // A. AddInMemoryArtifactStore Tests
    // =========================================================================

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that AddInMemoryArtifactStore registers the service.
    /// </summary>
    [Test]
    public async Task AddInMemoryArtifactStore_RegistersService()
    {
        var services = new ServiceCollection();
        services.AddSingleton(typeof(ILogger<>), typeof(NullLogger<>));

        services.AddInMemoryArtifactStore();
        var provider = services.BuildServiceProvider();

        var store = provider.GetService<IArtifactStore>();
        await Assert.That(store).IsNotNull();
        await Assert.That(store).IsTypeOf<InMemoryArtifactStore>();
    }

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that AddInMemoryArtifactStore returns the service collection for chaining.
    /// </summary>
    [Test]
    public async Task AddInMemoryArtifactStore_ReturnsServiceCollection()
    {
        var services = new ServiceCollection();
        services.AddSingleton(typeof(ILogger<>), typeof(NullLogger<>));

        var result = services.AddInMemoryArtifactStore();

        await Assert.That(result).IsSameReferenceAs(services);
    }

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that AddInMemoryArtifactStore registers as singleton.
    /// </summary>
    [Test]
    public async Task AddInMemoryArtifactStore_RegistersAsSingleton()
    {
        var services = new ServiceCollection();
        services.AddSingleton(typeof(ILogger<>), typeof(NullLogger<>));
        services.AddInMemoryArtifactStore();
        var provider = services.BuildServiceProvider();

        var store1 = provider.GetService<IArtifactStore>();
        var store2 = provider.GetService<IArtifactStore>();

        await Assert.That(store1).IsSameReferenceAs(store2);
    }

    // =========================================================================
    // B. AddFileSystemArtifactStore Tests
    // =========================================================================

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that AddFileSystemArtifactStore registers the service.
    /// </summary>
    [Test]
    public async Task AddFileSystemArtifactStore_RegistersService()
    {
        var services = new ServiceCollection();
        services.AddSingleton(typeof(ILogger<>), typeof(NullLogger<>));

        services.AddFileSystemArtifactStore(options =>
        {
            options.BasePath = "/tmp/test";
        });
        var provider = services.BuildServiceProvider();

        var store = provider.GetService<IArtifactStore>();
        await Assert.That(store).IsNotNull();
        await Assert.That(store).IsTypeOf<FileSystemArtifactStore>();
    }

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that AddFileSystemArtifactStore configures options.
    /// </summary>
    [Test]
    public async Task AddFileSystemArtifactStore_ConfiguresOptions()
    {
        var services = new ServiceCollection();
        services.AddSingleton(typeof(ILogger<>), typeof(NullLogger<>));

        services.AddFileSystemArtifactStore(options =>
        {
            options.BasePath = "/custom/path";
            options.FileExtension = ".data";
        });
        var provider = services.BuildServiceProvider();

        var options = provider.GetService<IOptions<FileSystemArtifactStoreOptions>>();
        await Assert.That(options).IsNotNull();
        await Assert.That(options!.Value.BasePath).IsEqualTo("/custom/path");
        await Assert.That(options.Value.FileExtension).IsEqualTo(".data");
    }

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that AddFileSystemArtifactStore returns the service collection for chaining.
    /// </summary>
    [Test]
    public async Task AddFileSystemArtifactStore_ReturnsServiceCollection()
    {
        var services = new ServiceCollection();
        services.AddSingleton(typeof(ILogger<>), typeof(NullLogger<>));

        var result = services.AddFileSystemArtifactStore(o => o.BasePath = "/tmp");

        await Assert.That(result).IsSameReferenceAs(services);
    }

    // =========================================================================
    // C. AddInMemoryStepExecutionLedger Tests
    // =========================================================================

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that AddInMemoryStepExecutionLedger registers the service.
    /// </summary>
    [Test]
    public async Task AddInMemoryStepExecutionLedger_RegistersService()
    {
        var services = new ServiceCollection();
        services.AddSingleton(typeof(ILogger<>), typeof(NullLogger<>));

        services.AddInMemoryStepExecutionLedger();
        var provider = services.BuildServiceProvider();

        var ledger = provider.GetService<IStepExecutionLedger>();
        await Assert.That(ledger).IsNotNull();
        await Assert.That(ledger).IsTypeOf<InMemoryStepExecutionLedger>();
    }

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that AddInMemoryStepExecutionLedger returns the service collection for chaining.
    /// </summary>
    [Test]
    public async Task AddInMemoryStepExecutionLedger_ReturnsServiceCollection()
    {
        var services = new ServiceCollection();
        services.AddSingleton(typeof(ILogger<>), typeof(NullLogger<>));

        var result = services.AddInMemoryStepExecutionLedger();

        await Assert.That(result).IsSameReferenceAs(services);
    }

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that AddInMemoryStepExecutionLedger registers as singleton.
    /// </summary>
    [Test]
    public async Task AddInMemoryStepExecutionLedger_RegistersAsSingleton()
    {
        var services = new ServiceCollection();
        services.AddSingleton(typeof(ILogger<>), typeof(NullLogger<>));
        services.AddInMemoryStepExecutionLedger();
        var provider = services.BuildServiceProvider();

        var ledger1 = provider.GetService<IStepExecutionLedger>();
        var ledger2 = provider.GetService<IStepExecutionLedger>();

        await Assert.That(ledger1).IsSameReferenceAs(ledger2);
    }

    // =========================================================================
    // D. Fluent Chaining Tests
    // =========================================================================

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that all extension methods can be chained fluently.
    /// </summary>
    [Test]
    public async Task AllExtensions_CanBeChainedFluently()
    {
        var services = new ServiceCollection();
        services.AddSingleton(typeof(ILogger<>), typeof(NullLogger<>));

        services
            .AddInMemoryArtifactStore()
            .AddInMemoryStepExecutionLedger();

        var provider = services.BuildServiceProvider();

        var store = provider.GetService<IArtifactStore>();
        var ledger = provider.GetService<IStepExecutionLedger>();

        await Assert.That(store).IsNotNull();
        await Assert.That(ledger).IsNotNull();
    }
}
