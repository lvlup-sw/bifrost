using System.Diagnostics.CodeAnalysis;
using Bifrost.Ontology.Embeddings;
using Bifrost.Postgres;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using Npgsql;
using Bifrost.Ontology.ObjectSets;

namespace Bifrost.Ontology.Npgsql.Tests;

public class PgVectorServiceCollectionExtensionsTests
{
    // NpgsqlDataSource requires a builder to construct — cannot be mocked directly.
    // Use a dummy connection string; the data source won't actually connect in these tests.
    private static NpgsqlDataSource CreateDataSource()
    {
        var builder = BifrostNpgsqlDataSourceDefaults.CreateBuilder("Host=localhost;Database=test_dummy");
        return BifrostNpgsqlDataSourceDefaults.BuildConfigured(builder);
    }

    // Register required dependencies
    [Test]
    [UnconditionalSuppressMessage("AOT", "IL2026:RequiresUnreferencedCode", Justification = "Test code.")]
    [UnconditionalSuppressMessage("AOT", "IL3050:RequiresDynamicCode", Justification = "Test code.")]
    public async Task AddPgVectorObjectSets_RegistersIObjectSetProvider()
    {
        var services = new ServiceCollection();

        using var ds = CreateDataSource();
        services.AddSingleton(ds);
        services.AddSingleton(Substitute.For<IEmbeddingProvider>());
        services.AddSingleton<ILoggerFactory>(NullLoggerFactory.Instance);
        services.AddSingleton(typeof(ILogger<>), typeof(NullLogger<>));

        services.AddPgVectorObjectSets(opts =>
        {
            opts.ConnectionString = "Host=localhost;Database=test";
        });

        var provider = services.BuildServiceProvider();
        var objectSetProvider = provider.GetService<IObjectSetProvider>();

        await Assert.That(objectSetProvider).IsNotNull();
        await Assert.That(objectSetProvider).IsTypeOf<PgVectorObjectSetProvider>();
    }

    [Test]
    [UnconditionalSuppressMessage("AOT", "IL2026:RequiresUnreferencedCode", Justification = "Test code.")]
    [UnconditionalSuppressMessage("AOT", "IL3050:RequiresDynamicCode", Justification = "Test code.")]
    public async Task AddPgVectorObjectSets_RegistersIObjectSetWriter()
    {
        var services = new ServiceCollection();

        using var ds = CreateDataSource();
        services.AddSingleton(ds);
        services.AddSingleton(Substitute.For<IEmbeddingProvider>());
        services.AddSingleton<ILoggerFactory>(NullLoggerFactory.Instance);
        services.AddSingleton(typeof(ILogger<>), typeof(NullLogger<>));

        services.AddPgVectorObjectSets(opts =>
        {
            opts.ConnectionString = "Host=localhost;Database=test";
        });

        var provider = services.BuildServiceProvider();
        var writer = provider.GetService<IObjectSetWriter>();

        await Assert.That(writer).IsNotNull();
        await Assert.That(writer).IsTypeOf<PgVectorObjectSetProvider>();
    }

    [Test]
    [UnconditionalSuppressMessage("AOT", "IL2026:RequiresUnreferencedCode", Justification = "Test code.")]
    [UnconditionalSuppressMessage("AOT", "IL3050:RequiresDynamicCode", Justification = "Test code.")]
    public async Task AddPgVectorObjectSets_ProviderAndWriter_AreSameInstance()
    {
        var services = new ServiceCollection();

        using var ds = CreateDataSource();
        services.AddSingleton(ds);
        services.AddSingleton(Substitute.For<IEmbeddingProvider>());
        services.AddSingleton<ILoggerFactory>(NullLoggerFactory.Instance);
        services.AddSingleton(typeof(ILogger<>), typeof(NullLogger<>));

        services.AddPgVectorObjectSets(opts =>
        {
            opts.ConnectionString = "Host=localhost;Database=test";
        });

        var provider = services.BuildServiceProvider();
        var objectSetProvider = provider.GetService<IObjectSetProvider>();
        var writer = provider.GetService<IObjectSetWriter>();

        await Assert.That(objectSetProvider).IsSameReferenceAs(writer);
    }

    [Test]
    [UnconditionalSuppressMessage("AOT", "IL2026:RequiresUnreferencedCode", Justification = "Test code.")]
    [UnconditionalSuppressMessage("AOT", "IL3050:RequiresDynamicCode", Justification = "Test code.")]
    public async Task UsePgVector_DataSourceFactory_ResolvesWithoutPriorOptionsRegistration()
    {
        using var ds = CreateDataSource();
        var options = new Bifrost.Ontology.Configuration.OntologyOptions();
        options.UsePgVector(_ => ds);

        var services = new ServiceCollection();
        services.AddSingleton(Substitute.For<IEmbeddingProvider>());
        services.AddSingleton(typeof(ILogger<>), typeof(NullLogger<>));
        foreach (var registration in options.ServiceRegistrations)
        {
            registration(services);
        }

        await using var provider = services.BuildServiceProvider();

        await Assert.That(provider.GetService<IObjectSetProvider>()).IsTypeOf<PgVectorObjectSetProvider>();
    }

    [Test]
    public async Task AddPgVectorObjectSets_NullServices_Throws()
    {
        IServiceCollection services = null!;

        await Assert.That(() => services.AddPgVectorObjectSets(opts =>
        {
            opts.ConnectionString = "Host=localhost;Database=test";
        }))
            .ThrowsException()
            .WithExceptionType(typeof(ArgumentNullException));
    }

    [Test]
    public async Task AddPgVectorObjectSets_NullConfigure_Throws()
    {
        var services = new ServiceCollection();

        await Assert.That(() => services.AddPgVectorObjectSets(null!))
            .ThrowsException()
            .WithExceptionType(typeof(ArgumentNullException));
    }

    [Test]
    [UnconditionalSuppressMessage("AOT", "IL2026:RequiresUnreferencedCode", Justification = "Test code.")]
    [UnconditionalSuppressMessage("AOT", "IL3050:RequiresDynamicCode", Justification = "Test code.")]
    public async Task AddPgVectorObjectSets_WithCachingEmbeddingProvider_ResolvesProviderWithCachedEmbeddings()
    {
        var services = new ServiceCollection();

        using var ds = CreateDataSource();
        services.AddSingleton(ds);
        services.AddSingleton<ILoggerFactory>(NullLoggerFactory.Instance);
        services.AddSingleton(typeof(ILogger<>), typeof(NullLogger<>));

        var inner = Substitute.For<IEmbeddingProvider>();
        inner.Dimensions.Returns(4);
        services.AddSingleton(inner);
        services.AddEmbeddingCaching(opts =>
        {
            opts.Capacity = 64;
            opts.Model = "text-embedding-3-small";
        });
        services.AddPgVectorObjectSets(opts =>
        {
            opts.ConnectionString = "Host=localhost;Database=test";
        });

        using var sp = services.BuildServiceProvider();
        var embeddingProvider = sp.GetRequiredService<IEmbeddingProvider>();
        var objectSetProvider = sp.GetRequiredService<IObjectSetProvider>();

        await Assert.That(embeddingProvider).IsTypeOf<CachingEmbeddingProvider>();
        await Assert.That(objectSetProvider).IsTypeOf<PgVectorObjectSetProvider>();
    }
}
