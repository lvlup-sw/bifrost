using System.Data.Common;
using System.Diagnostics.CodeAnalysis;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using Npgsql;
using Bifrost.Ontology.Configuration;
using Bifrost.Ontology.Embeddings;
using Bifrost.Ontology.ObjectSets;

namespace Bifrost.Ontology.Npgsql;

/// <summary>
/// Extension methods for registering pgvector object set services.
/// </summary>
public static class PgVectorServiceCollectionExtensions
{
    /// <summary>
    /// DR-13/R5: the default <c>Max Auto Prepare</c> applied by
    /// <see cref="UsePgVector"/> when the caller's connection string does not set
    /// one. Caps how many distinct auto-prepared statements Npgsql keeps per
    /// connection; the provider issues a small, fixed set of relate/unrelate/
    /// traversal statement shapes, so a modest cap covers them while bounding
    /// server-side prepared-statement memory.
    /// </summary>
    private const int DefaultMaxAutoPrepare = 25;

    /// <summary>
    /// Registers the pgvector-backed object set provider and writer in the service collection.
    /// </summary>
    /// <param name="services">The service collection to add services to.</param>
    /// <param name="configure">Action to configure <see cref="PgVectorOptions"/>.</param>
    /// <returns>The service collection for chaining.</returns>
    [RequiresDynamicCode("PgVectorObjectSetProvider uses JSON serialization which requires dynamic code.")]
    [RequiresUnreferencedCode("PgVectorObjectSetProvider uses JSON serialization which requires unreferenced code.")]
    public static IServiceCollection AddPgVectorObjectSets(
        this IServiceCollection services, Action<PgVectorOptions> configure)
    {
        ArgumentNullException.ThrowIfNull(services);
        ArgumentNullException.ThrowIfNull(configure);

        services.Configure(configure);
        services.AddSingleton<PgVectorObjectSetProvider>(sp => CreateProvider(sp));
        services.AddSingleton<IObjectSetProvider>(sp => sp.GetRequiredService<PgVectorObjectSetProvider>());
        services.AddSingleton<IObjectSetWriter>(sp => sp.GetRequiredService<PgVectorObjectSetProvider>());

        return services;
    }

    // In BuildDataSource, before the host callback runs:
    // DR-13/R5: enable Npgsql AUTO-PREPARE so the stable, repeated
    // relate/unrelate/traversal statements are server-side-prepared
    // transparently across the pooled connections (a per-connection plan
    // cache) — without the provider holding a connection to call
    // PrepareAsync explicitly, which a data-source-per-command provider
    // cannot do. Only set when the caller's connection string did not
    // already specify it, so an explicit choice is never overridden.

    /// <summary>
    /// Shorthand to register pgvector-backed object sets using a connection string.
    /// Configures <see cref="NpgsqlDataSource"/>, <see cref="IObjectSetProvider"/>, and <see cref="IObjectSetWriter"/>.
    /// </summary>
    /// <param name="options">The ontology options being configured.</param>
    /// <param name="connectionString">The PostgreSQL connection string.</param>
    /// <returns>The ontology options for chaining.</returns>
    [RequiresDynamicCode("PgVectorObjectSetProvider uses JSON serialization which requires dynamic code.")]
    [RequiresUnreferencedCode("PgVectorObjectSetProvider uses JSON serialization which requires unreferenced code.")]
    public static OntologyOptions UsePgVector(this OntologyOptions options, string connectionString) =>
        options.UsePgVector(connectionString, static (_, _) => { });

    /// <summary>
    /// Registers pgvector-backed object sets using a connection string and a callback that finishes the
    /// <see cref="NpgsqlDataSourceBuilder"/>, as with Npgsql's <c>AddNpgsqlDataSource</c>.
    /// </summary>
    /// <remarks>
    /// The builder already maps pgvector and carries the default <c>Max Auto Prepare</c> when the callback runs,
    /// so the callback only adds what the host needs, such as <c>UsePeriodicPasswordProvider</c> for a
    /// Microsoft Entra or managed-identity token. The data source is built on first use and disposed with the container.
    /// </remarks>
    /// <param name="options">The ontology options being configured.</param>
    /// <param name="connectionString">The PostgreSQL connection string, without a password when the callback supplies one.</param>
    /// <param name="configureDataSource">Finishes the data source builder.</param>
    /// <returns>The ontology options for chaining.</returns>
    [RequiresDynamicCode("PgVectorObjectSetProvider uses JSON serialization which requires dynamic code.")]
    [RequiresUnreferencedCode("PgVectorObjectSetProvider uses JSON serialization which requires unreferenced code.")]
    public static OntologyOptions UsePgVector(
        this OntologyOptions options,
        string connectionString,
        Action<IServiceProvider, NpgsqlDataSourceBuilder> configureDataSource)
    {
        ArgumentNullException.ThrowIfNull(options);
        ArgumentException.ThrowIfNullOrWhiteSpace(connectionString);
        ArgumentNullException.ThrowIfNull(configureDataSource);

        options.AddServiceRegistration(services =>
        {
            services.Configure<PgVectorOptions>(opts => opts.ConnectionString = connectionString);
            services.AddSingleton(sp => BuildDataSource(sp, connectionString, configureDataSource));
            services.AddSingleton<PgVectorObjectSetProvider>(sp => CreateProvider(sp));
            services.AddSingleton<IObjectSetProvider>(sp => sp.GetRequiredService<PgVectorObjectSetProvider>());
            services.AddSingleton<IObjectSetWriter>(sp => sp.GetRequiredService<PgVectorObjectSetProvider>());
        });

        return options;
    }

    /// <summary>
    /// Registers pgvector-backed object sets on a data source built elsewhere, such as one registered by Aspire.
    /// </summary>
    /// <remarks>
    /// The factory runs once, when the provider is first resolved. Its data source must map pgvector
    /// (<c>NpgsqlDataSourceBuilder.UseVector()</c>). Bifrost does not dispose it.
    /// </remarks>
    /// <param name="options">The ontology options being configured.</param>
    /// <param name="dataSourceFactory">Returns the data source for the pgvector database.</param>
    /// <returns>The ontology options for chaining.</returns>
    [RequiresDynamicCode("PgVectorObjectSetProvider uses JSON serialization which requires dynamic code.")]
    [RequiresUnreferencedCode("PgVectorObjectSetProvider uses JSON serialization which requires unreferenced code.")]
    public static OntologyOptions UsePgVector(this OntologyOptions options, Func<IServiceProvider, NpgsqlDataSource> dataSourceFactory)
    {
        ArgumentNullException.ThrowIfNull(options);
        ArgumentNullException.ThrowIfNull(dataSourceFactory);

        options.AddServiceRegistration(services =>
        {
            services.AddOptions<PgVectorOptions>();
            services.AddSingleton<PgVectorObjectSetProvider>(sp => CreateProvider(sp, dataSourceFactory(sp)));
            services.AddSingleton<IObjectSetProvider>(sp => sp.GetRequiredService<PgVectorObjectSetProvider>());
            services.AddSingleton<IObjectSetWriter>(sp => sp.GetRequiredService<PgVectorObjectSetProvider>());
        });

        return options;
    }

    private static NpgsqlDataSource BuildDataSource(
        IServiceProvider services,
        string connectionString,
        Action<IServiceProvider, NpgsqlDataSourceBuilder> configureDataSource)
    {
        var raw = new DbConnectionStringBuilder { ConnectionString = connectionString };
        var builder = new NpgsqlDataSourceBuilder(connectionString);
        builder.UseVector();
        if (!raw.ContainsKey("No Reset On Close") && !raw.ContainsKey("NoResetOnClose"))
        {
            builder.ConnectionStringBuilder.NoResetOnClose = true;
        }

        if (!raw.ContainsKey("Max Auto Prepare") && !raw.ContainsKey("MaxAutoPrepare")
            && builder.ConnectionStringBuilder.MaxAutoPrepare == 0)
        {
            builder.ConnectionStringBuilder.MaxAutoPrepare = DefaultMaxAutoPrepare;
        }

        configureDataSource(services, builder);
        return builder.Build();
    }

    /// <summary>
    /// Activation factory that resolves the required dependencies and passes the
    /// optional <see cref="OntologyGraph"/> through to the provider constructor
    /// so the default-named write overloads can honour graph-registered
    /// descriptor names (F4 / bug #31).
    /// </summary>
    [RequiresDynamicCode("PgVectorObjectSetProvider uses JSON serialization which requires dynamic code.")]
    [RequiresUnreferencedCode("PgVectorObjectSetProvider uses JSON serialization which requires unreferenced code.")]
    private static PgVectorObjectSetProvider CreateProvider(IServiceProvider sp) =>
        CreateProvider(sp, sp.GetRequiredService<NpgsqlDataSource>());

    [RequiresDynamicCode("PgVectorObjectSetProvider uses JSON serialization which requires dynamic code.")]
    [RequiresUnreferencedCode("PgVectorObjectSetProvider uses JSON serialization which requires unreferenced code.")]
    private static PgVectorObjectSetProvider CreateProvider(IServiceProvider sp, NpgsqlDataSource dataSource)
    {
        var embeddingProvider = sp.GetRequiredService<IEmbeddingProvider>();
        var providerOptions = sp.GetRequiredService<IOptions<PgVectorOptions>>();
        var logger = sp.GetRequiredService<ILogger<PgVectorObjectSetProvider>>();
        var graph = sp.GetService<OntologyGraph>();
        return new PgVectorObjectSetProvider(dataSource, embeddingProvider, providerOptions, logger, graph);
    }
}
