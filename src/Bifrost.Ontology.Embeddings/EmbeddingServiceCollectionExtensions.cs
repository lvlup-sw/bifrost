using Microsoft.Extensions.Caching.Hybrid;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;

namespace Bifrost.Ontology.Embeddings;

/// <summary>
/// Extension methods for registering OpenAI embedding services.
/// </summary>
public static class EmbeddingServiceCollectionExtensions
{
    /// <summary>
    /// Adds an OpenAI-compatible embedding provider to the service collection.
    /// </summary>
    /// <param name="services">The service collection.</param>
    /// <param name="configure">An action to configure the embedding options.</param>
    /// <returns>The service collection for chaining.</returns>
    public static IServiceCollection AddOpenAiEmbeddings(
        this IServiceCollection services,
        Action<OpenAiEmbeddingOptions> configure)
    {
        ArgumentNullException.ThrowIfNull(services);
        ArgumentNullException.ThrowIfNull(configure);

        services.Configure(configure);
        services.AddHttpClient<IEmbeddingProvider, OpenAiCompatibleEmbeddingProvider>()
            .ConfigureHttpClient((sp, client) =>
            {
                var opts = sp.GetRequiredService<IOptions<OpenAiEmbeddingOptions>>().Value;
                client.Timeout = opts.Timeout;
            });
        return services;
    }

    /// <summary>
    /// Decorates the currently registered <see cref="IEmbeddingProvider"/> with a
    /// <see cref="CachingEmbeddingProvider"/> backed by an L1 W-TinyLFU <c>Half[]</c> cache,
    /// async single-flight coalescing, and an optional <see cref="HybridCache"/> L2 seam.
    /// </summary>
    /// <param name="services">The service collection.</param>
    /// <param name="configure">Optional action to configure <see cref="CachingEmbeddingOptions"/>.</param>
    /// <returns>The service collection for chaining.</returns>
    public static IServiceCollection AddEmbeddingCaching(
        this IServiceCollection services,
        Action<CachingEmbeddingOptions>? configure = null)
    {
        ArgumentNullException.ThrowIfNull(services);

        services.AddOptions<CachingEmbeddingOptions>();
        if (configure is not null)
        {
            services.Configure(configure);
        }

        ServiceDescriptor? existing = null;
        var existingIndex = -1;
        for (var i = services.Count - 1; i >= 0; i--)
        {
            if (services[i].ServiceType == typeof(IEmbeddingProvider))
            {
                existing = services[i];
                existingIndex = i;
                break;
            }
        }

        if (existing is null)
        {
            throw new InvalidOperationException(
                $"An {nameof(IEmbeddingProvider)} registration must exist before calling {nameof(AddEmbeddingCaching)}.");
        }

        services.RemoveAt(existingIndex);
        services.AddSingleton<IEmbeddingProvider>(sp =>
        {
            var inner = ResolveInnerProvider(sp, existing);
            var options = sp.GetRequiredService<IOptions<CachingEmbeddingOptions>>().Value;
            if (string.IsNullOrEmpty(options.Model))
            {
                var openAiModel = sp.GetService<IOptions<OpenAiEmbeddingOptions>>()?.Value.Model;
                if (!string.IsNullOrEmpty(openAiModel))
                {
                    options = new CachingEmbeddingOptions
                    {
                        Capacity = options.Capacity,
                        Model = openAiModel,
                        L2Expiration = options.L2Expiration,
                    };
                }
            }

            var logger = sp.GetService<ILogger<CachingEmbeddingProvider>>()
                ?? NullLogger<CachingEmbeddingProvider>.Instance;
            var hybridCache = sp.GetService<HybridCache>();

            return new CachingEmbeddingProvider(inner, Options.Create(options), logger, hybridCache);
        });

        return services;
    }

    private static IEmbeddingProvider ResolveInnerProvider(IServiceProvider sp, ServiceDescriptor descriptor)
    {
        if (descriptor.ImplementationInstance is IEmbeddingProvider instance)
        {
            return instance;
        }

        if (descriptor.ImplementationFactory is not null)
        {
            return (IEmbeddingProvider)descriptor.ImplementationFactory(sp);
        }

        if (descriptor.ImplementationType is not null)
        {
            return (IEmbeddingProvider)ActivatorUtilities.CreateInstance(sp, descriptor.ImplementationType);
        }

        throw new InvalidOperationException(
            $"Unable to resolve inner {nameof(IEmbeddingProvider)} from service descriptor.");
    }
}
