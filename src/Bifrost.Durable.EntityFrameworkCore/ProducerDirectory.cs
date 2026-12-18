using System.Security.Claims;

using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Hosting;
using Npgsql;

namespace Bifrost.Durable.EntityFrameworkCore;

/// <summary>Resolves a preconfigured store from a validated principal's single tenant claim.</summary>
public sealed class ProducerDirectory
{
    private readonly Dictionary<string, ProducerStore> stores = new(StringComparer.Ordinal);

    internal ProducerDirectory(IEnumerable<ProducerModule> modules, IEnumerable<ProducerTenant> tenants)
    {
        var owners = modules.Where(module => module.OwnsOutbox).ToArray();
        if (owners.Length != 1)
        {
            throw new InvalidOperationException("Register exactly one EF module with ownsOutbox enabled.");
        }

        var owner = owners[0].Context;
        foreach (var tenant in tenants)
        {
            this.stores.Add(tenant.Name, new ProducerStore(tenant.Name, tenant.Source, owner));
        }
    }

    /// <summary>Rejects absent, ambiguous and unknown tenants before opening a connection.</summary>
    public ProducerStore Resolve(ClaimsPrincipal principal)
    {
        ArgumentNullException.ThrowIfNull(principal);
        var tenants = principal.Identities.Where(identity => identity.IsAuthenticated)
            .SelectMany(identity => identity.FindAll("tenant")).Take(2).ToArray();
        return tenants.Length == 1 && this.stores.TryGetValue(tenants[0].Value, out var store)
            ? store
            : throw new UnauthorizedAccessException("An authenticated tenant mapping is required.");
    }
}

/// <summary>Configures producer stores and explicit module ownership for a host.</summary>
public static class ProducerRegistration
{
    /// <summary>Declares one module. Exactly one registered module must own the outbox.</summary>
    public static IServiceCollection AddProducerModule<TContext>(this IServiceCollection services, bool ownsOutbox)
        where TContext : DbContext
    {
        ArgumentNullException.ThrowIfNull(services);
        return services.AddSingleton(new ProducerModule(typeof(TContext), ownsOutbox));
    }

    /// <summary>Registers a trusted mapping and validates ownership during host startup.</summary>
    public static IServiceCollection AddProducerTenant(this IServiceCollection services, string tenant, NpgsqlDataSource source)
    {
        ArgumentNullException.ThrowIfNull(services);
        ArgumentException.ThrowIfNullOrWhiteSpace(tenant);
        ArgumentNullException.ThrowIfNull(source);
        services.TryAddSingleton(provider => new ProducerDirectory(provider.GetServices<ProducerModule>(), provider.GetServices<ProducerTenant>()));
        services.AddHostedService<ProducerValidation>();
        return services.AddSingleton(new ProducerTenant(tenant, source));
    }
}

internal sealed record ProducerModule(Type Context, bool OwnsOutbox);

internal sealed record ProducerTenant(string Name, NpgsqlDataSource Source);

internal sealed class ProducerValidation(ProducerDirectory directory) : IHostedService
{
    public Task StartAsync(CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(directory);
        return Task.CompletedTask;
    }

    public Task StopAsync(CancellationToken cancellationToken) => Task.CompletedTask;
}
