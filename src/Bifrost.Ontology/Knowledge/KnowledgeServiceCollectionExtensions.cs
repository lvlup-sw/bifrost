using System.Diagnostics.CodeAnalysis;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;

namespace Strategos.Ontology.Knowledge;

/// <summary>Registers the query-only Knowledge capability.</summary>
public static class KnowledgeServiceCollectionExtensions
{
    /// <summary>Registers Knowledge with an explicit access policy. The host selects an object-set provider separately.</summary>
    public static IServiceCollection AddKnowledgeQueries<[DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.PublicConstructors)] TPolicy>(
        this IServiceCollection services)
        where TPolicy : class, IKnowledgeAccessPolicy
    {
        ArgumentNullException.ThrowIfNull(services);
        services.TryAddScoped<IKnowledgeAccessPolicy, TPolicy>();
        services.TryAddScoped<KnowledgeQuery>();
        return services;
    }
}
