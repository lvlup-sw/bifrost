using System.Text.Json.Serialization.Metadata;
using Microsoft.Extensions.DependencyInjection;

namespace Strategos.Agents.Workers;

/// <summary>Registers each inference worker under its named job binding.</summary>
public static class AgentRegistration
{
    /// <summary>Adds a scoped worker with a provider, optional evidence sources, and optional explicitly granted tools.</summary>
    public static IServiceCollection AddInferenceWorker<TRequest, TEvidence, TResult>(
        this IServiceCollection services,
        AgentWorkerBinding binding,
        AgentLimits limits,
        JsonTypeInfo<TEvidence> evidence,
        JsonTypeInfo<TResult> output,
        Func<IServiceProvider, IAgentProvider<TRequest, TEvidence, TResult>> provider,
        Func<IServiceProvider, IEnumerable<IAgentEvidenceSource<TRequest, TEvidence>>>? sources = null,
        Func<IServiceProvider, IEnumerable<AgentTool>>? tools = null)
    {
        ArgumentNullException.ThrowIfNull(services);
        ArgumentNullException.ThrowIfNull(binding);
        ArgumentNullException.ThrowIfNull(limits);
        ArgumentNullException.ThrowIfNull(evidence);
        ArgumentNullException.ThrowIfNull(output);
        ArgumentNullException.ThrowIfNull(provider);
        if (services.Any(descriptor => descriptor.ServiceType.IsGenericType
            && descriptor.ServiceType.GetGenericTypeDefinition() == typeof(AgentWorker<,,>)
            && Equals(descriptor.ServiceKey, binding.Identity)))
        {
            throw new InvalidOperationException($"An inference worker already exists for job '{binding.Identity}'.");
        }

        return services.AddKeyedScoped<AgentWorker<TRequest, TEvidence, TResult>>(binding.Identity, (scope, _) => new(
            binding, provider(scope), limits, evidence, output, sources?.Invoke(scope), tools?.Invoke(scope),
            scope.GetService<IAgentToolAuthorizer>(), scope.GetService<IAgentToolAudit>()));
    }
}
