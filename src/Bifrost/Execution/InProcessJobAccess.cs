using Bifrost.Contracts;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;

namespace Bifrost.Execution;

/// <summary>The permissive default for producers in the same process as the local dispatcher.</summary>
/// <remarks>
/// The default principal is one instance that only the in-process scope can resolve. The default policy compares by reference,
/// so a principal that a transport builds from a remote identity is never allowed by it, even with equal values.
/// </remarks>
internal static class InProcessJobAccess
{
    internal static readonly RemoteJobPrincipal Principal = new() { TenantId = "local", ActorId = "in-process" };

    private static readonly Func<IServiceProvider, RemoteJobPrincipal> PrincipalFactory = static _ => Principal;

    internal static void AddDefaults(IServiceCollection services)
    {
        services.TryAddScoped(PrincipalFactory);
        services.TryAddSingleton<IJobStartPolicy, InProcessJobStartPolicy>();
    }

    /// <summary>Marks the host as reachable by a remote transport, so the in-process default cannot be its only policy.</summary>
    internal static void AddRemoteTransport(IServiceCollection services, string transport) =>
        services.AddSingleton(new RemoteTransport(transport));

    internal static void Validate(IServiceCollection services)
    {
        var principal = services.LastOrDefault(descriptor => !descriptor.IsKeyedService && descriptor.ServiceType == typeof(RemoteJobPrincipal));
        var policy = services.LastOrDefault(descriptor => !descriptor.IsKeyedService && descriptor.ServiceType == typeof(IJobStartPolicy));
        if (policy?.ImplementationType == typeof(InProcessJobStartPolicy) && principal?.ImplementationFactory != (object)PrincipalFactory)
        {
            throw new InvalidOperationException(
                "The application registers its own RemoteJobPrincipal but no IJobStartPolicy to authorize it. Register an IJobStartPolicy.");
        }

        if (policy?.ImplementationType == typeof(InProcessJobStartPolicy)
            && services.FirstOrDefault(descriptor => descriptor.ServiceType == typeof(RemoteTransport))?.ImplementationInstance is RemoteTransport remote)
        {
            throw new InvalidOperationException(
                $"The host exposes jobs through {remote.Name} but registers no IJobStartPolicy, so every remote caller would be denied. Register an IJobStartPolicy.");
        }
    }

    private sealed record RemoteTransport(string Name);

    private sealed class InProcessJobStartPolicy : IJobStartPolicy
    {
        public ValueTask<JobStartAccess> AuthorizeAsync(RemoteJobPrincipal principal, JobKeyV1 job, JobStartOperation operation,
            CancellationToken cancellationToken) =>
            ValueTask.FromResult(ReferenceEquals(principal, Principal) ? JobStartAccess.Allowed : JobStartAccess.Concealed);
    }
}
