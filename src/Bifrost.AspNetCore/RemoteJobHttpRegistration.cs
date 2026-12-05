using Bifrost.Contracts;
using Strategos.Execution;
using Microsoft.AspNetCore.DataProtection;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;

namespace Bifrost.AspNetCore;

/// <summary>Connects the HTTP transport to a host-selected carrier-independent admission port.</summary>
public static class RemoteJobHttpRegistration
{
    /// <summary>Uses the configured remote admission port for both typed HTTP endpoints.</summary>
    /// <param name="services">The authenticated HTTP host's service collection.</param>
    /// <returns>The same collection.</returns>
    public static IServiceCollection UseBifrostRemoteJobAdmission(this IServiceCollection services)
    {
        ArgumentNullException.ThrowIfNull(services);
        services.TryAddScoped<IJobAdmissionStore, RemoteJobHttpStore>();
        return services;
    }

    /// <summary>Opts into the exact workflow scope search endpoint when a discovery port is registered.</summary>
    /// <remarks>Hosts spanning processes should configure a shared ASP.NET Data Protection key ring and application discriminator.</remarks>
    public static IServiceCollection UseBifrostScopedWorkSearch(this IServiceCollection services)
    {
        ArgumentNullException.ThrowIfNull(services);
        services.AddDataProtection();
        services.TryAddSingleton(new ScopeSearchHttpRegistration());
        return services;
    }

    /// <summary>Opts into physical allocation pool search when a separate application discovery port is registered.</summary>
    /// <remarks>Hosts spanning processes should configure a shared ASP.NET Data Protection key ring and application discriminator.</remarks>
    public static IServiceCollection UseBifrostPoolWorkSearch(this IServiceCollection services)
    {
        ArgumentNullException.ThrowIfNull(services);
        services.AddDataProtection();
        services.TryAddSingleton(new PoolSearchHttpRegistration());
        return services;
    }
}

internal sealed class ScopeSearchHttpRegistration;

internal sealed class PoolSearchHttpRegistration;

internal sealed class RemoteJobHttpStore(IRemoteJobAdmission admission) : IJobAdmissionStore
{
    public async ValueTask<JobHttpAdmission> SubmitAsync(
        JobHttpPrincipal principal, JobRequestV1 request, CancellationToken cancellationToken) =>
        Map(await admission.SubmitAsync(new(principal.TenantId, principal.ActorId), request, cancellationToken)
            .ConfigureAwait(false));

    public async ValueTask<JobHttpAdmission> FindReceiptAsync(
        JobHttpPrincipal principal, JobRequestV1 request, CancellationToken cancellationToken) =>
        Map(await admission.FindReceiptAsync(new(principal.TenantId, principal.ActorId), request, cancellationToken)
            .ConfigureAwait(false));

    internal async ValueTask<JobHttpAdmission> RecoverValidatedReceiptAsync(JobHttpPrincipal principal, JobRequestV1 request,
        CancellationToken cancellationToken) =>
        Map(await RemoteJobInput.RecoverValidatedReceiptAsync(admission, new(principal.TenantId, principal.ActorId), request, cancellationToken)
            .ConfigureAwait(false));

    private static JobHttpAdmission Map(RemoteJobAdmission decision) => new(decision.Disposition switch
    {
        RemoteJobAdmissionDisposition.Admitted => JobHttpAdmissionDisposition.Admitted,
        RemoteJobAdmissionDisposition.Existing => JobHttpAdmissionDisposition.Existing,
        RemoteJobAdmissionDisposition.NotFound => JobHttpAdmissionDisposition.NotFound,
        RemoteJobAdmissionDisposition.Conflict => JobHttpAdmissionDisposition.Conflict,
        RemoteJobAdmissionDisposition.OperationKeyCollision => JobHttpAdmissionDisposition.OperationKeyCollision,
        RemoteJobAdmissionDisposition.DeadlineElapsed => JobHttpAdmissionDisposition.DeadlineElapsed,
        RemoteJobAdmissionDisposition.Full => JobHttpAdmissionDisposition.Full,
        RemoteJobAdmissionDisposition.ReplayWindowTooLong => JobHttpAdmissionDisposition.ReplayWindowTooLong,
        RemoteJobAdmissionDisposition.InvalidPayload => JobHttpAdmissionDisposition.InvalidPayload,
        _ => throw new InvalidOperationException("The configured remote admission port returned an unknown decision."),
    }, decision.Receipt);
}
