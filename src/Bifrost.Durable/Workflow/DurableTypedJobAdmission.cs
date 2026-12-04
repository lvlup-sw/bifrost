using Bifrost.Contracts;

using Microsoft.Extensions.DependencyInjection;

using Strategos.Execution;

namespace Strategos.Durable.Workflow;

public static partial class DurableRemoteJobRegistration
{
    /// <summary>Registers the versioned job's admission port in a worker-only host. Resolve it using the job key.</summary>
    public static IServiceCollection AddStrategosTypedJobAdmission(this IServiceCollection services, RemoteJobInput input)
    {
        ArgumentNullException.ThrowIfNull(services);
        ArgumentNullException.ThrowIfNull(input);
        services.AddStrategosDurableRemoteJobAdmission();
        if (services.Any(item => item.ServiceType == typeof(IRemoteJobAdmission) && Equals(item.ServiceKey, input.Job)))
        {
            throw new ArgumentException("This versioned job already has a typed admission registration.", nameof(input));
        }

        return services.AddKeyedScoped<IRemoteJobAdmission>(input.Job, (provider, _) =>
            new TypedJobAdmission(input, provider.GetRequiredService<IRemoteJobAdmission>()));
    }

    private sealed class TypedJobAdmission(RemoteJobInput input, IRemoteJobAdmission admission) : IRemoteJobAdmission
    {
        public ValueTask<RemoteJobAdmission> SubmitAsync(RemoteJobPrincipal principal, JobRequestV1 request, CancellationToken cancellationToken = default) =>
            input.SubmitAsync(admission, principal, request, cancellationToken);

        public ValueTask<RemoteJobAdmission> FindReceiptAsync(RemoteJobPrincipal principal, JobRequestV1 request, CancellationToken cancellationToken = default) =>
            request.Job == input.Job && principal.TenantId == request.TenantId
                ? admission.FindReceiptAsync(principal, request, cancellationToken)
                : ValueTask.FromResult(new RemoteJobAdmission(RemoteJobAdmissionDisposition.NotFound));
    }
}
