using Bifrost.Collections;
using Bifrost.Contracts;

using Microsoft.Extensions.DependencyInjection;

using Npgsql;

using Bifrost.Execution;

namespace Bifrost.Durable.Workflow;

public static partial class DurableRemoteJobRegistration
{
    /// <summary>Registers the versioned job's admission port in a worker-only host. Resolve it using the job key.</summary>
    /// <remarks>
    /// Also registers a keyed <see cref="IPostgresRemoteJobAdmission"/> that applies the same input validation and receipt
    /// recovery inside a caller-owned PostgreSQL transaction.
    /// </remarks>
    public static IServiceCollection AddBifrostTypedJobAdmission(this IServiceCollection services, RemoteJobInput input)
    {
        ArgumentNullException.ThrowIfNull(services);
        ArgumentNullException.ThrowIfNull(input);
        services.AddBifrostDurableRemoteJobAdmission();
        if (services.Any(input, static (input, item) => item.ServiceType == typeof(IRemoteJobAdmission) && Equals(item.ServiceKey, input.Job)))
        {
            throw new ArgumentException("This versioned job already has a typed admission registration.", nameof(input));
        }

        services.AddKeyedScoped<IPostgresRemoteJobAdmission>(input.Job, ServiceFactory.BindKeyed(input, static (provider, _, input) => new TypedPostgresJobAdmission(input, provider.GetRequiredService<IPostgresRemoteJobAdmission>(),
                provider.GetRequiredService<IRemoteJobAdmission>())));
        return services.AddKeyedScoped<IRemoteJobAdmission>(input.Job, ServiceFactory.BindKeyed(input, static (provider, _, input) => new TypedJobAdmission(input, provider.GetRequiredService<IRemoteJobAdmission>())));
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

    // A rejected input is answered only with an exact retained receipt, as the standalone and HTTP carriers do.
    private sealed class TypedPostgresJobAdmission(RemoteJobInput input, IPostgresRemoteJobAdmission admission, IRemoteJobAdmission lookup)
        : IPostgresRemoteJobAdmission
    {
        public async ValueTask<PostgresRemoteJobAdmission> SubmitAsync(NpgsqlTransaction transaction, RemoteJobPrincipal principal,
            JobRequestV1 request, CancellationToken cancellationToken = default)
        {
            ArgumentNullException.ThrowIfNull(transaction);
            ArgumentNullException.ThrowIfNull(principal);
            ArgumentNullException.ThrowIfNull(request);
            if (principal.TenantId != request.TenantId || request.Job != input.Job)
            {
                return new(new(RemoteJobAdmissionDisposition.NotFound), CallerTransactionCommit.None);
            }

            return input.Check(request) switch
            {
                RemoteJobInput.InputDecision.Accepted => await admission.SubmitAsync(transaction, principal, request, cancellationToken),
                RemoteJobInput.InputDecision.Rejected => new(
                    await RemoteJobInput.RecoverValidatedReceiptAsync(lookup, principal, request, cancellationToken), CallerTransactionCommit.None),
                _ => new(new(RemoteJobAdmissionDisposition.InvalidPayload), CallerTransactionCommit.None),
            };
        }
    }
}
