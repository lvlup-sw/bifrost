using System.Collections.Frozen;
using System.Text.Json.Serialization.Metadata;
using Bifrost.Execution;
using Bifrost.Services;
using Bifrost.Services.Compilation;
using Bifrost.Contracts;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;

namespace Bifrost.AspNetCore;

/// <summary>Registers typed jobs and caller policies for the Bifrost HTTP transport.</summary>
public static class JobHttpRegistration
{
    /// <summary>Registers the HTTP catalog and the default trusted principal resolver.</summary>
    /// <param name="services">The host service collection.</param>
    /// <returns>The same collection.</returns>
    /// <remarks>The host supplies authentication and an <see cref="IJobAdmissionStore"/>.</remarks>
    public static IServiceCollection AddBifrostJobHttp(this IServiceCollection services)
    {
        AddHttpAuthorization(services);
        services.TryAddSingleton<JobHttpCatalog>();
        InProcessJobAccess.AddRemoteTransport(services, "Bifrost job HTTP");
        return services;
    }

    internal static IServiceCollection AddHttpAuthorization(IServiceCollection services)
    {
        ArgumentNullException.ThrowIfNull(services);
        services.AddAuthorization();
        services.TryAddSingleton<IJobHttpPrincipalResolver, JobHttpClaimsResolver>();
        return services;
    }

    /// <summary>Exposes a versioned job with typed input and explicit authorization for each exposed operation.</summary>
    /// <typeparam name="T">The registered application input type.</typeparam>
    /// <param name="services">The host service collection.</param>
    /// <param name="job">The portable job key.</param>
    /// <param name="inputSchema">The declared input schema ID.</param>
    /// <param name="inputType">The application JSON metadata for reading the request.</param>
    /// <param name="authorize">The caller policy applied before dispatching to storage.</param>
    /// <param name="validate">Optional additional application input validation.</param>
    /// <returns>The same collection.</returns>
    public static IServiceCollection AddBifrostHttpJob<T>(
        this IServiceCollection services, JobKeyV1 job, string inputSchema, JsonTypeInfo<T> inputType,
        Func<JobHttpPrincipal, JobHttpOperation, bool> authorize, Func<T, bool>? validate = null)
    {
        ArgumentNullException.ThrowIfNull(services);
        ArgumentNullException.ThrowIfNull(job);
        ArgumentNullException.ThrowIfNull(inputType);
        ArgumentNullException.ThrowIfNull(authorize);
        return services.AddBifrostHttpJob(RemoteJobInput.Create(job, inputSchema, inputType, validate), authorize);
    }

    /// <summary>Exposes the same job input contract used for trusted in-process submission.</summary>
    public static IServiceCollection AddBifrostHttpJob(this IServiceCollection services, RemoteJobInput input,
        Func<JobHttpPrincipal, JobHttpOperation, bool> authorize)
    {
        ArgumentNullException.ThrowIfNull(services);
        ArgumentNullException.ThrowIfNull(input);
        ArgumentNullException.ThrowIfNull(authorize);
        _ = new OperationKey(input.Schema);
        return services.AddSingleton(new JobHttpDefinition(input, authorize));
    }

    /// <summary>Exposes a typed job declared in the compiled dispatcher manifest.</summary>
    /// <typeparam name="T">The registered application input type.</typeparam>
    /// <param name="services">The host service collection.</param>
    /// <param name="dispatcher">The compiled dispatcher manifest.</param>
    /// <param name="job">The versioned job in the manifest.</param>
    /// <param name="inputType">The application JSON metadata for reading the request.</param>
    /// <param name="authorize">The caller policy applied before dispatching to storage.</param>
    /// <param name="validate">Optional additional application input validation.</param>
    /// <returns>The same collection.</returns>
    public static IServiceCollection AddBifrostHttpJob<T>(
        this IServiceCollection services, DispatcherManifest dispatcher, VersionedKey job, JsonTypeInfo<T> inputType,
        Func<JobHttpPrincipal, JobHttpOperation, bool> authorize, Func<T, bool>? validate = null)
    {
        ArgumentNullException.ThrowIfNull(dispatcher);
        ArgumentNullException.ThrowIfNull(job);
        if (dispatcher.Header.Role != ServiceRole.Dispatcher || dispatcher.Jobs.SingleOrDefault(item => item.Key == job) is not { } definition)
        {
            throw new ArgumentException("The versioned job is absent from the compiled dispatcher manifest.", nameof(job));
        }

        return services.AddBifrostHttpJob(new JobKeyV1(dispatcher.Header.ServiceKey, job.Name, job.Version),
            definition.InputSchema, inputType, authorize, validate);
    }
}

internal sealed record JobHttpDefinition(RemoteJobInput Input, Func<JobHttpPrincipal, JobHttpOperation, bool> Authorize);

internal sealed class JobHttpCatalog(IEnumerable<JobHttpDefinition> jobs)
{
    private readonly FrozenDictionary<JobKeyV1, JobHttpDefinition> jobs = jobs.ToFrozenDictionary(job => job.Input.Job);

    internal JobHttpDefinition? Find(JobKeyV1 job) => this.jobs.GetValueOrDefault(job);
}
