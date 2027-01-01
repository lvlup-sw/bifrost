using System.Text.Json;
using System.Text.Json.Serialization;
using System.Text.Json.Serialization.Metadata;

using Bifrost.Contracts;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Bifrost.Durable.Allocation;
using Bifrost.Execution;
using Bifrost.Execution.Continuation;
using Bifrost.Services;
using Bifrost.Services.Compilation;

namespace Bifrost.Durable.Workflow;

internal static class DurableSerializerContracts
{
    internal static JsonTypeInfo<T> Reader<T>(JsonSerializerOptions serializers)
    {
        var effective = Bifrost.Buffers.BifrostJsonOptions.EnsureRelaxedEscaping(serializers);
        if (!effective.IsReadOnly)
        {
            effective.MakeReadOnly(populateMissingResolver: true);
        }

        var reader = (JsonTypeInfo<T>)effective.GetTypeInfo(typeof(T));
        HostPreflight.ValidateSerializerContract(reader);
        return reader;
    }
}

/// <summary>Enables durable producer operations with application-owned authorization and input metadata.</summary>
public static class DurableProducerRegistration
{
    /// <summary>Selects the durable dispatcher and its active, role-specific routes for an application producer.</summary>
    /// <remarks>Configure PostgreSQL and the hosted roles with UseBifrostDurableWorkflow. The application owns the start policy.</remarks>
    public static DurableJobProducerBuilder UseDurableExecution(this BifrostServiceBuilder builder,
        WorkflowActivationCatalog activations, DurableDispatchRoutes routes, TimeSpan? admissionWindow = null)
    {
        ArgumentNullException.ThrowIfNull(builder);
        ArgumentNullException.ThrowIfNull(activations);
        ArgumentNullException.ThrowIfNull(routes);
        var catalog = builder.Service.JobsFor(ServiceRole.Worker);
        builder.Services.AddSingleton(activations);
        builder.Services.AddSingleton(routes);
        builder.Services.AddDurableJobStarts(catalog, admissionWindow);
        builder.Services.AddBifrostJobClient(builder.Serializers);
        return new(builder, catalog);
    }

    /// <summary>Adds standalone admission, receipt recovery, status and result reads.</summary>
    public static IServiceCollection AddDurableJobStarts(this IServiceCollection services, CompiledJobCatalog jobs, TimeSpan? admissionWindow = null)
    {
        ArgumentNullException.ThrowIfNull(jobs);
        if (services.Any(entry => entry.ServiceType == typeof(DurableProducerCatalog)))
        {
            throw new InvalidOperationException("Register one active standalone producer catalog per host.");
        }

        services.AddSingleton(new DurableProducerCatalog(jobs));
        services.TryAddSingleton<Scheduling.ScheduledVisitIssuer>();
        services.AddHostedService<DurableProducerPreflight>();
        var window = admissionWindow ?? TimeSpan.FromMinutes(5);
        ArgumentOutOfRangeException.ThrowIfLessThan(window, TimeSpan.FromMicroseconds(1));
        services.TryAddScoped<DurableDispatcher>();
        services.TryAddScoped(ServiceFactory.Bind(window, static (sp, duration) =>
            new DurableStandaloneJobStore(sp.GetRequiredService<WorkflowTransactions>(),
                sp.GetRequiredService<PostgresAllocator>(), sp.GetRequiredService<WorkflowActivationCatalog>(),
                sp.GetRequiredService<DurableDispatchRoutes>(), sp.GetRequiredService<IJobStartPolicy>(),
                sp.GetServices<RemoteJobInput>(), sp.GetRequiredService<VisitAndResultStore>(), DurableWorkflowRegistration.DataSource(sp),
                sp.GetRequiredService<DurableProducerCatalog>(), sp.GetRequiredService<DurableDispatcher>(), duration)));
        services.AddHostedService<DurableBatchDispatcher>();
        services.TryAddScoped<IBatchItemStore>(sp => sp.GetRequiredService<DurableStandaloneJobStore>());
        services.TryAddScoped<IStandaloneJobStore>(sp => sp.GetRequiredService<DurableStandaloneJobStore>());
        DurableDependencyHistory.Register(services);
        services.TryAddScoped<IStandaloneJobCapabilities, DurableJobCapabilities>();
        services.TryAddScoped<IJobCapabilities, ScopedJobCapabilities>();
        return services;
    }

    /// <summary>Adds normalized workflow starts to the scoped coordinator host.</summary>
    public static IServiceCollection AddDurableWorkflowStarts(this IServiceCollection services, JsonSerializerOptions serializers)
    {
        ArgumentNullException.ThrowIfNull(serializers);
        services.TryAddSingleton<DurableProducerPreflight.WorkflowIngress>();
        services.AddHostedService<DurableProducerPreflight>();
        services.TryAddScoped(ServiceFactory.Bind(serializers, static (sp, options) =>
            new DurableWorkflowClient(sp.GetRequiredService<DurableCoordinator>(),
                sp.GetRequiredService<IDurableWorkflowStartPolicy>(), sp.GetRequiredService<RemoteJobPrincipal>(), options)));
        services.TryAddScoped<IWorkflowClient>(sp => sp.GetRequiredService<DurableWorkflowClient>());
        return services;
    }

    /// <summary>Adds normalized workflow starts with the application's source-generated JSON metadata.</summary>
    public static IServiceCollection AddDurableWorkflowStarts(this IServiceCollection services, JsonSerializerContext serializers)
    {
        ArgumentNullException.ThrowIfNull(serializers);
        return services.AddDurableWorkflowStarts(serializers.Options);
    }
}

/// <summary>Registers the input readers for the durable producer role without loading its handlers.</summary>
public sealed class DurableJobProducerBuilder
{
    private readonly BifrostServiceBuilder builder;
    private readonly CompiledJobCatalog catalog;

    internal DurableJobProducerBuilder(BifrostServiceBuilder builder, CompiledJobCatalog catalog)
    {
        this.builder = builder;
        this.catalog = catalog;
    }

    /// <summary>Checks the handle against the compiled service and uses its registered JSON reader on DI and HTTP starts.</summary>
    public DurableJobProducerBuilder BindInput<TRequest, TResult>(JobHandle<TRequest, TResult> job, Func<TRequest, bool>? validate = null)
    {
        ArgumentNullException.ThrowIfNull(job);
        if (job.Key.Version is < 1 or > int.MaxValue ||
            this.catalog.ResolveJob(new VersionedKey(job.Key.Job, (int)job.Key.Version), new Schema<TRequest>(job.InputSchema),
                new Schema<TResult>(job.ResultSchema)) != job)
        {
            throw new ArgumentException("The handle does not belong to the durable producer declaration.", nameof(job));
        }

        var input = DurableSerializerContracts.Reader<TRequest>(this.builder.Serializers);
        _ = DurableSerializerContracts.Reader<TResult>(this.builder.Serializers);
        this.builder.Services.AddSingleton(RemoteJobInput.Create(job.Key, job.InputSchema, input, validate));
        return this;
    }
}
