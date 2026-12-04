using System.Text.Json;

using Bifrost.Contracts;
using Marten;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Strategos.Durable.Allocation;
using Strategos.Execution;
using Strategos.Execution.Continuation;
using Strategos.Services.Compilation;

namespace Strategos.Durable.Workflow;

/// <summary>Enables durable producer operations with application-owned authorization and input metadata.</summary>
public static class DurableProducerRegistration
{
    /// <summary>Adds standalone admission, receipt recovery, status and result reads.</summary>
    public static IServiceCollection AddDurableJobStarts(this IServiceCollection services, CompiledJobCatalog jobs, TimeSpan? admissionWindow = null)
    {
        ArgumentNullException.ThrowIfNull(jobs);
        if (services.Any(entry => entry.ServiceType == typeof(DurableProducerCatalog)))
        {
            throw new InvalidOperationException("Register one active standalone producer catalog per host.");
        }

        services.AddSingleton(new DurableProducerCatalog(jobs));
        services.AddHostedService<DurableProducerPreflight>();
        var window = admissionWindow ?? TimeSpan.FromMinutes(5);
        ArgumentOutOfRangeException.ThrowIfLessThan(window, TimeSpan.FromMicroseconds(1));
        services.TryAddScoped<DurableDispatcher>();
        services.TryAddScoped(sp => new DurableStandaloneJobStore(sp.GetRequiredService<WorkflowTransactions>(),
            sp.GetRequiredService<PostgresAllocator>(), sp.GetRequiredService<WorkflowActivationCatalog>(),
            sp.GetRequiredService<DurableDispatchRoutes>(), sp.GetRequiredService<IJobStartPolicy>(),
            sp.GetServices<RemoteJobInput>(), sp.GetRequiredService<IDocumentStore>(), DurableWorkflowRegistration.DataSource(sp), sp.GetRequiredService<DurableProducerCatalog>(),
            sp.GetRequiredService<DurableDispatcher>(), window));
        services.TryAddScoped<IStandaloneJobStore>(sp => sp.GetRequiredService<DurableStandaloneJobStore>());
        services.TryAddScoped<IStandaloneJobResults>(sp => sp.GetRequiredService<DurableStandaloneJobStore>());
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
        services.TryAddScoped<IWorkflowClient>(sp => new DurableWorkflowClient(sp.GetRequiredService<DurableCoordinator>(),
            sp.GetRequiredService<IDurableWorkflowStartPolicy>(), sp.GetRequiredService<RemoteJobPrincipal>(), serializers));
        return services;
    }
}
