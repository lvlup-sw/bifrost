using Marten;

using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;

using Strategos.Durable.Allocation;
using Strategos.Execution.Continuation;

namespace Strategos.Durable.Workflow.Effects;

/// <summary>Registers and provisions the durable effect journal explicitly.</summary>
public static class WorkflowEffectRegistration
{
    /// <summary>Registers the journal and the approved tenant/account/adapter protection policies.</summary>
    public static IServiceCollection AddStrategosWorkflowEffects(
        this IServiceCollection services, IEnumerable<WorkflowEffectProtection> protections)
    {
        ArgumentNullException.ThrowIfNull(services);
        ArgumentNullException.ThrowIfNull(protections);
        DurableSchemaPreflight.Register(services, "effects");
        services.AddSingleton(new WorkflowEffectProtections(protections));
        services.TryAddScoped(provider => new DurableOutcomeWriter(
            provider.GetRequiredService<WorkflowTransactions>(), provider.GetRequiredService<PostgresAllocator>(),
            provider.GetRequiredService<IDurableResultReader>(), provider.GetService<WorkflowActivationCatalog>()));
        services.TryAddScoped<IDurableCompensationEvidence, WorkflowOutcomeEffectEvidence>();
        services.TryAddScoped<IWorkflowPreAdmissionCloser, WorkflowPreAdmissionCloser>();
        services.TryAddScoped(provider => new WorkflowEffectJournal(
            DurableWorkflowRegistration.DataSource(provider),
            provider.GetRequiredService<WorkflowTransactions>(),
            provider.GetRequiredService<PostgresAllocator>(),
            provider.GetRequiredService<WorkflowEffectProtections>(),
            provider.GetService<IDurableResultReader>() is null ? null : provider.GetRequiredService<DurableOutcomeWriter>(),
            provider.GetRequiredService<IDocumentStore>(),
            provider.GetService<IWorkflowPreAdmissionCloser>()));
        return services;
    }

    /// <summary>Provisions the journal in the workflow database, before accepting effectful work.</summary>
    public static async Task MigrateStrategosWorkflowEffectsAsync(
        this IServiceProvider services, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(services);
        await using var scope = services.CreateAsyncScope();
        var source = DurableWorkflowRegistration.DataSource(scope.ServiceProvider);
        var allocator = scope.ServiceProvider.GetRequiredService<PostgresAllocator>();
        await using var connection = await source.OpenConnectionAsync(cancellationToken).ConfigureAwait(false);
        await using var transaction = await connection.BeginTransactionAsync(cancellationToken).ConfigureAwait(false);
        await allocator.InitializeAsync(transaction, cancellationToken).ConfigureAwait(false);
        await WorkflowEffectJournal.InitializeAsync(transaction, cancellationToken).ConfigureAwait(false);
        await transaction.CommitAsync(cancellationToken).ConfigureAwait(false);
    }
}

/// <summary>Immutable set of deployment protections.</summary>
public sealed class WorkflowEffectProtections
{
    private readonly Dictionary<(string Tenant, WorkflowEffectDestination Destination), WorkflowEffectProtection> registrations;

    /// <summary>Copies exact tenant/account/adapter registrations.</summary>
    public WorkflowEffectProtections(IEnumerable<WorkflowEffectProtection> registrations)
    {
        ArgumentNullException.ThrowIfNull(registrations);
        this.registrations = registrations.ToDictionary(item => (item.Tenant, item.Destination));
        foreach (var registration in this.registrations.Values)
        {
            ArgumentException.ThrowIfNullOrWhiteSpace(registration.Tenant);
            ArgumentNullException.ThrowIfNull(registration.Destination);
            ArgumentNullException.ThrowIfNull(registration.Verifier);
            ArgumentOutOfRangeException.ThrowIfLessThan(registration.MaximumReplayWindow, TimeSpan.Zero);
        }
    }

    internal WorkflowEffectProtection? Find(string tenant, WorkflowEffectIntent intent) =>
        this.registrations.TryGetValue((tenant, intent.Destination), out var protection)
            && intent.ReplayWindow <= protection.MaximumReplayWindow
                ? protection
                : null;
}
