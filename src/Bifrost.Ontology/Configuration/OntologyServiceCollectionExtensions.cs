using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using Bifrost.Concurrency;
using Bifrost.Ontology.Actions;
using Bifrost.Ontology.Events;
using Bifrost.Ontology.ObjectSets;
using Bifrost.Ontology.Query;

namespace Bifrost.Ontology.Configuration;

/// <summary>
/// Extension methods for registering ontology services in a DI container.
/// </summary>
public static class OntologyServiceCollectionExtensions
{
    // DR-3 (Task 12): instantiate each registered IOntologySource for
    // the graph-builder source-drain. Sources are also registered as
    // transient in `services` via options.ServiceRegistrations so
    // live-invalidation consumers (v2.6.0+) resolve fresh instances
    // from the real container; the activator path below is the
    // bootstrap drain used at compose time, before the real container
    // is built.
    //
    // Register IOntologyQuery as a factory so that IObjectSetProvider/IActionDispatcher/
    // IEventStreamProvider and optional predicate evaluators — registered later via
    // OntologyOptions service registrations — can be resolved at activation time.
    // Methods that require an absent backing service throw a clear diagnostic.
    //
    // Auto-detect: if the registered IObjectSetProvider also implements IObjectSetWriter,
    // register IObjectSetWriter to resolve to the same instance.

    /// <summary>
    /// Registers ontology domains, builds the immutable OntologyGraph, and registers
    /// provider/dispatcher implementations in the service collection.
    /// </summary>
    public static IServiceCollection AddOntology(
        this IServiceCollection services,
        Action<OntologyOptions> configure)
    {
        ArgumentNullException.ThrowIfNull(services);
        ArgumentNullException.ThrowIfNull(configure);

        var options = new OntologyOptions();
        configure(options);

        var domains = options.Domains.ToArray();
        var workflowMetadata = options.WorkflowMetadata.ToArray();

        if (options.SourceFactories.Count == 0)
        {
            var graph = CreateGraphBuilder(options, domains, workflowMetadata).Build();
            services.AddSingleton(graph);
        }
        else
        {
            RegisterDeferredGraph(services, options, domains, workflowMetadata);
        }

        services.AddSingleton<IOntologyQuery>(sp =>
        {
            var graphInstance = sp.GetRequiredService<OntologyGraph>();
            var objectSetProvider = sp.GetService<IObjectSetProvider>();
            var actionDispatcher = sp.GetService<IActionDispatcher>();
            var eventStreamProvider = sp.GetService<IEventStreamProvider>();
            var relationResolver = sp.GetService<IActionRelationResolver>()
                ?? CreateDefaultRelationResolver(sp, graphInstance);

            return new OntologyQueryService(
                graphInstance,
                objectSetProvider,
                actionDispatcher,
                eventStreamProvider,
                relationResolver,
                sp.GetServices<ICustomActionPredicateEvaluator>(),
                sp.GetService<ILogger<OntologyQueryService>>());
        });

        foreach (var registration in options.ServiceRegistrations)
        {
            registration(services);
        }

        ApplyDispatcherDecorators(services, options);
        TryAutoRegisterObjectSetWriter(services);

        return services;
    }

    /// <summary>
    /// Asynchronously drains any <see cref="IOntologySource"/> implementations registered via
    /// <see cref="OntologyOptions.AddSource{T}"/> and freezes the singleton <see cref="OntologyGraph"/>.
    /// </summary>
    /// <param name="services">The built service provider.</param>
    /// <param name="cancellationToken">Cancels the asynchronous source drain.</param>
    /// <returns>The composed <see cref="OntologyGraph"/>.</returns>
    public static Task<OntologyGraph> InitializeOntologyAsync(
        this IServiceProvider services,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(services);
        if (services.GetService<DeferredOntologyGraphHolder>() is { } holder)
        {
            return holder.InitializeAsync(cancellationToken);
        }

        return Task.FromResult(services.GetRequiredService<OntologyGraph>());
    }

    private static void RegisterDeferredGraph(
        IServiceCollection services,
        OntologyOptions options,
        DomainOntology[] domains,
        Extensions.WorkflowMetadataBuilder[] workflowMetadata)
    {
        var factories = options.SourceFactories.ToArray();
        Func<OntologyGraphBuilder> builderFactory = () => CreateGraphBuilder(options, domains, workflowMetadata);
        services.AddSingleton(_ => new DeferredOntologyGraphHolder(builderFactory, factories));
        services.AddSingleton<OntologyGraph>(sp => sp.GetRequiredService<DeferredOntologyGraphHolder>().GetInitializedGraph());
    }

    private static void TryAutoRegisterObjectSetWriter(IServiceCollection services)
    {
        var providerDescriptor = services.FirstOrDefault(d => d.ServiceType == typeof(IObjectSetProvider));
        if (providerDescriptor is null
            || !typeof(IObjectSetWriter).IsAssignableFrom(providerDescriptor.ImplementationType)
            || services.Any(d => d.ServiceType == typeof(IObjectSetWriter)))
        {
            return;
        }

        services.AddSingleton<IObjectSetWriter>(sp => (IObjectSetWriter)sp.GetRequiredService<IObjectSetProvider>());
    }

    private static OntologyGraphBuilder CreateGraphBuilder(
        OntologyOptions options,
        DomainOntology[] domains,
        Extensions.WorkflowMetadataBuilder[] workflowMetadata)
    {
        var graphBuilder = new OntologyGraphBuilder().WithOptions(options);
        foreach (var domain in domains)
        {
            graphBuilder.AddDomain(domain);
        }

        graphBuilder.AddWorkflowMetadata(workflowMetadata);
        return graphBuilder;
    }

    private sealed class DeferredOntologyGraphHolder(
        Func<OntologyGraphBuilder> builderFactory,
        Func<IOntologySource>[] sourceFactories) : IDisposable
    {
        private readonly AsyncMutex gate = new();
        private OntologyGraph? initializedGraph;

        public OntologyGraph GetInitializedGraph() =>
            Volatile.Read(ref this.initializedGraph)
            ?? throw new InvalidOperationException(
                "OntologyGraph has registered asynchronous IOntologySource instances that have not been drained yet. "
                + "Call 'await serviceProvider.InitializeOntologyAsync(cancellationToken)' at startup before resolving OntologyGraph or IOntologyQuery.");

        public async Task<OntologyGraph> InitializeAsync(CancellationToken cancellationToken)
        {
            if (Volatile.Read(ref this.initializedGraph) is { } existing)
            {
                return existing;
            }

            using var lease = await this.gate.AcquireAsync(cancellationToken);
            if (this.initializedGraph is { } cached)
            {
                return cached;
            }

            var builder = builderFactory();
            var sources = new IOntologySource[sourceFactories.Length];
            for (var i = 0; i < sourceFactories.Length; i++)
            {
                sources[i] = sourceFactories[i]();
            }

            builder.AddSources(sources);
            var built = await builder.BuildAsync(cancellationToken);
            Volatile.Write(ref this.initializedGraph, built);
            return built;
        }

        public void Dispose() => this.gate.Dispose();
    }

    // Preserve the original lifetime so callers that registered the
    // dispatcher as Scoped or Transient don't have it silently
    // promoted to Singleton when decorators are wrapped around it.
    //
    // Unsupported descriptor shape — restore original registration.
    //
    // Honor the original IActionDispatcher lifetime when registering the
    // decorated dispatcher — using AddSingleton unconditionally would
    // resolve a Scoped inner from the root scope and create a captive
    // dependency.
    private static void ApplyDispatcherDecorators(IServiceCollection services, OntologyOptions options)
    {
        var descriptor = services.LastOrDefault(d => d.ServiceType == typeof(IActionDispatcher));
        if (descriptor is null)
        {
            return;
        }

        services.Remove(descriptor);

        Func<IServiceProvider, IActionDispatcher> innerFactory;
        if (descriptor.ImplementationType is { } implType)
        {
            services.Add(new ServiceDescriptor(implType, implType, descriptor.Lifetime));
            innerFactory = sp => (IActionDispatcher)sp.GetRequiredService(implType);
        }
        else if (descriptor.ImplementationFactory is { } factory)
        {
            innerFactory = sp => (IActionDispatcher)factory(sp);
        }
        else if (descriptor.ImplementationInstance is IActionDispatcher instance)
        {
            innerFactory = _ => instance;
        }
        else
        {
            services.Add(descriptor);
            return;
        }

        var orderedFactories = options.DispatcherDecorators
            .OrderBy(d => d.Order)
            .Select(d => d.Factory)
            .ToArray();

        services.Add(new ServiceDescriptor(
            typeof(IActionDispatcher),
            sp =>
            {
                var dispatcher = innerFactory(sp);
                var graph = sp.GetRequiredService<OntologyGraph>();
                var relationResolver = sp.GetService<IActionRelationResolver>()
                    ?? CreateDefaultRelationResolver(sp, graph);
                dispatcher = new RelationAuthorizationActionDispatcher(
                    dispatcher,
                    graph,
                    sp.GetService<IActionFactResolver>(),
                    relationResolver,
                    sp.GetServices<ICustomActionPredicateEvaluator>(),
                    sp.GetService<ILogger<RelationAuthorizationActionDispatcher>>()
                        ?? NullLogger<RelationAuthorizationActionDispatcher>.Instance,
                    reportSoftConstraints: options.ReportActionConstraints);
                dispatcher = new AuthorityAuthorizationActionDispatcher(dispatcher, graph);

                foreach (var factory in orderedFactories)
                {
                    dispatcher = factory(sp, dispatcher);
                }

                return dispatcher;
            },
            descriptor.Lifetime));
    }

    private static IActionRelationResolver? CreateDefaultRelationResolver(
        IServiceProvider services,
        OntologyGraph graph) =>
        services.GetService<IObjectSetProvider>() is { } provider
            ? new ObjectSetActionRelationResolver(graph, provider)
            : null;
}
