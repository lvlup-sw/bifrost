using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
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

        var graphBuilder = new OntologyGraphBuilder().WithOptions(options);

        foreach (var domain in options.Domains)
        {
            graphBuilder.AddDomain(domain);
        }

        graphBuilder.AddWorkflowMetadata(options.WorkflowMetadata);

        if (options.SourceFactories.Count > 0)
        {
            var sources = new IOntologySource[options.SourceFactories.Count];
            for (var i = 0; i < options.SourceFactories.Count; i++)
            {
                sources[i] = options.SourceFactories[i]();
            }

            graphBuilder.AddSources(sources);
        }

        var graph = graphBuilder.Build();
        services.AddSingleton(graph);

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

        var providerDescriptor = services.FirstOrDefault(d => d.ServiceType == typeof(IObjectSetProvider));
        if (providerDescriptor is not null && typeof(IObjectSetWriter).IsAssignableFrom(providerDescriptor.ImplementationType))
        {
            if (!services.Any(d => d.ServiceType == typeof(IObjectSetWriter)))
            {
                services.AddSingleton<IObjectSetWriter>(sp => (IObjectSetWriter)sp.GetRequiredService<IObjectSetProvider>());
            }
        }

        return services;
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
