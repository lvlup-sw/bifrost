using Bifrost.Buffers;

using Microsoft.Extensions.Logging;

using Bifrost.Ontology.Actions;
using Bifrost.Ontology.Descriptors;
using Bifrost.Ontology.Events;
using Bifrost.Ontology.ObjectSets;

namespace Bifrost.Ontology.Query;

internal sealed class OntologyQueryService : IOntologyQuery
{
    private readonly OntologyGraph graph;
    private readonly IObjectSetProvider? _objectSetProvider;
    private readonly IActionDispatcher? _actionDispatcher;
    private readonly IEventStreamProvider? _eventStreamProvider;
    private readonly ActionPredicateEvaluator _predicateEvaluator;
    private readonly IReadOnlyList<IPatternDetector> _patternDetectors;

    /// <summary>
    /// Creates an <see cref="OntologyQueryService"/> for read-only graph queries.
    /// <see cref="GetObjectSet{T}"/> will throw <see cref="InvalidOperationException"/>
    /// because no provider/dispatcher/event stream were supplied.
    /// </summary>
    public OntologyQueryService(OntologyGraph graph)
    {
        ArgumentNullException.ThrowIfNull(graph);
        this.graph = graph;
        _predicateEvaluator = new ActionPredicateEvaluator();
        _patternDetectors = BuildPatternDetectors();
    }

    /// <summary>
    /// Creates an <see cref="OntologyQueryService"/> with full object-set materialization
    /// support. <see cref="GetObjectSet{T}"/> requires the provider/dispatcher/event stream
    /// dependencies, which are forwarded into <see cref="ObjectSet{T}"/>.
    /// </summary>
    public OntologyQueryService(
        OntologyGraph graph,
        IObjectSetProvider objectSetProvider,
        IActionDispatcher actionDispatcher,
        IEventStreamProvider eventStreamProvider)
    {
        ArgumentNullException.ThrowIfNull(graph);
        ArgumentNullException.ThrowIfNull(objectSetProvider);
        ArgumentNullException.ThrowIfNull(actionDispatcher);
        ArgumentNullException.ThrowIfNull(eventStreamProvider);

        this.graph = graph;
        _objectSetProvider = objectSetProvider;
        _actionDispatcher = actionDispatcher;
        _eventStreamProvider = eventStreamProvider;
        _predicateEvaluator = new ActionPredicateEvaluator(
            new ObjectSetActionRelationResolver(graph, objectSetProvider));
        _patternDetectors = BuildPatternDetectors();
    }

    internal OntologyQueryService(
        OntologyGraph graph,
        IObjectSetProvider? objectSetProvider,
        IActionDispatcher? actionDispatcher,
        IEventStreamProvider? eventStreamProvider,
        IActionRelationResolver? relationResolver,
        IEnumerable<ICustomActionPredicateEvaluator> customEvaluators,
        ILogger<OntologyQueryService>? logger = null)
    {
        ArgumentNullException.ThrowIfNull(graph);
        ArgumentNullException.ThrowIfNull(customEvaluators);

        this.graph = graph;
        _objectSetProvider = objectSetProvider;
        _actionDispatcher = actionDispatcher;
        _eventStreamProvider = eventStreamProvider;
        _predicateEvaluator = new ActionPredicateEvaluator(relationResolver, customEvaluators, logger);
        _patternDetectors = BuildPatternDetectors();
    }

    // Detectors are registered internally so future v2 patterns can extend the
    // surface without changing the public IOntologyQuery contract.
    private static IReadOnlyList<IPatternDetector> BuildPatternDetectors() =>
        [
            new ComputedWritePatternDetector(),
            new MissingExtensionPointPatternDetector(),
            new MissingPreconditionPropertyPatternDetector(),
            new UnreachableInitialPatternDetector(),
        ];

    // Thread the resolved descriptor name (ot.Name) — which may differ from
    // typeof(T).Name when the caller registered the type under an explicit
    // name via Object<T>(name, ...) — into the RootExpression so providers
    // dispatch against the correct descriptor partition.
    public ObjectSet<T> GetObjectSet<T>(string objectType) where T : class
    {
        ArgumentNullException.ThrowIfNull(objectType);
        var ot = FindObjectType(objectType);
        if (ot is null)
        {
            throw new KeyNotFoundException(
                $"Object type '{objectType}' is not registered in the ontology.");
        }

        if (_objectSetProvider is null || _actionDispatcher is null || _eventStreamProvider is null)
        {
            throw new InvalidOperationException(
                $"GetObjectSet<{typeof(T).Name}> requires {nameof(IObjectSetProvider)}, " +
                $"{nameof(IActionDispatcher)}, and {nameof(IEventStreamProvider)} to be supplied " +
                "when constructing the OntologyQueryService.");
        }

        return new ObjectSet<T>(
            graph,
            ot,
            _objectSetProvider,
            _actionDispatcher,
            _eventStreamProvider);
    }

    public IReadOnlyList<string> GetObjectTypeNames<T>() where T : class
    {
        return graph.ObjectTypeNamesByType.TryGetValue(typeof(T), out var names)
            ? names
            : Array.Empty<string>();
    }

    public IReadOnlyList<ObjectTypeDescriptor> GetObjectTypes(
        string? domain = null,
        string? implementsInterface = null,
        bool includeSubtypes = false)
    {
        IEnumerable<ObjectTypeDescriptor> result = graph.ObjectTypes;

        if (domain is not null)
        {
            result = result.Where(ot => ot.DomainName == domain);
        }

        if (implementsInterface is not null)
        {
            result = result.Where(ot => ImplementsNamedInterface(ot, implementsInterface));
        }

        var matched = result.ToList();

        if (includeSubtypes && matched.Count > 0)
        {
            var matchedNames = matched.Select(ot => ot.Name).ToHashSet();
            var subtypes = graph.ObjectTypes
                .Where(ot => ot.ParentTypeName is not null && matchedNames.Contains(ot.ParentTypeName))
                .Where(ot => !matchedNames.Contains(ot.Name));

            matched.AddRange(subtypes);
        }

        return matched.AsReadOnly();
    }

    private static bool ImplementsNamedInterface(ObjectTypeDescriptor ot, string interfaceName)
    {
        for (var i = 0; i < ot.ImplementedInterfaces.Count; i++)
        {
            var candidate = ot.ImplementedInterfaces[i];
            if (candidate.Name == interfaceName || candidate.InterfaceType.Name == interfaceName)
            {
                return true;
            }
        }

        return false;
    }

    public IReadOnlyList<ActionDescriptor> GetActions(string objectType)
    {
        var ot = FindObjectType(objectType);
        return ot?.Actions ?? [];
    }

    public IReadOnlyList<LinkDescriptor> GetLinks(string objectType)
    {
        var ot = FindObjectType(objectType);
        return ot?.Links ?? [];
    }

    public IReadOnlyList<ObjectTypeDescriptor> GetImplementors(string interfaceName) =>
        graph.GetImplementors(interfaceName);

    public IReadOnlyList<ActionCandidateEvaluation> GetCandidateActions(
        string objectType,
        ActionFacts? facts) =>
        RetainDiscoverableCandidates(
            BuildCandidateEvaluationsFor(FindObjectType(objectType), facts ?? ActionFacts.Empty));

    public IReadOnlyList<ActionCandidateEvaluation> GetCandidateActions(
        OntologyNodeRef type,
        ActionFacts? facts)
    {
        ArgumentNullException.ThrowIfNull(type);
        return RetainDiscoverableCandidates(
            BuildCandidateEvaluationsFor(graph.GetObjectType(type.Domain, type.ObjectTypeName), facts ?? ActionFacts.Empty));
    }

    public IReadOnlyList<ActionDescriptor> GetValidActions(
        string objectType,
        ActionFacts? facts = null) =>
        GetCandidateActions(objectType, facts)
            .Where(candidate => candidate.Availability != ActionAvailability.Unavailable)
            .Select(candidate => candidate.Action)
            .ToArray();

    public async Task<IReadOnlyList<ActionDescriptor>> GetValidActionsAsync(
        ActionPrincipal principal,
        OntologyNodeRef target,
        ActionFacts? facts = null,
        CancellationToken cancellationToken = default)
    {
        var candidates = await GetCandidateActionsAsync(
            principal,
            target,
            facts,
            cancellationToken);

        return candidates
            .Where(candidate => candidate.Availability != ActionAvailability.Unavailable)
            .Select(candidate => candidate.Action)
            .ToArray();
    }

    public async Task<IReadOnlyList<ActionCandidateEvaluation>> GetCandidateActionsAsync(
        ActionPrincipal principal,
        OntologyNodeRef target,
        ActionFacts? facts = null,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(principal);
        ArgumentNullException.ThrowIfNull(target);
        var (domain, objectType, objectId) = (target.Domain, target.ObjectTypeName, target.Key);
        ArgumentException.ThrowIfNullOrWhiteSpace(domain, nameof(target));
        ArgumentException.ThrowIfNullOrWhiteSpace(objectType, nameof(target));
        ArgumentException.ThrowIfNullOrWhiteSpace(objectId, nameof(target));

        var descriptor = graph.GetObjectType(domain, objectType);
        if (descriptor is null)
        {
            return [];
        }

        var knownFacts = facts ?? ActionFacts.Empty;
        var candidates = new List<ActionCandidateEvaluation>(descriptor.Actions.Count);
        foreach (var action in descriptor.Actions)
        {
            cancellationToken.ThrowIfCancellationRequested();
            var context = new ActionContext(principal, domain, objectType, objectId, action.Name)
            {
                ActionDescriptor = action,
            };
            var constraints = await EvaluateConstraintsAsync(
                action.Preconditions,
                knownFacts,
                context,
                request: null,
                cancellationToken);
            var candidate = new ActionCandidateEvaluation(
                action,
                GetAvailability(constraints),
                constraints);
            if (candidate.Availability != ActionAvailability.Unavailable)
            {
                candidates.Add(candidate);
            }
        }

        return candidates.AsReadOnly();
    }

    public IReadOnlyList<ActionConstraintReport> GetActionConstraintReport(
        string objectType,
        ActionFacts? facts) =>
        BuildConstraintReportsFor(FindObjectType(objectType), facts ?? ActionFacts.Empty);

    public IReadOnlyList<ActionConstraintReport> GetActionConstraintReport(
        OntologyNodeRef type,
        ActionFacts? facts)
    {
        ArgumentNullException.ThrowIfNull(type);
        return BuildConstraintReportsFor(graph.GetObjectType(type.Domain, type.ObjectTypeName), facts ?? ActionFacts.Empty);
    }

    private IReadOnlyList<ActionCandidateEvaluation> BuildCandidateEvaluationsFor(
        ObjectTypeDescriptor? ot,
        ActionFacts facts)
    {
        if (ot is null)
        {
            return [];
        }

        var candidates = new List<ActionCandidateEvaluation>(ot.Actions.Count);

        foreach (var action in ot.Actions)
        {
            var constraints = EvaluateConstraints(action.Preconditions, facts);
            candidates.Add(new ActionCandidateEvaluation(action, GetAvailability(constraints), constraints));
        }

        return candidates.AsReadOnly();
    }

    private IReadOnlyList<ActionConstraintReport> BuildConstraintReportsFor(
        ObjectTypeDescriptor? ot,
        ActionFacts facts)
    {
        var candidates = BuildCandidateEvaluationsFor(ot, facts);
        var reports = new List<ActionConstraintReport>(candidates.Count);
        foreach (var candidate in candidates)
        {
            reports.Add(new ActionConstraintReport(
                candidate.Action,
                candidate.Availability,
                candidate.Constraints));
        }

        return reports.AsReadOnly();
    }

    private static IReadOnlyList<ActionCandidateEvaluation> RetainDiscoverableCandidates(
        IEnumerable<ActionCandidateEvaluation> candidates) =>
        candidates
            .Where(candidate => candidate.Availability != ActionAvailability.Unavailable)
            .ToArray();

    public IReadOnlyList<PostconditionTrace> TracePostconditions(
        string objectType, string actionName, int maxDepth = 1)
    {
        var ot = FindObjectType(objectType);
        if (ot is null)
        {
            return [];
        }

        var action = ot.Actions.FirstOrDefault(a => a.Name == actionName);
        if (action is null)
        {
            return [];
        }

        return action.Postconditions
            .Select(pc => new PostconditionTrace(actionName, pc, objectType))
            .ToList()
            .AsReadOnly();
    }

    // Find actions that trigger transitions FROM this state
    //
    // Also include actions without lifecycle constraints (no transition references)
    public IReadOnlyList<ActionDescriptor> GetActionsForState(
        string objectType, string stateName)
    {
        var ot = FindObjectType(objectType);
        if (ot?.Lifecycle is null)
        {
            return ot?.Actions ?? [];
        }

        var actionsForState = ot.Lifecycle.Transitions
            .Where(t => t.FromState == stateName && t.TriggerActionName is not null)
            .Select(t => t.TriggerActionName!)
            .ToHashSet();

        var lifecycleActionNames = ot.Lifecycle.Transitions
            .Where(t => t.TriggerActionName is not null)
            .Select(t => t.TriggerActionName!)
            .ToHashSet();

        return ot.Actions
            .Where(a => actionsForState.Contains(a.Name) || !lifecycleActionNames.Contains(a.Name))
            .ToList()
            .AsReadOnly();
    }

    public IReadOnlyList<LifecycleTransitionDescriptor> GetTransitionsFrom(
        string objectType, string stateName)
    {
        var ot = FindObjectType(objectType);
        if (ot?.Lifecycle is null)
        {
            return [];
        }

        return ot.Lifecycle.Transitions
            .Where(t => t.FromState == stateName)
            .ToList()
            .AsReadOnly();
    }

    public IReadOnlyList<AffectedProperty> GetAffectedProperties(
        string objectType, string propertyName)
    {
        var ot = FindObjectType(objectType);
        if (ot is null)
        {
            return [];
        }

        var affected = new List<AffectedProperty>();

        foreach (var prop in ot.Properties)
        {
            if (prop.DerivedFrom.Any(d =>
                    d.Kind == DerivationSourceKind.Local && d.PropertyName == propertyName))
            {
                affected.Add(new AffectedProperty(ot.DomainName, ot.Name, prop.Name, IsDirect: true));
            }
            else if (prop.TransitiveDerivedFrom.Any(d =>
                    d.Kind == DerivationSourceKind.Local && d.PropertyName == propertyName))
            {
                affected.Add(new AffectedProperty(ot.DomainName, ot.Name, prop.Name, IsDirect: false));
            }
        }

        return affected.AsReadOnly();
    }

    public IReadOnlyList<DerivationSource> GetDerivationChain(
        string objectType, string propertyName)
    {
        var ot = FindObjectType(objectType);
        if (ot is null)
        {
            return [];
        }

        var prop = ot.Properties.FirstOrDefault(p => p.Name == propertyName);
        if (prop is null)
        {
            return [];
        }

        return prop.TransitiveDerivedFrom.Count > 0
            ? prop.TransitiveDerivedFrom
            : prop.DerivedFrom;
    }

    public IReadOnlyList<InterfaceActionDescriptor> GetInterfaceActions(string interfaceName)
    {
        var iface = graph.Interfaces.FirstOrDefault(i =>
            i.Name == interfaceName || i.InterfaceType.Name == interfaceName);

        return iface?.Actions ?? [];
    }

    public ActionDescriptor? ResolveInterfaceAction(
        string objectType, string interfaceActionName)
    {
        var ot = FindObjectType(objectType);
        if (ot is null)
        {
            return null;
        }

        var mapping = ot.InterfaceActionMappings
            .FirstOrDefault(m => m.InterfaceActionName == interfaceActionName);

        if (mapping is null)
        {
            return null;
        }

        return ot.Actions.FirstOrDefault(a => a.Name == mapping.ConcreteActionName);
    }

    // The owning domain is known here (ot.DomainName), so the inverse-link
    // hop must use the domain-qualified lookup. Otherwise a same-named
    // target type registered in a different domain would trip the
    // bare-name ambiguity throw on an internal hop that should never
    // have been ambiguous.
    public IReadOnlyList<LinkDescriptor> GetInverseLinks(string objectType, string linkName)
    {
        var ot = FindObjectType(objectType);
        if (ot is null)
        {
            return [];
        }

        var link = ot.Links.FirstOrDefault(l => l.Name == linkName);
        if (link?.InverseLinkName is null)
        {
            return [];
        }

        var targetOt = FindObjectType(ot.DomainName, link.TargetTypeName);
        if (targetOt is null)
        {
            return [];
        }

        var inverseLink = targetOt.Links.FirstOrDefault(l => l.Name == link.InverseLinkName);
        if (inverseLink is null)
        {
            return [];
        }

        return [inverseLink];
    }

    public IReadOnlyList<ExternalLinkExtensionPoint> GetExtensionPoints(string objectType)
    {
        var ot = FindObjectType(objectType);
        return ot?.ExternalLinkExtensionPoints ?? [];
    }

    public IReadOnlyList<ResolvedCrossDomainLink> GetIncomingCrossDomainLinks(string objectType)
    {
        var ot = FindObjectType(objectType);
        if (ot is null)
        {
            return [];
        }

        return graph.CrossDomainLinks
            .Where(l => l.TargetObjectType.Name == ot.Name && l.TargetDomain == ot.DomainName)
            .ToList()
            .AsReadOnly();
    }

    // Normalize crossHops too — leaving BFS discovery order makes the
    // result vary with seed ordering and graph registration order, which
    // breaks the determinism contract documented on EstimateBlastRadius.
    private static readonly BlastRadiusOptions DefaultBlastRadiusOptions = new();
    private static readonly OntologyNodeRef[] EmptyNodeRefs = [];
    private static readonly CrossDomainHop[] EmptyCrossHops = [];
    private static readonly PatternViolation[] EmptyPatternViolations = [];

    public BlastRadius EstimateBlastRadius(
        IReadOnlyList<OntologyNodeRef> touchedNodes,
        BlastRadiusOptions? options = null)
    {
        ArgumentNullException.ThrowIfNull(touchedNodes);

        if (touchedNodes.Count == 0)
        {
            return new BlastRadius(EmptyNodeRefs, EmptyNodeRefs, EmptyCrossHops, BlastRadiusScope.Local);
        }

        var opts = options ?? DefaultBlastRadiusOptions;

        var directlyOrdered = new OntologyNodeRef[touchedNodes.Count];
        var seen = new HashSet<OntologyNodeRef>(touchedNodes.Count * 2);
        var frontier = new Queue<(OntologyNodeRef Node, int Depth)>(touchedNodes.Count * 2);
        for (var i = 0; i < touchedNodes.Count; i++)
        {
            var node = touchedNodes[i];
            directlyOrdered[i] = node;
            seen.Add(node);
            frontier.Enqueue((node, 0));
        }

        List<OntologyNodeRef>? transitivelyAffected = null;
        List<CrossDomainHop>? crossHops = null;

        while (frontier.Count > 0)
        {
            var (current, depth) = frontier.Dequeue();
            if (depth >= opts.MaxExpansionDegree)
            {
                continue;
            }

            ExpandNeighborsInto(current, depth + 1, seen, frontier, ref transitivelyAffected, ref crossHops);
        }

        if (directlyOrdered.Length > 1)
        {
            StableSort(directlyOrdered, default(NodeRefOrderComparer));
        }

        OntologyNodeRef[] transitivelyOrdered;
        if (transitivelyAffected is { Count: > 0 })
        {
            transitivelyOrdered = transitivelyAffected.ToArray();
            if (transitivelyOrdered.Length > 1)
            {
                StableSort(transitivelyOrdered, default(NodeRefOrderComparer));
            }
        }
        else
        {
            transitivelyOrdered = EmptyNodeRefs;
        }

        CrossDomainHop[] crossHopsOrdered;
        if (crossHops is { Count: > 0 })
        {
            crossHopsOrdered = crossHops.ToArray();
            if (crossHopsOrdered.Length > 1)
            {
                StableSort(crossHopsOrdered, default(CrossDomainHopOrderComparer));
            }
        }
        else
        {
            crossHopsOrdered = EmptyCrossHops;
        }

        var scope = ClassifyScope(directlyOrdered, transitivelyOrdered, crossHopsOrdered);
        return new BlastRadius(directlyOrdered, transitivelyOrdered, crossHopsOrdered, scope);
    }

    private void ExpandNeighborsInto(
        OntologyNodeRef current,
        int nextDepth,
        HashSet<OntologyNodeRef> seen,
        Queue<(OntologyNodeRef Node, int Depth)> frontier,
        ref List<OntologyNodeRef>? transitivelyAffected,
        ref List<CrossDomainHop>? crossHops)
    {
        var ot = graph.GetObjectType(current.Domain, current.ObjectTypeName);
        if (ot is not null)
        {
            ExpandSameDomainLinks(ot, nextDepth, seen, frontier, ref transitivelyAffected);
            ExpandDerivedPropertyNeighbors(current, ot, nextDepth, seen, frontier, ref transitivelyAffected, ref crossHops);
            ExpandPostconditionNeighbors(ot, nextDepth, seen, frontier, ref transitivelyAffected);
        }

        ExpandCrossDomainLinkNeighbors(current, nextDepth, seen, frontier, ref transitivelyAffected, ref crossHops);
    }

    private static void ExpandSameDomainLinks(
        ObjectTypeDescriptor ot,
        int nextDepth,
        HashSet<OntologyNodeRef> seen,
        Queue<(OntologyNodeRef Node, int Depth)> frontier,
        ref List<OntologyNodeRef>? transitivelyAffected)
    {
        for (var i = 0; i < ot.Links.Count; i++)
        {
            var neighbor = new OntologyNodeRef { Domain = ot.DomainName, ObjectTypeName = ot.Links[i].TargetTypeName };
            TryEnqueueBlastNeighbor(neighbor, nextDepth, seen, frontier, ref transitivelyAffected);
        }
    }

    private static void ExpandDerivedPropertyNeighbors(
        OntologyNodeRef current,
        ObjectTypeDescriptor ot,
        int nextDepth,
        HashSet<OntologyNodeRef> seen,
        Queue<(OntologyNodeRef Node, int Depth)> frontier,
        ref List<OntologyNodeRef>? transitivelyAffected,
        ref List<CrossDomainHop>? crossHops)
    {
        for (var i = 0; i < ot.Properties.Count; i++)
        {
            var prop = ot.Properties[i];
            var sources = prop.TransitiveDerivedFrom.Count > 0
                ? prop.TransitiveDerivedFrom
                : prop.DerivedFrom;
            ExpandDerivationSources(current, sources, nextDepth, seen, frontier, ref transitivelyAffected, ref crossHops);
        }
    }

    private static void ExpandDerivationSources(
        OntologyNodeRef current,
        IReadOnlyList<DerivationSource> sources,
        int nextDepth,
        HashSet<OntologyNodeRef> seen,
        Queue<(OntologyNodeRef Node, int Depth)> frontier,
        ref List<OntologyNodeRef>? transitivelyAffected,
        ref List<CrossDomainHop>? crossHops)
    {
        for (var s = 0; s < sources.Count; s++)
        {
            var src = sources[s];
            if (src.Kind != DerivationSourceKind.External
                || src.ExternalDomain is null
                || src.ExternalObjectType is null)
            {
                continue;
            }

            var derivedNeighbor = new OntologyNodeRef { Domain = src.ExternalDomain, ObjectTypeName = src.ExternalObjectType };
            if (!TryEnqueueBlastNeighbor(derivedNeighbor, nextDepth, seen, frontier, ref transitivelyAffected))
            {
                continue;
            }

            if (!string.Equals(src.ExternalDomain, current.Domain, StringComparison.Ordinal))
            {
                (crossHops ??= new List<CrossDomainHop>()).Add(new CrossDomainHop(
                    FromDomain: current.Domain,
                    ToDomain: src.ExternalDomain,
                    SourceNode: new OntologyNodeRef { Domain = current.Domain, ObjectTypeName = current.ObjectTypeName },
                    TargetNode: derivedNeighbor));
            }
        }
    }

    private static void ExpandPostconditionNeighbors(
        ObjectTypeDescriptor ot,
        int nextDepth,
        HashSet<OntologyNodeRef> seen,
        Queue<(OntologyNodeRef Node, int Depth)> frontier,
        ref List<OntologyNodeRef>? transitivelyAffected)
    {
        for (var i = 0; i < ot.Actions.Count; i++)
        {
            ExpandActionPostconditions(ot.DomainName, ot.Actions[i].Postconditions, nextDepth, seen, frontier, ref transitivelyAffected);
        }
    }

    private static void ExpandActionPostconditions(
        string domainName,
        IReadOnlyList<ActionPostcondition> posts,
        int nextDepth,
        HashSet<OntologyNodeRef> seen,
        Queue<(OntologyNodeRef Node, int Depth)> frontier,
        ref List<OntologyNodeRef>? transitivelyAffected)
    {
        for (var p = 0; p < posts.Count; p++)
        {
            var targetTypeName = posts[p].TargetTypeName;
            if (string.IsNullOrEmpty(targetTypeName))
            {
                continue;
            }

            var neighbor = new OntologyNodeRef { Domain = domainName, ObjectTypeName = targetTypeName };
            TryEnqueueBlastNeighbor(neighbor, nextDepth, seen, frontier, ref transitivelyAffected);
        }
    }

    private void ExpandCrossDomainLinkNeighbors(
        OntologyNodeRef current,
        int nextDepth,
        HashSet<OntologyNodeRef> seen,
        Queue<(OntologyNodeRef Node, int Depth)> frontier,
        ref List<OntologyNodeRef>? transitivelyAffected,
        ref List<CrossDomainHop>? crossHops)
    {
        for (var i = 0; i < graph.CrossDomainLinks.Count; i++)
        {
            var link = graph.CrossDomainLinks[i];
            if (link.SourceDomain == current.Domain && link.SourceObjectType.Name == current.ObjectTypeName)
            {
                var target = new OntologyNodeRef { Domain = link.TargetDomain, ObjectTypeName = link.TargetObjectType.Name };
                EnqueueCrossDomainHop(
                    link.SourceDomain,
                    link.TargetDomain,
                    new OntologyNodeRef { Domain = link.SourceDomain, ObjectTypeName = link.SourceObjectType.Name },
                    target,
                    nextDepth,
                    seen,
                    frontier,
                    ref transitivelyAffected,
                    ref crossHops);
            }

            if (link.TargetDomain != current.Domain || link.TargetObjectType.Name != current.ObjectTypeName)
            {
                continue;
            }

            var source = new OntologyNodeRef { Domain = link.SourceDomain, ObjectTypeName = link.SourceObjectType.Name };
            EnqueueCrossDomainHop(
                link.TargetDomain,
                link.SourceDomain,
                new OntologyNodeRef { Domain = link.TargetDomain, ObjectTypeName = link.TargetObjectType.Name },
                source,
                nextDepth,
                seen,
                frontier,
                ref transitivelyAffected,
                ref crossHops);
        }
    }

    private static bool TryEnqueueBlastNeighbor(
        OntologyNodeRef neighbor,
        int nextDepth,
        HashSet<OntologyNodeRef> seen,
        Queue<(OntologyNodeRef Node, int Depth)> frontier,
        ref List<OntologyNodeRef>? transitivelyAffected)
    {
        if (!seen.Add(neighbor))
        {
            return false;
        }

        (transitivelyAffected ??= new List<OntologyNodeRef>()).Add(neighbor);
        frontier.Enqueue((neighbor, nextDepth));
        return true;
    }

    private static void EnqueueCrossDomainHop(
        string fromDomain,
        string toDomain,
        OntologyNodeRef sourceNode,
        OntologyNodeRef targetNode,
        int nextDepth,
        HashSet<OntologyNodeRef> seen,
        Queue<(OntologyNodeRef Node, int Depth)> frontier,
        ref List<OntologyNodeRef>? transitivelyAffected,
        ref List<CrossDomainHop>? crossHops)
    {
        if (!TryEnqueueBlastNeighbor(targetNode, nextDepth, seen, frontier, ref transitivelyAffected))
        {
            return;
        }

        (crossHops ??= new List<CrossDomainHop>()).Add(new CrossDomainHop(
            FromDomain: fromDomain,
            ToDomain: toDomain,
            SourceNode: sourceNode,
            TargetNode: targetNode));
    }

    public IReadOnlyList<PatternViolation> DetectPatternViolations(
        IReadOnlyList<OntologyNodeRef> affectedNodes,
        DesignIntent intent)
    {
        ArgumentNullException.ThrowIfNull(affectedNodes);
        ArgumentNullException.ThrowIfNull(intent);

        List<PatternViolation>? collected = null;
        for (var i = 0; i < _patternDetectors.Count; i++)
        {
            foreach (var violation in _patternDetectors[i].Detect(graph, intent, affectedNodes))
            {
                (collected ??= new List<PatternViolation>()).Add(violation);
            }
        }

        if (collected is null || collected.Count == 0)
        {
            return EmptyPatternViolations;
        }

        var array = collected.ToArray();
        if (array.Length > 1)
        {
            StableSort(array, default(PatternViolationOrderComparer));
        }

        return array;
    }

    private static BlastRadiusScope ClassifyScope(
        OntologyNodeRef[] directlyAffected,
        OntologyNodeRef[] transitivelyAffected,
        CrossDomainHop[] crossHops)
    {
        if (crossHops.Length > 0)
        {
            var domains = new HashSet<string>(StringComparer.Ordinal);
            for (var i = 0; i < directlyAffected.Length; i++)
            {
                domains.Add(directlyAffected[i].Domain);
            }

            for (var i = 0; i < transitivelyAffected.Length; i++)
            {
                domains.Add(transitivelyAffected[i].Domain);
            }

            for (var i = 0; i < crossHops.Length; i++)
            {
                domains.Add(crossHops[i].FromDomain);
                domains.Add(crossHops[i].ToDomain);
            }

            return domains.Count > 3 ? BlastRadiusScope.Global : BlastRadiusScope.CrossDomain;
        }

        if (directlyAffected.Length <= 1)
        {
            return BlastRadiusScope.Local;
        }

        var firstDomain = directlyAffected[0].Domain;
        var firstType = directlyAffected[0].ObjectTypeName;
        for (var i = 1; i < directlyAffected.Length; i++)
        {
            if (!string.Equals(directlyAffected[i].Domain, firstDomain, StringComparison.Ordinal)
                || !string.Equals(directlyAffected[i].ObjectTypeName, firstType, StringComparison.Ordinal))
            {
                return BlastRadiusScope.Domain;
            }
        }

        return BlastRadiusScope.Local;
    }

    private static void StableSort<T, TComparer>(T[] items, TComparer comparer)
        where TComparer : struct, IComparer<T>
    {
        if (items.Length <= 1)
        {
            return;
        }

        if (items.Length <= 32)
        {
            InsertionSort(items, comparer);
            return;
        }

        var count = items.Length;
        using var lease = PooledArrayLease<(T Item, int Index)>.Rent(count);
        var span = lease.Span;
        for (var i = 0; i < count; i++)
        {
            span[i] = (items[i], i);
        }

        span.Sort(new IndexedOrderComparer<T, TComparer>(comparer));
        for (var i = 0; i < count; i++)
        {
            items[i] = span[i].Item;
        }
    }

    private static void InsertionSort<T, TComparer>(Span<T> items, TComparer comparer)
        where TComparer : struct, IComparer<T>
    {
        for (var i = 1; i < items.Length; i++)
        {
            var current = items[i];
            var j = i;
            while (j > 0 && comparer.Compare(current, items[j - 1]) < 0)
            {
                items[j] = items[j - 1];
                j--;
            }

            items[j] = current;
        }
    }

    private readonly struct IndexedOrderComparer<T, TComparer>(TComparer inner) : IComparer<(T Item, int Index)>
        where TComparer : struct, IComparer<T>
    {
        public int Compare((T Item, int Index) x, (T Item, int Index) y)
        {
            var cmp = inner.Compare(x.Item, y.Item);
            return cmp != 0 ? cmp : x.Index.CompareTo(y.Index);
        }
    }

    private readonly struct NodeRefOrderComparer : IComparer<OntologyNodeRef>
    {
        public int Compare(OntologyNodeRef? x, OntologyNodeRef? y)
        {
            if (ReferenceEquals(x, y))
            {
                return 0;
            }

            if (x is null)
            {
                return -1;
            }

            if (y is null)
            {
                return 1;
            }

            var cmp = string.CompareOrdinal(x.Domain, y.Domain);
            if (cmp != 0)
            {
                return cmp;
            }

            cmp = string.CompareOrdinal(x.ObjectTypeName, y.ObjectTypeName);
            if (cmp != 0)
            {
                return cmp;
            }

            return string.CompareOrdinal(x.Key ?? string.Empty, y.Key ?? string.Empty);
        }
    }

    private readonly struct CrossDomainHopOrderComparer : IComparer<CrossDomainHop>
    {
        public int Compare(CrossDomainHop? x, CrossDomainHop? y)
        {
            if (ReferenceEquals(x, y))
            {
                return 0;
            }

            if (x is null)
            {
                return -1;
            }

            if (y is null)
            {
                return 1;
            }

            var cmp = string.CompareOrdinal(x.FromDomain, y.FromDomain);
            if (cmp != 0)
            {
                return cmp;
            }

            cmp = string.CompareOrdinal(x.ToDomain, y.ToDomain);
            if (cmp != 0)
            {
                return cmp;
            }

            cmp = string.CompareOrdinal(x.SourceNode.ObjectTypeName, y.SourceNode.ObjectTypeName);
            if (cmp != 0)
            {
                return cmp;
            }

            cmp = string.CompareOrdinal(x.SourceNode.Key ?? string.Empty, y.SourceNode.Key ?? string.Empty);
            if (cmp != 0)
            {
                return cmp;
            }

            cmp = string.CompareOrdinal(x.TargetNode.ObjectTypeName, y.TargetNode.ObjectTypeName);
            if (cmp != 0)
            {
                return cmp;
            }

            return string.CompareOrdinal(x.TargetNode.Key ?? string.Empty, y.TargetNode.Key ?? string.Empty);
        }
    }

    private readonly struct PatternViolationOrderComparer : IComparer<PatternViolation>
    {
        public int Compare(PatternViolation? x, PatternViolation? y)
        {
            if (ReferenceEquals(x, y))
            {
                return 0;
            }

            if (x is null)
            {
                return -1;
            }

            if (y is null)
            {
                return 1;
            }

            var cmp = string.CompareOrdinal(x.PatternName, y.PatternName);
            if (cmp != 0)
            {
                return cmp;
            }

            cmp = string.CompareOrdinal(x.Subject.Domain, y.Subject.Domain);
            if (cmp != 0)
            {
                return cmp;
            }

            cmp = string.CompareOrdinal(x.Subject.ObjectTypeName, y.Subject.ObjectTypeName);
            if (cmp != 0)
            {
                return cmp;
            }

            return string.CompareOrdinal(x.Subject.Key ?? string.Empty, y.Subject.Key ?? string.Empty);
        }
    }

    /// <summary>
    /// DR-8 Task 32: bare-name descriptor lookup. Resolves <paramref name="objectType"/>
    /// against <see cref="OntologyGraph.ObjectTypes"/> by simple <see cref="ObjectTypeDescriptor.Name"/>.
    /// Returns <c>null</c> when nothing matches; throws
    /// <see cref="InvalidOperationException"/> when two or more descriptors across
    /// distinct domains share the supplied name. This closes the PR #59 follow-up
    /// where a domain-agnostic fallback could silently bind to the first match in
    /// a cross-domain catalog. Callers that already know the domain should use
    /// <see cref="FindObjectType(string, string)"/> instead.
    /// </summary>
    private ObjectTypeDescriptor? FindObjectType(string objectType)
    {
        var matches = graph.ObjectTypes.Where(ot => ot.Name == objectType).ToList();
        if (matches.Count == 0)
        {
            return null;
        }

        if (matches.Count == 1)
        {
            return matches[0];
        }

        var candidates = string.Join(
            ", ",
            matches
                .Select(ot => $"'{ot.DomainName}.{ot.Name}'")
                .OrderBy(s => s, StringComparer.Ordinal));
        throw new InvalidOperationException(
            $"Object type name '{objectType}' is ambiguous: registered in multiple domains " +
            $"({candidates}). Pass the owning domain explicitly to disambiguate.");
    }

    /// <summary>
    /// DR-8 Task 32: domain-qualified descriptor lookup. Resolves
    /// <c>(<paramref name="domain"/>, <paramref name="objectType"/>)</c> via
    /// <see cref="OntologyGraph.GetObjectType(string, string)"/>. Always unambiguous
    /// because per-domain name uniqueness is enforced by AONT040.
    /// </summary>
    private ObjectTypeDescriptor? FindObjectType(string domain, string objectType) =>
        graph.GetObjectType(domain, objectType);

    private IReadOnlyList<ConstraintEvaluation> EvaluateConstraints(
        IReadOnlyList<ActionPrecondition> preconditions,
        ActionFacts facts)
    {
        if (preconditions.Count == 0)
        {
            return [];
        }

        var evaluations = new List<ConstraintEvaluation>(preconditions.Count);

        foreach (var precondition in preconditions)
        {
            var truthValue = _predicateEvaluator.Evaluate(precondition.Predicate, facts);

            evaluations.Add(new ConstraintEvaluation(
                precondition,
                truthValue,
                precondition.Strength,
                BuildFailureReason(precondition, truthValue),
                truthValue == PredicateTruthValue.Satisfied
                    ? null
                    : BuildExpectedShape(precondition.Predicate)));
        }

        return evaluations.AsReadOnly();
    }

    private async ValueTask<IReadOnlyList<ConstraintEvaluation>> EvaluateConstraintsAsync(
        IReadOnlyList<ActionPrecondition> preconditions,
        ActionFacts facts,
        ActionContext context,
        object? request,
        CancellationToken cancellationToken)
    {
        if (preconditions.Count == 0)
        {
            return [];
        }

        var evaluations = new List<ConstraintEvaluation>(preconditions.Count);
        var evaluation = _predicateEvaluator.BeginEvaluation(facts, context, request);
        foreach (var precondition in preconditions)
        {
            var truthValue = await evaluation.EvaluateAsync(
                precondition.Predicate,
                cancellationToken);
            evaluations.Add(new ConstraintEvaluation(
                precondition,
                truthValue,
                precondition.Strength,
                BuildFailureReason(precondition, truthValue),
                truthValue == PredicateTruthValue.Satisfied
                    ? null
                    : BuildExpectedShape(precondition.Predicate)));
        }

        return evaluations.AsReadOnly();
    }

    private static string? BuildFailureReason(
        ActionPrecondition precondition,
        PredicateTruthValue truthValue) => truthValue switch
        {
            PredicateTruthValue.Satisfied => null,
            PredicateTruthValue.Unsatisfied =>
                $"Requirement '{precondition.Expression}' is not satisfied.",
            _ => $"Could not determine whether requirement '{precondition.Expression}' is satisfied from the available facts.",
        };

    private static IReadOnlyDictionary<string, object?>? BuildExpectedShape(ActionPredicate predicate)
    {
        switch (predicate)
        {
            case PropertyComparisonPredicate comparison:
                return new Dictionary<string, object?>
                {
                    [comparison.PropertyReference.Name] = comparison.Value,
                };

            case LinkExistsPredicate link:
                return new Dictionary<string, object?> { [link.LinkName] = true };

            default:
                return null;
        }
    }

    private static ActionAvailability GetAvailability(
        IReadOnlyList<ConstraintEvaluation> constraints)
    {
        var hard = constraints.Where(evaluation => evaluation.Strength == ConstraintStrength.Hard);
        var availability = ActionAvailability.Available;
        foreach (var evaluation in hard)
        {
            switch (evaluation.TruthValue)
            {
                case PredicateTruthValue.Unsatisfied:
                    return ActionAvailability.Unavailable;
                case PredicateTruthValue.Indeterminate:
                    availability = ActionAvailability.Indeterminate;
                    break;
            }
        }

        return availability;
    }

    private interface IPatternDetector
    {
        IEnumerable<PatternViolation> Detect(
            OntologyGraph graph,
            DesignIntent intent,
            IReadOnlyList<OntologyNodeRef> affectedNodes);
    }

    // Computed.Write — Error. AONT023 catches the build-time conflict; this is
    // runtime defense-in-depth for ProposedActions whose Arguments name a
    // computed property on the subject's ObjectType.
    private sealed class ComputedWritePatternDetector : IPatternDetector
    {
        public IEnumerable<PatternViolation> Detect(
            OntologyGraph graph,
            DesignIntent intent,
            IReadOnlyList<OntologyNodeRef> affectedNodes)
        {
            foreach (var action in intent.Actions)
            {
                if (action.Arguments is null || action.Arguments.Count == 0)
                {
                    continue;
                }

                var ot = ResolveSubject(graph, action.Subject);
                if (ot is null)
                {
                    continue;
                }

                foreach (var argName in action.Arguments.Keys)
                {
                    if (!IsComputedProperty(ot, argName, out var computedName))
                    {
                        continue;
                    }

                    yield return new PatternViolation(
                        PatternName: "Computed.Write",
                        Description: $"Action '{action.ActionName}' on '{ot.Name}' attempts to write computed property '{computedName}'.",
                        Subject: action.Subject,
                        Severity: ViolationSeverity.Error);
                }
            }
        }

        private static bool IsComputedProperty(
            ObjectTypeDescriptor ot,
            string argumentName,
            out string propertyName)
        {
            for (var i = 0; i < ot.Properties.Count; i++)
            {
                var prop = ot.Properties[i];
                if (string.Equals(prop.Name, argumentName, StringComparison.Ordinal) && prop.IsComputed)
                {
                    propertyName = prop.Name;
                    return true;
                }
            }

            propertyName = string.Empty;
            return false;
        }
    }

    // Link.MissingExtensionPoint — Error. A ProposedAction whose underlying
    // ActionDescriptor declares a CreatesLink postcondition pointing at a
    // target ObjectType which advertises ExternalLinkExtensionPoints requiring
    // a source interface that the action's Subject does not implement.
    private sealed class MissingExtensionPointPatternDetector : IPatternDetector
    {
        // Domain-qualified lookup. A global simple-name match
        // would inspect the wrong descriptor when the target
        // type name appears in multiple domains. The link
        // postcondition is owned by `ot`, so the target lives
        // in the same domain.
        public IEnumerable<PatternViolation> Detect(
            OntologyGraph graph,
            DesignIntent intent,
            IReadOnlyList<OntologyNodeRef> affectedNodes)
        {
            foreach (var action in intent.Actions)
            {
                var ot = ResolveSubject(graph, action.Subject);
                if (ot is null)
                {
                    continue;
                }

                var descriptor = FindActionDescriptor(ot, action.ActionName);
                if (descriptor is null)
                {
                    continue;
                }

                foreach (var post in descriptor.Postconditions)
                {
                    if (CheckPostconditionExtensionPoint(graph, ot, action, post) is not { } violation)
                    {
                        continue;
                    }

                    yield return violation;
                }
            }
        }

        private static ActionDescriptor? FindActionDescriptor(ObjectTypeDescriptor ot, string actionName)
        {
            for (var i = 0; i < ot.Actions.Count; i++)
            {
                if (string.Equals(ot.Actions[i].Name, actionName, StringComparison.Ordinal))
                {
                    return ot.Actions[i];
                }
            }

            return null;
        }

        private static PatternViolation? CheckPostconditionExtensionPoint(
            OntologyGraph graph,
            ObjectTypeDescriptor ot,
            ProposedAction action,
            ActionPostcondition post)
        {
            if (post.Kind != PostconditionKind.CreatesLink || post.LinkName is null)
            {
                return null;
            }

            var targetTypeName = FindLinkTargetTypeName(ot, post.LinkName) ?? post.TargetTypeName;
            if (targetTypeName is null)
            {
                return null;
            }

            var target = graph.GetObjectType(ot.DomainName, targetTypeName);
            if (target is null || target.ExternalLinkExtensionPoints.Count == 0)
            {
                return null;
            }

            if (SatisfiesAnyExtensionPoint(ot, target.ExternalLinkExtensionPoints))
            {
                return null;
            }

            return new PatternViolation(
                PatternName: "Link.MissingExtensionPoint",
                Description: $"Action '{action.ActionName}' creates link '{post.LinkName}' to '{target.Name}' but source '{ot.Name}' does not satisfy any ExternalLinkExtensionPoint.",
                Subject: action.Subject,
                Severity: ViolationSeverity.Error);
        }

        private static string? FindLinkTargetTypeName(ObjectTypeDescriptor ot, string linkName)
        {
            for (var i = 0; i < ot.Links.Count; i++)
            {
                if (string.Equals(ot.Links[i].Name, linkName, StringComparison.Ordinal))
                {
                    return ot.Links[i].TargetTypeName;
                }
            }

            return null;
        }

        private static bool SatisfiesAnyExtensionPoint(
            ObjectTypeDescriptor source,
            IReadOnlyList<ExternalLinkExtensionPoint> extensionPoints)
        {
            var sourceInterfaces = new HashSet<string>(source.ImplementedInterfaces.Count, StringComparer.Ordinal);
            for (var i = 0; i < source.ImplementedInterfaces.Count; i++)
            {
                sourceInterfaces.Add(source.ImplementedInterfaces[i].Name);
            }

            for (var i = 0; i < extensionPoints.Count; i++)
            {
                var required = extensionPoints[i].RequiredSourceInterface;
                if (required is null || sourceInterfaces.Contains(required))
                {
                    return true;
                }
            }

            return false;
        }
    }

    // Action.PreconditionPropertyMissing — Error. The action descriptor's
    // precondition Expression names a property that is not on AcceptsType.
    private sealed class MissingPreconditionPropertyPatternDetector : IPatternDetector
    {
        // Reflection on AcceptsType is bounded to public properties of a user-supplied
        // type. AOT consumers register their AcceptsType via the DSL builder, so the
        // type's properties are always preserved as part of the user's compiled code.
        [System.Diagnostics.CodeAnalysis.UnconditionalSuppressMessage(
            "Trimming",
            "IL2075:DynamicallyAccessedMembers",
            Justification = "AcceptsType is user-registered and always present in the trimmed graph.")]
        public IEnumerable<PatternViolation> Detect(
            OntologyGraph graph,
            DesignIntent intent,
            IReadOnlyList<OntologyNodeRef> affectedNodes)
        {
            foreach (var action in intent.Actions)
            {
                var ot = ResolveSubject(graph, action.Subject);
                if (ot is null)
                {
                    continue;
                }

                var descriptor = ot.Actions.FirstOrDefault(a =>
                    string.Equals(a.Name, action.ActionName, StringComparison.Ordinal));

                if (descriptor is null || descriptor.AcceptsType is null)
                {
                    continue;
                }

                var acceptsProps = descriptor.AcceptsType
                    .GetProperties()
                    .Select(p => p.Name)
                    .ToHashSet(StringComparer.Ordinal);

                foreach (var violation in DetectMissingPropertiesForAction(action, descriptor, descriptor.AcceptsType.Name, acceptsProps))
                {
                    yield return violation;
                }
            }
        }

        private static IEnumerable<PatternViolation> DetectMissingPropertiesForAction(
            ProposedAction action,
            ActionDescriptor descriptor,
            string acceptsTypeName,
            HashSet<string> acceptsProps)
        {
            foreach (var pre in descriptor.Preconditions)
            {
                foreach (var propName in EnumeratePropertyNames(pre.Predicate))
                {
                    if (acceptsProps.Contains(propName))
                    {
                        continue;
                    }

                    yield return new PatternViolation(
                        PatternName: "Action.PreconditionPropertyMissing",
                        Description: $"Action '{action.ActionName}' precondition references property '{propName}' which is not present on AcceptsType '{acceptsTypeName}'.",
                        Subject: action.Subject,
                        Severity: ViolationSeverity.Error);
                }
            }
        }

        private static IEnumerable<string> EnumeratePropertyNames(ActionPredicate predicate)
        {
            switch (predicate)
            {
                case PropertyComparisonPredicate comparison:
                    yield return comparison.PropertyReference.Name;
                    break;

                case AllPredicate all:
                    foreach (var name in EnumerateOperandPropertyNames(all.Operands))
                    {
                        yield return name;
                    }

                    break;

                case AnyPredicate any:
                    foreach (var name in EnumerateOperandPropertyNames(any.Operands))
                    {
                        yield return name;
                    }

                    break;

                case NotPredicate not:
                    foreach (var name in EnumeratePropertyNames(not.Operand))
                    {
                        yield return name;
                    }

                    break;
            }
        }

        private static IEnumerable<string> EnumerateOperandPropertyNames(
            System.Collections.Immutable.ImmutableArray<ActionPredicate> operands)
        {
            foreach (var operand in operands)
            {
                foreach (var name in EnumeratePropertyNames(operand))
                {
                    yield return name;
                }
            }
        }
    }

    // Lifecycle.UnreachableInitial — Warning. The descriptor declares an
    // Initial state but no transition produces it. Severity is Warning rather
    // than Error because an unreachable Initial may be intentional (e.g. seed
    // state for newly constructed entities) — the agent should be warned but
    // not blocked.
    private sealed class UnreachableInitialPatternDetector : IPatternDetector
    {
        // Scope to the affected node set so we don't surface lifecycle
        // violations for object types that are unrelated to the design
        // intent being validated. Other detectors (ComputedWrite,
        // MissingExtensionPoint, MissingPrecondition) follow the same
        // contract.
        public IEnumerable<PatternViolation> Detect(
            OntologyGraph graph,
            DesignIntent intent,
            IReadOnlyList<OntologyNodeRef> affectedNodes)
        {
            var inScope = new HashSet<(string Domain, string Name)>(affectedNodes
                .Select(n => (n.Domain, n.ObjectTypeName)));

            foreach (var ot in graph.ObjectTypes)
            {
                if (!inScope.Contains((ot.DomainName, ot.Name)))
                {
                    continue;
                }

                if (ot.Lifecycle is null)
                {
                    continue;
                }

                var initial = ot.Lifecycle.States.FirstOrDefault(s => s.IsInitial);
                if (initial is null)
                {
                    continue;
                }

                var hasIncoming = ot.Lifecycle.Transitions.Any(t =>
                    string.Equals(t.ToState, initial.Name, StringComparison.Ordinal));

                if (!hasIncoming)
                {
                    yield return new PatternViolation(
                        PatternName: "Lifecycle.UnreachableInitial",
                        Description: $"Lifecycle '{ot.Name}' declares initial state '{initial.Name}' but no transition produces it.",
                        Subject: new OntologyNodeRef { Domain = ot.DomainName, ObjectTypeName = ot.Name },
                        Severity: ViolationSeverity.Warning);
                }
            }
        }
    }

    // Strict domain-qualified lookup only. A simple-name fallback would
    // reintroduce the same multi-domain ambiguity that was removed from
    // ExpandNeighbors — running detectors against the wrong descriptor
    // is worse than returning null and skipping the subject.
    private static ObjectTypeDescriptor? ResolveSubject(OntologyGraph graph, OntologyNodeRef subject)
        => graph.GetObjectType(subject.Domain, subject.ObjectTypeName);
}
