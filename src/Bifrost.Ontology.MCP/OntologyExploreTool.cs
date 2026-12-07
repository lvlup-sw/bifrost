using System.Runtime.CompilerServices;

using Strategos.Ontology.Descriptors;

namespace Strategos.Ontology.MCP;

/// <summary>
/// MCP tool for ontology schema discovery.
/// Routes scope parameters to OntologyGraph queries and returns structured results.
/// </summary>
public sealed class OntologyExploreTool
{
    private static readonly ConditionalWeakTable<OntologyGraph, GraphExploreCache> ExploreCaches = new();
    private static readonly Dictionary<string, object?>[] EmptyItems = [];

    private readonly OntologyGraph _graph;
    private readonly GraphExploreCache _cache;

    public OntologyExploreTool(OntologyGraph graph)
    {
        _graph = graph;
        _cache = ExploreCaches.GetValue(graph, static g => new GraphExploreCache(g));
    }

    /// <summary>
    /// Explores the ontology schema based on the given scope and optional filters.
    /// </summary>
    public ExploreResult Explore(
        string scope,
        string? domain = null,
        string? objectType = null,
        string? traverseFrom = null,
        int maxDepth = 2)
    {
        if (traverseFrom is not null && domain is not null)
        {
            return ExploreTraversal(domain, traverseFrom, maxDepth);
        }

        return scope switch
        {
            "domains" => ExploreDomains(),
            "objectTypes" => ExploreObjectTypes(domain),
            "actions" => ExploreActions(domain, objectType),
            "links" => ExploreLinks(domain, objectType),
            "associations" => ExploreAssociations(domain),
            "events" => ExploreEvents(domain, objectType),
            "interfaces" => ExploreInterfaces(),
            "workflowChains" => ExploreWorkflowChains(),
            "vectorProperties" => ExploreVectorProperties(domain),
            _ => new ExploreResult(scope, [], CurrentMeta()),
        };
    }

    private ResponseMeta CurrentMeta() => ResponseMeta.ForGraph(_graph);

    private ExploreResult ExploreDomains()
    {
        var domains = _graph.Domains;
        var items = new Dictionary<string, object?>[domains.Count];
        for (var i = 0; i < domains.Count; i++)
        {
            var d = domains[i];
            items[i] = new Dictionary<string, object?>(2, StringComparer.Ordinal)
            {
                ["domainName"] = d.DomainName,
                ["objectTypeCount"] = d.ObjectTypes.Count,
            };
        }

        return new ExploreResult("domains", items, CurrentMeta());
    }

    private ExploreResult ExploreObjectTypes(string? domain)
    {
        var entries = _cache.GetObjectTypes(domain);
        var items = new Dictionary<string, object?>[entries.Length];
        for (var i = 0; i < entries.Length; i++)
        {
            var entry = entries[i];
            var t = entry.Descriptor;
            items[i] = new Dictionary<string, object?>(9, StringComparer.Ordinal)
            {
                ["name"] = t.Name,
                ["domain"] = t.DomainName,
                ["objectKind"] = entry.KindName,
                ["propertyCount"] = entry.BoxedPropertyCount,
                ["linkCount"] = entry.BoxedLinkCount,
                ["actionCount"] = entry.BoxedActionCount,
                ["eventCount"] = entry.BoxedEventCount,
                ["isSemanticSearchable"] = entry.BoxedIsSemanticSearchable,
                ["endpoints"] = CloneEndpoints(entry.EndpointTemplates),
            };
        }

        return new ExploreResult("objectTypes", items, CurrentMeta());
    }

    private static IReadOnlyList<Dictionary<string, object?>> CloneEndpoints(
        (string Role, string DescriptorName, string Cardinality)[] templates)
    {
        if (templates.Length == 0)
        {
            return EmptyItems;
        }

        var result = new Dictionary<string, object?>[templates.Length];
        for (var i = 0; i < templates.Length; i++)
        {
            var ep = templates[i];
            result[i] = new Dictionary<string, object?>(3, StringComparer.Ordinal)
            {
                ["role"] = ep.Role,
                ["descriptorName"] = ep.DescriptorName,
                ["cardinality"] = ep.Cardinality,
            };
        }

        return result;
    }

    private ExploreResult ExploreActions(string? domain, string? objectType)
    {
        var type = ResolveObjectType(domain, objectType);
        if (type is null || type.Actions.Count == 0)
        {
            return new ExploreResult("actions", EmptyItems, CurrentMeta());
        }

        var actions = type.Actions;
        var items = new Dictionary<string, object?>[actions.Count];
        for (var i = 0; i < actions.Count; i++)
        {
            var a = actions[i];
            items[i] = new Dictionary<string, object?>(5, StringComparer.Ordinal)
            {
                ["name"] = a.Name,
                ["description"] = a.Description,
                ["acceptsType"] = a.AcceptsType?.Name,
                ["returnsType"] = a.ReturnsType?.Name,
                ["bindingType"] = FormatActionBinding(a.BindingType),
            };
        }

        return new ExploreResult("actions", items, CurrentMeta());
    }

    private ExploreResult ExploreLinks(string? domain, string? objectType)
    {
        var type = ResolveObjectType(domain, objectType);
        if (type is null || type.Links.Count == 0)
        {
            return new ExploreResult("links", EmptyItems, CurrentMeta());
        }

        var links = type.Links;
        var items = new Dictionary<string, object?>[links.Count];
        for (var i = 0; i < links.Count; i++)
        {
            var l = links[i];
            items[i] = new Dictionary<string, object?>(5, StringComparer.Ordinal)
            {
                ["name"] = l.Name,
                ["targetTypeName"] = l.TargetTypeName,
                ["targetSymbolKey"] = l.TargetSymbolKey,
                ["cardinality"] = FormatLinkCardinality(l.Cardinality),
                ["description"] = l.Description,
            };
        }

        return new ExploreResult("links", items, CurrentMeta());
    }

    private ExploreResult ExploreAssociations(string? domain)
    {
        var entries = _cache.GetAssociations(domain);
        var items = new Dictionary<string, object?>[entries.Length];
        for (var i = 0; i < entries.Length; i++)
        {
            var entry = entries[i];
            var t = entry.Descriptor;
            var edgeAttrs = new List<string>(entry.PropertyNames.Length);
            edgeAttrs.AddRange(entry.PropertyNames);
            items[i] = new Dictionary<string, object?>(5, StringComparer.Ordinal)
            {
                ["name"] = t.Name,
                ["domain"] = t.DomainName,
                ["objectKind"] = entry.KindName,
                ["edgeAttributes"] = edgeAttrs,
                ["endpoints"] = CloneEndpoints(entry.EndpointTemplates),
            };
        }

        return new ExploreResult("associations", items, CurrentMeta());
    }

    private ExploreResult ExploreEvents(string? domain, string? objectType)
    {
        var type = ResolveObjectType(domain, objectType);
        if (type is null || type.Events.Count == 0)
        {
            return new ExploreResult("events", EmptyItems, CurrentMeta());
        }

        var events = type.Events;
        var items = new Dictionary<string, object?>[events.Count];
        for (var i = 0; i < events.Count; i++)
        {
            var e = events[i];
            items[i] = new Dictionary<string, object?>(5, StringComparer.Ordinal)
            {
                ["eventType"] = e.EventType.Name,
                ["description"] = e.Description,
                ["severity"] = e.Severity.ToString(),
                ["materializedLinks"] = e.MaterializedLinks,
                ["updatedProperties"] = e.UpdatedProperties,
            };
        }

        return new ExploreResult("events", items, CurrentMeta());
    }

    private ExploreResult ExploreInterfaces()
    {
        var interfaces = _graph.Interfaces;
        var items = new Dictionary<string, object?>[interfaces.Count];
        for (var i = 0; i < interfaces.Count; i++)
        {
            var iface = interfaces[i];
            items[i] = new Dictionary<string, object?>(2, StringComparer.Ordinal)
            {
                ["name"] = iface.Name,
                ["propertyCount"] = iface.Properties.Count,
            };
        }

        return new ExploreResult("interfaces", items, CurrentMeta());
    }

    private ExploreResult ExploreWorkflowChains()
    {
        var chains = _graph.WorkflowChains;
        var items = new Dictionary<string, object?>[chains.Count];
        for (var i = 0; i < chains.Count; i++)
        {
            var w = chains[i];
            items[i] = new Dictionary<string, object?>(3, StringComparer.Ordinal)
            {
                ["workflowName"] = w.WorkflowName,
                ["consumedType"] = w.ConsumedType.Name,
                ["producedType"] = w.ProducedType.Name,
            };
        }

        return new ExploreResult("workflowChains", items, CurrentMeta());
    }

    private ExploreResult ExploreTraversal(string domain, string traverseFrom, int maxDepth)
    {
        var results = _graph.TraverseLinks(domain, traverseFrom, maxDepth);
        var items = new Dictionary<string, object?>[results.Count];
        for (var i = 0; i < results.Count; i++)
        {
            var r = results[i];
            items[i] = new Dictionary<string, object?>(4, StringComparer.Ordinal)
            {
                ["objectType"] = r.ObjectType.Name,
                ["linkName"] = r.LinkName,
                ["depth"] = r.Depth,
                ["description"] = r.Description,
            };
        }

        return new ExploreResult("links", items, CurrentMeta());
    }

    private ExploreResult ExploreVectorProperties(string? domain)
    {
        var entries = _cache.GetVectorTypes(domain);
        var items = new Dictionary<string, object?>[entries.Length];
        for (var i = 0; i < entries.Length; i++)
        {
            var entry = entries[i];
            var t = entry.Descriptor;
            var vecProps = new Dictionary<string, object?>[entry.VectorProperties.Length];
            for (var v = 0; v < entry.VectorProperties.Length; v++)
            {
                var vp = entry.VectorProperties[v];
                vecProps[v] = new Dictionary<string, object?>(2, StringComparer.Ordinal)
                {
                    ["name"] = vp.Name,
                    ["dimensions"] = vp.BoxedDimensions,
                };
            }

            items[i] = new Dictionary<string, object?>(3, StringComparer.Ordinal)
            {
                ["name"] = t.Name,
                ["domain"] = t.DomainName,
                ["vectorProperties"] = vecProps,
            };
        }

        return new ExploreResult("vectorProperties", items, CurrentMeta());
    }

    private ObjectTypeDescriptor? ResolveObjectType(string? domain, string? objectType)
    {
        if (domain is null || objectType is null)
        {
            return null;
        }

        return _graph.GetObjectType(domain, objectType);
    }

    private static string FormatObjectKind(ObjectKind kind) => kind switch
    {
        ObjectKind.Entity => nameof(ObjectKind.Entity),
        ObjectKind.Association => nameof(ObjectKind.Association),
        _ => kind.ToString(),
    };

    private static string FormatLinkCardinality(LinkCardinality cardinality) => cardinality switch
    {
        LinkCardinality.OneToOne => nameof(LinkCardinality.OneToOne),
        LinkCardinality.OneToMany => nameof(LinkCardinality.OneToMany),
        LinkCardinality.ManyToMany => nameof(LinkCardinality.ManyToMany),
        _ => cardinality.ToString(),
    };

    private static string FormatActionBinding(ActionBindingType bindingType) => bindingType switch
    {
        ActionBindingType.Unbound => nameof(ActionBindingType.Unbound),
        ActionBindingType.Workflow => nameof(ActionBindingType.Workflow),
        ActionBindingType.Tool => nameof(ActionBindingType.Tool),
        _ => bindingType.ToString(),
    };

    private sealed class GraphExploreCache
    {
        private static readonly ObjectTypeEntry[] EmptyEntries = [];
        private static readonly object BoxedTrue = true;
        private static readonly object BoxedFalse = false;

        private readonly ObjectTypeEntry[] _allTypes;
        private readonly Dictionary<string, ObjectTypeEntry[]> _typesByDomain;
        private readonly ObjectTypeEntry[] _allAssociations;
        private readonly Dictionary<string, ObjectTypeEntry[]> _associationsByDomain;
        private readonly ObjectTypeEntry[] _allVectorTypes;
        private readonly Dictionary<string, ObjectTypeEntry[]> _vectorTypesByDomain;

        internal GraphExploreCache(OntologyGraph graph)
        {
            var count = graph.ObjectTypes.Count;
            _allTypes = new ObjectTypeEntry[count];
            var byDomainLists = new Dictionary<string, List<ObjectTypeEntry>>(graph.Domains.Count, StringComparer.Ordinal);
            var assocList = new List<ObjectTypeEntry>();
            var assocByDomainLists = new Dictionary<string, List<ObjectTypeEntry>>(StringComparer.Ordinal);
            var vecList = new List<ObjectTypeEntry>();
            var vecByDomainLists = new Dictionary<string, List<ObjectTypeEntry>>(StringComparer.Ordinal);

            for (var i = 0; i < count; i++)
            {
                var t = graph.ObjectTypes[i];
                var entry = CreateEntry(t);
                _allTypes[i] = entry;

                if (!byDomainLists.TryGetValue(t.DomainName, out var domList))
                {
                    domList = new List<ObjectTypeEntry>();
                    byDomainLists[t.DomainName] = domList;
                }

                domList.Add(entry);

                if (t.Kind == ObjectKind.Association)
                {
                    assocList.Add(entry);
                    if (!assocByDomainLists.TryGetValue(t.DomainName, out var domAssoc))
                    {
                        domAssoc = new List<ObjectTypeEntry>();
                        assocByDomainLists[t.DomainName] = domAssoc;
                    }

                    domAssoc.Add(entry);
                }

                if (entry.VectorProperties.Length > 0)
                {
                    vecList.Add(entry);
                    if (!vecByDomainLists.TryGetValue(t.DomainName, out var domVec))
                    {
                        domVec = new List<ObjectTypeEntry>();
                        vecByDomainLists[t.DomainName] = domVec;
                    }

                    domVec.Add(entry);
                }
            }

            _typesByDomain = ToArrayMap(byDomainLists);
            _allAssociations = assocList.ToArray();
            _associationsByDomain = ToArrayMap(assocByDomainLists);
            _allVectorTypes = vecList.ToArray();
            _vectorTypesByDomain = ToArrayMap(vecByDomainLists);
        }

        internal ObjectTypeEntry[] GetObjectTypes(string? domain) =>
            domain is null ? _allTypes : _typesByDomain.GetValueOrDefault(domain, EmptyEntries);

        internal ObjectTypeEntry[] GetAssociations(string? domain) =>
            domain is null ? _allAssociations : _associationsByDomain.GetValueOrDefault(domain, EmptyEntries);

        internal ObjectTypeEntry[] GetVectorTypes(string? domain) =>
            domain is null ? _allVectorTypes : _vectorTypesByDomain.GetValueOrDefault(domain, EmptyEntries);

        private static Dictionary<string, ObjectTypeEntry[]> ToArrayMap(Dictionary<string, List<ObjectTypeEntry>> source)
        {
            var result = new Dictionary<string, ObjectTypeEntry[]>(source.Count, StringComparer.Ordinal);
            foreach (var (key, list) in source)
            {
                result[key] = list.ToArray();
            }

            return result;
        }

        private static ObjectTypeEntry CreateEntry(ObjectTypeDescriptor t)
        {
            var propCount = t.Properties.Count;
            var propNames = propCount == 0 ? [] : new string[propCount];
            List<(string Name, object? BoxedDimensions)>? vectors = null;
            for (var i = 0; i < propCount; i++)
            {
                var p = t.Properties[i];
                propNames[i] = p.Name;
                if (p.Kind == PropertyKind.Vector)
                {
                    (vectors ??= new List<(string, object?)>(2)).Add((p.Name, p.VectorDimensions));
                }
            }

            var epCount = t.AssociationEndpoints.Count;
            var endpoints = epCount == 0
                ? []
                : new (string Role, string DescriptorName, string Cardinality)[epCount];
            for (var i = 0; i < epCount; i++)
            {
                var ep = t.AssociationEndpoints[i];
                endpoints[i] = (ep.Role, ep.DescriptorName, ep.Cardinality.ToString());
            }

            var vectorArray = vectors is null ? [] : vectors.ToArray();
            return new ObjectTypeEntry(
                t,
                FormatObjectKind(t.Kind),
                propCount,
                t.Links.Count,
                t.Actions.Count,
                t.Events.Count,
                vectorArray.Length > 0 ? BoxedTrue : BoxedFalse,
                propNames,
                endpoints,
                vectorArray);
        }
    }

    private sealed record ObjectTypeEntry(
        ObjectTypeDescriptor Descriptor,
        string KindName,
        object BoxedPropertyCount,
        object BoxedLinkCount,
        object BoxedActionCount,
        object BoxedEventCount,
        object BoxedIsSemanticSearchable,
        string[] PropertyNames,
        (string Role, string DescriptorName, string Cardinality)[] EndpointTemplates,
        (string Name, object? BoxedDimensions)[] VectorProperties);
}
