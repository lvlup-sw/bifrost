using System.Linq.Expressions;

using Strategos.Ontology.Descriptors;
using Strategos.Ontology.ObjectSets;

namespace Strategos.Ontology.Knowledge;

/// <summary>Opens immutable, query-only object sets with an explicit authorization policy.</summary>
public sealed partial class KnowledgeQuery
{
    private readonly OntologyGraph _graph;
    private readonly IObjectSetProvider _provider;
    private readonly IKnowledgeAccessPolicy _policy;

    /// <summary>Uses the same object storage and graph as the ontology host.</summary>
    public KnowledgeQuery(OntologyGraph graph, IObjectSetProvider provider, IKnowledgeAccessPolicy policy)
    {
        ArgumentNullException.ThrowIfNull(graph);
        ArgumentNullException.ThrowIfNull(provider);
        ArgumentNullException.ThrowIfNull(policy);
        _graph = graph;
        _provider = provider;
        _policy = policy;
    }

    /// <summary>Opens a domain-qualified object set for the authenticated scope.</summary>
    public KnowledgeObjectSet<T> For<T>(KnowledgeScope scope, ActionSubject subject) where T : class
    {
        ArgumentNullException.ThrowIfNull(scope);
        ArgumentNullException.ThrowIfNull(subject);

        var descriptor = _graph.GetObjectType(subject.DomainName, subject.ObjectTypeName);
        if (descriptor?.ClrType != typeof(T))
        {
            throw new InvalidOperationException("The requested object set has no matching descriptor.");
        }

        var root = new ObjectSet<T>(_graph, descriptor, _provider, actionDispatcher: null, eventStreamProvider: null);
        return Scope(scope, root);
    }

    internal KnowledgeObjectSet<T> Scope<T>(KnowledgeScope scope, ObjectSet<T> set) where T : class
    {
        var visibility = ReadVisibility<T>(scope, set.Subject);
        var provider = _provider as IKnowledgeSearchProvider
            ?? throw new NotSupportedException("The registered object-set provider does not support scoped Knowledge queries.");
        return new(this, scope, set.Where(visibility), provider);
    }

    private Expression<Func<T, bool>> ReadVisibility<T>(KnowledgeScope scope, ActionSubject subject) where T : class
    {
        if (_graph.ObjectTypes.Count(type => string.Equals(type.Name, subject.ObjectTypeName, StringComparison.Ordinal)) != 1)
        {
            throw new InvalidOperationException("The object set does not identify one storage partition.");
        }

        return _policy.ReadFilter<T>(scope, subject)
            ?? throw new UnauthorizedAccessException("The scope cannot read the requested object set.");
    }
}
