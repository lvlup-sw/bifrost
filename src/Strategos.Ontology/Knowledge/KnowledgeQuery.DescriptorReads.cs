using System.Diagnostics.CodeAnalysis;
using System.Linq.Expressions;
using System.Reflection;

using Strategos.Ontology.Descriptors;
using Strategos.Ontology.ObjectSets;

namespace Strategos.Ontology.Knowledge;

public sealed partial class KnowledgeQuery
{
    private delegate Task<ObjectSetResult<object>> DescriptorRead(
        KnowledgeScope scope, ObjectTypeDescriptor descriptor, string? link, string? objectId, LambdaExpression? predicate,
        string? interfaceName, int limit, int offset, CancellationToken ct);

    private delegate Task<ObjectSetResult<object>> LinkedRead(
        object root, string link, string target, int limit, int offset, CancellationToken ct);

    internal bool UsesGraph(OntologyGraph graph) => ReferenceEquals(_graph, graph);

    // Only the MCP metadata boundary binds CLR types dynamically. The storage path is
    // the same typed scoped query used by precompiled Knowledge consumers.
    [RequiresDynamicCode("Runtime ontology descriptors require closing generic scoped queries.")]
    [RequiresUnreferencedCode("Runtime ontology descriptors require closing generic scoped queries.")]
    internal Task<ObjectSetResult<object>> ReadByDescriptorAsync(
        KnowledgeScope scope, ObjectTypeDescriptor descriptor, string? link, string? objectId, LambdaExpression? predicate,
        string? interfaceName, int limit, int offset, CancellationToken ct)
    {
        var read = typeof(KnowledgeQuery).GetMethod(nameof(ReadRootAsync), BindingFlags.Instance | BindingFlags.NonPublic)!
            .MakeGenericMethod(RequireClrType(descriptor)).CreateDelegate<DescriptorRead>(this);
        return read(scope, descriptor, link, objectId, predicate, interfaceName, limit, offset, ct);
    }

    [RequiresDynamicCode("Runtime ontology descriptors require closing generic scoped queries.")]
    [RequiresUnreferencedCode("Runtime ontology descriptors require closing generic scoped queries.")]
    private async Task<ObjectSetResult<object>> ReadRootAsync<T>(
        KnowledgeScope scope, ObjectTypeDescriptor descriptor, string? link, string? objectId, LambdaExpression? predicate,
        string? interfaceName, int limit, int offset, CancellationToken ct) where T : class
    {
        var subject = new ActionSubject(descriptor.DomainName, descriptor.Name);
        var root = this.For<T>(scope, subject);
        if (!this.MatchesInterface(subject, interfaceName))
        {
            return new([], 0, ObjectSetInclusion.Properties);
        }

        if (objectId is not null)
        {
            root = root.Where(RequireIdPredicate<T>(descriptor, objectId));
        }

        if (predicate is not null)
        {
            root = root.Where(predicate as Expression<Func<T, bool>>
                ?? throw new NotSupportedException("The filter does not match the scoped descriptor."));
        }

        if (link is null)
        {
            return ToUntyped(await root.ReadAsync(limit, offset, ct));
        }

        var target = root.ResolveTraversalTarget(link);
        var read = typeof(KnowledgeQuery).GetMethod(nameof(ReadLinkedAsync), BindingFlags.Static | BindingFlags.NonPublic)!
            .MakeGenericMethod(typeof(T), RequireClrType(target)).CreateDelegate<LinkedRead>();
        return await read(root, link, target.Name, limit, offset, ct);
    }

    internal bool MatchesInterface(ActionSubject subject, string? interfaceName)
    {
        if (interfaceName is null)
        {
            return true;
        }

        var matches = _graph.Interfaces.Where(item => item.Name == interfaceName).Take(2).ToArray();
        if (matches is not [var requested] || !requested.InterfaceType.IsInterface)
        {
            throw new NotSupportedException("The query requires a uniquely registered interface name.");
        }

        var descriptor = _graph.GetObjectType(subject.DomainName, subject.ObjectTypeName)
            ?? throw new NotSupportedException("The query requires a registered object type.");
        // An implementation can record the CLR name while the interface is published under an ontology alias.
        return descriptor.ImplementedInterfaces.Any(item => item.InterfaceType == requested.InterfaceType);
    }

    private static async Task<ObjectSetResult<object>> ReadLinkedAsync<TSource, TTarget>(
        object root, string link, string target, int limit, int offset, CancellationToken ct)
        where TSource : class where TTarget : class =>
        ToUntyped(await ((KnowledgeObjectSet<TSource>)root).TraverseLink<TTarget>(link, target).ReadAsync(limit, offset, ct));

    private static ObjectSetResult<object> ToUntyped<T>(ObjectSetResult<T> result) where T : class =>
        new(result.Items, result.TotalCount, result.Inclusion);

    private static Expression<Func<T, bool>> RequireIdPredicate<T>(ObjectTypeDescriptor descriptor, string objectId)
        where T : class =>
        descriptor.IdPredicateFactory?.Invoke(objectId) as Expression<Func<T, bool>>
            ?? throw new NotSupportedException("The object has no translatable identifier.");

    private static Type RequireClrType(ObjectTypeDescriptor descriptor) =>
        descriptor.ClrType is { IsClass: true, ContainsGenericParameters: false } type
            ? type
            : throw new NotSupportedException("The object set has no materializable CLR type.");
}
