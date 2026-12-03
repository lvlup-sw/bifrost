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
        int limit, int offset, CancellationToken ct);

    private delegate Task<ObjectSetResult<object>> LinkedRead(
        object root, string link, string target, int limit, int offset, CancellationToken ct);

    internal bool UsesGraph(OntologyGraph graph) => ReferenceEquals(_graph, graph);

    // Only the MCP metadata boundary binds CLR types dynamically. The storage path is
    // the same typed scoped query used by precompiled Knowledge consumers.
    [RequiresDynamicCode("Runtime ontology descriptors require closing generic scoped queries.")]
    [RequiresUnreferencedCode("Runtime ontology descriptors require closing generic scoped queries.")]
    internal Task<ObjectSetResult<object>> ReadByDescriptorAsync(
        KnowledgeScope scope, ObjectTypeDescriptor descriptor, string? link, string? objectId, LambdaExpression? predicate,
        int limit, int offset, CancellationToken ct)
    {
        var read = typeof(KnowledgeQuery).GetMethod(nameof(ReadRootAsync), BindingFlags.Instance | BindingFlags.NonPublic)!
            .MakeGenericMethod(RequireClrType(descriptor)).CreateDelegate<DescriptorRead>(this);
        return read(scope, descriptor, link, objectId, predicate, limit, offset, ct);
    }

    [RequiresDynamicCode("Runtime ontology descriptors require closing generic scoped queries.")]
    [RequiresUnreferencedCode("Runtime ontology descriptors require closing generic scoped queries.")]
    private async Task<ObjectSetResult<object>> ReadRootAsync<T>(
        KnowledgeScope scope, ObjectTypeDescriptor descriptor, string? link, string? objectId, LambdaExpression? predicate,
        int limit, int offset, CancellationToken ct) where T : class
    {
        var root = this.For<T>(scope, new ActionSubject(descriptor.DomainName, descriptor.Name));
        if (objectId is not null)
        {
            var key = descriptor.IdPredicateFactory?.Invoke(objectId) as Expression<Func<T, bool>>
                ?? throw new NotSupportedException("The target has no translatable object identifier.");
            root = root.Where(key);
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

    private static async Task<ObjectSetResult<object>> ReadLinkedAsync<TSource, TTarget>(
        object root, string link, string target, int limit, int offset, CancellationToken ct)
        where TSource : class where TTarget : class =>
        ToUntyped(await ((KnowledgeObjectSet<TSource>)root).TraverseLink<TTarget>(link, target).ReadAsync(limit, offset, ct));

    private static ObjectSetResult<object> ToUntyped<T>(ObjectSetResult<T> result) where T : class =>
        new(result.Items, result.TotalCount, result.Inclusion);

    private static Type RequireClrType(ObjectTypeDescriptor descriptor) =>
        descriptor.ClrType is { IsClass: true, ContainsGenericParameters: false } type
            ? type
            : throw new NotSupportedException("The object set has no materializable CLR type.");
}
