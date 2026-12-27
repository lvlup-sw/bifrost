using System.Diagnostics.CodeAnalysis;
using System.Linq.Expressions;
using System.Reflection;

using Bifrost.Ontology.Descriptors;
using Bifrost.Ontology.ObjectSets;

namespace Bifrost.Ontology.Knowledge;

public sealed partial class KnowledgeQuery
{
    internal const int MaxDirectPathLength = 4;

    private delegate Task<ObjectSetResult<object>> DescriptorRead(
        KnowledgeScope scope, ObjectTypeDescriptor descriptor, string? link, string? objectId, LambdaExpression? predicate,
        string? interfaceName, int limit, int offset, CancellationToken cancellationToken,
        Func<ObjectTypeDescriptor, LambdaExpression?>? bindTargetPredicate, ReadOnlyMemory<string> remainingLinks);

    private delegate (ObjectTypeDescriptor Target, object Selection) LinkedSelection(
        KnowledgeScope scope, ObjectTypeDescriptor descriptor, LambdaExpression? predicate, string link);

    private delegate object CreateLinkedSelection(object root, string link, string target);

    private delegate Task<ObjectSetResult<object>> LinkedRead(
        object root, string link, ObjectTypeDescriptor target, int limit, int offset, CancellationToken cancellationToken,
        Func<ObjectTypeDescriptor, LambdaExpression?>? bindTargetPredicate, ReadOnlyMemory<string> remainingLinks, bool requireDirectJunction);

    internal bool UsesGraph(OntologyGraph graph) => ReferenceEquals(_graph, graph);

    [RequiresUnreferencedCode("Runtime ontology descriptors require non-public query methods.")]
    private static MethodInfo RequireQueryMethod(string name, BindingFlags binding) =>
        typeof(KnowledgeQuery).GetMethod(name, binding | BindingFlags.NonPublic)
        ?? throw new MissingMethodException(typeof(KnowledgeQuery).FullName, name);

    // Only the MCP metadata boundary binds CLR types dynamically. The storage path is
    // the same typed scoped query used by precompiled Knowledge consumers.
    [RequiresDynamicCode("Runtime ontology descriptors require closing generic scoped queries.")]
    [RequiresUnreferencedCode("Runtime ontology descriptors require closing generic scoped queries.")]
    internal Task<ObjectSetResult<object>> ReadByDescriptorAsync(
        KnowledgeScope scope, ObjectTypeDescriptor descriptor, string? link, string? objectId, LambdaExpression? predicate,
        string? interfaceName, int limit, int offset, CancellationToken cancellationToken,
        Func<ObjectTypeDescriptor, LambdaExpression?>? bindTargetPredicate = null, ReadOnlyMemory<string> remainingLinks = default)
    {
        var read = RequireQueryMethod(nameof(ReadRootAsync), BindingFlags.Instance)
            .MakeGenericMethod(RequireClrType(descriptor)).CreateDelegate<DescriptorRead>(this);
        return read(scope, descriptor, link, objectId, predicate, interfaceName, limit, offset, cancellationToken, bindTargetPredicate, remainingLinks);
    }

    [RequiresDynamicCode("Runtime ontology descriptors require closing generic scoped queries.")]
    [RequiresUnreferencedCode("Runtime ontology descriptors require closing generic scoped queries.")]
    private async Task<ObjectSetResult<object>> ReadRootAsync<T>(
        KnowledgeScope scope, ObjectTypeDescriptor descriptor, string? link, string? objectId, LambdaExpression? predicate,
        string? interfaceName, int limit, int offset, CancellationToken cancellationToken,
        Func<ObjectTypeDescriptor, LambdaExpression?>? bindTargetPredicate, ReadOnlyMemory<string> remainingLinks) where T : class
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
            root = root.Where(RequirePredicate<T>(predicate));
        }

        if (link is null)
        {
            if (bindTargetPredicate is not null || !remainingLinks.IsEmpty)
            {
                throw new NotSupportedException("A target filter or link path requires a direct link.");
            }

            return ToUntyped(await root.ReadAsync(limit, offset, cancellationToken));
        }

        var target = bindTargetPredicate is null && remainingLinks.IsEmpty
            ? root.ResolveTraversalTarget(link)
            : RequireDirectTarget(root, descriptor, link, requireExact: !remainingLinks.IsEmpty);
        return await ReadLinkedByDescriptorAsync(root, link, target, limit, offset, cancellationToken, bindTargetPredicate, remainingLinks,
            requireDirectJunction: !remainingLinks.IsEmpty);
    }

    [RequiresDynamicCode("Runtime ontology descriptors require closing generic scoped queries.")]
    [RequiresUnreferencedCode("Runtime ontology descriptors require closing generic scoped queries.")]
    internal (ObjectTypeDescriptor Target, object Selection) SelectDirectLink(
        KnowledgeScope scope, ObjectTypeDescriptor descriptor, LambdaExpression? predicate, string link)
    {
        var select = RequireQueryMethod(nameof(SelectDirectLinkCore), BindingFlags.Instance)
            .MakeGenericMethod(RequireClrType(descriptor)).CreateDelegate<LinkedSelection>(this);
        return select(scope, descriptor, predicate, link);
    }

    [RequiresDynamicCode("Runtime ontology descriptors require closing generic scoped queries.")]
    [RequiresUnreferencedCode("Runtime ontology descriptors require closing generic scoped queries.")]
    private (ObjectTypeDescriptor Target, object Selection) SelectDirectLinkCore<T>(
        KnowledgeScope scope, ObjectTypeDescriptor descriptor, LambdaExpression? predicate, string link) where T : class
    {
        var root = For<T>(scope, new ActionSubject(descriptor.DomainName, descriptor.Name));
        if (predicate is not null)
        {
            root = root.Where(RequirePredicate<T>(predicate));
        }

        var target = RequireDirectTarget(root, descriptor, link);
        var select = RequireQueryMethod(nameof(SelectLinked), BindingFlags.Static)
            .MakeGenericMethod(typeof(T), RequireClrType(target)).CreateDelegate<CreateLinkedSelection>();
        return (target, select(root, link, target.Name));
    }

    private static object SelectLinked<TSource, TTarget>(object root, string link, string target)
        where TSource : class where TTarget : class =>
        ((KnowledgeObjectSet<TSource>)root).TraverseLink<TTarget>(link, target);

    private static Expression<Func<T, bool>> RequirePredicate<T>(LambdaExpression? predicate) where T : class =>
        predicate as Expression<Func<T, bool>>
            ?? throw new NotSupportedException("The filter does not match the scoped descriptor.");

    // An implementation can record the CLR name while the interface is published under an ontology alias.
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
        return descriptor.ImplementedInterfaces.Any(item => item.InterfaceType == requested.InterfaceType);
    }

    [RequiresDynamicCode("Runtime ontology descriptors require closing generic scoped queries.")]
    [RequiresUnreferencedCode("Runtime ontology descriptors require closing generic scoped queries.")]
    private static Task<ObjectSetResult<object>> ReadLinkedByDescriptorAsync<T>(
        KnowledgeObjectSet<T> root, string link, ObjectTypeDescriptor target, int limit, int offset, CancellationToken cancellationToken,
        Func<ObjectTypeDescriptor, LambdaExpression?>? bindTargetPredicate, ReadOnlyMemory<string> remainingLinks, bool requireDirectJunction) where T : class
    {
        var read = RequireQueryMethod(nameof(ReadLinkedAsync), BindingFlags.Static)
            .MakeGenericMethod(typeof(T), RequireClrType(target)).CreateDelegate<LinkedRead>();
        return read(root, link, target, limit, offset, cancellationToken, bindTargetPredicate, remainingLinks, requireDirectJunction);
    }

    [RequiresDynamicCode("Runtime ontology descriptors require closing generic scoped queries.")]
    [RequiresUnreferencedCode("Runtime ontology descriptors require closing generic scoped queries.")]
    private static async Task<ObjectSetResult<object>> ReadLinkedAsync<TSource, TTarget>(
        object root, string link, ObjectTypeDescriptor target, int limit, int offset, CancellationToken cancellationToken,
        Func<ObjectTypeDescriptor, LambdaExpression?>? bindTargetPredicate, ReadOnlyMemory<string> remainingLinks, bool requireDirectJunction)
        where TSource : class where TTarget : class
    {
        var linked = ((KnowledgeObjectSet<TSource>)root).TraverseLink<TTarget>(link, target.Name, requireDirectJunction);
        if (!remainingLinks.IsEmpty)
        {
            var next = remainingLinks.Span[0];
            var destination = RequireDirectTarget(linked, target, next, requireExact: true);
            return await ReadLinkedByDescriptorAsync(linked, next, destination, limit, offset, cancellationToken, bindTargetPredicate,
                remainingLinks[1..], requireDirectJunction: true);
        }

        if (bindTargetPredicate is not null)
        {
            linked = linked.Where(RequirePredicate<TTarget>(bindTargetPredicate(target)));
        }

        return ToUntyped(await linked.ReadAsync(limit, offset, cancellationToken));
    }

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
