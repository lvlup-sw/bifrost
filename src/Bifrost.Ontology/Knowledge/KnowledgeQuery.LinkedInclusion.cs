using System.Diagnostics.CodeAnalysis;
using System.Reflection;

using Bifrost.Ontology.Descriptors;

namespace Bifrost.Ontology.Knowledge;

internal sealed record ScopedLinkedObjectPage(
    IReadOnlyList<object> SourceItems, ObjectTypeDescriptor Target, IReadOnlyList<object> Items, bool Truncated);

public sealed partial class KnowledgeQuery
{
    private delegate Task<ScopedLinkedObjectPage> LinkedInclusion(
        KnowledgeScope scope, ObjectTypeDescriptor source, string objectId, string link, int limit, CancellationToken cancellationToken);

    private delegate Task<ScopedLinkedObjectPage> LinkedInclusionTarget(
        object root, ObjectTypeDescriptor target, string link, int limit, CancellationToken cancellationToken);

    [RequiresDynamicCode("Runtime ontology descriptors require closing generic scoped queries.")]
    [RequiresUnreferencedCode("Runtime ontology descriptors require closing generic scoped queries.")]
    internal Task<ScopedLinkedObjectPage> ReadLinkedInclusionAsync(
        KnowledgeScope scope, ObjectTypeDescriptor source, string objectId, string link, int limit, CancellationToken cancellationToken)
    {
        var read = typeof(KnowledgeQuery).GetMethod(nameof(ReadLinkedInclusionRootAsync), BindingFlags.Instance | BindingFlags.NonPublic)!
            .MakeGenericMethod(RequireClrType(source)).CreateDelegate<LinkedInclusion>(this);
        return read(scope, source, objectId, link, limit, cancellationToken);
    }

    [RequiresDynamicCode("Runtime ontology descriptors require closing generic scoped queries.")]
    [RequiresUnreferencedCode("Runtime ontology descriptors require closing generic scoped queries.")]
    private Task<ScopedLinkedObjectPage> ReadLinkedInclusionRootAsync<T>(
        KnowledgeScope scope, ObjectTypeDescriptor source, string objectId, string link, int limit, CancellationToken cancellationToken) where T : class
    {
        var root = this.For<T>(scope, new ActionSubject(source.DomainName, source.Name))
            .Where(RequireIdPredicate<T>(source, objectId));
        var target = RequireDirectTarget(root, source, link);
        var read = typeof(KnowledgeQuery).GetMethod(nameof(ReadLinkedInclusionTargetAsync), BindingFlags.Static | BindingFlags.NonPublic)!
            .MakeGenericMethod(typeof(T), RequireClrType(target)).CreateDelegate<LinkedInclusionTarget>();
        return read(root, target, link, limit, cancellationToken);
    }

    private static ObjectTypeDescriptor RequireDirectTarget<T>(
        KnowledgeObjectSet<T> root, ObjectTypeDescriptor source, string link, bool requireExact = false) where T : class
    {
        var declared = source.Links.FirstOrDefault(candidate => candidate.Name == link);
        if (source.Kind == ObjectKind.Association || declared is null)
        {
            throw new NotSupportedException("This operation requires one declared direct link.");
        }

        var target = root.ResolveTraversalTarget(link);
        if (target.Kind == ObjectKind.Association || (requireExact && declared.TargetTypeName != target.Name))
        {
            throw new NotSupportedException("This operation requires a direct object target.");
        }

        return target;
    }

    private static async Task<ScopedLinkedObjectPage> ReadLinkedInclusionTargetAsync<TSource, TTarget>(
        object root, ObjectTypeDescriptor target, string link, int limit, CancellationToken cancellationToken)
        where TSource : class where TTarget : class
    {
        var source = (KnowledgeObjectSet<TSource>)root;
        var linked = source.TraverseLink<TTarget>(link, target.Name);
        var roots = await source.ReadAsync(2, cancellationToken: cancellationToken);
        if (roots.Items.Count != 1)
        {
            return new([], target, [], false);
        }

        var endpoints = await linked.ReadAsync(limit + 1, cancellationToken: cancellationToken);
        return new(roots.Items, target, endpoints.Items.Take(limit).ToArray(), endpoints.Items.Count > limit);
    }
}
