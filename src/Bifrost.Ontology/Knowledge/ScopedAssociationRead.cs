using System.ComponentModel;
using System.Diagnostics.CodeAnalysis;
using System.Linq.Expressions;
using System.Reflection;

using Bifrost.Ontology.Descriptors;

namespace Bifrost.Ontology.Knowledge;

internal interface IScopedAssociationReadProvider
{
    bool SupportsAssociationReads => true;

    Task<IReadOnlyList<ScopedAssociationRow>> ReadAssociationAsync<TEdge, TTarget>(
        ScopedAssociationRead read, int limit, int offset, CancellationToken cancellationToken)
        where TEdge : class where TTarget : class;
}

internal sealed record ScopedAssociationRow(object Edge, object Target);

internal sealed record ScopedAssociationPath(ObjectTypeDescriptor Source, string SourceId, string SourceRole,
    ObjectTypeDescriptor Edge, string TargetRole, ObjectTypeDescriptor Target, int Depth,
    IReadOnlyDictionary<string, string>? EdgeFilter);

internal sealed record ScopedAssociationRead(ScopedAssociationPath Path, IReadOnlyList<LambdaExpression> SourceFilters,
    IReadOnlyList<LambdaExpression> EdgeFilters, IReadOnlyList<LambdaExpression> TargetFilters);

public sealed partial class KnowledgeQuery
{
    private delegate Task<IReadOnlyList<ScopedAssociationRow>> AssociationRead(
        KnowledgeScope scope, ScopedAssociationPath path, int limit, int offset, CancellationToken cancellationToken);

    internal bool SupportsAssociationReads => _provider is IScopedAssociationReadProvider { SupportsAssociationReads: true };

    [RequiresDynamicCode("Runtime ontology descriptors require closing generic scoped queries.")]
    [RequiresUnreferencedCode("Runtime ontology descriptors require closing generic scoped queries.")]
    internal Task<IReadOnlyList<ScopedAssociationRow>> ReadAssociationAsync(
        KnowledgeScope scope, ScopedAssociationPath path, int limit, int offset, CancellationToken cancellationToken)
    {
        var read = typeof(KnowledgeQuery).GetMethod(nameof(ReadAssociationCoreAsync), BindingFlags.Instance | BindingFlags.NonPublic)!
            .MakeGenericMethod(RequireClrType(path.Source), RequireClrType(path.Edge), RequireClrType(path.Target))
            .CreateDelegate<AssociationRead>(this);
        return read(scope, path, limit, offset, cancellationToken);
    }

    [RequiresUnreferencedCode("Reads declared properties of the association CLR type.")]
    private Task<IReadOnlyList<ScopedAssociationRow>> ReadAssociationCoreAsync<TSource, TEdge, TTarget>(
        KnowledgeScope scope, ScopedAssociationPath path, int limit, int offset, CancellationToken cancellationToken)
        where TSource : class where TEdge : class where TTarget : class
    {
        var provider = _provider as IScopedAssociationReadProvider
            ?? throw new NotSupportedException("The object-set provider does not support scoped association reads.");
        var sourceVisibility = ReadVisibility<TSource>(scope, Subject(path.Source));
        var edgeVisibility = ReadVisibility<TEdge>(scope, Subject(path.Edge));
        var targetVisibility = ReadVisibility<TTarget>(scope, Subject(path.Target));
        var edgeFilters = BuildEdgeFilters<TEdge>(path.Edge, path.EdgeFilter);
        var read = new ScopedAssociationRead(path, [sourceVisibility], [edgeVisibility, .. edgeFilters], [targetVisibility]);
        return provider.ReadAssociationAsync<TEdge, TTarget>(read, limit, offset, cancellationToken);
    }

    private static ActionSubject Subject(ObjectTypeDescriptor descriptor) => new(descriptor.DomainName, descriptor.Name);

    [RequiresUnreferencedCode("Reads declared properties and converters of the association CLR type.")]
    private static IReadOnlyList<LambdaExpression> BuildEdgeFilters<TEdge>(
        ObjectTypeDescriptor edge, IReadOnlyDictionary<string, string>? filters)
    {
        if (filters is null || filters.Count == 0)
        {
            return [];
        }

        var parameter = Expression.Parameter(typeof(TEdge));
        var result = new List<LambdaExpression>(filters.Count);
        foreach (var (name, text) in filters)
        {
            var property = typeof(TEdge).GetProperty(name);
            if (property is null || !edge.Properties.Any(item => item.Name == name))
            {
                throw new NotSupportedException("The association filter does not identify a declared property.");
            }

            var type = Nullable.GetUnderlyingType(property.PropertyType) ?? property.PropertyType;
            if (type.IsEnum || Type.GetTypeCode(type) is not (TypeCode.String or TypeCode.Boolean or TypeCode.Int16 or TypeCode.Int32
                or TypeCode.Int64 or TypeCode.Single or TypeCode.Double or TypeCode.Decimal))
            {
                throw new NotSupportedException("The association filter requires a supported scalar property.");
            }

            var value = TypeDescriptor.GetConverter(type).ConvertFromInvariantString(text)
                ?? throw new NotSupportedException("The association filter value cannot be translated.");
            var member = Expression.Property(parameter, property);
            var constant = Expression.Constant(value, type);
            var right = type == property.PropertyType ? (Expression)constant : Expression.Convert(constant, property.PropertyType);
            result.Add(Expression.Lambda<Func<TEdge, bool>>(Expression.Equal(member, right), parameter));
        }

        return result;
    }
}
