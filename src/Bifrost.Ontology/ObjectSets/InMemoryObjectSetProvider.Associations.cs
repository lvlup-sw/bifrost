using System.Linq.Expressions;

using Bifrost.Ontology.Descriptors;
using Bifrost.Ontology.Knowledge;

namespace Bifrost.Ontology.ObjectSets;

public sealed partial class InMemoryObjectSetProvider
{
    bool IScopedAssociationReadProvider.SupportsAssociationReads => _evaluator is not null;

    Task<IReadOnlyList<ScopedAssociationRow>> IScopedAssociationReadProvider.ReadAssociationAsync<TEdge, TTarget>(
        ScopedAssociationRead read, int limit, int offset, CancellationToken cancellationToken)
    {
        ArgumentOutOfRangeException.ThrowIfLessThan(limit, 1);
        ArgumentOutOfRangeException.ThrowIfNegative(offset);
        cancellationToken.ThrowIfCancellationRequested();

        var path = read.Path;
        var evaluator = _evaluator ?? throw new NotSupportedException("Scoped association reads require a graph-backed provider.");
        IReadOnlyList<object> edges;
        IReadOnlyList<object> targets;
        ScopedRelation[] relations;
        lock (_relationsGate)
        {
            var sources = GetSeededItems(path.Source.Name).ToArray();
            var visibleSources = VisibleRows<object>(evaluator, path.Source, sources, read.SourceFilters);
            if (!visibleSources.ContainsKey(path.SourceId))
            {
                return Task.FromResult<IReadOnlyList<ScopedAssociationRow>>([]);
            }

            edges = GetSeededItems(path.Edge.Name).ToArray();
            targets = GetSeededItems(path.Target.Name).ToArray();
            relations = ReadScopedRelations(path).ToArray();
        }

        var visibleEdges = VisibleRows<TEdge>(evaluator, path.Edge, edges, read.EdgeFilters);
        var visibleTargets = VisibleRows<TTarget>(evaluator, path.Target, targets, read.TargetFilters);
        var allowed = relations.Where(row => visibleEdges.ContainsKey(row.EdgeId) && visibleTargets.ContainsKey(row.TargetId))
            .ToLookup(row => row.SourceId, StringComparer.Ordinal);

        IEnumerable<string> reachable = [path.SourceId];
        for (var hop = 1; hop < path.Depth; hop++)
        {
            cancellationToken.ThrowIfCancellationRequested();
            reachable = reachable.SelectMany(source => allowed[source]).Select(row => row.TargetId)
                .Distinct(StringComparer.Ordinal).ToArray();
        }

        IReadOnlyList<ScopedAssociationRow> results = reachable.SelectMany(source => allowed[source])
            .DistinctBy(row => (row.TargetId, row.EdgeId))
            .OrderBy(row => row.TargetId, StringComparer.Ordinal)
            .ThenBy(row => row.EdgeId, StringComparer.Ordinal)
            .Skip(offset).Take(limit)
            .Select(row => new ScopedAssociationRow(visibleEdges[row.EdgeId], visibleTargets[row.TargetId]))
            .ToArray();
        return Task.FromResult(results);
    }

    private IEnumerable<ScopedRelation> ReadScopedRelations(ScopedAssociationPath path)
    {
        var origin = path.Edge.AssociationEndpoints[0];
        var destination = path.Edge.AssociationEndpoints[1];
        bool forward = path.SourceRole == origin.Role;
        foreach (var (partition, rows) in _relations)
        {
            foreach (var stored in rows)
            {
                var row = stored.Row;
                if (stored.AssociationDescriptor != path.Edge.Name || row.AssociationObjectId is not { } edgeId)
                {
                    continue;
                }

                if (partition.SrcDescriptor == origin.DescriptorName && row.TargetDescriptor == destination.DescriptorName)
                {
                    yield return forward ? new(partition.SrcId, row.TargetId, edgeId) : new(row.TargetId, partition.SrcId, edgeId);
                }
                else if (partition.SrcDescriptor == destination.DescriptorName && row.TargetDescriptor == origin.DescriptorName)
                {
                    yield return forward ? new(row.TargetId, partition.SrcId, edgeId) : new(partition.SrcId, row.TargetId, edgeId);
                }
            }
        }
    }

    private Dictionary<string, T> VisibleRows<T>(InMemoryExpressionEvaluator evaluator, ObjectTypeDescriptor descriptor,
        IReadOnlyList<object> stored, IReadOnlyList<LambdaExpression> filters) where T : class
    {
        var unique = stored.GroupBy(row => _idProjector.ProjectId(descriptor, row), StringComparer.Ordinal)
            .Where(group => group.Count() == 1).Select(group => group.Single()).ToArray();
        var clrType = descriptor.ClrType ?? throw new InvalidOperationException($"Object type '{descriptor.Name}' has no CLR type.");
        ObjectSetExpression selection = new RootExpression(clrType, descriptor.Name);
        foreach (var filter in filters)
        {
            selection = new FilterExpression(selection, filter);
        }

        return evaluator.EvaluateList<T>(selection, _ => unique)
            .ToDictionary(row => _idProjector.ProjectId(descriptor, row), StringComparer.Ordinal);
    }

    private sealed record StoredRelation(RelationRow Row, string? AssociationDescriptor);

    private sealed record ScopedRelation(string SourceId, string TargetId, string EdgeId);
}
