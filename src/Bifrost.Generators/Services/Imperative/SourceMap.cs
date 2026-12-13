using Bifrost.Generators.Models;

namespace Bifrost.Generators.Services;

/// <summary>Translates private plan coordinates back to authored operations, including proof locations.</summary>
internal sealed class SourceMap(Compilation original)
{
    private readonly Dictionary<SyntaxTree, IReadOnlyDictionary<string, Location>> nodes = [];
    private readonly Dictionary<SyntaxTree, SyntaxTree> replacements = [];
    private readonly Dictionary<SyntaxTree, (SyntaxTree Original, List<(TextSpan Span, Location Source)> Sites)> origins = [];

    internal Compilation Compilation { get; private set; } = original;

    internal IReadOnlyDictionary<SyntaxTree, IReadOnlyDictionary<string, Location>> Nodes => nodes;

    internal void Replace(SyntaxTree tree, IReadOnlyDictionary<ClassDeclarationSyntax, MethodLowering> methods)
    {
        var root = tree.GetRoot().ReplaceNodes(methods.Keys, (node, _) =>
            methods[node].Declaration().WithTriviaFrom(node).WithAdditionalAnnotations(new SyntaxAnnotation("probe", node.SpanStart.ToString(System.Globalization.CultureInfo.InvariantCulture))));
        var rewritten = tree.WithRootAndOptions(root, tree.Options);
        Compilation = Compilation.ReplaceSyntaxTree(tree, rewritten);
        replacements.Add(tree, rewritten);
        var sites = new List<(TextSpan, Location)>();
        origins.Add(rewritten, (tree, sites));
        var entries = new Dictionary<string, Location>(StringComparer.Ordinal);
        nodes.Add(tree, entries);
        foreach (var generated in rewritten.GetRoot().GetAnnotatedNodes("probe").OfType<ClassDeclarationSyntax>())
        {
            var start = int.Parse(generated.GetAnnotations("probe").Single().Data!, System.Globalization.CultureInfo.InvariantCulture);
            var pair = methods.Single(p => p.Key.SpanStart == start);
            var method = pair.Value;
            foreach (var call in generated.DescendantNodes().OfType<InvocationExpressionSyntax>())
            {
                if (call.ArgumentList.Arguments.FirstOrDefault()?.Expression is LiteralExpressionSyntax key &&
                    method.Locations.TryGetValue(key.Token.ValueText, out var source))
                {
                    sites.Add((call.Span, source));
                }
            }

            foreach (var point in method.Locations)
            {
                var name = methods.Count == 1 ? point.Key : pair.Key.Identifier.ValueText + "/" + point.Key;
                entries.Add(name, point.Value);
            }

            sites.Add((generated.Span, pair.Key.GetLocation()));
        }
    }

    internal EquatableLocation Catalog(EquatableLocation old)
    {
        if (old.SourceTree is not { } tree || !replacements.TryGetValue(tree, out var updated))
        {
            return old;
        }

        var before = tree.GetRoot().DescendantNodes().OfType<ClassDeclarationSyntax>().ToList();
        var index = before.FindIndex(c => c.Span == old.SourceSpan);
        return EquatableLocation.FromLocation(updated.GetRoot().DescendantNodes().OfType<ClassDeclarationSyntax>().ElementAt(index).GetLocation());
    }

    internal Location Original(Location location)
    {
        if (location.SourceTree is not { } tree || !origins.TryGetValue(tree, out var map))
        {
            return location;
        }

        var span = location.SourceSpan;
        foreach (var site in map.Sites.Where(s => s.Span.Contains(span)).OrderBy(s => s.Span.Length))
        {
            return site.Source;
        }

        var offset = map.Sites.Where(s => s.Span.End <= span.Start && s.Source.SourceTree == map.Original &&
            tree.GetRoot().FindNode(s.Span) is ClassDeclarationSyntax).Sum(s => s.Source.SourceSpan.Length - s.Span.Length);
        return map.Original.GetLocation(new TextSpan(span.Start + offset, span.Length));
    }

    internal EquatableLocation Original(EquatableLocation location) => EquatableLocation.FromLocation(Original(location.ToLocation()));
}

internal static partial class ServiceDeclarationPipeline
{
    private static ServicePipelineOutput BuildExperimentalOutput(Compilation compilation,
        ImmutableArray<ServiceCatalogCandidate> declarations, ImmutableArray<ServiceAdditionalFile> files,
        ServiceGlobalOptions options, CancellationToken ct)
    {
        try
        {
            var map = DeclarationReader.Lower(compilation, ct);
            if (map.Compilation == compilation)
            {
                return BuildOutput(compilation, declarations, files, options, ct);
            }

            var candidates = declarations.Select(d => new ServiceCatalogCandidate(map.Catalog(d.Location))).ToImmutableArray();
            var output = BuildOutput(map.Compilation, candidates, files, options, ct);
            var diagnostics = output.Diagnostics.AsImmutableArray().Select(item =>
            {
                var d = item.ToDiagnostic();
                return new EquatableDiagnostic(d.Descriptor, d.GetMessage(), d.Severity, d.WarningLevel,
                    EquatableLocation.FromLocation(map.Original(d.Location)), d.Properties);
            }).ToImmutableArray();
            var proofs = output.WorkflowProofs.AsImmutableArray().Select(p => p with
            {
                Location = map.Original(p.Location),
                Nodes = new(p.Nodes.AsImmutableArray().Select(n => n with { Location = map.Original(n.Location) }).ToImmutableArray()),
            }).ToImmutableArray();
            return output with { Diagnostics = new(diagnostics), WorkflowProofs = new(proofs) };
        }
        catch (GuardDiagnostics error)
        {
            return ServicePipelineOutput.Empty with { Diagnostics = EquatableDiagnostic.FromDiagnostics(error.Report().ToArray()) };
        }
    }
}
