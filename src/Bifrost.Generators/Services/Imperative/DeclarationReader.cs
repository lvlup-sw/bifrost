using Microsoft.CodeAnalysis.FlowAnalysis;
using Microsoft.CodeAnalysis.Operations;

namespace Bifrost.Generators.Services;

internal static class DeclarationReader
{
    internal static SourceMap Lower(Compilation compilation, CancellationToken ct)
    {
        var map = new SourceMap(compilation);
        var marker = compilation.GetTypeByMetadataName("Bifrost.Experimental.DurableBodyAttribute");
        if (marker == null)
        {
            return map;
        }

        var workflow = compilation.GetTypeByMetadataName("Bifrost.Services.IWorkflow`1");
        var context = compilation.GetTypeByMetadataName("Bifrost.Experimental.WorkflowContext");
        var task = compilation.GetTypeByMetadataName("Bifrost.Experimental.WorkflowTask`1");
        foreach (var tree in compilation.SyntaxTrees)
        {
            var methods = new Dictionary<ClassDeclarationSyntax, MethodLowering>();
            var model = compilation.GetSemanticModel(tree);
            foreach (var type in tree.GetRoot(ct).DescendantNodes().OfType<ClassDeclarationSyntax>())
            {
                if (!type.Members.OfType<MethodDeclarationSyntax>().Any(m => m.AttributeLists.Count > 0) ||
                    model.GetDeclaredSymbol(type, ct) is not { } owner ||
                    !owner.Interfaces.Any(i => Same(i.OriginalDefinition, workflow)))
                {
                    continue;
                }

                var candidates = owner.GetMembers().OfType<IMethodSymbol>()
                    .Where(m => m.GetAttributes().Any(a => Same(a.AttributeClass, marker))).ToArray();
                if (candidates.Length == 0)
                {
                    continue;
                }

                var body = candidates[0];
                var attribute = body.GetAttributes().First(a => Same(a.AttributeClass, marker));
                if (marker.ContainingAssembly.Name != "ExperimentalAuthoring" || Same(marker.ContainingAssembly, compilation.Assembly) ||
                    !Same(context?.ContainingAssembly, marker.ContainingAssembly) || !Same(task?.ContainingAssembly, marker.ContainingAssembly) ||
                    candidates.Length != 1 || owner.Arity != 0 || !owner.IsSealed || owner.DeclaringSyntaxReferences.Length != 1 ||
                    owner.Interfaces.Length != 1 || type.Members.Count != 1 || type.ParameterList != null ||
                    body.DeclaredAccessibility != Accessibility.Private || !body.IsStatic || !body.IsAsync || body.Arity != 0 ||
                    body.Parameters.Length != 2 || body.Parameters.Any(p => p.RefKind != RefKind.None || p.IsOptional) ||
                    !Same(body.Parameters[0].Type, context) || !Same(body.Parameters[1].Type, owner.Interfaces[0].TypeArguments[0]) ||
                    body.ReturnType is not INamedTypeSymbol result || !Same(result.OriginalDefinition, task) ||
                    !Same(result.TypeArguments[0], body.Parameters[1].Type) ||
                    body.GetAttributes().Any(a => a.AttributeClass?.ToDisplayString() == "System.Runtime.CompilerServices.AsyncMethodBuilderAttribute") ||
                    attribute.ConstructorArguments.Length != 3 ||
                    attribute.ConstructorArguments[0].Value is not string workflowKey || string.IsNullOrWhiteSpace(workflowKey) ||
                    attribute.ConstructorArguments[1].Value is not int version || version <= 0 ||
                    attribute.ConstructorArguments[2].Value is not string stateId || string.IsNullOrWhiteSpace(stateId) ||
                    body.DeclaringSyntaxReferences.Single().GetSyntax(ct) is not MethodDeclarationSyntax { Body: { } block } syntax)
                {
                    throw new GuardDiagnostics(body.Locations[0],
                        "Declare one private static async WorkflowTask<TState> method with WorkflowContext, state, the original builder and a stable versioned identity.", "BF120");
                }

                var errors = model.GetDiagnostics(block.Span, ct).FirstOrDefault(d => d.Severity == DiagnosticSeverity.Error);
                if (errors != null)
                {
                    throw new GuardDiagnostics(errors.Location, "Bind each value on its producing edge. " + errors.GetMessage(), "BF124");
                }

                if (model.GetOperation(syntax, ct) is not IMethodBodyOperation operation)
                {
                    throw GuardDiagnostics.Unsupported(syntax);
                }

                Determinism.Validate(model, body, block, ct);
                var graph = ControlFlowGraph.Create(operation, ct);
                var lowering = new MethodLowering(model, body, attribute, ct);
                lowering.Read(block, graph);
                methods.Add(type, lowering);
            }

            if (methods.Count > 0)
            {
                map.Replace(tree, methods);
            }
        }

        return map;
    }

    internal static bool Same(ISymbol? x, ISymbol? y) => x != null && SymbolEqualityComparer.Default.Equals(x, y);
}
