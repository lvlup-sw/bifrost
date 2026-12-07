namespace Strategos.Generators.Helpers;

/// <summary>Binds property operations in the temporary syntax tree used for saga analysis.
/// File-local operation types cannot merge with application types or escape into generated code.</summary>
internal static partial class StepAnalysisGrammar
{
    private static readonly SyntaxAnnotation Marker = new();
    private static readonly MemberDeclarationSyntax Grammar = CreateGrammar();

    internal static SyntaxTree Attach(SyntaxTree tree)
    {
        var root = tree.GetCompilationUnitRoot().AddMembers(Grammar);
        return tree.WithRootAndOptions(root, tree.Options);
    }

    internal static bool IsOperationType(INamedTypeSymbol type, string fluentNamespace) =>
        (type.ContainingAssembly.Name == "Strategos" && type.ContainingNamespace.ToDisplayString() == fluentNamespace)
        || (type.IsFileLocal
            && fluentNamespace == (type.Name == "BranchCase" ? "Strategos.Definitions" : "Strategos.Builders")
            && type.DeclaringSyntaxReferences.Any(reference => reference.GetSyntax().HasAnnotation(Marker)));

    private static NamespaceDeclarationSyntax CreateGrammar()
    {
        var grammar = (NamespaceDeclarationSyntax)CSharpSyntaxTree.ParseText(Signatures).GetCompilationUnitRoot().Members.Single();
        return grammar.ReplaceNodes(grammar.Members, (_, member) => member.WithAdditionalAnnotations(Marker));
    }
}
