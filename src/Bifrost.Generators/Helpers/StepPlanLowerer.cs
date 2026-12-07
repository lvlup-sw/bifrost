namespace Strategos.Generators.Helpers;

/// <summary>Translates a closed step declaration to the builder expression used by both runtime and saga generation.</summary>
internal sealed partial class StepPlanLowerer(SemanticModel model, TypeDeclarationSyntax owner, CancellationToken cancellation)
{
    private const string CoreAssembly = "Strategos";
    private const string Declarations = "Strategos.Steps.Declarations";
    private readonly HashSet<ISymbol> reassigned = new(SymbolEqualityComparer.Default);
    private readonly HashSet<ISymbol> expanding = new(SymbolEqualityComparer.Default);

    internal static bool IsPlan(IPropertySymbol property) =>
        property.Type is INamedTypeSymbol { MetadataName: "StepPlan`1" } type &&
        type.ContainingNamespace.ToDisplayString() == Declarations &&
        type.ContainingAssembly.Identity.Name == CoreAssembly;

    internal string Lower(IPropertySymbol property, string workflowName)
    {
        ReadConstructorAssignments(property.ContainingType);
        var state = TypeName(((INamedTypeSymbol)property.Type).TypeArguments[0]);
        var plan = New(Initializer(property));
        var nodes = Items(plan.Settings["Steps"]).ToArray();
        if (nodes.Length < 2)
        {
            throw new InvalidOperationException("Declare an entry and terminal typed step.");
        }

        var result = new StringBuilder("global::Strategos.Builders.Workflow<").Append(state).Append(">.Create(")
            .Append(SymbolDisplay.FormatLiteral(workflowName, true)).Append(')');
        for (var index = 0; index < nodes.Length; index++)
        {
            var position = index == 0 ? "StartWith" : index == nodes.Length - 1 ? "Finally" : "Then";
            result.Append(Node(nodes[index], position, "main"));
        }

        return result.ToString();
    }

    private void ReadConstructorAssignments(INamedTypeSymbol type)
    {
        foreach (var constructor in type.StaticConstructors.Where(ctor => !ctor.IsImplicitlyDeclared))
        {
            var syntax = constructor.DeclaringSyntaxReferences.FirstOrDefault()?.GetSyntax(cancellation);
            if (syntax is null)
            {
                continue;
            }

            var semantic = model.Compilation.GetSemanticModel(syntax.SyntaxTree);
            foreach (var assignment in syntax.DescendantNodes().OfType<AssignmentExpressionSyntax>())
            {
                foreach (var identifier in assignment.Left.DescendantNodesAndSelf().OfType<SimpleNameSyntax>())
                {
                    if (semantic.GetSymbolInfo(identifier, cancellation).Symbol is IPropertySymbol assigned)
                    {
                        reassigned.Add(assigned);
                    }
                }
            }
        }
    }

    private static string Text(ExpressionSyntax value) => value.WithoutTrivia().NormalizeWhitespace().ToFullString();

    private static string TypeName(ITypeSymbol type) => type.ToDisplayString(SymbolDisplayFormat.FullyQualifiedFormat);

    private ExpressionSyntax Initializer(IPropertySymbol property)
    {
        if (reassigned.Contains(property))
        {
            throw new InvalidOperationException("A static constructor cannot replace a step descriptor used for generation.");
        }

        if (!property.IsStatic || property.SetMethod != null ||
            property.DeclaringSyntaxReferences.SingleOrDefault()?.GetSyntax(cancellation) is not PropertyDeclarationSyntax syntax ||
            syntax.SyntaxTree != owner.SyntaxTree || syntax.Parent?.Span != owner.Span)
        {
            throw new InvalidOperationException("Declare each descriptor as a static get-only property on the workflow declaration.");
        }

        if (syntax.ExpressionBody is { } expression)
        {
            return expression.Expression;
        }

        if (syntax.Initializer is { } initializer && syntax.AccessorList?.Accessors.SingleOrDefault() is { } getter &&
            getter.IsKind(SyntaxKind.GetAccessorDeclaration) && getter.SemicolonToken.IsKind(SyntaxKind.SemicolonToken)
            && getter.Body is null && getter.ExpressionBody is null)
        {
            return initializer.Value;
        }

        throw new InvalidOperationException("Use a get-only auto-property initializer or a direct expression-bodied property.");
    }

    private (INamedTypeSymbol Type, Dictionary<string, ExpressionSyntax> Settings) New(ExpressionSyntax value)
    {
        cancellation.ThrowIfCancellationRequested();
        var references = new HashSet<ISymbol>(SymbolEqualityComparer.Default);
        while (model.GetSymbolInfo(value, cancellation).Symbol is IPropertySymbol reference)
        {
            if (!references.Add(reference))
            {
                throw new InvalidOperationException("A descriptor recursively references " + reference.Name + ".");
            }

            value = Initializer(reference);
        }

        if (value is not BaseObjectCreationExpressionSyntax creation ||
            model.GetTypeInfo(value, cancellation).Type is not INamedTypeSymbol type ||
            type.ContainingNamespace.ToDisplayString() != Declarations ||
            type.ContainingAssembly.Identity.Name != CoreAssembly)
        {
            throw new InvalidOperationException("Use a Bifrost step descriptor initializer.");
        }

        var settings = new Dictionary<string, ExpressionSyntax>(StringComparer.Ordinal);
        foreach (var item in creation.Initializer?.Expressions ?? default)
        {
            if (item is not AssignmentExpressionSyntax { Left: IdentifierNameSyntax name } assignment ||
                settings.ContainsKey(name.Identifier.ValueText))
            {
                throw new InvalidOperationException("Set each descriptor property exactly once.");
            }

            settings.Add(name.Identifier.ValueText, assignment.Right);
        }

        return (type, settings);
    }

    private static IEnumerable<ExpressionSyntax> Items(ExpressionSyntax value)
    {
        if (value is not CollectionExpressionSyntax collection)
        {
            throw new InvalidOperationException("List workflow descriptors in an inline collection expression.");
        }

        for (var index = 0; index < collection.Elements.Count; index++)
        {
            if (collection.Elements[index] is not ExpressionElementSyntax element)
            {
                throw new InvalidOperationException("Declare every item explicitly.");
            }

            yield return element.Expression;
        }
    }

    private string Path(ExpressionSyntax collection, string parameter)
    {
        var receiver = Parameter(parameter);
        var body = new StringBuilder();
        foreach (var item in Items(collection))
        {
            body.Append(receiver).Append(Node(item, "Then", parameter)).Append(';');
        }

        return receiver + " => { " + body + " }";
    }

    private string Node(ExpressionSyntax value, string position, string path)
    {
        cancellation.ThrowIfCancellationRequested();
        if (model.GetSymbolInfo(value, cancellation).Symbol is IPropertySymbol property)
        {
            if (!expanding.Add(property))
            {
                throw new InvalidOperationException("A path recursively references " + property.Name + ".");
            }

            try
            {
                return Node(Initializer(property), position, path);
            }
            finally
            {
                expanding.Remove(property);
            }
        }

        var (type, settings) = New(value);
        if (position != "Then" && type.Name != "RunStep")
        {
            throw new InvalidOperationException("The entry and terminal must be typed RunStep declarations.");
        }

        switch (type.Name)
        {
            case "RunStep":
                var args = new List<string>();
                if (settings.TryGetValue("InstanceName", out var name))
                {
                    args.Add(Text(name));
                }

                if (settings.TryGetValue("Options", out var options))
                {
                    args.Add(StepConfiguration(options));
                }

                return "." + position + "<" + TypeName(type.TypeArguments[1]) + ">(" + string.Join(", ", args) + ")";
            case "InlineStep":
                return ".Then(" + Text(settings["Name"]) + ", " + Text(settings["Run"]) + ")";
            case "Complete": return ".Complete()";
            case "Rejoin": return ".RejoinMainFlow()";
            case "OnFailure": return ".OnFailure(" + Path(settings["Steps"], "failure") + ")";
            case "StepReview": return Review(value, path == "escalation" ? "EscalateTo" : "AwaitApproval");
            case "Repeat":
                var max = settings.TryGetValue("MaxIterations", out var limit) ? ", " + Text(limit) : "";
                return ".RepeatUntil(" + Text(settings["Until"]) + ", " + Text(settings["Name"]) + ", " + Path(settings["Body"], "loop") + max + ")";
            case "Choose":
                var cases = Items(settings["Cases"]).Select(item =>
                {
                    var choice = New(item).Settings;
                    var factory = "global::Strategos.Definitions.BranchCase<" + string.Join(", ", type.TypeArguments.Select(TypeName)) + ">.";
                    return factory + (choice.TryGetValue("Value", out var match) ? "When(" + Text(match) + ", " : "Otherwise(") + Path(choice["Steps"], "branch") + ")";
                });
                return ".Branch(" + string.Join(", ", new[] { Text(settings["Select"]) }.Concat(cases)) + ")";
            case "ParallelPaths":
                return ".Fork(" + string.Join(", ", Items(settings["Paths"]).Select(arm => Path(arm, "arm"))) +
                    ").Join<" + TypeName(type.TypeArguments[1]) + ">(" +
                    (settings.TryGetValue("Options", out var join) ? StepConfiguration(join) : "") + ")";
            case "DiagnosticFork":
                var forkParameter = Parameter("fork");
                var fork = new StringBuilder($".AllowDiagnosticFork({forkParameter} => {forkParameter}.Anchor(")
                    .Append(string.Join(", ", Items(settings["Anchors"]).Select(Text))).Append(')');
                foreach (var item in Items(settings["Triggers"]))
                {
                    var trigger = New(item).Settings;
                    fork.Append(".PermitTrigger(").Append(Text(trigger["Trigger"])).Append(", ")
                        .Append(string.Join(", ", Items(trigger["Evidence"]).Select(Text))).Append(')');
                }

                return fork.Append(".WithCompensationSeed(").Append(Text(settings["CompensationSeed"]))
                    .Append(").MaxForks(").Append(Text(settings["MaxForks"])).Append("))").ToString();
            default: throw new InvalidOperationException("Unsupported step declaration " + type.Name + ".");
        }
    }
}
