namespace Bifrost.Generators.Helpers;

/// <summary>Translates a closed step declaration to the operation expression used only for static saga analysis.</summary>
internal sealed partial class StepPlanLowerer(SemanticModel model, TypeDeclarationSyntax owner, CancellationToken cancellation)
{
    private const string CoreAssembly = "Bifrost";
    private const string Declarations = "Bifrost.Steps.Declarations";
    private const string WorkflowsNamespace = "Bifrost.Workflows";
    private readonly HashSet<ISymbol> reassigned = new(SymbolEqualityComparer.Default);
    private readonly HashSet<ISymbol> expanding = new(SymbolEqualityComparer.Default);

    internal static bool IsPlan(IPropertySymbol property) =>
        property.Type is INamedTypeSymbol { MetadataName: "StepPlan`1" } type &&
        type.ContainingNamespace.ToDisplayString() == Declarations &&
        type.ContainingAssembly.Identity.Name == CoreAssembly;

    internal static bool IsSagaWorkflow(INamedTypeSymbol? symbol) =>
        symbol?.BaseType is INamedTypeSymbol { MetadataName: "SagaWorkflow`1" } baseType &&
        baseType.ContainingNamespace.ToDisplayString() == WorkflowsNamespace &&
        baseType.ContainingAssembly.Identity.Name == CoreAssembly;

    private static bool IsSagaFactoryContainer(INamedTypeSymbol? type) =>
        type is { MetadataName: "SagaWorkflow`1" } &&
        type.ContainingNamespace.ToDisplayString() == WorkflowsNamespace &&
        type.ContainingAssembly.Identity.Name == CoreAssembly;

    internal string Lower(IPropertySymbol property, string workflowName)
    {
        ReadConstructorAssignments(property.ContainingType);
        var state = TypeName(((INamedTypeSymbol)property.Type).TypeArguments[0]);
        var planExpression = ResolvePlanExpression(Initializer(property));
        ExpressionSyntax[] nodes;
        if (planExpression is CollectionExpressionSyntax collection)
        {
            nodes = Items(collection).ToArray();
        }
        else
        {
            var plan = New(planExpression);
            nodes = Items(plan.Settings["Steps"]).ToArray();
        }

        if (nodes.Length < 2)
        {
            throw new InvalidOperationException("Declare an entry and terminal typed step.");
        }

        var result = new StringBuilder("global::BifrostStepAnalysis.Workflow<").Append(state).Append(">.Create(")
            .Append(SymbolDisplay.FormatLiteral(workflowName, true)).Append(')');
        for (var index = 0; index < nodes.Length; index++)
        {
            var position = index == 0 ? "StartWith" : index == nodes.Length - 1 ? "Finally" : "Then";
            result.Append(Node(nodes[index], position, "main"));
        }

        return result.ToString();
    }

    private ExpressionSyntax ResolvePlanExpression(ExpressionSyntax value)
    {
        var references = new HashSet<ISymbol>(SymbolEqualityComparer.Default);
        while (model.GetSymbolInfo(value, cancellation).Symbol is IPropertySymbol reference)
        {
            if (!references.Add(reference))
            {
                throw new InvalidOperationException("A descriptor recursively references " + reference.Name + ".");
            }

            value = Initializer(reference);
        }

        return value;
    }

    private void ReadConstructorAssignments(INamedTypeSymbol type)
    {
        var constructors = IsSagaWorkflow(type)
            ? type.StaticConstructors.Concat(type.InstanceConstructors).Where(ctor => !ctor.IsImplicitlyDeclared)
            : type.StaticConstructors.Where(ctor => !ctor.IsImplicitlyDeclared);
        foreach (var constructor in constructors)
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

        var allowInstance = IsSagaWorkflow(property.ContainingType);
        if ((!allowInstance && !property.IsStatic) || property.SetMethod != null ||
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

        if (syntax.Initializer is null && syntax.AccessorList?.Accessors.SingleOrDefault() is { } arrowGetter &&
            arrowGetter.IsKind(SyntaxKind.GetAccessorDeclaration) && arrowGetter.Body is null
            && arrowGetter.ExpressionBody is { } getterExpression)
        {
            return getterExpression.Expression;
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
            if (IsSagaFactoryContainer(property.ContainingType))
            {
                if (position != "Then")
                {
                    throw new InvalidOperationException("The entry and terminal must be typed RunStep declarations.");
                }

                return property.Name switch
                {
                    "Complete" => ".Complete()",
                    "Rejoin" => ".RejoinMainFlow()",
                    _ => throw new InvalidOperationException("Unsupported step declaration " + property.Name + "."),
                };
            }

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

        if (TryGetSagaFactoryCall(value, out var invocation, out var method))
        {
            return SagaFactoryNode(invocation, method, position, path);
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
            case "GuardSwitch":
                return LowerGuardSwitch(
                    type.TypeArguments[0],
                    settings["Cases"],
                    settings.TryGetValue("Otherwise", out var guardOtherwise) ? guardOtherwise : null);
            case "Choose":
                var cases = Items(settings["Cases"]).Select(item =>
                {
                    var choice = New(item).Settings;
                    var factory = "global::BifrostStepAnalysis.BranchCase<" + string.Join(", ", type.TypeArguments.Select(TypeName)) + ">.";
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

    private bool TryGetSagaFactoryCall(
        ExpressionSyntax value,
        out InvocationExpressionSyntax invocation,
        out IMethodSymbol method)
    {
        if (value is InvocationExpressionSyntax call &&
            model.GetSymbolInfo(call, cancellation).Symbol is IMethodSymbol target &&
            IsSagaFactoryContainer(target.ContainingType))
        {
            invocation = call;
            method = target;
            return true;
        }

        invocation = null!;
        method = null!;
        return false;
    }

    private Dictionary<string, ExpressionSyntax> SagaArguments(
        InvocationExpressionSyntax invocation,
        IMethodSymbol method,
        bool preserveNullLiteral = false)
    {
        var arguments = new Dictionary<string, ExpressionSyntax>(StringComparer.Ordinal);
        var list = invocation.ArgumentList.Arguments;
        for (var i = 0; i < list.Count; i++)
        {
            var arg = list[i];
            string parameterName;
            if (arg.NameColon is { Name.Identifier.ValueText: { } named })
            {
                parameterName = named;
            }
            else if (i < method.Parameters.Length)
            {
                parameterName = method.Parameters[i].Name;
            }
            else
            {
                throw new InvalidOperationException("Unresolved argument in saga workflow declaration.");
            }

            if (!preserveNullLiteral && IsNullOrDefaultArgument(arg.Expression))
            {
                continue;
            }

            arguments[parameterName] = arg.Expression;
        }

        return arguments;
    }

    private bool IsNullOrDefaultArgument(ExpressionSyntax expression) =>
        expression.IsKind(SyntaxKind.NullLiteralExpression)
        || ((expression is DefaultExpressionSyntax || expression.IsKind(SyntaxKind.DefaultLiteralExpression))
            && model.Compilation.GetSemanticModel(expression.SyntaxTree).GetTypeInfo(expression, cancellation).Type is not { IsValueType: true, OriginalDefinition.SpecialType: not SpecialType.System_Nullable_T });

    private string SagaFactoryNode(
        InvocationExpressionSyntax invocation,
        IMethodSymbol method,
        string position,
        string path)
    {
        if (position != "Then" && method.Name != "Step")
        {
            throw new InvalidOperationException("The entry and terminal must be typed RunStep declarations.");
        }

        var args = SagaArguments(invocation, method);
        switch (method.Name)
        {
            case "Step":
            {
                var callArgs = new List<string>();
                if (args.TryGetValue("instanceName", out var instanceName))
                {
                    callArgs.Add(Text(instanceName));
                }

                var config = SagaStepConfiguration(args);
                if (config is not null)
                {
                    callArgs.Add(config);
                }

                return "." + position + "<" + TypeName(method.TypeArguments[0]) + ">(" + string.Join(", ", callArgs) + ")";
            }

            case "Inline":
                return ".Then(" + Text(args["key"]) + ", " + Text(args["run"]) + ")";

            case "Approve":
                return SagaReview(method.TypeArguments[0], args, path == "escalation" ? "EscalateTo" : "AwaitApproval");

            case "Parallel":
            {
                var joinConfig = SagaStepConfiguration(args) ?? string.Empty;
                return ".Fork(" + string.Join(", ", Items(args["paths"]).Select(arm => Path(arm, "arm"))) +
                    ").Join<" + TypeName(method.TypeArguments[0]) + ">(" + joinConfig + ")";
            }

            case "RepeatWhile":
            {
                var stateType = TypeName(method.ContainingType.TypeArguments[0]);
                var loopParam = Parameter("loopState");
                var negated = $"{loopParam} => !((global::System.Func<{stateType}, bool>)({Text(args["condition"])}))({loopParam})";
                return ".RepeatUntil(" + negated + ", " + Text(args["key"]) + ", " +
                    Path(args["body"], "loop") + ", " + Text(args["maxIterations"]) + ")";
            }

            case "RepeatUntil":
                return ".RepeatUntil(" + Text(args["until"]) + ", " + Text(args["key"]) + ", " +
                    Path(args["body"], "loop") + ", " + Text(args["maxIterations"]) + ")";

            case "Switch":
            {
                var stateType = method.ContainingType.TypeArguments[0];
                if (method.TypeArguments.Length == 0)
                {
                    return LowerGuardSwitch(
                        stateType,
                        args["cases"],
                        args.TryGetValue("otherwise", out var otherwise) ? otherwise : null);
                }

                var valueType = method.TypeArguments[0];
                var factoryPrefix = "global::BifrostStepAnalysis.BranchCase<" + TypeName(stateType) + ", " + TypeName(valueType) + ">.";
                var cases = Items(args["cases"]).Select(item => SagaSwitchCase(item, factoryPrefix));
                return ".Branch(" + string.Join(", ", new[] { Text(args["select"]) }.Concat(cases)) + ")";
            }

            case "OnFailure":
                return ".OnFailure(" + Path(args["steps"], "failure") + ")";

            case "DiagnosticFork":
            {
                var forkParameter = Parameter("fork");
                var fork = new StringBuilder($".AllowDiagnosticFork({forkParameter} => {forkParameter}.Anchor(")
                    .Append(string.Join(", ", Items(args["anchors"]).Select(Text))).Append(')');
                foreach (var item in Items(args["triggers"]))
                {
                    var (triggerExpr, evidenceExpr) = SagaDiagnosticTrigger(item);
                    fork.Append(".PermitTrigger(").Append(Text(triggerExpr)).Append(", ")
                        .Append(string.Join(", ", Items(evidenceExpr).Select(Text))).Append(')');
                }

                return fork.Append(".WithCompensationSeed(").Append(Text(args["compensationSeed"]))
                    .Append(").MaxForks(").Append(Text(args["maxForks"])).Append("))").ToString();
            }

            default:
                throw new InvalidOperationException("Unsupported step declaration " + method.Name + ".");
        }
    }
}
