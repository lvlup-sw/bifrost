using System.Text.Json.Nodes;

using Microsoft.CodeAnalysis;

namespace Bifrost.Tests.Shared;

/// <summary>Applies the same receiver and signature rules to assembly metadata and consumer compilations.</summary>
internal sealed class WorkflowVocabularyChecker(JsonNode rules)
{
    private const string Routes = "Bifrost.Services.Routes";
    private const string Workflow = "Bifrost.Services.Workflow";
    private const string Handle = "Bifrost.Contracts.WorkflowHandle";
    private static readonly SymbolDisplayFormat Identity = new(
        typeQualificationStyle: SymbolDisplayTypeQualificationStyle.NameAndContainingTypesAndNamespaces);
    private static readonly SymbolDisplayFormat Shape = new(
        genericsOptions: SymbolDisplayGenericsOptions.IncludeTypeParameters,
        miscellaneousOptions: SymbolDisplayMiscellaneousOptions.UseSpecialTypes |
            SymbolDisplayMiscellaneousOptions.IncludeNullableReferenceTypeModifier);

    private readonly Dictionary<(string Receiver, string Name), string> operations = rules["operations"]!.AsArray()
        .ToDictionary(row => (row!["receiver"]!.ToString(), row["member"]!.ToString()), row => row!["returns"]!.ToString());

    private readonly HashSet<string> hosts = Names(rules["registration"]!["receivers"]!);
    private readonly HashSet<string> prefixes = Names(rules["registration"]!["prefixes"]!);
    private readonly HashSet<string> forbidden = Names(rules["forbiddenTerms"]!);
    private readonly string suffix = rules["forbiddenSuffix"]!.ToString();
    private readonly Dictionary<string, HashSet<string>> declarations = Members(rules["declarations"]!);
    private readonly Dictionary<string, HashSet<string>> exceptions = Members(rules["exceptions"]!);
    private readonly Dictionary<string, HashSet<string>> dataMembers = Members(rules["dataMembers"]!);

    internal IEnumerable<(string Receiver, string Name)> Operations => this.operations.Keys;

    internal static IEnumerable<ISymbol> Surface(INamespaceOrTypeSymbol parent, bool consumer = false)
    {
        foreach (var symbol in parent.GetMembers())
        {
            if (symbol is INamespaceSymbol ns)
            {
                foreach (var member in Surface(ns, consumer))
                {
                    yield return member;
                }

                continue;
            }

            var visible = symbol.DeclaredAccessibility is Accessibility.Public or Accessibility.Protected or Accessibility.ProtectedOrInternal;
            if (symbol is INamedTypeSymbol type && (visible || consumer))
            {
                if (visible)
                {
                    yield return type;
                }

                foreach (var member in Surface(type, consumer))
                {
                    yield return member;
                }
            }
            else if (visible && symbol is IFieldSymbol or IPropertySymbol or IMethodSymbol { MethodKind: MethodKind.Ordinary, CanBeReferencedByName: true })
            {
                yield return symbol;
            }
        }
    }

    internal static string Receiver(ISymbol symbol) => ReceiverType(symbol).ToDisplayString(Identity);

    internal bool Violates(ISymbol symbol)
    {
        var name = symbol.Name;
        if (symbol is INamedTypeSymbol type)
        {
            return type.ContainingNamespace.ToDisplayString() == Routes &&
                !this.Exempt(Routes, type.ToDisplayString(Shape)) && this.Forbidden(name);
        }

        var method = symbol as IMethodSymbol;
        var result = symbol switch
        {
            IMethodSymbol operation => operation.ReturnType,
            IPropertySymbol property => property.Type,
            IFieldSymbol field => field.Type,
            _ => throw new ArgumentException("Expected a method, property or field.", nameof(symbol)),
        };
        var receiverType = ReceiverType(symbol);
        var receiver = receiverType.ToDisplayString(Identity);
        var host = this.hosts.Contains(receiver);
        var client = receiver == "Bifrost.Execution.LocalWorkflowRunner" || this.operations.Keys.Any(key => key.Receiver == receiver);
        if (host || client)
        {
            return this.InvalidOperation(symbol, result, receiverType, receiver, host);
        }

        var handle = result.ToDisplayString(Identity) == Handle;
        if (handle || symbol.ContainingType is { Name: "Workflows", ContainingType: not null } &&
            symbol.ContainingType.GetMembers().Any(IsHandleMember))
        {
            return this.Forbidden(name) || !symbol.IsStatic || !handle ||
                symbol is not (IPropertySymbol { GetMethod: not null, SetMethod: null } or IFieldSymbol { IsReadOnly: true });
        }

        var route = receiverType.ContainingNamespace?.ToDisplayString() == Routes;
        if (route || IsDeclaration(receiverType) || IsDeclaration(result))
        {
            if (IsAsync(result) || (this.Forbidden(name) &&
                !(route && this.Exempt(Routes, $"{receiverType.ToDisplayString(Shape)}.{name}"))))
            {
                return true;
            }

            if (receiver == Workflow)
            {
                return method is null ? name != "Flow" || result.ToDisplayString(Identity) != Workflow + "Plan" :
                    !this.declarations["Workflow<TState>"].Contains(name) || !IsPlanResult(result);
            }

            return route && receiverType.Name.EndsWith("Route", StringComparison.Ordinal) && method != null &&
                (!this.declarations["Routes.*Route"].Contains(name) ||
                    (!method.ReturnsVoid && result.ContainingNamespace?.ToDisplayString() != Routes));
        }

        return false;
    }

    private static bool IsHandleMember(ISymbol member) => member switch
    {
        IPropertySymbol property => property.Type.ToDisplayString(Identity) == Handle,
        IFieldSymbol field => field.Type.ToDisplayString(Identity) == Handle,
        _ => false,
    };

    private bool InvalidOperation(ISymbol symbol, ITypeSymbol result, ITypeSymbol receiverType, string receiver, bool host)
    {
        var name = symbol.Name;
        var asynchronous = IsAsync(result);
        if (symbol is not IMethodSymbol method)
        {
            return symbol is not IPropertySymbol || asynchronous || this.Forbidden(name) ||
                !this.dataMembers.TryGetValue(receiver, out var data) || !data.Contains(name);
        }

        if (method.Parameters.Any(parameter => IsToken(parameter) &&
            (parameter.Name != "cancellationToken" || parameter.Ordinal != method.Parameters.Length - 1)))
        {
            return true;
        }

        if (IsInterfaceContract(method) || IsRecordMember(method))
        {
            return false;
        }

        if (asynchronous != name.EndsWith("Async", StringComparison.Ordinal))
        {
            return true;
        }

        var legacy = this.Exempt(receiver, name) && !method.IsExtensionMethod;
        if (host)
        {
            var registration = this.prefixes.Any(prefix => name.StartsWith(prefix, StringComparison.Ordinal) &&
                name.Length > prefix.Length && char.IsUpper(name[prefix.Length]));
            var chainable = SymbolEqualityComparer.Default.Equals(result, receiverType) ||
                (result.Name.EndsWith("Builder", StringComparison.Ordinal) && this.hosts.Contains(result.ToDisplayString(Identity)));
            return asynchronous || !(legacy || (registration && chainable));
        }

        if (!asynchronous || (name != "AfterCommitAsync" && !method.Parameters.Any(IsToken)))
        {
            return true;
        }

        return !legacy && (!this.operations.TryGetValue((receiver, name), out var expected) ||
            !MatchesResult(method, receiverType, expected));
    }

    private static bool MatchesResult(IMethodSymbol method, ITypeSymbol receiver, string expected)
    {
        if (expected.Contains("<TState>", StringComparison.Ordinal))
        {
            var state = receiver is INamedTypeSymbol { TypeArguments: [var runState] } ? runState :
                method.Parameters.Select(parameter => parameter.Type).OfType<INamedTypeSymbol>()
                    .FirstOrDefault(type => type.ToDisplayString(Identity) == Handle)?.TypeArguments.Single();
            if (state is null || method.ReturnType is not INamedTypeSymbol { TypeArguments: [INamedTypeSymbol { TypeArguments: [var returned] }] } ||
                !SymbolEqualityComparer.Default.Equals(state, returned))
            {
                return false;
            }

            expected = expected.Replace("<TState>", $"<{state.ToDisplayString(Shape)}>", StringComparison.Ordinal);
        }

        if (method.ReturnType is INamedTypeSymbol { TypeArguments: [INamedTypeSymbol argument] } && argument.SpecialType == SpecialType.None)
        {
            var ns = argument.Name switch
            {
                "WorkflowCompletion" => "Bifrost.Contracts",
                "StagedWorkflowStart" or "DurableWorkflowDeliveryRecord" => "Bifrost.Durable.Workflow",
                _ => "Bifrost.Execution",
            };
            if (argument.ContainingNamespace.ToDisplayString() != ns)
            {
                return false;
            }
        }

        return method.ReturnType.ToDisplayString(Shape) == expected;
    }

    private static ITypeSymbol ReceiverType(ISymbol member) =>
        member is IMethodSymbol { IsExtensionMethod: true } method ? method.Parameters[0].Type : member.ContainingType;

    private static HashSet<string> Names(JsonNode array) =>
        array.AsArray().Select(value => value!.ToString()).ToHashSet(StringComparer.Ordinal);

    private static Dictionary<string, HashSet<string>> Members(JsonNode array) =>
        array.AsArray().ToDictionary(row => row!["receiver"]!.ToString(), row => Names(row!["members"]!), StringComparer.Ordinal);

    private static bool IsDeclaration(ITypeSymbol? type)
    {
        for (var current = type as INamedTypeSymbol; current != null; current = current.BaseType)
        {
            if (current.ToDisplayString(Identity) is Workflow or Workflow + "Plan" or Workflow + "FlowItem" ||
                (current.ContainingNamespace.ToDisplayString() == Routes && current.Name.EndsWith("Route", StringComparison.Ordinal)))
            {
                return true;
            }
        }

        return false;
    }

    private static bool IsPlanResult(ITypeSymbol type) =>
        IsDeclaration(type) || type.ToDisplayString(Identity) is "Bifrost.Services.WorkflowFlowArm" or
            "Bifrost.Services.WorkflowBranchCase" or "Bifrost.Services.WorkflowSwitchCase" or "Bifrost.Services.Routes.Compensation";

    private static bool IsToken(IParameterSymbol parameter) =>
        parameter.Type.ToDisplayString(Identity) == "System.Threading.CancellationToken";

    private static bool IsAsync(ITypeSymbol type) => type.ToDisplayString(Identity) is
        "System.Threading.Tasks.Task" or "System.Threading.Tasks.ValueTask" or "System.Collections.Generic.IAsyncEnumerable";

    private static bool IsInterfaceContract(IMethodSymbol method) =>
        !method.IsExtensionMethod && method.ContainingType.AllInterfaces.Any(contract =>
            contract.ToDisplayString(Identity) is "System.IAsyncDisposable" or "System.Collections.Generic.IAsyncEnumerable" &&
            contract.GetMembers(method.Name).Any(member => SymbolEqualityComparer.Default.Equals(
                method.ContainingType.FindImplementationForInterfaceMember(member), method)));

    private static bool IsRecordMember(IMethodSymbol method) =>
        method.ContainingType.IsRecord && method.Name is "Equals" or "GetHashCode" or "ToString" or "Deconstruct" or "PrintMembers" &&
        (method.IsImplicitlyDeclared || method.GetAttributes().Any(attribute =>
            attribute.AttributeClass?.ToDisplayString() == "System.Runtime.CompilerServices.CompilerGeneratedAttribute"));

    private bool Exempt(string receiver, string name) =>
        this.exceptions.TryGetValue(receiver, out var names) && names.Contains(name);

    private bool Forbidden(string name) =>
        name.EndsWith(this.suffix, StringComparison.Ordinal) || this.forbidden.Any(term => name.Contains(term, StringComparison.Ordinal));
}
