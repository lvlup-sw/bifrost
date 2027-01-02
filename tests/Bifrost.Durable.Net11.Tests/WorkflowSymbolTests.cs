// =============================================================================
// <copyright file="WorkflowSymbolTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Text.Json.Nodes;
using Microsoft.CodeAnalysis;
using Microsoft.CodeAnalysis.CSharp;

namespace Bifrost.Durable.Net11.Tests;

/// <summary>Check compiled overloads alongside the architecture suite's shipped API inventories.</summary>
public sealed class WorkflowSymbolTests
{
    private static readonly JsonNode Rules = JsonNode.Parse(
        File.ReadAllText(Path.Combine(AppContext.BaseDirectory, "workflow-vocabulary.yml")))
        ?? throw new InvalidOperationException("workflow-vocabulary.yml could not be parsed.");

    private static readonly Dictionary<(string Receiver, string Member), string> Operations =
        (Rules["operations"]?.AsArray() ?? throw new InvalidOperationException("Missing operations table."))
            .ToDictionary(
                static row => (
                    row?["receiver"]?.ToString() ?? throw new InvalidOperationException("Missing receiver."),
                    row["member"]?.ToString() ?? throw new InvalidOperationException("Missing member.")),
                static row => row?["returns"]?.ToString() ?? throw new InvalidOperationException("Missing returns."));

    private static readonly SymbolDisplayFormat ReceiverFormat = new(
        typeQualificationStyle: SymbolDisplayTypeQualificationStyle.NameAndContainingTypesAndNamespaces);

    private static readonly SymbolDisplayFormat ResultFormat = new(
        genericsOptions: SymbolDisplayGenericsOptions.IncludeTypeParameters,
        miscellaneousOptions: SymbolDisplayMiscellaneousOptions.UseSpecialTypes |
            SymbolDisplayMiscellaneousOptions.IncludeNullableReferenceTypeModifier);

    [Test]
    public async Task PublicWorkflowSymbolsFollowVocabulary()
    {
        var compilation = InMemoryCompilationHost.CreateFromHost("WorkflowVocabulary");
        var selfName = typeof(WorkflowSymbolTests).Assembly.GetName().Name;
        var methods = compilation.SourceModule.ReferencedAssemblySymbols
            .Where(assembly => assembly.Name.StartsWith("Bifrost", StringComparison.Ordinal) &&
                assembly.Name != selfName)
            .SelectMany(static assembly => Methods(assembly.GlobalNamespace))
            .ToArray();
        var identities = methods.Select(static method => (Receiver(method), method.Name)).ToHashSet();
        await Assert.That(Operations.Keys.Except(identities)).IsEmpty();
        await Assert.That(identities.Contains(("Bifrost.Services.Workflow", "Dispatch"))).IsTrue();
        await Assert.That(identities.Contains(("Microsoft.Extensions.DependencyInjection.IServiceCollection", "AddBifrost"))).IsTrue();
        await Assert.That(methods.Where(Violates).Select(static method => method.ToDisplayString())).IsEmpty();
    }

    [Test]
    public async Task CompiledExtensionsCannotHideInvalidOperations()
    {
        const string source = """
            using System.Threading;
            using System.Threading.Tasks;
            using Bifrost.Execution;
            using Bifrost.Services;
            using Microsoft.Extensions.DependencyInjection;
            public static class Extensions
            {
                public static Task WatchAsync<T>(this WorkflowRun<T> run) => Task.CompletedTask;
                public static ValueTask Signal<T>(this WorkflowRun<T> run) => default;
                public static Task StageAsync<T>(this WorkflowPlan<T> plan) => Task.CompletedTask;
                public static Task RunAsync(this LocalWorkflowRunner runner, CancellationToken cancellationToken, int count) => Task.CompletedTask;
                public static IServiceCollection Register(this IServiceCollection services) => services;
                public static IServiceCollection AddBilling(this IServiceCollection services) => services;
                public static void Signal(this string unrelated) { }
            }
            """;
        var compilation = InMemoryCompilationHost.CreateFromHost(
            "WorkflowVocabulary",
            [CSharpSyntaxTree.ParseText(source)]);
        await Assert.That(compilation.GetDiagnostics().Where(static item => item.Severity == DiagnosticSeverity.Error)).IsEmpty();
        await Assert.That(Methods(compilation.Assembly.GlobalNamespace).Where(Violates).Select(static method => method.Name))
            .IsEquivalentTo(["WatchAsync", "Signal", "StageAsync", "RunAsync", "Register"]);
    }

    private static IEnumerable<IMethodSymbol> Methods(INamespaceOrTypeSymbol parent)
    {
        foreach (var member in parent.GetMembers())
        {
            if (member is not INamespaceSymbol && member.DeclaredAccessibility is not
                (Accessibility.Public or Accessibility.Protected or Accessibility.ProtectedOrInternal))
            {
                continue;
            }

            if (member is IMethodSymbol { MethodKind: MethodKind.Ordinary } method)
            {
                yield return method;
                continue;
            }

            if (member is not INamespaceOrTypeSymbol child)
            {
                continue;
            }

            foreach (var nested in Methods(child))
            {
                yield return nested;
            }
        }
    }

    private static string Receiver(IMethodSymbol method) =>
        (method.IsExtensionMethod ? method.Parameters[0].Type : method.ContainingType).ToDisplayString(ReceiverFormat);

    private static bool Violates(IMethodSymbol method)
    {
        var receiver = Receiver(method);
        var name = method.Name;
        var result = method.ReturnType.ToDisplayString(ResultFormat);
        var asyncResult = method.ReturnType.ContainingNamespace?.ToDisplayString() switch
        {
            "System.Threading.Tasks" => method.ReturnType.Name is "Task" or "ValueTask",
            "System.Collections.Generic" => method.ReturnType.Name == "IAsyncEnumerable",
            _ => false,
        };
        var route = receiver.StartsWith("Bifrost.Services.Routes.", StringComparison.Ordinal) &&
            receiver.EndsWith("Route", StringComparison.Ordinal);
        if (route || receiver is "Bifrost.Services.Workflow" or "Bifrost.Services.WorkflowPlan" or "Bifrost.Services.WorkflowFlowItem")
        {
            var key = route ? "Routes.*Route" : "Workflow<TState>";
            var declaration = (Rules["declarations"]?.AsArray() ?? throw new InvalidOperationException("Missing declarations."))
                .Single(row => row?["receiver"]?.ToString() == key)
                ?? throw new InvalidOperationException($"Missing declaration rule for {key}.");
            return asyncResult || name.EndsWith("Async", StringComparison.Ordinal) ||
                (Rules["forbiddenTerms"]?.AsArray() ?? []).Any(term => term is not null && name.Contains(term.ToString(), StringComparison.Ordinal)) ||
                (!method.IsExtensionMethod && (route || receiver == "Bifrost.Services.Workflow") &&
                    !(declaration["members"]?.AsArray() ?? []).Any(item => item?.ToString() == name));
        }

        var registration = Rules["registration"] ?? throw new InvalidOperationException("Missing registration.");
        var host = (registration["receivers"]?.AsArray() ?? []).Any(item => item?.ToString() == receiver);
        if (!host && receiver != "Bifrost.Execution.LocalWorkflowRunner" &&
            !Operations.Keys.Any(key => key.Receiver == receiver))
        {
            return false;
        }

        if (HasMisplacedCancellationToken(method))
        {
            return true;
        }

        if (ImplementsExcludedBclContract(method, name))
        {
            return false;
        }

        var legacy = (Rules["exceptions"]?.AsArray() ?? []).Any(row => row?["receiver"]?.ToString() == receiver &&
            (row["members"]?.AsArray() ?? []).Any(item => item?.ToString() == name));
        if (host)
        {
            var prefix = (registration["prefixes"]?.AsArray() ?? [])
                .Any(item => item is not null && name.StartsWith(item.ToString(), StringComparison.Ordinal));
            var builder = method.ReturnType.ToDisplayString(ReceiverFormat) == receiver ||
                method.ReturnType.Name.EndsWith("Builder", StringComparison.Ordinal);
            return asyncResult || name.EndsWith("Async", StringComparison.Ordinal) || !(legacy || (prefix && builder));
        }

        return !asyncResult || !name.EndsWith("Async", StringComparison.Ordinal) ||
            (!legacy && (!Operations.TryGetValue((receiver, name), out var expected) || result != expected));
    }

    private static bool HasMisplacedCancellationToken(IMethodSymbol method)
    {
        for (var index = 0; index < method.Parameters.Length; index++)
        {
            var parameter = method.Parameters[index];
            if (parameter.Type.ToDisplayString() != "System.Threading.CancellationToken")
            {
                continue;
            }

            if (parameter.Name != "cancellationToken" || index != method.Parameters.Length - 1)
            {
                return true;
            }
        }

        return false;
    }

    private static bool ImplementsExcludedBclContract(IMethodSymbol method, string name)
    {
        if (method.IsExtensionMethod)
        {
            return false;
        }

        foreach (var contract in method.ContainingType.AllInterfaces)
        {
            var contractName = contract.OriginalDefinition.ToDisplayString();
            if (contractName is not ("System.IAsyncDisposable" or "System.Collections.Generic.IAsyncEnumerable<T>"))
            {
                continue;
            }

            if (ContractMapsToMethod(contract, method, name))
            {
                return true;
            }
        }

        return false;
    }

    private static bool ContractMapsToMethod(INamedTypeSymbol contract, IMethodSymbol method, string name)
    {
        foreach (var member in contract.GetMembers(name))
        {
            if (SymbolEqualityComparer.Default.Equals(method.ContainingType.FindImplementationForInterfaceMember(member), method))
            {
                return true;
            }
        }

        return false;
    }
}
