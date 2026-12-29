using System.Text.Json.Nodes;

using Microsoft.CodeAnalysis;
using Microsoft.CodeAnalysis.CSharp;

namespace Bifrost.Durable.Tests;

/// <summary>Check compiled overloads alongside the architecture suite's shipped API inventories.</summary>
public sealed class WorkflowSymbolTests
{
    private static readonly JsonNode Rules = JsonNode.Parse(
        File.ReadAllText(Path.Combine(AppContext.BaseDirectory, "workflow-vocabulary.yml")))!;

    private static readonly Dictionary<(string Receiver, string Member), string> Operations = Rules["operations"]!.AsArray()
        .ToDictionary(row => (row!["receiver"]!.ToString(), row["member"]!.ToString()), row => row!["returns"]!.ToString());

    private static readonly SymbolDisplayFormat ReceiverFormat = new(
        typeQualificationStyle: SymbolDisplayTypeQualificationStyle.NameAndContainingTypesAndNamespaces);

    private static readonly SymbolDisplayFormat ResultFormat = new(
        genericsOptions: SymbolDisplayGenericsOptions.IncludeTypeParameters,
        miscellaneousOptions: SymbolDisplayMiscellaneousOptions.UseSpecialTypes |
            SymbolDisplayMiscellaneousOptions.IncludeNullableReferenceTypeModifier);

    [Test]
    public async Task PublicWorkflowSymbolsFollowVocabulary()
    {
        var compilation = CreateCompilation();
        var methods = compilation.SourceModule.ReferencedAssemblySymbols
            .Where(assembly => assembly.Name.StartsWith("Bifrost", StringComparison.Ordinal) &&
                assembly.Name != typeof(WorkflowSymbolTests).Assembly.GetName().Name)
            .SelectMany(assembly => Methods(assembly.GlobalNamespace)).ToArray();
        var identities = methods.Select(method => (Receiver(method), method.Name)).ToHashSet();
        await Assert.That(Operations.Keys.Except(identities)).IsEmpty();
        await Assert.That(identities.Contains(("Bifrost.Services.Workflow", "Dispatch"))).IsTrue();
        await Assert.That(identities.Contains(("Microsoft.Extensions.DependencyInjection.IServiceCollection", "AddBifrost"))).IsTrue();
        await Assert.That(methods.Where(Violates).Select(method => method.ToDisplayString())).IsEmpty();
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
        var compilation = CreateCompilation().AddSyntaxTrees(CSharpSyntaxTree.ParseText(source));
        await Assert.That(compilation.GetDiagnostics().Where(item => item.Severity == DiagnosticSeverity.Error)).IsEmpty();
        await Assert.That(Methods(compilation.Assembly.GlobalNamespace).Where(Violates).Select(method => method.Name))
            .IsEquivalentTo(["WatchAsync", "Signal", "StageAsync", "RunAsync", "Register"]);
    }

    private static CSharpCompilation CreateCompilation() => CSharpCompilation.Create("WorkflowVocabulary",
        references: ((string)AppContext.GetData("TRUSTED_PLATFORM_ASSEMBLIES")!).Split(Path.PathSeparator)
            .Select(path => MetadataReference.CreateFromFile(path)),
        options: new CSharpCompilationOptions(OutputKind.DynamicallyLinkedLibrary));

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
            var declaration = Rules["declarations"]!.AsArray().Single(row => row!["receiver"]!.ToString() == key)!;
            return asyncResult || name.EndsWith("Async", StringComparison.Ordinal) ||
                Rules["forbiddenTerms"]!.AsArray().Any(term => name.Contains(term!.ToString(), StringComparison.Ordinal)) ||
                (!method.IsExtensionMethod && (route || receiver == "Bifrost.Services.Workflow") &&
                    !declaration["members"]!.AsArray().Any(item => item!.ToString() == name));
        }

        var host = Rules["registration"]!["receivers"]!.AsArray().Any(item => item!.ToString() == receiver);
        if (!host && receiver != "Bifrost.Execution.LocalWorkflowRunner" &&
            !Operations.Keys.Any(key => key.Receiver == receiver)) return false;

        if (method.Parameters.Any(parameter => parameter.Type.ToDisplayString() == "System.Threading.CancellationToken" &&
            (parameter.Name != "cancellationToken" || parameter.Ordinal != method.Parameters.Length - 1))) return true;

        if (!method.IsExtensionMethod && method.ContainingType.AllInterfaces.Any(contract =>
            contract.OriginalDefinition.ToDisplayString() is "System.IAsyncDisposable" or "System.Collections.Generic.IAsyncEnumerable<T>" &&
            contract.GetMembers(name).Any(member => SymbolEqualityComparer.Default.Equals(
                method.ContainingType.FindImplementationForInterfaceMember(member), method))))
        {
            return false;
        }

        var legacy = Rules["exceptions"]!.AsArray().Any(row => row!["receiver"]!.ToString() == receiver &&
            row["members"]!.AsArray().Any(item => item!.ToString() == name));
        if (host)
        {
            var prefix = Rules["registration"]!["prefixes"]!.AsArray()
                .Any(item => name.StartsWith(item!.ToString(), StringComparison.Ordinal));
            var builder = method.ReturnType.ToDisplayString(ReceiverFormat) == receiver ||
                method.ReturnType.Name.EndsWith("Builder", StringComparison.Ordinal);
            return asyncResult || name.EndsWith("Async", StringComparison.Ordinal) || !(legacy || (prefix && builder));
        }

        return !asyncResult || !name.EndsWith("Async", StringComparison.Ordinal) ||
            (!legacy && (!Operations.TryGetValue((receiver, name), out var expected) || result != expected));
    }
}
