using System.Reflection;
using System.Reflection.Metadata;
using System.Reflection.PortableExecutable;
using System.Text;
using Microsoft.CodeAnalysis.CSharp.Syntax;
using Microsoft.CodeAnalysis.Text;

namespace Bifrost.Generators.Tests.Services;

/// <summary>Compares declaration safety and emitted artifacts independently of the service lowerer.</summary>
public sealed class ImperativeGuardTests
{
    private static readonly string Fixture = FindProbe();

    [Test]
    public async Task DirectCallsNeverEnterTheBodyWithoutAGenerator()
    {
        var source = Read("Consumer", "GuardProbe.cs");
        var compilation = Consumer().AddSyntaxTrees(CSharpSyntaxTree.ParseText(source, path: "GuardProbe.cs"));
        var bytes = Emit(compilation);
        var type = System.Reflection.Assembly.Load(bytes).GetType("GuardProbe", throwOnError: true)!;
        type.GetMethod("Verify", BindingFlags.NonPublic | BindingFlags.Static)!.Invoke(null, null);
        await Assert.That(HasMachine(bytes)).IsTrue();
    }

    [Test]
    public async Task DesignInputEmitsOnlyAnEntryAndRebindsAfterAnEdit()
    {
        var source = Read("Authoring", "DesignInput.cs");
        var initial = new DesignFile(source);
        var compilation = Consumer();
        GeneratorDriver driver = CSharpGeneratorDriver.Create(
            [new EntryProbe().AsSourceGenerator()],
            [initial],
            driverOptions: new GeneratorDriverOptions(IncrementalGeneratorOutputKind.None, trackIncrementalGeneratorSteps: true));
        driver = driver.RunGeneratorsAndUpdateCompilation(compilation, out var output, out _);
        var isolated = Emit(output);
        var guarded = Emit(output.AddSyntaxTrees(CSharpSyntaxTree.ParseText(source, path: "Declaration.cs")));
        await Assert.That(HasMachine(isolated)).IsFalse();
        await Assert.That(HasMachine(guarded)).IsTrue();
        await Assert.That(output.GetTypeByMetadataName("DesignInput") is null).IsTrue();
        await Assert.That(Days(isolated)).IsEqualTo(TimeSpan.FromDays(3));
        Console.WriteLine($"Matched guarded and design-only PE bytes {guarded.Length}, {isolated.Length}");

        driver = driver.RunGenerators(compilation);
        var step = driver.GetRunResult().Results.Single().TrackedSteps["ReadDays"].Single();
        await Assert.That(step.Outputs.Single().Reason).IsEqualTo(IncrementalStepRunReason.Cached);
        var edited = new DesignFile(source.Replace("FromDays(3)", "FromDays(4)", StringComparison.Ordinal));
        driver = driver.ReplaceAdditionalText(initial, edited);
        driver.RunGeneratorsAndUpdateCompilation(compilation, out var revised, out _);
        await Assert.That(Days(Emit(revised))).IsEqualTo(TimeSpan.FromDays(4));
    }

    [Test]
    public async Task SignatureChecksExcludeInstanceOverloadAndBuilderOverrides()
    {
        var original = Read("Authoring", "DesignInput.cs");
        var instance = original
            .Replace("static class", "class", StringComparison.Ordinal)
            .Replace("static async", "async", StringComparison.Ordinal);
        var overload = original.Replace("[DurableBody]", "private static void Declare() { } [DurableBody]", StringComparison.Ordinal);
        var substitution = original.Replace(
            "[DurableBody]",
            "[DurableBody, System.Runtime.CompilerServices.AsyncMethodBuilder(typeof(DeclarationBuilder<>))]",
            StringComparison.Ordinal);
        foreach (var text in new[] { original, instance, overload, substitution })
        {
            var tree = CSharpSyntaxTree.ParseText(text);
            var compilation = Consumer().AddSyntaxTrees(tree);
            _ = Emit(compilation);
            var driver = CSharpGeneratorDriver.Create([new EntryProbe().AsSourceGenerator()], [new DesignFile(text)]);
            driver.RunGeneratorsAndUpdateCompilation(Consumer(), out var output, out var diagnostics);
            await Assert.That(diagnostics).IsEmpty();
            await Assert.That(output.GetTypeByMetadataName("Entry") is not null).IsEqualTo(text == original);
        }
    }

    private static TimeSpan Days(byte[] bytes) =>
        (TimeSpan)System.Reflection.Assembly.Load(bytes).GetType("Entry", throwOnError: true)!
            .GetMethod("Delay")!.Invoke(null, null)!;

    private static bool HasMachine(byte[] bytes)
    {
        using var pe = new PEReader(new MemoryStream(bytes));
        var metadata = pe.GetMetadataReader();
        return metadata.MethodDefinitions.Any(m => metadata.GetString(metadata.GetMethodDefinition(m).Name) == "MoveNext");
    }

    private static byte[] Emit(Compilation compilation)
    {
        using var stream = new MemoryStream();
        var result = compilation.Emit(stream);
        if (!result.Success)
        {
            throw new InvalidOperationException(string.Join(Environment.NewLine, result.Diagnostics));
        }

        return stream.ToArray();
    }

    private static CSharpCompilation Consumer()
    {
        var paths = ((string)AppContext.GetData("TRUSTED_PLATFORM_ASSEMBLIES")!).Split(Path.PathSeparator)
            .Where(path => Path.GetFileName(path) is "System.Private.CoreLib.dll" or "System.Runtime.dll" or "System.Console.dll"
                or "System.Linq.dll" or "System.Collections.dll" or "System.Threading.Tasks.dll")
            .Append(typeof(Bifrost.Execution.WorkflowSignal<>).Assembly.Location);
        var trees = new[] { "DurableBody.cs", "WorkflowTask.cs", "WorkflowContext.cs", "Outcomes.cs" }
            .Select(name => CSharpSyntaxTree.ParseText(Read("Authoring", name), path: name))
            .Append(CSharpSyntaxTree.ParseText("global using System; global using System.Linq; global using System.Threading.Tasks;"));
        return CSharpCompilation.Create(
            "GuardedComparison",
            trees,
            paths.Select(path => MetadataReference.CreateFromFile(path)),
            new CSharpCompilationOptions(OutputKind.DynamicallyLinkedLibrary, optimizationLevel: OptimizationLevel.Release));
    }

    private static string Read(string directory, string file) => File.ReadAllText(Path.Combine(Fixture, directory, file));

    private static string FindProbe()
    {
        for (var root = new DirectoryInfo(AppContext.BaseDirectory); root is not null; root = root.Parent)
        {
            if (File.Exists(Path.Combine(root.FullName, "bifrost.slnx")))
            {
                return Path.Combine(root.FullName, "tests", "bifrost-imperative-probe");
            }
        }

        throw new DirectoryNotFoundException("Missing imperative declaration probe.");
    }

    private sealed class DesignFile(string content) : AdditionalText
    {
        public override string Path => "DesignInput.cs";

        public override SourceText GetText(CancellationToken cancellationToken = default) => SourceText.From(content, Encoding.UTF8);
    }

    // One tiny design-only grammar, just enough to compare a generated entry and a real C# method.
    private sealed class EntryProbe : IIncrementalGenerator
    {
        public void Initialize(IncrementalGeneratorInitializationContext context)
        {
            var days = context.AdditionalTextsProvider.Combine(context.CompilationProvider)
                .Select(static (input, ct) =>
                {
                    var tree = CSharpSyntaxTree.ParseText(input.Left.GetText(ct)!, path: input.Left.Path, cancellationToken: ct);
                    var bound = input.Right.AddSyntaxTrees(tree);
                    var model = bound.GetSemanticModel(tree);
                    if (model.GetDiagnostics(cancellationToken: ct).Any(d => d.Severity == DiagnosticSeverity.Error))
                    {
                        throw new InvalidOperationException("Design input failed to bind.");
                    }

                    var declaration = tree.GetRoot(ct).DescendantNodes().OfType<MethodDeclarationSyntax>()
                        .Single(m => m.AttributeLists.Count > 0);
                    var symbol = model.GetDeclaredSymbol(declaration, ct)!;
                    if (!symbol.IsStatic || !symbol.IsAsync || symbol.DeclaredAccessibility != Accessibility.Private ||
                        symbol.ContainingType.GetMembers(symbol.Name).Length != 1 ||
                        symbol.GetAttributes().Any(a => a.AttributeClass?.ToDisplayString() == "System.Runtime.CompilerServices.AsyncMethodBuilderAttribute"))
                    {
                        return (int?)null;
                    }

                    var call = tree.GetRoot(ct).DescendantNodes().OfType<InvocationExpressionSyntax>()
                        .Single(n => model.GetSymbolInfo(n, ct).Symbol is IMethodSymbol { Name: "FromDays", ContainingType.Name: "TimeSpan" });
                    return (int)model.GetConstantValue(call.ArgumentList.Arguments.Single().Expression, ct).Value!;
                }).WithTrackingName("ReadDays");
            context.RegisterSourceOutput(days.Where(static value => value.HasValue), static (output, value) =>
                output.AddSource("Entry.g.cs", $"internal static class Entry {{ public static System.TimeSpan Delay() => System.TimeSpan.FromDays({value}); }}"));
        }
    }
}
