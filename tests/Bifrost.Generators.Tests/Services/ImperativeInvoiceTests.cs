extern alias probe;

using System.Collections.Immutable;
using System.Security.Cryptography;
using System.Text.Json;
using Bifrost.Execution.Continuation;
using Bifrost.ImperativeProbe;
using Bifrost.Services;
using Bifrost.Services.Compilation;
using Microsoft.CodeAnalysis.CSharp.Syntax;
using Microsoft.CodeAnalysis.Diagnostics;
using ExperimentalGenerator = probe::Bifrost.Generators.WorkflowIncrementalGenerator;
using Reader = probe::Bifrost.Generators.Services.DeclarationReader;

namespace Bifrost.Generators.Tests.Services;

/// <summary>Runs the two compiler assemblies independently against the same original catalog.</summary>
public sealed class ImperativeInvoiceTests
{
    private const string Control = "Controls/Invoice.cs";
    private const string Body = "Invoice/Reminder.cs";

    [Test]
    [Arguments(null)]
    [Arguments("Coordinator")]
    [Arguments("Dispatcher")]
    [Arguments("Worker")]
    public async Task OriginalConsumerAndAllGeneratedSourcesMatchTheControl(string? role)
    {
        var control = ImperativeCompiler.Run(ImperativeCompiler.Input(Control), experimental: false, role: role);
        var method = ImperativeCompiler.Run(ImperativeCompiler.Input(Control, Body), role: role);
        var baseline = control.Activate("Billing");
        var candidate = method.Activate("Billing");
        await Assert.That(candidate.Service.Digest).IsEqualTo("3a92f0f80b38aad22219eb2887acd9c0e594df53a0e140cb135d6ffb7b0551e4");
        await Assert.That(TraceComparison.Artifacts(candidate.Service)).IsEqualTo(TraceComparison.Artifacts(baseline.Service));
        await Assert.That(candidate.Activated.ArtifactDigest).IsNotEqualTo(baseline.Activated.ArtifactDigest);
        await Assert.That(method.Sources.Keys).IsEquivalentTo(control.Sources.Keys);
        foreach (var (name, source) in control.Sources)
        {
            await Assert.That(method.Sources[name]).IsEqualTo(source);
        }

        var manifest = method.Output.SyntaxTrees.SelectMany(t => t.GetRoot().DescendantNodes().OfType<VariableDeclaratorSyntax>())
            .SingleOrDefault(v => v.Identifier.ValueText == "RoleManifestJson");
        var expected = role switch
        {
            "Coordinator" => RoleArtifacts.Write(baseline.Service.Coordinator),
            "Dispatcher" => RoleArtifacts.Write(baseline.Service.Dispatcher),
            "Worker" => RoleArtifacts.Write(baseline.Service.Worker),
            _ => null,
        };
        await Assert.That(manifest?.Initializer!.Value.GetFirstToken().ValueText).IsEqualTo(expected);
        var handle = method.Output.GetTypeByMetadataName("Bifrost.ImperativeProbe.Billing+Workflows")!
            .GetMembers("ReminderV1").OfType<IPropertySymbol>().Single();
        await Assert.That(handle.Type.ToDisplayString()).IsEqualTo("Bifrost.Contracts.WorkflowHandle<Bifrost.ImperativeProbe.Invoice>");
        await Assert.That(method.Output.GetTypeByMetadataName("Bifrost.ImperativeProbe.Reminder")!.GetMembers("Flow")).IsEmpty();
        TraceComparison.Save("ImperativeInvoice." + (role ?? "combined"), TraceComparison.Artifacts(candidate.Service));
    }

    [Test]
    public async Task GeneratedBindingsKeepReceiptOnlyBetweenSuccessAndPayment()
    {
        var control = ImperativeCompiler.Run(ImperativeCompiler.Input(Control), experimental: false).Activate("Billing");
        var method = ImperativeCompiler.Run(ImperativeCompiler.Input(Control, Body)).Activate("Billing");
        var initial = ExecutionFixtures.Json(ExecutionFixtures.Issued);
        var sent = ExecutionFixtures.Json(ExecutionFixtures.Sent);
        var reminded = method.Invoke("invoice.sent", initial, sent);
        await Assert.That(reminded.GetRawText()).IsEqualTo(control.Invoke("invoice.sent", initial, sent).GetRawText());
        await Assert.That(initial.GetProperty("receipt").ValueKind).IsEqualTo(JsonValueKind.Null);
        await Assert.That(reminded.GetProperty("receipt").GetRawText()).IsEqualTo(sent.GetRawText());
        await Assert.That(method.Invoke("invoice.balance", initial).GetInt32()).IsEqualTo(ExecutionFixtures.Amount);
        await Assert.That(method.Invoke("invoice.deadline", initial).GetDateTimeOffset()).IsEqualTo(ExecutionFixtures.Deadline);
        foreach (var (name, payload) in new[]
        {
            ("failed", ExecutionFixtures.Json(new DispatchFailure("fault"))),
            ("cancelled", ExecutionFixtures.Json(new DispatchCancellation("cancel"))),
            ("superseded", ExecutionFixtures.Json(new DispatchSupersession(2))),
            ("review", ExecutionFixtures.Json(new DispatchReviewRequired("unknown"))),
        })
        {
            var binding = "invoice." + name;
            var result = method.Invoke(binding, initial, payload);
            await Assert.That(result.GetRawText()).IsEqualTo(control.Invoke(binding, initial, payload).GetRawText());
            await Assert.That(result.GetProperty("status").GetString()).IsEqualTo(name);
            await Assert.That(result.GetProperty("receipt").ValueKind).IsEqualTo(JsonValueKind.Null);
        }

        var payment = ExecutionFixtures.Json(ExecutionFixtures.Amount);
        var paid = method.Invoke("invoice.paid", reminded, payment);
        var expired = method.Invoke("invoice.overdue", reminded);
        await Assert.That(paid.GetRawText()).IsEqualTo(control.Invoke("invoice.paid", reminded, payment).GetRawText());
        await Assert.That(expired.GetRawText()).IsEqualTo(control.Invoke("invoice.overdue", reminded).GetRawText());
        await Assert.That(paid.GetProperty("balance").GetInt32()).IsEqualTo(0);
        await Assert.That(expired.GetProperty("collectionId").GetString()).IsEqualTo(ExecutionFixtures.Sent.MessageId);
        await Assert.That(paid.GetProperty("receipt").ValueKind).IsEqualTo(JsonValueKind.Null);
        await Assert.That(expired.GetProperty("receipt").ValueKind).IsEqualTo(JsonValueKind.Null);
        await Assert.That(() => method.Invoke("invoice.overdue", initial)).Throws<JsonException>();
        foreach (var invalid in new[]
        {
            ExecutionFixtures.Json(new Receipt("", 1)),
            ExecutionFixtures.Json(new Receipt("message-42", 2)),
            ExecutionFixtures.Json(new { messageId = "message-42" }),
        })
        {
            await Assert.That(() => method.Invoke("invoice.sent", initial, invalid)).Throws<JsonException>();
        }
    }

    [Test]
    public async Task LoweredNodesMapToTheOriginalDeclarationWithoutShippingTheFrontEnd()
    {
        await Assert.That(typeof(ExperimentalGenerator).Assembly.GetName().Name).IsEqualTo("ExperimentalGenerator");
        await Assert.That(typeof(WorkflowIncrementalGenerator).Assembly.GetType(typeof(Reader).FullName!) is null).IsTrue();
        var input = ImperativeCompiler.Input(Control, Body);
        var source = input.SyntaxTrees.Single(t => t.FilePath.EndsWith("Reminder.cs", StringComparison.Ordinal));
        var lowered = Reader.Lower(input, CancellationToken.None);
        var locations = lowered.Nodes[source];
        var expected = new Dictionary<string, string>
        {
            ["grace"] = "DelayAsync",
            ["send"] = "DispatchAsync",
            ["payment"] = "WaitForSignalAsync",
            ["unpaid"] = "Finish",
            ["settled"] = "Finish",
        };
        foreach (var (key, operation) in expected)
        {
            var location = locations[key];
            await Assert.That(ReferenceEquals(source, location.SourceTree)).IsTrue();
            await Assert.That(source.GetText().ToString(location.SourceSpan)).Contains(operation);
        }

        await Assert.That(locations["unpaid"].SourceSpan).IsNotEqualTo(locations["settled"].SourceSpan);
        var rewritten = lowered.Compilation.SyntaxTrees.Single(t => t.FilePath == source.FilePath);
        var names = rewritten.GetRoot().DescendantNodes().OfType<SimpleNameSyntax>().ToArray();
        foreach (var (binding, key) in new[] { ("Sent", "send"), ("Paid", "payment"), ("Overdue", "payment") })
        {
            var projected = names.Single(n => n.Identifier.ValueText == binding);
            var original = lowered.Original(projected.GetLocation());
            await Assert.That(original.SourceTree == source).IsTrue();
            await Assert.That(original.SourceSpan).IsEqualTo(locations[key].SourceSpan);
        }

        var map = JsonSerializer.Serialize(locations.Select(item => new
        {
            Node = item.Key,
            item.Value.GetLineSpan().Path,
            item.Value.GetLineSpan().StartLinePosition,
            item.Value.SourceSpan,
        }));
        TraceComparison.Save("ImperativeInvoice.map", map, TraceComparison.NormalizeMap(map));
    }

    [Test]
    [Arguments("private static async", "private async", "BF120")]
    [Arguments("private static async", "[System.Runtime.CompilerServices.AsyncMethodBuilder(typeof(DeclarationBuilder<>))] private static async", "BF120")]
    [Arguments("await workflow.DelayAsync", "await Pretend.DelayAsync", "BF121")]
    [Arguments("success: nameof(InvoiceBindings.Sent)", "success: \"NotABinding\"", "BF122")]
    [Arguments("maxAttempts: 3", "maxAttempts: state.Balance", "BF121")]
    [Arguments("nameof(InvoiceBindings.Sent)", "nameof(Pretend.Sent)", "BF122")]
    [Arguments("reminder.receipt.v1", "different.schema.v1", "BF123")]
    [Arguments("1, Producer", "2, Producer", "BF123")]
    [Arguments("Producer = \"send\"", "Producer = \"invalid\"", "BF123")]
    [Arguments("Receipt = receipt", "Receipt = state.Receipt", "BF124")]
    [Arguments("Receipt = receipt", "Receipt = notAssigned", "BF124")]
    public async Task InvalidBodyRefusesEmissionAtTheOriginalSource(string original, string replacement, string code)
    {
        var input = ImperativeCompiler.Input(Control, Body);
        var body = ImperativeCompiler.Read(Body).Replace(original, replacement, StringComparison.Ordinal);
        if (replacement.Contains("Pretend", StringComparison.Ordinal))
        {
            body += "\ninternal static class Pretend { public static System.Threading.Tasks.ValueTask DelayAsync(string key, TimeSpan delay) => default; public static void Sent() { } }";
        }

        var edited = ImperativeCompiler.Replace(input, Body, body);
        var failed = ImperativeCompiler.Run(edited);
        await Assert.That(failed.Sources).IsEmpty();
        var diagnostic = failed.Diagnostics.First(d => d.Id == code);
        await Assert.That(diagnostic.Severity).IsEqualTo(DiagnosticSeverity.Error);
        await Assert.That(diagnostic.Location.SourceTree == edited.SyntaxTrees.Last()).IsTrue();
        await Assert.That(diagnostic.Location.SourceSpan.Length).IsGreaterThan(0);
    }

    [Test]
    public async Task DuplicateOrWritableSlotsCannotOwnTheResult()
    {
        var input = ImperativeCompiler.Input(Control, Body);
        var body = ImperativeCompiler.Read(Body);
        var slot = body.Split('\n').Single(line => line.Contains("[PersistedResult", StringComparison.Ordinal));
        var duplicate = ImperativeCompiler.Replace(input, Body, body.Replace(slot, slot + "\n" + slot, StringComparison.Ordinal));
        var mutable = ImperativeCompiler.Replace(input, Control, ImperativeCompiler.Read(Control)
            .Replace("string? CollectionId = null);", "string? CollectionId = null) { public Receipt? Receipt { get; set; } = Receipt; }", StringComparison.Ordinal));
        foreach (var edited in new[] { duplicate, mutable })
        {
            await Assert.That(edited.GetDiagnostics().Where(d => d.Severity == DiagnosticSeverity.Error)).IsEmpty();
            var result = ImperativeCompiler.Run(edited);
            await Assert.That(result.Sources).IsEmpty();
            await Assert.That(result.Diagnostics.Any(d => d.Id == "BF123" && d.Severity == DiagnosticSeverity.Error)).IsTrue();
        }
    }

    [Test]
    [Arguments("Validate(receipt)", "receipt")]
    [Arguments("value is { Version: 1 }", "value is { Version: 2 }")]
    [Arguments("Status = \"paid\", Receipt = null", "Status = \"paid\"")]
    [Arguments("Validate(state.Receipt).MessageId", "\"lost\"")]
    [Arguments("MessageId, Receipt = null", "MessageId")]
    [Arguments("string? CollectionId = null", "string? CollectionId = null, Receipt? Alias = null")]
    [Arguments("string? CollectionId = null", "[property: JsonPropertyName(\"receipt\")] string? CollectionId = null")]
    [Arguments("Status = \"reminded\"", "Status = \"reminded\", Balance = 0")]
    public async Task ReceiptOwnershipRequiresOneValidatedWriteAndBothClears(string before, string after)
    {
        var input = ImperativeCompiler.Input(Control, Body);
        var control = ImperativeCompiler.Read(Control);
        await Assert.That(control).Contains(before);
        var changed = ImperativeCompiler.Replace(input, Control, control.Replace(before, after, StringComparison.Ordinal));
        await Assert.That(changed.GetDiagnostics().Where(d => d.Severity == DiagnosticSeverity.Error)).IsEmpty();
        var result = ImperativeCompiler.Run(changed);
        await Assert.That(result.Sources).IsEmpty();
        var error = result.Diagnostics.First(d => d.Id == "BF123");
        await Assert.That(error.Location.SourceTree?.FilePath).IsEqualTo(Body);
        await Assert.That(result.Diagnostics.Any(d => d.Id == "BF123" && d.Location != error.Location)).IsTrue();
    }

    [Test]
    public async Task ReusedDriverRemovesStaleSourcesAndRecompilesTheRepairedBody()
    {
        var input = ImperativeCompiler.Input(Control, Body);
        var first = ImperativeCompiler.Run(input);
        var prior = first.Activate("Billing");
        var body = ImperativeCompiler.Read(Body);
        var invalid = ImperativeCompiler.Replace(input, Body, body.Replace("1, Producer", "2, Producer", StringComparison.Ordinal));
        var rejected = ImperativeCompiler.Run(invalid, driver: first.Driver);
        await Assert.That(rejected.Sources).IsEmpty();
        await Assert.That(rejected.Diagnostics.Any(d => d.Id == "BF123")).IsTrue();
        var repaired = ImperativeCompiler.Replace(invalid, Body, body.Replace("FromDays(3)", "FromDays(4)", StringComparison.Ordinal));
        var updated = ImperativeCompiler.Run(repaired, driver: rejected.Driver).Activate("Billing");
        await Assert.That(updated.Service.Digest).IsNotEqualTo(prior.Service.Digest);
        var counterpart = ImperativeCompiler.Replace(ImperativeCompiler.Input(Control), Control,
            ImperativeCompiler.Read(Control).Replace("FromDays(3)", "FromDays(4)", StringComparison.Ordinal));
        var baseline = ImperativeCompiler.Run(counterpart, experimental: false).Activate("Billing");
        await Assert.That(updated.Service.PortableJson).IsEqualTo(baseline.Service.PortableJson);
    }
}

/// <summary>One generator per driver. An edit always starts from the original consumer trees.</summary>
internal static class ImperativeCompiler
{
    private static readonly ImmutableArray<MetadataReference> References = ((string)AppContext.GetData("TRUSTED_PLATFORM_ASSEMBLIES")!)
        .Split(Path.PathSeparator)
        .Where(path => path != typeof(ImperativeCompiler).Assembly.Location &&
            path != typeof(ExperimentalGenerator).Assembly.Location && path != typeof(WorkflowIncrementalGenerator).Assembly.Location)
        .Append(typeof(Bifrost.Experimental.DurableBodyAttribute).Assembly.Location)
        .Distinct(StringComparer.Ordinal)
        .Select(path => (MetadataReference)MetadataReference.CreateFromFile(path)).ToImmutableArray();

    internal static string Read(string relativePath) => File.ReadAllText(Path.Combine(AppContext.BaseDirectory, "Probe", relativePath));

    internal static CSharpCompilation Input(string control, string? body = null)
    {
        var parse = CSharpParseOptions.Default.WithLanguageVersion(LanguageVersion.Preview);
        if (body is not null)
        {
            parse = parse.WithPreprocessorSymbols("IMPERATIVE_BODY");
        }

        SyntaxTree Tree(string file) => CSharpSyntaxTree.ParseText(Read(file), parse, file);
        return CSharpCompilation.Create(
            "ImperativeComparison",
            body is null ? [Tree(control)] : [Tree(control), Tree(body)],
            References,
            new CSharpCompilationOptions(OutputKind.DynamicallyLinkedLibrary, optimizationLevel: OptimizationLevel.Release,
                deterministic: true, nullableContextOptions: NullableContextOptions.Enable));
    }

    internal static CSharpCompilation Replace(CSharpCompilation input, string fileName, string source)
    {
        var tree = input.SyntaxTrees.Single(t => t.FilePath == fileName || Path.GetFileName(t.FilePath) == fileName);
        return input.ReplaceSyntaxTree(tree, CSharpSyntaxTree.ParseText(source, (CSharpParseOptions)tree.Options, tree.FilePath));
    }

    internal static ProbeEmission Run(CSharpCompilation input, bool experimental = true, string? role = null, GeneratorDriver? driver = null)
    {
        IIncrementalGenerator generator = experimental ? new ExperimentalGenerator() : new WorkflowIncrementalGenerator();
        driver ??= CSharpGeneratorDriver.Create(
            [generator.AsSourceGenerator()],
            parseOptions: (CSharpParseOptions)input.SyntaxTrees.First().Options,
            optionsProvider: new RoleOptions(role),
            driverOptions: new GeneratorDriverOptions(IncrementalGeneratorOutputKind.None, trackIncrementalGeneratorSteps: true));
        driver = driver.RunGeneratorsAndUpdateCompilation(input, out var output, out var diagnostics);
        var run = driver.GetRunResult().Results.Single();
        if (run.Exception is { } error)
        {
            throw new InvalidOperationException("The workflow compiler crashed.", error);
        }

        return new ProbeEmission(output, driver, diagnostics, run.GeneratedSources.ToDictionary(s => s.HintName, s => s.SourceText.ToString()));
    }

    private sealed class RoleOptions(string? role) : AnalyzerConfigOptionsProvider
    {
        public override AnalyzerConfigOptions GlobalOptions { get; } = new Options(role);

        public override AnalyzerConfigOptions GetOptions(SyntaxTree tree) => new Options(null);

        public override AnalyzerConfigOptions GetOptions(AdditionalText textFile) => new Options(null);

        private sealed class Options(string? roleName) : AnalyzerConfigOptions
        {
            public override bool TryGetValue(string key, out string value)
            {
                var match = roleName is not null && key == "build_property.BifrostServiceRole";
                value = match ? roleName! : string.Empty;
                return match;
            }
        }
    }
}

internal sealed record ProbeEmission(
    Compilation Output,
    GeneratorDriver Driver,
    ImmutableArray<Diagnostic> Diagnostics,
    IReadOnlyDictionary<string, string> Sources)
{
    internal byte[] Emit()
    {
        using var image = new MemoryStream();
        var emitted = Output.Emit(image);
        if (!emitted.Success || !Diagnostics.IsEmpty)
        {
            throw new InvalidOperationException(string.Join(Environment.NewLine, Diagnostics.Concat(emitted.Diagnostics)));
        }

        return image.ToArray();
    }

    internal ProbeActivation Activate(string catalog)
    {
        var bytes = Emit();
        var assembly = System.Reflection.Assembly.Load(bytes);
        var type = assembly.GetType("Bifrost.ImperativeProbe." + catalog, throwOnError: true)!;
        var service = (CompiledService)type.GetProperty("CompiledService")!.GetValue(null)!;
        var bindings = assembly.GetType(type.FullName + "ContinuationBindings", throwOnError: true)!;
        var adapter = (IContinuationBindings)Activator.CreateInstance(bindings, JsonSerializerOptions.Web)!;
        var hash = Convert.ToHexStringLower(SHA256.HashData(bytes));
        var activated = (IActivatedContinuationBindings)bindings.GetMethod("Activate")!.Invoke(adapter, [service.Coordinator, hash])!;
        return new ProbeActivation(service, adapter, activated);
    }
}

internal sealed record ProbeActivation(CompiledService Service, IContinuationBindings Adapter, IActivatedContinuationBindings Activated)
{
    internal JsonElement Invoke(string id, params JsonElement[] arguments) =>
        Adapter.Invoke(Service.Coordinator.Bindings.Single(b => b.Id == id), [.. arguments]);
}
