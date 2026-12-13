using Microsoft.CodeAnalysis.CSharp.Syntax;

namespace Bifrost.Generators.Tests.Services;

/// <summary>Every case is legal C# in a bound method. Only the durable compiler should reject it.</summary>
public sealed class ImperativeDiagnosticTests
{
    private const string Control = "Controls/Invoice.cs";
    private const string Body = "Invoice/Reminder.cs";

    private static readonly CSharpCompilation Valid = ImperativeCompiler.Input(Control, Body);
    private static readonly Lazy<ProbeEmission> Initial = new(() => ImperativeCompiler.Run(Valid));

    [Test]
    [Arguments("var now = DateTime.UtcNow;", "DateTime.UtcNow")]
    [Arguments("var clock = DateTimeOffset.Now;", "DateTimeOffset.Now")]
    [Arguments("var tick = Environment.TickCount;", "Environment.TickCount")]
    [Arguments("var number = Random.Shared.Next();", "Random.Shared.Next()")]
    [Arguments("var key = Guid.NewGuid();", "Guid.NewGuid()")]
    [Arguments("var text = System.IO.File.ReadAllText(\"local\");", "System.IO.File.ReadAllText(\"local\")")]
    [Arguments("Console.WriteLine(state.Balance);", "Console.WriteLine(state.Balance)")]
    [Arguments("var service = Untrusted.Dependency;", "Untrusted.Dependency")]
    [Arguments("var amount = Untrusted.Read(state);", "Untrusted.Read(state)")]
    [Arguments("var amount = Untrusted.Generated;", "Untrusted.Generated")]
    [Arguments("var amount = HiddenEffects.Read(state);", "HiddenEffects.Read(state)")]
    [Arguments("var shared = Untrusted.Counter;", "Untrusted.Counter")]
    [Arguments("var amount = state.Balance; amount++;", "amount++")]
    [Arguments("var amount = 1; amount = 2;", "amount = 2")]
    [Arguments("Custom converted = state.Balance;", "state.Balance")]
    [Arguments("var comparison = default(Custom) > 2;", "default(Custom) > 2")]
    [Arguments("var bad = state.Balance / state.Balance;", "state.Balance / state.Balance")]
    [Arguments("var amount = checked(state.Balance + 1);", "state.Balance + 1")]
    [Arguments("var narrowed = (short)state.Balance;", "(short)state.Balance")]
    [Arguments("var computed = default(Computation)!.Fresh;", "default(Computation)!.Fresh")]
    [Arguments("var copy = default(Computation)! with { Value = 2 };", "default(Computation)! with { Value = 2 }")]
    [Arguments("Computation? value = null; var match = value is (1, 2);", "(1, 2)")]
    [Arguments("var buffer = new byte[1];", "new byte[1]")]
    [Arguments("var stream = new System.IO.MemoryStream();", "new System.IO.MemoryStream()")]
    [Arguments("await System.Threading.Tasks.Task.Delay(1);", "System.Threading.Tasks.Task.Delay(1)")]
    [Arguments("await System.Threading.Tasks.Task.CompletedTask;", "System.Threading.Tasks.Task.CompletedTask")]
    [Arguments("await System.Threading.Tasks.Task.WhenAll();", "System.Threading.Tasks.Task.WhenAll()")]
    [Arguments("await Untrusted.ChildAsync();", "Untrusted.ChildAsync()")]
    [Arguments("Untrusted.Compensate();", "Untrusted.Compensate()")]
    public async Task UnsafeExpressionsAreRejectedInFreshAndReusedDrivers(string insertion, string span) =>
        await RejectBodyAsync(insertion, span, "BF125");

    [Test]
    [Arguments("for (var i = 0; i < 2; i++) { }")]
    [Arguments("while (state.Balance > 0) { }")]
    [Arguments("using var stream = new System.IO.MemoryStream();")]
    [Arguments("lock (state) { }")]
    [Arguments("throw new InvalidOperationException();")]
    [Arguments("try { Untrusted.Compensate(); } catch (Exception) { throw; }")]
    public async Task UnsupportedControlRequiresAnExplicitDurableOperation(string insertion) =>
        await RejectBodyAsync(insertion, insertion, "BF126");

    [Test]
    public async Task MutableCapturesNeverBecomeDurableLocals() =>
        await RejectBodyAsync("var count = 0; Func<int> next = () => ++count;", "() => ++count", "BF126");

    [Test]
    [Arguments("state.Balance;", "Untrusted.Generated;", "Untrusted.Generated")]
    [Arguments("state.Deadline;", "DateTimeOffset.UtcNow;", "DateTimeOffset.UtcNow")]
    [Arguments("Status = \"failed\"", "Status = Environment.MachineName", "Environment.MachineName")]
    [Arguments("Status = \"cancelled\"", "Status = Guid.NewGuid().ToString()", "Guid.NewGuid().ToString()")]
    [Arguments("Status = \"review\"", "Status = System.IO.File.ReadAllText(\"file\")", "System.IO.File.ReadAllText(\"file\")")]
    public async Task AnAttributeCannotHideUnsafeBehaviorInACalledBinding(string before, string after, string span)
    {
        var source = ImperativeCompiler.Read(Control);
        await Assert.That(source).Contains(before);
        var edit = ImperativeCompiler.Replace(Valid, Control, source.Replace(before, after, StringComparison.Ordinal) + Helpers());
        await RejectAsync(edit, Control, span, "BF125");
    }

    [Test]
    [Arguments("initializer")]
    [Arguments("static")]
    [Arguments("deconstruct")]
    public async Task ReceiptReadersCannotHideEvaluation(string path)
    {
        var source = ImperativeCompiler.Read(Control);
        var changed = path switch
        {
            "initializer" => source.Replace("message ID.\");", "message ID.\") { Source = System.IO.File.ReadAllText(\"file\") };", StringComparison.Ordinal),
            "static" => source.Replace("Validate(", "Reader.Validate(", StringComparison.Ordinal)
                .Replace("internal static Receipt Reader.Validate(",
                    "} internal static class Reader { static Reader() => Console.WriteLine(1); internal static Receipt Validate(", StringComparison.Ordinal),
            _ => source.Replace("value is { Version", "value is (_, _) { Version", StringComparison.Ordinal),
        };
        await RejectAsync(ImperativeCompiler.Replace(Valid, Control, changed), Control,
            path == "static" ? "Reader.Validate(receipt)" : "Validate(receipt)", "BF125");
    }

    private static string Helpers() => "\n" + ImperativeCompiler.Read("Invalid/InvalidSource.cs.txt");

    private static Task RejectBodyAsync(string insertion, string span, string code)
    {
        var source = ImperativeCompiler.Read(Body)
            .Replace("await workflow.DelayAsync", insertion + "\n        await workflow.DelayAsync", StringComparison.Ordinal);
        return RejectAsync(ImperativeCompiler.Replace(Valid, Body, source + Helpers()), Body, span, code);
    }

    private static async Task RejectAsync(CSharpCompilation edit, string path, string span, string code)
    {
        await Assert.That(edit.GetDiagnostics().Where(d => d.Severity == DiagnosticSeverity.Error)).IsEmpty();
        var good = Initial.Value;
        await Assert.That(good.Diagnostics).IsEmpty();
        await Assert.That(good.Sources.Keys.Any(k => k.StartsWith("BifrostHandles_", StringComparison.Ordinal))).IsTrue();
        var primary = edit.SyntaxTrees.Single(t => t.FilePath == path);
        var declaration = edit.SyntaxTrees.Single(t => t.FilePath == Body).GetRoot().DescendantNodes()
            .OfType<MethodDeclarationSyntax>().Single(m => m.Identifier.ValueText == "ExecuteAsync");
        var clean = ImperativeCompiler.Run(edit);
        var incremental = ImperativeCompiler.Run(edit, driver: good.Driver);
        foreach (var result in new[] { clean, incremental })
        {
            await Assert.That(result.Sources).IsEmpty();
            await Assert.That(result.Output.GetTypeByMetadataName("Bifrost.ImperativeProbe.BillingContract") is null).IsTrue();
            await Assert.That(result.Diagnostics.Length).IsEqualTo(2);
            var error = result.Diagnostics[0];
            await Assert.That(error.Id).IsEqualTo(code);
            await Assert.That(error.Severity).IsEqualTo(DiagnosticSeverity.Error);
            await Assert.That(error.GetMessage().Contains("dispatch", StringComparison.OrdinalIgnoreCase)).IsTrue();
            await Assert.That(error.Location.SourceTree == primary).IsTrue();
            await Assert.That(primary.GetText().ToString(error.Location.SourceSpan)).IsEqualTo(span);
            var related = result.Diagnostics[1];
            await Assert.That(related.Id).IsEqualTo(code);
            await Assert.That(related.Severity).IsEqualTo(DiagnosticSeverity.Error);
            await Assert.That(related.GetMessage()).Contains("Related declaration.");
            await Assert.That(related.Location.SourceTree == declaration.SyntaxTree).IsTrue();
            await Assert.That(related.Location.SourceSpan).IsEqualTo(declaration.Identifier.Span);
        }

        await Assert.That(incremental.Diagnostics[0].GetMessage()).IsEqualTo(clean.Diagnostics[0].GetMessage());
    }
}
