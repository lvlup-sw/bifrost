using Strategos.Generators.Tests.Fixtures;

namespace Strategos.Generators.Tests.Parity;

/// <summary>Compiles both authoring forms against the real API and compares every shared generator output.</summary>
public sealed class StepPlanConsumerParityTests
{
    private static string Source => File.ReadAllText(Path.Combine(AppContext.BaseDirectory, "Parity", "StepMigration.cs.txt"));

    [Test]
    public async Task BothFormsEmitIdenticalSagaHandlersBindingsAndDiagrams()
    {
        var property = Generated(Source.Replace("using Strategos.Builders;", "", StringComparison.Ordinal));
        var fluent = Generated("#define FLUENT\n" + Source);
        var definitions = property.Keys.Where(name => name.EndsWith(".StepPlan.g.cs", StringComparison.Ordinal)).ToArray();
        await Assert.That(definitions.Length).IsEqualTo(2);
        foreach (var definition in definitions)
        {
            await Assert.That(property[definition].Contains("Strategos.Builders", StringComparison.Ordinal)).IsFalse();
            await Assert.That(property[definition].Contains("BifrostStepAnalysis", StringComparison.Ordinal)).IsFalse();
            property.Remove(definition);
        }

        await Assert.That(property.Count).IsEqualTo(fluent.Count);
        await Assert.That(property.ContainsKey("ClaimReviewSaga.g.cs")).IsTrue();
        await Assert.That(property.ContainsKey("OrderRoutingSaga.g.cs")).IsTrue();
        foreach (var (name, previous) in fluent)
        {
            await Assert.That(property[name]).IsEqualTo(previous).Because(name);
        }
    }

    [Test]
    [Arguments("public static StepPlan<ClaimState> Plan", "static ClaimReviewWorkflowDefinition() { Plan = new() { Steps = [] }; } public static StepPlan<ClaimState> Plan")]
    [Arguments("StepPlan<ClaimState> Plan { get; } = new()", "StepPlan<ClaimState> Plan { get { throw new System.Exception(); } } private static object Backing { get; } = new StepPlan<ClaimState>()")]
    [Arguments("new RunStep<ClaimState, OpenClaim>()", "new Complete<ClaimState>()")]
    [Arguments("Key = \"region\", Value = \"west\"", "Key = \"region\"")]
    [Arguments("Key = \"region\", Value = \"west\"", "Key = \"region\", Value = \"west\", ValueFrom = state => state.Amount")]
    public async Task InvalidPlanWithValidCSharpFailsClosed(string original, string invalid)
    {
        var source = Source;
        var start = source.IndexOf(original, StringComparison.Ordinal);
        var changed = source.Remove(start, original.Length).Insert(start, invalid);
        var result = GeneratorTestHelper.RunRejectedTopologyWithValidInput(changed, "BIFPLAN001");
        var diagnostic = result.Diagnostics.Single(d => d.Id == "BIFPLAN001");
        await Assert.That(diagnostic.Severity).IsEqualTo(DiagnosticSeverity.Error);
        await Assert.That(diagnostic.Location.IsInSource).IsTrue();
        var generated = result.Results.SelectMany(r => r.GeneratedSources).Select(s => s.HintName).ToArray();
        await Assert.That(generated.Contains("ClaimReviewSaga.g.cs")).IsFalse();
        await Assert.That(generated.Contains("OrderRoutingSaga.g.cs")).IsTrue();
    }

    private static Dictionary<string, string> Generated(string source) =>
        GeneratorTestHelper.RunGeneratorWithValidInput(source).Results
            .SelectMany(generator => generator.GeneratedSources)
            .ToDictionary(artifact => artifact.HintName, artifact => artifact.SourceText.ToString(), StringComparer.Ordinal);
}
