using Strategos.Generators.Tests.Fixtures;

namespace Strategos.Generators.Tests.Parity;

/// <summary>Compiles the package consumer declarations and checks the generated public surface.</summary>
public sealed class StepPlanConsumerParityTests
{
    private static string Source => File.ReadAllText(Path.Combine(AppContext.BaseDirectory, "Parity", "StepMigration.cs.txt"));

    [Test]
    public async Task PlansProduceBothSagaSurfacesWithoutBuilderReferences()
    {
        var generated = Generated(Source);
        var definitions = generated.Where(pair => pair.Key.EndsWith(".StepPlan.g.cs", StringComparison.Ordinal)).ToArray();
        await Assert.That(definitions.Length).IsEqualTo(2);
        foreach (var (_, definition) in definitions)
        {
            await Assert.That(definition.Contains("Strategos.Builders", StringComparison.Ordinal)).IsFalse();
            await Assert.That(definition.Contains("BifrostStepAnalysis", StringComparison.Ordinal)).IsFalse();
        }

        foreach (var workflow in new[] { "ClaimReview", "OrderRouting" })
        {
            foreach (var kind in new[] { "Saga", "Handlers", "Commands", "Extensions", "Events", "Diagram", "Phase", "Transitions" })
            {
                await Assert.That(generated.Keys).Contains(workflow + kind + ".g.cs");
            }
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
