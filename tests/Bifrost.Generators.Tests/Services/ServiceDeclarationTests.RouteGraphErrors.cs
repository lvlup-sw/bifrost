namespace Bifrost.Generators.Tests.Services;

public sealed partial class ServiceDeclarationTests
{
    [Test]
    [Arguments("flow.From(LoadWindow).Then(MetadataReady);", "flow.StartWith(LoadWindow).Then(MetadataReady);")]
    [Arguments("flow.From(Write).FinishWith(Closed);", "flow.From(Write).FinishWith(null!);")]
    [Arguments("flow.From(LoadWindow).Then(MetadataReady);", "flow.From(LoadWindow).Then((WorkflowNode)null!);")]
    [Arguments("flow.From(LoadWindow).Then(MetadataReady);", "flow.From(LoadWindow).Then(MetadataReady); flow.From(LoadWindow).Complete();")]
    [Arguments("WaitFor(LoadWindow, LoadColumns)", "WaitFor(new PrepareExport().LoadWindow, LoadColumns)")]
    [Arguments("End<ExportState> Closed", "End<GroupingState> Closed")]
    [Arguments("[IncludesWorkflow(typeof(GroupOrders))]", "")]
    [Arguments("class Orders\n{", "class Orders\n{ public static readonly Pool Extra = new(\"ignored\");")]
    [Arguments("public override void Define(WorkflowRoute<ExportState> flow)", "public readonly Branch Extra = new(); public override void Define(WorkflowRoute<ExportState> flow)")]
    [Arguments("flow.From(LoadWindow).Then(MetadataReady);", "if (true) flow.From(LoadWindow).Then(MetadataReady);")]
    public async Task InvalidGraphStatementsReportSourceAndSuppressArtifacts(string before, string after)
    {
        var source = Fixture("OrderExportRoutes.cs.txt");
        await Assert.That(source).Contains(before);
        var output = Run(source.Replace(before, after, StringComparison.Ordinal));
        var error = output.Diagnostics.First(d => d.Id == "BF002");
        await Assert.That(error.Location.IsInSource).IsTrue();
        await Assert.That(output.GeneratedTrees).IsEmpty();
    }

    [Test]
    public async Task DefaultNullableNodeOptionsPreservePortableIdentity()
    {
        var source = Fixture("OrderExportRoutes.cs.txt").Replace("Run = ExportFlow.LoadWindow",
            "Timeout = default(TimeSpan?), Retry = default, Diagnostic = default, Run = ExportFlow.LoadWindow", StringComparison.Ordinal);
        var output = Run(source);
        await Assert.That(output.Diagnostics.ExceptReviewReducers()).IsEmpty();
        await Assert.That(PortableJson(output)).IsEqualTo(PortableJson(Run(Fixture("OrderExportRoutes.cs.txt"))));
    }

    [Test]
    public async Task RepeatedInclusionReportsTheDuplicateWorkflow()
    {
        var source = Fixture("OrderExportRoutes.cs.txt").Replace("[IncludesWorkflow(typeof(GroupOrders))]",
            "[IncludesWorkflow(typeof(GroupOrders))][IncludesWorkflow(typeof(GroupOrders))]", StringComparison.Ordinal);
        var output = Run(source);
        await Assert.That(output.Diagnostics.ExceptReviewReducers().Select(d => d.Id)).IsEquivalentTo(["BF101"]);
        await Assert.That(output.GeneratedTrees).IsEmpty();
    }
}
