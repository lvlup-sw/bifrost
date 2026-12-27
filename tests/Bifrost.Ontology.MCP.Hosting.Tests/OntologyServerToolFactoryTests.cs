using System.Text.Json;

using Bifrost.Ontology.MCP.Hosting;

namespace Bifrost.Ontology.MCP.Hosting.Tests;

public sealed class OntologyServerToolFactoryTests
{
    // Arrange
    //
    // Act
    //
    // The factory also registers the DR-15 ontology_traverse tool (a distinct
    // capability not derived from OntologyToolDiscovery); this assertion covers the
    // four discovery-derived tools, so scope to those by name.
    //
    // Assert — one discovery-derived tool per descriptor.
    //
    // OutputSchema survives the adapter. The SDK re-emits the schema in its own
    // canonical form (notably it widens the root "type":"object" to admit null),
    // so the load-bearing content to compare is the untouched "properties" subtree.
    //
    // Annotations map field-by-field.
    //
    // Discovery supplies no icons — do not invent a placeholder (INV-3 / #177).
    [Test]
    public async Task CreateServerTools_PreservesOutputSchemaAndAnnotations()
    {
        var graph = TestOntologyGraphFactory.CreateTradingGraph();
        var descriptors = new Bifrost.Ontology.MCP.OntologyToolDiscovery(graph)
            .Discover()
            .ToDictionary(d => d.Name);

        var serverTools = OntologyServerToolFactory.CreateServerTools(graph).ToList();

        var discoveryTools = serverTools
            .Where(t => descriptors.ContainsKey(t.ProtocolTool.Name))
            .ToList();

        await Assert.That(discoveryTools).HasCount().EqualTo(descriptors.Count);

        foreach (var tool in discoveryTools)
        {
            var protocolTool = tool.ProtocolTool;
            await Assert.That(descriptors.ContainsKey(protocolTool.Name)).IsTrue();
            var descriptor = descriptors[protocolTool.Name];

            await Assert.That(protocolTool.OutputSchema.HasValue).IsEqualTo(descriptor.OutputSchema.HasValue);
            if (descriptor.OutputSchema.HasValue)
            {
                var expectedProps = PropertiesJson(descriptor.OutputSchema.Value);
                var actualProps = PropertiesJson(protocolTool.OutputSchema!.Value);
                await Assert.That(actualProps).IsEqualTo(expectedProps);
            }

            var annotations = protocolTool.Annotations;
            await Assert.That(annotations).IsNotNull();
            await Assert.That(annotations!.ReadOnlyHint).IsEqualTo(descriptor.Annotations.ReadOnlyHint);
            await Assert.That(annotations.DestructiveHint).IsEqualTo(descriptor.Annotations.DestructiveHint);
            await Assert.That(annotations.IdempotentHint).IsEqualTo(descriptor.Annotations.IdempotentHint);
            await Assert.That(annotations.OpenWorldHint).IsEqualTo(descriptor.Annotations.OpenWorldHint);

            await Assert.That(protocolTool.Title).IsEqualTo(descriptor.Title);
            await Assert.That(protocolTool.Description).IsEqualTo(descriptor.Description);

            await Assert.That(descriptor.Icons).IsNull();
            await Assert.That(protocolTool.Icons).IsNull();
        }
    }

    [Test]
    public async Task ScopedQueryAloneDeclaresCallerTopKAndTargetFilter()
    {
        var graph = TestOntologyGraphFactory.CreateTradingGraph();
        var legacy = OntologyServerToolFactory.CreateServerTools(graph).Single(tool => tool.ProtocolTool.Name == "ontology_query");
        await Assert.That(legacy.ProtocolTool.InputSchema.GetProperty("properties").TryGetProperty("topK", out _)).IsFalse();
        await Assert.That(legacy.ProtocolTool.InputSchema.GetProperty("properties").TryGetProperty("targetFilter", out _)).IsFalse();
        await Assert.That(legacy.ProtocolTool.InputSchema.GetProperty("properties").TryGetProperty("thenTraverseLink", out _)).IsFalse();
        await Assert.That(legacy.ProtocolTool.InputSchema.GetProperty("properties").TryGetProperty("linkPath", out _)).IsFalse();

        var scoped = OntologyServerToolFactory.CreateServerTools(graph, scoped: true).Single(tool => tool.ProtocolTool.Name == "ontology_query");
        await Assert.That(scoped.ProtocolTool.InputSchema.GetProperty("properties").TryGetProperty("topK", out _)).IsTrue();
        await Assert.That(scoped.ProtocolTool.InputSchema.GetProperty("properties").TryGetProperty("targetFilter", out _)).IsTrue();
        await Assert.That(scoped.ProtocolTool.InputSchema.GetProperty("properties").TryGetProperty("thenTraverseLink", out _)).IsTrue();
        await Assert.That(scoped.ProtocolTool.InputSchema.GetProperty("properties").TryGetProperty("linkPath", out _)).IsTrue();
    }

    [Test]
    public async Task CreateServerTool_WithIcons_MapsOntoProtocolTool()
    {
        var graph = TestOntologyGraphFactory.CreateTradingGraph();
        var icon = new Bifrost.Ontology.MCP.ToolIcon("https://example.test/ontology.png")
        {
            MimeType = "image/png",
            Sizes = ["48x48"],
            Theme = "dark",
        };
        var descriptor = new Bifrost.Ontology.MCP.OntologyToolDescriptor(
            "ontology_explore",
            "explore")
        {
            Title = "Explore Ontology Schema",
            Icons = [icon],
        };

        var tool = OntologyServerToolFactory.CreateServerTool(graph, descriptor);
        var icons = tool.ProtocolTool.Icons;

        await Assert.That(icons).IsNotNull();
        await Assert.That(icons!).HasCount().EqualTo(1);
        await Assert.That(icons[0].Source).IsEqualTo(icon.Source);
        await Assert.That(icons[0].MimeType).IsEqualTo(icon.MimeType);
        await Assert.That(icons[0].Theme).IsEqualTo(icon.Theme);
        await Assert.That(icons[0].Sizes).IsEquivalentTo(icon.Sizes ?? throw new InvalidOperationException("Expected non-null value."));
    }

    // Arrange
    //
    // Precondition: the fixture yields at least one constraint summary to preserve.
    //
    // Act
    //
    // Assert — constraint summaries survive via the tool's _meta carrier.
    [Test]
    public async Task CreateServerTools_PreservesConstraintSummaries()
    {
        var graph = TestOntologyGraphFactory.CreateConstrainedGraph();
        var actionDescriptor = new Bifrost.Ontology.MCP.OntologyToolDiscovery(graph)
            .Discover()
            .Single(d => d.Name == "ontology_action");

        await Assert.That(actionDescriptor.ConstraintSummaries.Count).IsGreaterThan(0);

        var actionTool = OntologyServerToolFactory.CreateServerTools(graph)
            .Single(t => t.ProtocolTool.Name == "ontology_action");

        var meta = actionTool.ProtocolTool.Meta;
        await Assert.That(meta).IsNotNull();
        await Assert.That(meta!.ContainsKey("constraintSummaries")).IsTrue();

        var carried = JsonSerializer.Deserialize<List<Bifrost.Ontology.MCP.ActionConstraintSummary>>(
            meta["constraintSummaries"]!.ToJsonString());
        await Assert.That(carried).IsNotNull();
        await Assert.That(carried!.Count).IsEqualTo(actionDescriptor.ConstraintSummaries.Count);

        var expectedFirst = actionDescriptor.ConstraintSummaries[0];
        var actualFirst = carried[0];
        await Assert.That(actualFirst.ObjectTypeName).IsEqualTo(expectedFirst.ObjectTypeName);
        await Assert.That(actualFirst.ActionName).IsEqualTo(expectedFirst.ActionName);
        await Assert.That(actualFirst.HardConstraintCount).IsEqualTo(expectedFirst.HardConstraintCount);
        await Assert.That(actualFirst.SoftConstraintCount).IsEqualTo(expectedFirst.SoftConstraintCount);
    }

    [Test]
    public async Task CreateServerTools_PreservesActionSemantics()
    {
        var graph = TestOntologyGraphFactory.CreateConstrainedGraph();
        var actionDescriptor = new Bifrost.Ontology.MCP.OntologyToolDiscovery(graph)
            .Discover()
            .Single(d => d.Name == "ontology_action");

        await Assert.That(actionDescriptor.ActionSemantics.Count).IsGreaterThan(0);

        var actionTool = OntologyServerToolFactory.CreateServerTools(graph)
            .Single(t => t.ProtocolTool.Name == "ontology_action");

        var meta = actionTool.ProtocolTool.Meta;
        await Assert.That(meta).IsNotNull();
        await Assert.That(meta!.ContainsKey("actionSemantics")).IsTrue();

        var carried = JsonSerializer.Deserialize<List<Bifrost.Ontology.MCP.ActionSemanticSummary>>(
            meta["actionSemantics"]!.ToJsonString());
        await Assert.That(carried).IsNotNull();
        await Assert.That(carried!.Count).IsEqualTo(actionDescriptor.ActionSemantics.Count);

        var expectedFirst = actionDescriptor.ActionSemantics[0];
        var actualFirst = carried[0];
        await Assert.That(actualFirst.ObjectTypeName).IsEqualTo(expectedFirst.ObjectTypeName);
        await Assert.That(actualFirst.ActionName).IsEqualTo(expectedFirst.ActionName);
        await Assert.That(actualFirst.Annotations).IsEqualTo(expectedFirst.Annotations);
        await Assert.That(actualFirst.AuthorizationRequirements)
            .IsEquivalentTo(expectedFirst.AuthorizationRequirements);
        await Assert.That(actualFirst.Requires.Length).IsEqualTo(expectedFirst.Requires.Length);
        await Assert.That(actualFirst.Ensures.Length).IsEqualTo(expectedFirst.Ensures.Length);

        var wire = meta["actionSemantics"]!.ToJsonString();
        await Assert.That(wire).Contains("\"requires\"");
        await Assert.That(wire).Contains("\"ensures\"");
        await Assert.That(wire).Contains("\"kind\"");
    }

    // Re-serialize the "properties" subtree to a canonical string. This is the part
    // of the JSON schema the SDK preserves verbatim, independent of its root-type
    // nullability normalization.
    private static string PropertiesJson(JsonElement schema)
    {
        return schema.TryGetProperty("properties", out var props)
            ? JsonSerializer.Serialize(JsonSerializer.Deserialize<JsonElement>(props.GetRawText()))
            : "<no-properties>";
    }
}
