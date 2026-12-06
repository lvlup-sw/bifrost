using System.Text.Json.Nodes;
using Strategos.Services.Compilation;

namespace Strategos.Durable.Tests;

public sealed class TerminalWireExampleTests
{
    [Test]
    public async Task ProposedCoordinatorExtensionPreservesThePlainAssuranceGraph()
    {
        using var stream = typeof(TerminalWireExampleTests).Assembly.GetManifestResourceStream("Terminal.Wire.json")!;
        var graph = (await JsonNode.ParseAsync(stream))!.AsObject();
        await Assert.That(graph["formatVersion"]!.GetValue<int>()).IsEqualTo(2);
        await Assert.That(ServiceCompiler.CompileJson(graph.ToJsonString()).IsSuccess).IsFalse();
        var coordinator = graph["roleContracts"]!.AsArray().Single()!;
        await Assert.That((string?)coordinator["role"]).IsEqualTo("Coordinator");
        await Assert.That((int?)coordinator["schemaVersion"]).IsEqualTo(2);
        await Assert.That((string?)coordinator["requiredCapabilities"]![0]).IsEqualTo("bifrost.terminal-emission.postgresql.v1");
        var expected = new Dictionary<string, string>
        {
            ["done"] = "review-assessed",
            ["closed-without-change"] = "repair-closed",
            ["publication-authorized"] = "patch-authorized",
        };
        foreach (var workflow in graph["workflows"]!.AsArray())
        {
            await Assert.That((int?)workflow!["key"]!["version"]).IsEqualTo(1);
            foreach (var node in workflow["nodes"]!.AsArray().Select(item => item!.AsObject()))
            {
                if ((string?)node["kind"] != "End")
                {
                    await Assert.That(node.ContainsKey("emit")).IsFalse();
                    continue;
                }

                var emit = node["emit"]!;
                var projection = emit["projection"]!;
                var key = (string)node["key"]!;
                string message = expected[key];
                expected.Remove(key);
                await Assert.That((int?)emit["messageVersion"]).IsEqualTo(1);
                await Assert.That((string?)projection["id"]).IsEqualTo("assurance.emit-" + message);
                await Assert.That((string?)projection["outputSchema"]).IsEqualTo("assurance." + message + ".v1");
                await Assert.That(projection["inputSchemas"]!.AsArray().Select(schema => (string?)schema)
                    .SequenceEqual([(string?)workflow["stateSchema"], "bifrost.terminal-receipt.v1"])).IsTrue();
                node.Remove("emit");
            }
        }

        await Assert.That(expected.Count).IsEqualTo(0);
        graph["roleContracts"] = new JsonArray();
        await Assert.That(ServiceCompiler.CompileJson(graph.ToJsonString()).IsSuccess).IsFalse();
        graph["formatVersion"] = 1;
        var plain = ServiceCompiler.CompileJson(graph.ToJsonString()).Service!;
        await Assert.That(plain.Digest).IsEqualTo("6b006622c562a9dd4b97d91329b3a789d0969813e173698743ada3c6ba84372f");
        var original = RoleArtifacts.Write(plain.Coordinator);
        await Assert.That(RoleArtifacts.Write(RoleArtifacts.ReadCoordinator(original, 1, plain.Digest))).IsEqualTo(original);
    }
}
