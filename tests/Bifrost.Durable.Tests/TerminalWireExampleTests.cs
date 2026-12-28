using System.Security.Cryptography;
using System.Text;
using System.Text.Json;
using System.Text.Json.Nodes;
using Bifrost.Services;
using Bifrost.Services.Compilation;

namespace Bifrost.Durable.Tests;

public sealed class TerminalWireExampleTests
{
    [Test]
    [Arguments("format", "BF102")]
    [Arguments("role", "BF102")]
    [Arguments("capability", "BF102")]
    [Arguments("version", "BF103")]
    [Arguments("input", "BF105")]
    [Arguments("projection", "BF104")]
    [Arguments("nonterminal", "BF103")]
    public async Task MalformedTerminalContractsFailCompilation(string mutation, string diagnostic)
    {
        using var stream = typeof(TerminalWireExampleTests).Assembly.GetManifestResourceStream("Terminal.Wire.json") ?? throw new InvalidOperationException("Expected non-null value.");
        var graph = ((await JsonNode.ParseAsync(stream)) ?? throw new InvalidOperationException("Expected non-null value.")).AsObject();
        var nodes = graph["workflows"]![0]!["nodes"]!.AsArray();
        var emit = (nodes.Single(n => (n ?? throw new InvalidOperationException("Expected non-null value."))["emit"] is not null) ?? throw new InvalidOperationException("Expected non-null value."))["emit"]!;
        switch (mutation)
        {
            case "format": graph["formatVersion"] = 1; break;
            case "role": graph["roleContracts"]![0]!["schemaVersion"] = 1; break;
            case "capability": graph["roleContracts"]![0]!["requiredCapabilities"] = new JsonArray(); break;
            case "version": emit["messageVersion"] = 0; break;
            case "input": emit["projection"]!["inputSchemas"]![1] = "another.schema"; break;
            case "projection": emit["projection"] = null; break;
            case "nonterminal":
                var nonterminal = nodes.Select(node => TestValue.Required(node)).First(node => node["emit"] is null);
                nonterminal["emit"] = emit.DeepClone();
                break;
        }

        var result = ServiceCompiler.CompileJson(graph.ToJsonString());
        await Assert.That(result.Diagnostics.Any(item => item.Code == diagnostic)).IsTrue();
    }

    [Test]
    public async Task EmittingCoordinatorPreservesThePlainAssuranceGraph()
    {
        using var stream = typeof(TerminalWireExampleTests).Assembly.GetManifestResourceStream("Terminal.Wire.json") ?? throw new InvalidOperationException("Expected non-null value.");
        var graph = ((await JsonNode.ParseAsync(stream)) ?? throw new InvalidOperationException("Expected non-null value.")).AsObject();
        await Assert.That(graph["formatVersion"]!.GetValue<int>()).IsEqualTo(2);
        var emitting = ServiceCompiler.CompileJson(graph.ToJsonString()).Service ?? throw new InvalidOperationException("Expected non-null value.");
        var manifest = RoleArtifacts.Write(emitting.Coordinator);
        await Assert.That(RoleArtifacts.Write(RoleArtifacts.ReadCoordinator(manifest, 2, emitting.Digest))).IsEqualTo(manifest);
        await Assert.That(() => RoleArtifacts.ReadCoordinator(manifest, 1, emitting.Digest)).Throws<System.Text.Json.JsonException>();
        await Assert.That(emitting.Dispatcher.Header.RoleSchemaVersion).IsEqualTo(1);
        await Assert.That(emitting.Worker.Header.RoleSchemaVersion).IsEqualTo(1);
        var requirements = RoleArtifacts.Requirements(emitting.Coordinator);
        var registration = new HostRegistration(HostExecutionMode.Local, requirements.Bindings, requirements.SchemaIds,
            requirements.Header.RequiredCapabilities, requirements.Resources);
        await Assert.That(HostPreflight.Check(requirements, registration, HostExecutionMode.Local).Any(d => d.Code == "BF204")).IsTrue();
        await Assert.That(HostPreflight.Check(requirements, registration with { Mode = HostExecutionMode.Durable }, HostExecutionMode.Durable)).IsEmpty();
        var downgraded = JsonNode.Parse(manifest)!;
        downgraded["header"]!["formatVersion"] = 1;
        downgraded["header"]!["roleSchemaVersion"] = 1;
        downgraded["header"]!["requiredCapabilities"] = new JsonArray();
        await Assert.That(() => RoleArtifacts.ReadCoordinator(downgraded.ToJsonString(), 1, emitting.Digest)).Throws<JsonException>();
        var coordinator = graph["roleContracts"]!.AsArray().Single() ?? throw new InvalidOperationException("Expected non-null value.");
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
            await Assert.That((int?)(workflow ?? throw new InvalidOperationException("Expected non-null value."))["key"]!["version"]).IsEqualTo(1);
            foreach (var node in workflow["nodes"]!.AsArray().Select(item => (item ?? throw new InvalidOperationException("Expected non-null value.")).AsObject()))
            {
                await ProcessNodeAsync(expected, workflow, node);
            }
        }

        await Assert.That(expected.Count).IsEqualTo(0);
        graph["roleContracts"] = new JsonArray();
        await Assert.That(ServiceCompiler.CompileJson(graph.ToJsonString()).IsSuccess).IsFalse();
        graph["formatVersion"] = 1;
        var plain = ServiceCompiler.CompileJson(graph.ToJsonString()).Service ?? throw new InvalidOperationException("Expected non-null value.");
        await Assert.That(plain.Digest).IsEqualTo("6b006622c562a9dd4b97d91329b3a789d0969813e173698743ada3c6ba84372f");
        string[] artifacts =
        [
            RoleArtifacts.Write(plain.Coordinator), RoleArtifacts.Write(plain.Dispatcher), RoleArtifacts.Write(plain.Worker),
            RoleArtifacts.Write(RoleArtifacts.Requirements(plain.Coordinator)), RoleArtifacts.Write(RoleArtifacts.Requirements(plain.Dispatcher)),
            RoleArtifacts.Write(RoleArtifacts.Requirements(plain.Worker)),
        ];
        var hashes = artifacts.Select(artifact => Convert.ToHexStringLower(SHA256.HashData(Encoding.UTF8.GetBytes(artifact))));
        await Assert.That(hashes.SequenceEqual([
            "72dfbffce331b5b714af3ad490c6e37c69219eef051c36d5e665a07d0e9958d5",
            "561d508c9e6866168918360dd94fe1d8b93d9660b85ec6d153e59958aef9f495",
            "7b7e1affe34c4bab26f8791b9ed84d4ce831e2b10ddbc8610b5b1ca390ef0ae6",
            "4982e05fffa9588596449c1695e4a76cda9a236fa8750ff06becfd528a6230a9",
            "f2ff963aa0f60d6d2bc06b145281496f2c91ecb703fb45a5962679f35c901d1b",
            "8b4d5b56e624c87456ccf31b2e98474415c2cf64a1d7194afe573f372b1d1ccb",
        ])).IsTrue();
        var original = RoleArtifacts.Write(plain.Coordinator);
        await Assert.That(RoleArtifacts.Write(RoleArtifacts.ReadCoordinator(original, 1, plain.Digest))).IsEqualTo(original);

        static async ValueTask ProcessNodeAsync(Dictionary<string, string> expected, JsonNode workflow, JsonObject node)
        {
            if ((string?)node["kind"] != "End")
            {
                await Assert.That(node.ContainsKey("emit")).IsFalse();
                return;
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
}
