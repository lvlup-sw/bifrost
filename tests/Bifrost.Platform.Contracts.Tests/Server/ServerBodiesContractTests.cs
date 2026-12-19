using System.Text.Json;
using Bifrost.Contracts.Generated;

namespace Bifrost.Contracts.Tests.Server;

[NotInParallel("tsp-compile")]
public sealed class ServerBodiesContractTests
{
    private static readonly IReadOnlyDictionary<string, Type> Bodies = typeof(WorkflowStartRequestV1).Assembly
        .GetTypes()
        .Where(type => type.Namespace == "Bifrost.Contracts.Generated")
        .ToDictionary(type => type.Name);

    /// <summary>Each fixture gives the same JSON again after it goes through the generated type.</summary>
    [Test]
    public async Task EveryFixtureRoundTripsThroughItsGeneratedType()
    {
        using var document = await ReadFixturesAsync();
        foreach (var property in document.RootElement.EnumerateObject())
        {
            await Assert.That(Bodies.ContainsKey(property.Name)).IsTrue().Because($"{property.Name} must be a generated type.");
            var value = property.Value.Deserialize(Bodies[property.Name], ContractsJson.Options);
            var copy = JsonSerializer.SerializeToElement(value, Bodies[property.Name], ContractsJson.Options);
            await Assert.That(JsonElement.DeepEquals(property.Value, copy)).IsTrue().Because($"{property.Name} changed on the round trip.");
        }
    }

    /// <summary>A fixture with a member that the type does not know is not equal to its round trip.</summary>
    [Test]
    public async Task BrokenControl_AFixtureWithAnUnknownMemberDoesNotRoundTrip()
    {
        using var document = JsonDocument.Parse("{\"decisionId\":\"0b7e6a52-5d5e-4c27-8d3e-2a9d6b1f7c44\",\"outcome\":\"Approved\",\"actor\":\"someone\"}");
        var value = document.RootElement.Deserialize<ApprovalDecisionRequestV1>(ContractsJson.Options);
        var copy = JsonSerializer.SerializeToElement(value, ContractsJson.Options);
        await Assert.That(JsonElement.DeepEquals(document.RootElement, copy)).IsFalse();
    }

    /// <summary>The JSON Schema and the Zod module give the same answer for each fixture and each broken copy of it.</summary>
    [Test]
    public async Task SchemaAndZodAgreeOnEveryFixtureAndBrokenCopy()
    {
        var root = RepoLayout.ContractsProjectDir;
        var build = await Cli.RunAsync("npm", "run build:package", root);
        await Assert.That(build.ExitCode).IsEqualTo(0).Because(build.Output);
        var verify = await Cli.RunAsync("node", "scripts/check-server-bodies.mjs", root);
        await Assert.That(verify.ExitCode).IsEqualTo(0).Because(verify.Output);
    }

    private static async Task<JsonDocument> ReadFixturesAsync() =>
        JsonDocument.Parse(await File.ReadAllTextAsync(
            Path.Combine(RepoLayout.ContractsProjectDir, "fixtures", "server-bodies-v1", "cases.json")));
}
