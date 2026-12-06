using Strategos.Builders;
using Strategos.Services.Compilation;

namespace Strategos.Services.Tests;

/// <summary>Runtime configuration may determine identities and the number of workflows after the consumer is built.</summary>
public sealed class DynamicCatalogMigrationTests
{
    [Test]
    [Arguments("north")]
    [Arguments("west,east,south")]
    public async Task RuntimeCatalogRecordsMatchProgrammaticBuilder(string partitions)
    {
        var names = partitions.Split(',');
        var schema = new Schema<int>("count.v1");
        var fluent = Service.Create("partitioned");
        var workflows = new List<WorkflowDefinition>();
        foreach (var name in names)
        {
            fluent.Workflow(name, 1, schema)
                .Step("count", "partition.increment", Increment, "done")
                .End("done");
            workflows.Add(new WorkflowDefinition(
                Key: new(name, 1),
                StateSchema: schema.Id,
                Entry: "count",
                Nodes:
                [
                    new("count", NodeKind.Step, [new(EdgeKind.Next, "next", "done")],
                        Function: new("partition.increment", [schema.Id], schema.Id)),
                    new("done", NodeKind.End, []),
                ]));
        }

        var records = new ServiceDefinition(
            ServiceKey: "partitioned", FormatVersion: 1, Pools: [], Jobs: [],
            Workflows: [.. workflows], Schedules: [], RequiredCapabilities: [], RoleContracts: [], Imports: []);
        var compiled = ServiceCompiler.Compile(records).Service!;
        var oracle = ServiceCompiler.Compile(fluent.Build()).Service!;
        await Assert.That(compiled.Graph.Workflows.Select(w => w.Key.Name)).IsEquivalentTo(names);
        await Assert.That(compiled.PortableJson).IsEqualTo(oracle.PortableJson);
        await Assert.That(compiled.Digest).IsEqualTo(oracle.Digest);
        await Assert.That(Artifacts(compiled)).IsEquivalentTo(Artifacts(oracle));
    }

    private static int Increment(int count) => count + 1;

    private static string[] Artifacts(CompiledService service) =>
    [
        RoleArtifacts.Write(service.Coordinator), RoleArtifacts.Write(RoleArtifacts.Requirements(service.Coordinator)),
        RoleArtifacts.Write(service.Dispatcher), RoleArtifacts.Write(RoleArtifacts.Requirements(service.Dispatcher)),
        RoleArtifacts.Write(service.Worker), RoleArtifacts.Write(RoleArtifacts.Requirements(service.Worker)),
        .. Enum.GetValues<ServiceRole>().Select(role => RoleArtifacts.Write(service.JobsFor(role))),
    ];
}
