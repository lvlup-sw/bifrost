using System.Xml.Linq;

namespace Bifrost.Architecture.Tests;

/// <summary>Checks transitive source dependencies of independently usable service roles.</summary>
public sealed class ServiceRoleDependencyTests
{
    private const string WireProject = "src/Bifrost.Contracts/Bifrost.Contracts.csproj";
    private static readonly string[] StorageDependencies = ["Npgsql", "Marten", "Wolverine", "Quartz", "Bifrost.Durable"];

    [Test]
    public async Task WireAndHttpClientHaveNoProductDependenciesExceptPortableContracts()
    {
        var wire = ReadClosure(WireProject);
        var client = ReadClosure("src/Bifrost.Client/Bifrost.Client.csproj");
        await Assert.That(wire.Projects).IsEquivalentTo(["Bifrost.Platform.Contracts"]);
        await Assert.That(wire.Libraries).IsEmpty();
        await Assert.That(client.Projects).IsEquivalentTo(["Bifrost.Contracts", "Bifrost.Platform.Contracts"]);
        await Assert.That(client.Libraries).IsEmpty();
    }

    [Test]
    public async Task PublicHttpAndAgentRolesDoNotSelectWorkerStorageOrToolBackends()
    {
        var server = ReadClosure("src/Bifrost.AspNetCore/Bifrost.AspNetCore.csproj");
        var agents = ReadClosure("src/Bifrost.Agents/Bifrost.Agents.csproj");
        var agentFramework = ReadClosure("src/Bifrost.Agents.AgentFramework/Bifrost.Agents.AgentFramework.csproj");
        var ontology = ReadClosure("src/Bifrost.Ontology/Bifrost.Ontology.csproj");
        await Assert.That(FindDependencies(server, StorageDependencies)).IsEmpty();
        await Assert.That(FindDependencies(agents, [.. StorageDependencies, "Bifrost.Ontology", "ModelContextProtocol", "Bifrost.Agents.Mcp", "Microsoft.Agents.AI", "Bifrost.Agents.AgentFramework"]))
            .IsEmpty();
        await Assert.That(FindDependencies(agentFramework, [.. StorageDependencies, "Bifrost.Ontology", "ModelContextProtocol", "Bifrost.Agents.Mcp"]))
            .IsEmpty();
        await Assert.That(FindDependencies(ontology, [.. StorageDependencies, "Microsoft.Agents.AI", "Bifrost.Agents"]))
            .IsEmpty();
        await Assert.That(server.Libraries).Contains("Microsoft.AspNetCore.App");

        var durable = ReadClosure("src/Bifrost.Durable/Bifrost.Durable.csproj");
        await Assert.That(FindDependencies(durable, ["Marten", "Wolverine", "WolverineFx", "JasperFx", "Quartz", "Microsoft.AspNetCore"]))
            .IsEmpty();
    }

    private static string[] FindDependencies(Dependencies dependencies, string[] prefixes) =>
        [.. dependencies.Projects.Concat(dependencies.Libraries).Where(name =>
            prefixes.Any(prefix => name.Equals(prefix, StringComparison.OrdinalIgnoreCase) ||
                name.StartsWith(prefix + ".", StringComparison.OrdinalIgnoreCase)))];

    private static Dependencies ReadClosure(string entry)
    {
        var projects = new HashSet<string>(StringComparer.Ordinal);
        var libraries = new HashSet<string>(StringComparer.Ordinal);
        var pending = new Queue<string>();
        pending.Enqueue(RepoTree.RequireFile(entry));
        while (pending.TryDequeue(out var path))
        {
            var project = XDocument.Load(path);
            foreach (var reference in project.Descendants("ProjectReference"))
            {
                string include = reference.Attribute("Include")!.Value.Replace('\\', Path.DirectorySeparatorChar);
                var absolute = Path.GetFullPath(include, Path.GetDirectoryName(path)!);
                if (!projects.Add(Path.GetFileNameWithoutExtension(absolute)))
                {
                    continue;
                }

                pending.Enqueue(absolute);
            }

            foreach (var reference in project.Descendants().Where(element =>
                element.Name.LocalName is "PackageReference" or "FrameworkReference"))
            {
                bool isPrivateAll = string.Equals(reference.Attribute("PrivateAssets")?.Value, "all", StringComparison.OrdinalIgnoreCase)
                    || string.Equals(reference.Element(reference.Name.Namespace + "PrivateAssets")?.Value, "all", StringComparison.OrdinalIgnoreCase);
                if (isPrivateAll || reference.Attribute("Include") is not { } name)
                {
                    continue;
                }

                libraries.Add(name.Value);
            }
        }

        return new(projects, libraries);
    }

    private sealed record Dependencies(HashSet<string> Projects, HashSet<string> Libraries);
}
