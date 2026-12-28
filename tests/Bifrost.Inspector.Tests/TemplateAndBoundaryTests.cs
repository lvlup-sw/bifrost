using System.Text.Json;
using System.Xml.Linq;

namespace Bifrost.Inspector.Tests;

public sealed class TemplateAndBoundaryTests
{
    private static readonly string[] ForbiddenStorageDependencies =
    [
        "Npgsql",
        "Marten",
        "Wolverine",
        "WolverineFx",
        "Quartz",
        "Bifrost.Durable",
    ];

    [Test]
    public async Task InspectorAndAspirePackagesMaintainStrictStorageRoleSeparation()
    {
        var root = FindRepoRoot();
        var inspectorClosure = ReadClosure(Path.Combine(root, "src/Bifrost.Inspector/Bifrost.Inspector.csproj"));
        var aspireClosure = ReadClosure(Path.Combine(root, "src/Bifrost.Aspire/Bifrost.Aspire.csproj"));

        await Assert.That(inspectorClosure.Projects).IsEquivalentTo(["Bifrost", "Bifrost.Contracts"]);
        await Assert.That(inspectorClosure.Libraries).Contains("Microsoft.AspNetCore.App");
        await Assert.That(FindMatches(inspectorClosure, ForbiddenStorageDependencies)).IsEmpty();

        await Assert.That(aspireClosure.Projects).IsEquivalentTo(["Bifrost.Contracts"]);
        await Assert.That(aspireClosure.Libraries).Contains("Aspire.Hosting");
        await Assert.That(FindMatches(aspireClosure, ForbiddenStorageDependencies)).IsEmpty();
    }

    [Test]
    public async Task BifrostAspireTemplateContainsCompleteRunnableSolutionAndMetadata()
    {
        var root = FindRepoRoot();
        var templateRoot = Path.Combine(root, "templates/Bifrost.Templates/content/bifrost-aspire");
        var templateJsonPath = Path.Combine(templateRoot, ".template.config/template.json");

        await Assert.That(File.Exists(templateJsonPath)).IsTrue();
        using var doc = JsonDocument.Parse(await File.ReadAllTextAsync(templateJsonPath));
        await Assert.That(doc.RootElement.GetProperty("shortName").GetString()).IsEqualTo("bifrost-aspire");
        await Assert.That(doc.RootElement.GetProperty("identity").GetString()).IsEqualTo("LevelUp.Bifrost.Templates.Aspire");

        foreach (var relative in new[]
        {
            "BifrostStarter.slnx",
            "BifrostStarter.AppHost/BifrostStarter.AppHost.csproj",
            "BifrostStarter.AppHost/Program.cs",
            "BifrostStarter.Catalog/BifrostStarter.Catalog.csproj",
            "BifrostStarter.Catalog/OrderFulfillmentCatalog.cs",
            "BifrostStarter.Catalog/FulfillOrder.cs",
            "BifrostStarter.Api/BifrostStarter.Api.csproj",
            "BifrostStarter.Api/Program.cs",
            "BifrostStarter.Worker/BifrostStarter.Worker.csproj",
            "BifrostStarter.Worker/ValidateAndPriceHandler.cs",
            "BifrostStarter.Worker/Program.cs",
        })
        {
            await Assert.That(File.Exists(Path.Combine(templateRoot, relative))).IsTrue()
                .Because($"Expected starter template file '{relative}' to exist.");
        }

        var appHostProgram = await File.ReadAllTextAsync(Path.Combine(templateRoot, "BifrostStarter.AppHost/Program.cs"));
        await Assert.That(appHostProgram).Contains(".WithBifrostInspector()");
        await Assert.That(appHostProgram).Contains(".WithBifrostTelemetry()");
        await Assert.That(appHostProgram).Contains(".WithBifrostOperatorCommands()");

        var apiProgram = await File.ReadAllTextAsync(Path.Combine(templateRoot, "BifrostStarter.Api/Program.cs"));
        await Assert.That(apiProgram).Contains("MapBifrostInspector");
        await Assert.That(apiProgram).Contains("/demo/simulate-burst");
    }

    [Test]
    public async Task BifrostAspireServerTemplateContainsCompleteSolutionAndServerWiring()
    {
        var root = FindRepoRoot();
        var templateRoot = Path.Combine(root, "templates/Bifrost.Templates/content/bifrost-aspire-server");
        var templateJsonPath = Path.Combine(templateRoot, ".template.config/template.json");

        await Assert.That(File.Exists(templateJsonPath)).IsTrue();
        using var doc = JsonDocument.Parse(await File.ReadAllTextAsync(templateJsonPath));
        await Assert.That(doc.RootElement.GetProperty("shortName").GetString()).IsEqualTo("bifrost-aspire-server");
        await Assert.That(doc.RootElement.GetProperty("identity").GetString()).IsEqualTo("LevelUp.Bifrost.Templates.AspireServer");

        foreach (var relative in new[]
        {
            "BifrostServerStarter.slnx",
            "Directory.Build.props",
            "Directory.Packages.props",
            "BifrostServerStarter.AppHost/BifrostServerStarter.AppHost.csproj",
            "BifrostServerStarter.AppHost/Program.cs",
            "BifrostServerStarter.Catalog/BifrostServerStarter.Catalog.csproj",
            "BifrostServerStarter.Catalog/ServerOrderCatalog.cs",
            "BifrostServerStarter.Server/BifrostServerStarter.Server.csproj",
            "BifrostServerStarter.Server/Program.cs",
            "BifrostServerStarter.Handler/BifrostServerStarter.Handler.csproj",
            "BifrostServerStarter.Handler/Program.cs",
        })
        {
            await Assert.That(File.Exists(Path.Combine(templateRoot, relative))).IsTrue()
                .Because($"Expected server starter template file '{relative}' to exist.");
        }

        var appHostProgram = await File.ReadAllTextAsync(Path.Combine(templateRoot, "BifrostServerStarter.AppHost/Program.cs"));
        await Assert.That(appHostProgram).Contains(".AddBifrostServer(\"bifrost-server\", postgres, \"../BifrostServerStarter.Server/");
        await Assert.That(appHostProgram).Contains(".WithBifrostServer(");

        var serverProgram = await File.ReadAllTextAsync(Path.Combine(templateRoot, "BifrostServerStarter.Server/Program.cs"));
        await Assert.That(serverProgram).Contains("AddBifrostServer");
        await Assert.That(serverProgram).Contains("MapBifrostServer");
        await Assert.That(serverProgram).Contains("MapBifrostInspector");

        var handlerProgram = await File.ReadAllTextAsync(Path.Combine(templateRoot, "BifrostServerStarter.Handler/Program.cs"));
        await Assert.That(handlerProgram).Contains("AddBifrostHandlerSdk");
        await Assert.That(handlerProgram).Contains("MapBifrostHandlerSdk");
    }

    private static string[] FindMatches((HashSet<string> Projects, HashSet<string> Libraries) closure, string[] prefixes) =>
        [.. closure.Projects.Concat(closure.Libraries).Where(name =>
            prefixes.Any(prefix =>
                name.Equals(prefix, StringComparison.OrdinalIgnoreCase)
                || name.StartsWith(prefix + ".", StringComparison.OrdinalIgnoreCase)))];

    private static (HashSet<string> Projects, HashSet<string> Libraries) ReadClosure(string entryPath)
    {
        var projects = new HashSet<string>(StringComparer.Ordinal);
        var libraries = new HashSet<string>(StringComparer.Ordinal);
        var pending = new Queue<string>();
        pending.Enqueue(Path.GetFullPath(entryPath));

        while (pending.TryDequeue(out var current))
        {
            var xml = XDocument.Load(current);
            foreach (var projRef in xml.Descendants("ProjectReference"))
            {
                if (projRef.Attribute("PrivateAssets")?.Value is "all")
                {
                    continue;
                }

                string include = (projRef.Attribute("Include") ?? throw new InvalidOperationException("Expected non-null value.")).Value.Replace('\\', Path.DirectorySeparatorChar);
                string absolute = Path.GetFullPath(include, Path.GetDirectoryName(current) ?? throw new InvalidOperationException("Expected non-null value."));
                if (!projects.Add(Path.GetFileNameWithoutExtension(absolute)))
                {
                    continue;
                }

                pending.Enqueue(absolute);
            }

            foreach (var libRef in xml.Descendants().Where(e => e.Name.LocalName is "PackageReference" or "FrameworkReference"))
            {
                if (!(libRef.Attribute("PrivateAssets")?.Value is not "all" && libRef.Attribute("Include") is { } attr))
                {
                    continue;
                }

                libraries.Add(attr.Value);
            }
        }

        return (projects, libraries);
    }

    private static string FindRepoRoot()
    {
        var dir = AppContext.BaseDirectory;
        while (dir is not null)
        {
            if (File.Exists(Path.Combine(dir, "bifrost.slnx")))
            {
                return dir;
            }

            dir = Directory.GetParent(dir)?.FullName;
        }

        throw new InvalidOperationException("Could not locate bifrost.slnx from " + AppContext.BaseDirectory);
    }
}
