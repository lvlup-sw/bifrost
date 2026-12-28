// Copyright (c) Levelup Software. All rights reserved.
// Licensed under the Business Source License 1.1. See LICENSE in the repository root.
using System.IO.Compression;
using System.Security.Cryptography;
using System.Text.Json;
using System.Xml.Linq;

namespace Bifrost.PackageConsumers;

internal static class Program
{
    private static readonly string[] Roles = ["Bifrost", "Bifrost.Client", "Bifrost.Durable", "Bifrost.Agents", "Bifrost.Knowledge", "Bifrost.Mcp", "Bifrost.Testing", "Bifrost.Quartz", "Bifrost.AspNetCore"];
    private static readonly Dictionary<string, string[]> PilotReferences = new(StringComparer.Ordinal)
    {
        ["OrderExport"] = ["LevelUp.Bifrost", "LevelUp.Bifrost.Durable"],
        ["Bifrost.PrAssurance"] = ["LevelUp.Bifrost", "LevelUp.Bifrost.Durable", "LevelUp.Bifrost.Durable.Wolverine", "LevelUp.Bifrost.Knowledge"],
    };
    private static readonly string[] Forbidden =
    [
        "Npgsql", "Marten", "Wolverine", "Quartz", "LevelUp.Bifrost.Durable",
        "LevelUp.Bifrost.Knowledge", "LevelUp.Bifrost.Mcp", "ModelContextProtocol",
    ];

    private static int Main(string[] args)
    {
        if (args is ["historical-release", var schema, var originalSource, var operation, .. var switches])
        {
            try
            {
                HistoricalReleaseCommand.Execute(schema, originalSource, operation, switches);
                return 0;
            }
            catch (Exception e) when (e is IOException or InvalidDataException or UnauthorizedAccessException or JsonException
                or InvalidOperationException or ArgumentException or KeyNotFoundException or System.Xml.XmlException or FormatException)
            {
                Console.Error.WriteLine(e.Message);
                return 1;
            }
        }

        if (args is ["historical-handoff", var mode, var capture, var directory])
        {
            try
            {
                return ProcessHistoricalReleaseTransport(mode, capture, directory);
            }
            catch (Exception e) when (e is IOException or InvalidDataException or UnauthorizedAccessException or JsonException
                or InvalidOperationException or ArgumentException or KeyNotFoundException or System.Xml.XmlException or FormatException)
            {
                Console.Error.WriteLine(e.Message);
                return 1;
            }
        }

        if (args is ["historical-aot", var stableOriginal, var stableDirectory, var stableVersion, var runtimeId, var stableDependencies])
        {
            try
            {
                HistoricalAot.Verify(stableOriginal, stableDirectory, stableVersion, runtimeId, stableDependencies);
                return 0;
            }
            catch (Exception error) when (error is IOException or UnauthorizedAccessException or InvalidDataException or ArgumentException
                or KeyNotFoundException or InvalidOperationException or System.Xml.XmlException or System.Text.Json.JsonException)
            {
                Console.Error.WriteLine(error.Message);
                return 1;
            }
        }

        if (args is ["revision2-verify", var sourceTree, var archivesDirectory, var probeDirectory, var dependenciesDirectory, .. var options])
        {
            try
            {
                RevisionTwoConsumers.Verify(sourceTree, archivesDirectory, probeDirectory, dependenciesDirectory, options);
                return 0;
            }
            catch (Exception error) when (error is IOException or UnauthorizedAccessException or InvalidDataException or ArgumentException
                or InvalidOperationException or JsonException or System.ComponentModel.Win32Exception)
            {
                Console.Error.WriteLine(error.Message);
                return 1;
            }
        }

        if (args is ["revision2-pack", var original, var feed, var version, var dependencySourcePath, var index])
        {
            try
            {
                RevisionTwoFeed.Pack(original, feed, version, dependencySourcePath, index);
                return 0;
            }
            catch (Exception error) when (error is IOException or UnauthorizedAccessException or InvalidDataException or ArgumentException
                or InvalidOperationException or JsonException or System.ComponentModel.Win32Exception)
            {
                Console.Error.WriteLine(error.Message);
                return 1;
            }
        }

        if (args is ["revision2-roles", var componentRepository])
        {
            try
            {
                Console.WriteLine(RevisionTwoRoles.Inspect(componentRepository));
                return 0;
            }
            catch (Exception error) when (error is IOException or InvalidDataException or KeyNotFoundException
                or ArgumentException or InvalidOperationException or JsonException)
            {
                Console.Error.WriteLine(error.Message);
                return 1;
            }
        }

        if (args is not [("prepare" or "check") and var action, var archives, var probe, var repository, var pilotCommit])
        {
            Console.Error.WriteLine("Usage: revision2-roles RESTORED_ORIGINAL_REPOSITORY | prepare|check ARCHIVE_DIRECTORY PROBE_DIRECTORY REPOSITORY PILOT_COMMIT");
            return 2;
        }

        var packages = ReadPackages(archives);
        if (action == "check")
        {
            return ResolveCheck(probe, pilotCommit, packages);
        }

        var versions = XDocument.Load(Path.Combine(repository, "Directory.Packages.props"));
        string Version(string id) => (string)versions.Descendants("PackageVersion").Single(e => (string?)e.Attribute("Include") == id).Attribute("Version")!;
        const string container = "Microsoft.Extensions.DependencyInjection";
        foreach (var role in Roles)
        {
            var folder = Directory.CreateDirectory(Path.Combine(probe, role)).FullName;
            var package = "LevelUp." + role;
            string[] sources = role switch
            {
                "Bifrost" => ["bifrost-native-smoke/Program.cs"],
                "Bifrost.Client" => ["bifrost-client-smoke/Program.cs"],
                "Bifrost.Durable" => ["bifrost-durable-admission-smoke/Program.cs"],
                "Bifrost.Agents" => ["Bifrost.Agents.Tests/Workers/InferenceWorkerTests.cs"],
                "Bifrost.Knowledge" => ["Bifrost.Ontology.Tests/Knowledge/ScopedKnowledgeTests.cs"],
                "Bifrost.Mcp" => ["Bifrost.Ontology.MCP.Hosting.Tests/TestOntologyGraphFactory.cs",
                    "Bifrost.Ontology.MCP.Hosting.Tests/AddOntologyToolsTests.cs", "Bifrost.Agents.Mcp.Tests/ScopedMcpToolSourceTests.cs"],
                "Bifrost.Testing" => ["Bifrost.Testing.Tests/ExecutionHarnessTests.cs"],
                "Bifrost.Quartz" => ["Bifrost.Quartz.Tests/QuartzWakeTests.cs", "Bifrost.Quartz.Tests/QuartzWakeOptionsCopy.cs"],
                "Bifrost.AspNetCore" => ["Bifrost.Transport.Tests/LocalPoolHealthTests.cs",
                    "Shared/AsyncResourceStack.cs", "Shared/AsyncResourceStack.WebApp.cs"],
                _ => throw new InvalidDataException($"Unknown package role {role}."),
            };
            foreach (var source in sources)
            {
                File.Copy(Path.Combine(repository, "tests", source), Path.Combine(folder, Path.GetFileName(source)));
            }

            if (role == "Bifrost.Quartz")
            {
                CopyQuartzDependencies(repository, folder);
            }

            bool runTests = role is "Bifrost.Agents" or "Bifrost.Knowledge" or "Bifrost.Mcp" or "Bifrost.Testing" or "Bifrost.Quartz" or "Bifrost.AspNetCore";
            var project = new XElement("Project", new XAttribute("Sdk", "Microsoft.NET.Sdk"),
                new XElement("PropertyGroup", new XElement("TargetFramework", "net10.0"), new XElement("OutputType", "Exe"),
                    new XElement("BifrostServiceRole", "Worker"), new XElement("TreatWarningsAsErrors", true),
                    runTests ? new XElement("IsTestProject", true) : null,
                    runTests ? new XElement("ImplicitUsings", "enable") : null,
                    runTests ? new XElement("Nullable", "enable") : null),
                new XElement("ItemGroup", Reference(package, packages[package].Version),
                    role != "Bifrost.Client" ? Reference(container, Version(container)) : null,
                    runTests ? Reference("TUnit", Version("TUnit")) : null,
                    role == "Bifrost.Quartz" ? Reference("Microsoft.Extensions.Hosting", Version("Microsoft.Extensions.Hosting")) : null,
                    role == "Bifrost.Quartz" ? Reference("Microsoft.Extensions.TimeProvider.Testing", Version("Microsoft.Extensions.TimeProvider.Testing")) : null,
                    role == "Bifrost.Knowledge" ? Reference("NSubstitute", Version("NSubstitute")) : null,
                    role == "Bifrost.Knowledge" ? new XElement("Using", new XAttribute("Include", "NSubstitute")) : null,
                    new XElement("CompilerVisibleProperty", new XAttribute("Include", "BifrostServiceRole"))));
            project.Save(Path.Combine(folder, "Consumer.csproj"));
        }

        if (pilotCommit.Length > 0)
        {
            foreach (var package in PilotReferences.Values.SelectMany(references => references).Append("LevelUp.Bifrost.Contracts").Distinct())
            {
                Require(packages[package].Commit == pilotCommit, $"{package} has the wrong pilot commit.");
            }

            foreach (var pilot in PilotReferences.Keys)
            {
                PreparePilot(pilot);
            }
        }

        var dependencySource = Environment.GetEnvironmentVariable("BIFROST_ROLE_DEPENDENCY_SOURCE") ?? "https://api.nuget.org/v3/index.json";
        new XElement("configuration",
            new XElement("packageSources", new XElement("clear"), Source("candidate", archives), Source("dependency", dependencySource)),
            new XElement("packageSourceMapping", new XElement("packageSource", new XAttribute("key", "candidate"), packages.Keys.Select(Pattern)),
                new XElement("packageSource", new XAttribute("key", "dependency"), Pattern("*")))).Save(Path.Combine(probe, "NuGet.Config"));
        return 0;

        static void CopyQuartzDependencies(string repository, string folder)
        {
            File.Copy(Path.Combine(repository, "src/Shared/Postgres/BifrostNpgsqlDataSourceDefaults.cs"),
                Path.Combine(folder, "BifrostNpgsqlDataSourceDefaults.cs"));
            File.Copy(Path.Combine(repository, "eng/Bifrost.Analyzers/Markers/ConventionMarkers.cs"),
                Path.Combine(folder, "ConventionMarkers.cs"));
        }

        void PreparePilot(string pilot)
        {
            var path = Directory.EnumerateFiles(Path.Combine(probe, "samples", pilot), "*.csproj").Single();
            var project = XElement.Load(path);
            project.Add(new XElement("PropertyGroup", new XElement("TargetFramework", "net10.0"), new XElement("ImplicitUsings", "enable"),
                new XElement("Nullable", "enable"), new XElement("TreatWarningsAsErrors", true)));
            project.Elements("ItemGroup").Elements("ProjectReference").Remove();
            foreach (var reference in project.Elements("ItemGroup").Elements("PackageReference").Where(e => (string?)e.Attribute("Include") == "Microsoft.Extensions.Hosting"))
            {
                reference.SetAttributeValue("Version", "[" + Version("Microsoft.Extensions.Hosting") + "]");
            }

            project.Add(new XElement("ItemGroup", PilotReferences[pilot].Select(p => Reference(p, packages[p].Version))));
            project.Save(path);
        }

        static int ResolveCheck(string probe, string pilotCommit, Dictionary<string, Package> packages)
        {
            foreach (var role in Roles)
            {
                Check(role, Path.Combine(probe, role), packages, pilot: false);
            }

            if (pilotCommit.Length == 0)
            {
                return 0;
            }

            foreach (var pilot in PilotReferences.Keys)
            {
                Check(pilot, Path.Combine(probe, "samples", pilot), packages, pilot: true);
            }

            return 0;
        }

        static int ProcessHistoricalReleaseTransport(string mode, string capture, string directory)
        {
            if (mode == "acquire") HistoricalReleaseTransport.Acquire(capture, directory);
            else HistoricalHandoff.Run(mode, capture, directory);
            return 0;
        }
    }

    private static XElement Reference(string name, string version) => new("PackageReference", new XAttribute("Include", name), new XAttribute("Version", "[" + version + "]"));

    private static XElement Source(string name, string value) => new("add", new XAttribute("key", name), new XAttribute("value", value));

    private static XElement Pattern(string pattern) => new("package", new XAttribute("pattern", pattern));

    private static Dictionary<string, Package> ReadPackages(string archives)
    {
        var packages = new Dictionary<string, Package>(StringComparer.OrdinalIgnoreCase);
        foreach (var path in Directory.EnumerateFiles(archives, "*.nupkg").Order(StringComparer.Ordinal))
        {
            using var zip = ZipFile.OpenRead(path);
            using var spec = zip.Entries.Single(e => e.FullName.EndsWith(".nuspec", StringComparison.Ordinal) && e.FullName == e.Name).Open();
            var root = XElement.Load(spec);
            var ns = root.Name.Namespace;
            var meta = root.Element(ns + "metadata")!;
            packages.Add((string)meta.Element(ns + "id")!, new Package((string)meta.Element(ns + "version")!, (string?)meta.Element(ns + "repository")?.Attribute("commit"), path));
        }

        return packages;
    }

    private static void Check(string role, string directory, Dictionary<string, Package> packages, bool pilot)
    {
        using var doc = JsonDocument.Parse(File.ReadAllBytes(Path.Combine(directory, "obj", "project.assets.json")));
        var closure = new HashSet<string>(StringComparer.OrdinalIgnoreCase);
        foreach (var library in doc.RootElement.GetProperty("libraries").EnumerateObject())
        {
            var identity = library.Name.Split('/', 2);
            Require(library.Value.GetProperty("type").GetString() == "package", $"{role} depends on an unpackaged project: {library.Name}");
            closure.Add(identity[0]);
            if (!packages.TryGetValue(identity[0], out var candidate))
            {
                continue;
            }

            Require(identity[1] == candidate.Version, $"{role} restored a different version of {identity[0]}.");
            VerifyRestoredArchive(doc.RootElement.GetProperty("packageFolders"), library.Value.GetProperty("path").GetString()!,
                library.Name, candidate.Path);
        }

        Require(!closure.Any(p => p.StartsWith("LevelUp.Strategos", StringComparison.OrdinalIgnoreCase)), $"{role} restored a retired package.");

        if (!pilot)
        {
            Require(closure.Contains("LevelUp." + role), $"{role} omitted its own package.");
        }

        if (pilot)
        {
            Require(closure.IsSupersetOf(PilotReferences[role].Append("LevelUp.Bifrost.Contracts")), $"{role} omitted required packages.");
        }
        else if (role is "Bifrost.Testing" or "Bifrost.Quartz" or "Bifrost.AspNetCore")
        {
            CheckIntegrationPackages(role, doc, closure);
        }
        else if (role == "Bifrost.Durable")
        {
            var frameworks = doc.RootElement.GetProperty("targets").EnumerateObject().SelectMany(t => t.Value.EnumerateObject())
                .Where(t => t.Value.TryGetProperty("frameworkReferences", out _)).SelectMany(t => t.Value.GetProperty("frameworkReferences").EnumerateArray());
            Require(!closure.Contains("LevelUp.Bifrost.AspNetCore") && frameworks.All(f => f.GetString() != "Microsoft.AspNetCore.App"), "Worker-only package depends on ASP.NET Core.");
            Require(!closure.Any(p => p.StartsWith("Marten", StringComparison.OrdinalIgnoreCase) || p.StartsWith("Wolverine", StringComparison.OrdinalIgnoreCase)),
                "Bifrost.Durable unexpectedly depends on Marten or Wolverine.");
        }
        else if (role is "Bifrost.Knowledge" or "Bifrost.Mcp")
        {
            Require(!closure.Any(p => p.StartsWith("Npgsql", StringComparison.OrdinalIgnoreCase) ||
                p.StartsWith("Wolverine", StringComparison.OrdinalIgnoreCase) || p == "LevelUp.Bifrost.Durable"),
                $"{role} unexpectedly requires a persistence or execution provider.");
            if (role == "Bifrost.Knowledge")
            {
                CheckKnowledgeTransport(closure);
            }
        }
        else
        {
            Require(closure.All(IsAllowedDependency), $"{role} restores an unrelated role.");
            if (role == "Bifrost.Client")
            {
                Require(closure.SetEquals(["LevelUp.Bifrost.Client", "LevelUp.Bifrost.Contracts"]), "Client package closure changed.");
            }
        }

        Console.WriteLine($"{role}: {closure.Count} verified package identities");

        static bool IsAllowedDependency(string package)
        {
            foreach (var prefix in Forbidden)
            {
                if (package.StartsWith(prefix, StringComparison.OrdinalIgnoreCase))
                {
                    return false;
                }
            }

            return true;
        }

        static void CheckIntegrationPackages(string role, JsonDocument doc, HashSet<string> closure)
        {
            string[] common = ["LevelUp.Bifrost", "LevelUp.Bifrost.Contracts"];
            var expected = common.Append("LevelUp." + role).ToHashSet(StringComparer.OrdinalIgnoreCase);
            if (role == "Bifrost.Quartz")
            {
                expected.UnionWith(["LevelUp.Bifrost.Durable", "LevelUp.Bifrost.Schema"]);
                Require(closure.Contains("Quartz") && closure.Contains("Npgsql"), "Quartz is missing its persistent scheduler.");
            }
            else
            {
                Require(closure.All(IsAllowedDependency), $"{role} restores an unrelated provider.");
            }

            Require(expected.SetEquals(closure.Where(p => p.StartsWith("LevelUp.", StringComparison.OrdinalIgnoreCase))), $"{role} restored an unexpected first-party package set.");
            var aspNet = doc.RootElement.GetProperty("targets").EnumerateObject().SelectMany(t => t.Value.EnumerateObject())
                .Any(t => t.Value.TryGetProperty("frameworkReferences", out var references) && references.EnumerateArray().Any(f => f.GetString() == "Microsoft.AspNetCore.App"));
            Require(aspNet == (role == "Bifrost.AspNetCore"), $"{role} restored the wrong ASP.NET Core framework closure.");
        }

        static void CheckKnowledgeTransport(HashSet<string> closure)
        {
            Require(!closure.Any(p => p.StartsWith("ModelContextProtocol", StringComparison.OrdinalIgnoreCase)),
                "Knowledge-only queries unexpectedly require an MCP transport.");
        }
    }

    internal static void VerifyRestoredArchive(JsonElement packageFolders, string libraryPath, string identity, string originalPath)
    {
        var parts = libraryPath.Split('/');
        Require(parts.Length == 2 && string.Equals(libraryPath, identity, StringComparison.OrdinalIgnoreCase)
            && parts.All(part => part.Length > 0 && part is not ("." or "..") && !part.Contains('\\')), "Unexpected package path in project.assets.json.");
        var folder = packageFolders.EnumerateObject().Select(root => Path.Combine(root.Name, libraryPath)).FirstOrDefault(Directory.Exists)
            ?? throw new InvalidDataException($"No package folder contains {identity}.");
        var archive = Path.Combine(folder, identity.Replace('/', '.').ToLowerInvariant() + ".nupkg");
        using var original = File.OpenRead(originalPath);
        using var restored = File.OpenRead(archive);
        Require(SHA256.HashData(original).AsSpan().SequenceEqual(SHA256.HashData(restored)), $"NuGet restored different bytes for {identity}.");
    }

    private static void Require(bool condition, string message)
    {
        if (!condition)
        {
            throw new InvalidDataException(message);
        }
    }

    private sealed record Package(string Version, string? Commit, string Path);
}
