// Copyright (c) Levelup Software. All rights reserved.
// Licensed under the Business Source License 1.1. See LICENSE in the repository root.

using System.IO.Compression;
using System.Security.Cryptography;
using System.Text.Json;
using System.Text.Json.Nodes;
using System.Xml.Linq;

namespace Bifrost.PackageConsumers;

internal static class RevisionTwoConsumers
{
    private const string Prefix = "LevelUp.Bifrost";
    private sealed record Probe(string Name, string[] Roles, string Type, string[] Forbidden);
    private static readonly Probe[] Probes =
    [
        new("root", [""], "Bifrost.Compiler.ServiceCompiler", ["Npgsql", "Marten", "Wolverine", "Quartz", "ModelContextProtocol"]),
        new("client", [".Client"], "Bifrost.Client.BifrostClient", ["Npgsql", "Marten", "Wolverine", "Quartz"]),
        new("http", [".AspNetCore"], "Bifrost.AspNetCore.RemoteJobHttpRegistration", ["Npgsql", "Marten", "Wolverine", "Quartz"]),
        new("worker", [".Durable"], "Bifrost.Durable.Supervisor.AttemptSupervisor", ["Quartz"]),
        new("quartz", [".Quartz"], "Bifrost.Adapters.Quartz.WorkflowQuartzOptions", []),
        new("agents", [".Agents"], "Bifrost.Agents.AgentAuthority", ["Npgsql", "Marten", "Wolverine", "Quartz", Prefix + ".Knowledge"]),
        new("agents-knowledge", [".Agents", ".Knowledge"], "Bifrost.Agents.AgentAuthority", ["Marten", "Wolverine", "Quartz"]),
    ];

    internal static void Verify(string source, string archives, string probeRoot, string dependencyFeed, string[] options)
    {
        string? rid = null;
        bool runSamples = false;
        for (var i = 0; i < options.Length; i++)
        {
            switch (options[i])
            {
                case "--sample-runtime": runSamples = true; break;
                case "--aot-rid" when i + 1 < options.Length: rid = options[++i]; break;
                default: throw new InvalidDataException("Expected --sample-runtime or --aot-rid RID.");
            }
        }

        var root = Path.GetFullPath(source);
        var feed = Path.GetFullPath(archives);
        var work = Path.GetFullPath(probeRoot);
        if (Directory.Exists(work) || File.Exists(work))
        {
            throw new InvalidDataException("Use a new consumer directory.");
        }

        var candidate = VerifyManifest(root, feed);
        string revision = (string)candidate["commit"]!;
        var rows = candidate["artifacts"]!.AsObject();
        var catalog = Read(Path.Combine(root, "packages/runtime-components.json"));
        string runtime = (string)candidate["runtimeVersion"]!, wire = (string)candidate["contractsVersion"]!, wireId = (string)catalog["contracts"]!["id"]!;
        var versions = catalog["runtime"]!.AsObject().ToDictionary(p => p.Key, _ => runtime, StringComparer.OrdinalIgnoreCase);
        versions.Add(wireId, wire);
        var expectedNames = new HashSet<string>(StringComparer.Ordinal) { $"lvlup-sw-bifrost-contracts-{wire}.tgz" };
        foreach (var (id, version) in versions)
        {
            foreach (var kind in new[] { "nupkg", "snupkg" })
            {
                var name = $"{id}.{version}.{kind}";
                expectedNames.Add(name);
                using var archive = ZipFile.OpenRead(Path.Combine(feed, name));
                RevisionTwoFeed.InspectIdentity(archive, id, version, revision);
                RevisionTwoFeed.VerifyEntries(archive);
            }
        }

        Require(expectedNames.SetEquals(rows.Select(p => p.Key)), "Unexpected archive in revision-two feed.");
        Directory.CreateDirectory(work);
        var config = Path.Combine(work, "NuGet.Config");
        new XElement("configuration", new XElement("packageSources", new XElement("clear"), Source("candidate", feed), Source("dependency", Path.GetFullPath(dependencyFeed))),
            new XElement("packageSourceMapping", new XElement("packageSource", new XAttribute("key", "candidate"), versions.Keys.Select(Pattern)),
                new XElement("packageSource", new XAttribute("key", "dependency"), Pattern("*")))).Save(config);
        string[] restore = ["-p:RestoreConfigFile=" + config, "-p:RestorePackagesPath=" + Path.Combine(work, "cache"), "-p:NuGetAudit=false"];
        string[] properties = ["-p:BifrostPackageVersion=" + runtime, "-p:BifrostContractsVersion=" + wire, "-p:BifrostContractsPackageVersion=" + wire];
        var analyzers = AnalyzerAssets(catalog);

        HashSet<string> Check(string directory, string[] forbidden)
        {
            using var assets = JsonDocument.Parse(File.ReadAllBytes(Path.Combine(directory, "obj/project.assets.json")));
            var names = new HashSet<string>(StringComparer.OrdinalIgnoreCase);
            var count = 0;
            foreach (var lib in assets.RootElement.GetProperty("libraries").EnumerateObject())
            {
                Require(lib.Value.GetProperty("type").GetString() == "package", $"{directory} references a source project.");
                var id = lib.Name.Split('/');
                names.Add(id[0]);
                if (!versions.TryGetValue(id[0], out var expected))
                {
                    continue;
                }

                Require(id[1] == expected, $"Different restored version of {id[0]}.");
                var file = rows.Select(p => p.Key).Single(n => n.Equals(id[0] + "." + id[1] + ".nupkg", StringComparison.OrdinalIgnoreCase));
                Program.VerifyRestoredArchive(assets.RootElement.GetProperty("packageFolders"), lib.Value.GetProperty("path").GetString()!, lib.Name, Path.Combine(feed, file));
                if (id[0].Equals(Prefix, StringComparison.OrdinalIgnoreCase))
                {
                    ProcessLib(file, feed, analyzers);
                }

                count++;
            }

            Require(!names.Any(n => forbidden.Any(p => n.StartsWith(p, StringComparison.OrdinalIgnoreCase))), $"{directory} contains an unrelated provider.");
            Console.WriteLine($"{Path.GetFileName(directory)}: {names.Count} packages, {count} candidate archives verified, zero project references");
            return names;

            static void ProcessLib(string file, string feed, string[] analyzers)
            {
                using var zip = ZipFile.OpenRead(Path.Combine(feed, file));
                Require(analyzers.All(n => zip.GetEntry(n) is not null), "The candidate is missing root analyzer assets.");
            }
        }

        string Build(string project, params string[] extra)
        {
            var directory = Path.GetDirectoryName(project)!;
            RevisionTwoFeed.Run(directory, "dotnet", ["build", project, "-c", "Release", .. restore, .. extra]);
            return Path.Combine(directory, "bin/Release/net10.0", Path.GetFileNameWithoutExtension(project) + ".dll");
        }

        foreach (var entry in Probes)
        {
            var directory = Directory.CreateDirectory(Path.Combine(work, entry.Name)).FullName;
            var project = Path.Combine(directory, "Probe.csproj");
            new XElement("Project", new XAttribute("Sdk", "Microsoft.NET.Sdk"), new XElement("PropertyGroup", new XElement("OutputType", "Exe"), new XElement("TargetFramework", "net10.0")),
                new XElement("ItemGroup", entry.Roles.Select(role => new XElement("PackageReference", new XAttribute("Include", Prefix + role), new XAttribute("Version", "[" + runtime + "]"))))).Save(project);
            File.WriteAllText(Path.Combine(directory, "Program.cs"), $"System.Console.WriteLine(typeof({entry.Type}).Assembly.FullName);\n");
            var executable = Build(project);
            var closure = Check(directory, entry.Forbidden);
            Require(entry.Name != "client" || closure.SetEquals([Prefix + ".Client", wireId]), "Client closure differs.");
            RevisionTwoFeed.Run(directory, "dotnet", executable);
        }

        var cs = Path.Combine(work, "wire-csharp");
        var consumer = CopyProject(Path.Combine(root, "contracts/tests"), cs);
        var binary = Build(consumer, "-p:BifrostContractsVersion=[" + wire + "]");
        Require(Check(cs, []).SetEquals([wireId]), "The restored wire package has dependencies.");
        RevisionTwoFeed.Run(cs, "dotnet", binary);
        VerifyNpm(root, feed, work, wire);
        foreach (var pilot in new[] { "Bifrost.PrAssurance", "Bifrost.OrderExport" })
        {
            var directory = Path.Combine(work, pilot);
            var project = CopyProject(Path.Combine(root, "samples", pilot), directory);
            var executable = Build(project, properties);
            _ = Check(directory, []);
            RevisionTwoFeed.Run(directory, "dotnet", executable, "--check-definition");
            if (runSamples)
            {
                RevisionTwoFeed.Run(directory, "dotnet", executable, "--verify");
            }
        }

        if (rid is null)
        {
            return;
        }

        const string Name = "Bifrost.PortableSchedule.AotSmoke";
        var aotDirectory = Path.Combine(work, Name);
        var aotProject = CopyProject(Path.Combine(root, "samples", Name), aotDirectory);
        RevisionTwoFeed.Run(aotDirectory, "dotnet", ["publish", aotProject, "-c", "Release", "-r", rid, "-p:PublishAot=true", .. restore, .. properties, "-o", "native"]);
        _ = Check(aotDirectory, ["Npgsql", "Marten", "Wolverine", "Quartz"]);
        RevisionTwoFeed.Run(aotDirectory, Path.Combine(aotDirectory, "native", Name + (rid.StartsWith("win-", StringComparison.Ordinal) ? ".exe" : "")));
    }

    internal static string[] AnalyzerAssets(JsonNode catalog)
    {
        var analyzer = catalog["analyzer"]!;
        return analyzer["projects"]!.AsArray().Select(p => Path.GetFileNameWithoutExtension((string)p!) + ".dll")
            .Concat(analyzer["assets"]!.AsObject().Select(p => Path.GetFileName((string)p.Value!)!))
            .Select(name => "analyzers/dotnet/cs/" + name).Append("buildTransitive/" + Prefix + ".props").ToArray();
    }

    internal static JsonNode VerifyManifest(string root, string feed)
    {
        var candidate = Read(Path.Combine(feed, "candidate.json"));
        var revision = RevisionTwoFeed.ReadGit(root, "rev-parse", "HEAD");
        Require((string?)candidate["commit"] == revision, "The archive manifest belongs to a different source revision.");
        var rows = candidate["artifacts"] as JsonObject ?? throw new InvalidDataException("Missing archive manifest rows.");
        Require(rows.Select(p => p.Key).ToHashSet(StringComparer.Ordinal).SetEquals(Directory.EnumerateFileSystemEntries(feed)
            .Select(Path.GetFileName).Where(name => name != "candidate.json")!), "Candidate archive roster differs.");
        foreach (var (name, row) in rows)
        {
            var file = new FileInfo(Path.Combine(feed, name));
            using var stream = file.OpenRead();
            Require(file.Length == (long?)row!["bytes"] && Convert.ToHexStringLower(SHA256.HashData(stream)) == (string?)row["sha256"], $"Candidate archive differs: {name}");
        }

        return candidate;
    }

    private static void VerifyNpm(string root, string feed, string work, string wire)
    {
        var directory = Directory.CreateDirectory(Path.Combine(work, "wire-npm")).FullName;
        var archive = Directory.EnumerateFiles(feed, "*.tgz").Single();
        var source = Read(Path.Combine(root, "contracts/package-lock.json"))["packages"]!.AsObject();
        var original = source[""]!;
        var name = (string)original["name"]!;
        var local = "file:" + archive;
        var deps = new JsonObject { [name] = local };
        var fixture = new JsonObject { ["name"] = "bifrost-wire-consumer", ["private"] = true, ["type"] = "module", ["dependencies"] = deps };
        var packages = new JsonObject();
        foreach (var (key, value) in source.Where(p => p.Key.Length > 0 && (bool?)p.Value!["dev"] != true))
        {
            packages[key] = value!.DeepClone();
        }

        packages[""] = new JsonObject { ["name"] = "bifrost-wire-consumer", ["dependencies"] = deps.DeepClone() };
        using var stream = File.OpenRead(archive);
        packages["node_modules/" + name] = new JsonObject { ["version"] = wire, ["resolved"] = local, ["integrity"] = "sha512-" + Convert.ToBase64String(SHA512.HashData(stream)), ["dependencies"] = original["dependencies"]!.DeepClone() };
        var lockFile = new JsonObject { ["name"] = "bifrost-wire-consumer", ["lockfileVersion"] = 3, ["requires"] = true, ["packages"] = packages };
        File.WriteAllText(Path.Combine(directory, "package.json"), fixture.ToJsonString());
        File.WriteAllText(Path.Combine(directory, "package-lock.json"), lockFile.ToJsonString());
        RevisionTwoFeed.Run(directory, "npm", "ci", "--ignore-scripts", "--no-fund", "--offline", "--no-audit");
        var installed = Read(Path.Combine(directory, "node_modules", name, "package.json"));
        Require((string?)installed["name"] == name && (string?)installed["version"] == wire, "The installed npm and NuGet identities differ.");
        foreach (var file in new[] { "cases.json", "wire.test.mjs" })
        {
            File.Copy(Path.Combine(root, "contracts/tests", file), Path.Combine(directory, file));
        }

        RevisionTwoFeed.Run(directory, "node", ["wire.test.mjs"], capture: false, installedContracts: true);
    }

    internal static string CopyProject(string source, string output)
    {
        void Copy(string folder, string target)
        {
            Directory.CreateDirectory(target);
            foreach (var file in Directory.EnumerateFiles(folder))
            {
                File.Copy(file, Path.Combine(target, Path.GetFileName(file)));
            }

            foreach (var child in Directory.EnumerateDirectories(folder).Where(p => Path.GetFileName(p) is not ("bin" or "obj" or "coverage")))
            {
                Copy(child, Path.Combine(target, Path.GetFileName(child)));
            }
        }

        Copy(source, output);
        return Directory.EnumerateFiles(output, "*.csproj").Single();
    }

    private static XElement Source(string key, string value) => new("add", new XAttribute("key", key), new XAttribute("value", value));
    private static XElement Pattern(string value) => new("package", new XAttribute("pattern", value));
    private static JsonNode Read(string path) => JsonNode.Parse(File.ReadAllBytes(path)) ?? throw new InvalidDataException($"Empty JSON at {path}.");
    private static void Require(bool condition, string message)
    {
        if (!condition)
        {
            throw new InvalidDataException(message);
        }
    }
}
