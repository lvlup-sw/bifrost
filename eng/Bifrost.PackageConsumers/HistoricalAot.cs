// Copyright (c) Levelup Software. All rights reserved.
// Licensed under the Business Source License 1.1. See LICENSE in the repository root.

using System.IO.Compression;
using System.Runtime.InteropServices;
using System.Security.Cryptography;
using System.Text.Json.Nodes;
using System.Text.RegularExpressions;
using System.Xml.Linq;

namespace Bifrost.PackageConsumers;

internal static class HistoricalAot
{
    private static readonly string[] StableIds = ["LevelUp.Bifrost", "LevelUp.Bifrost.Concurrency", "LevelUp.Bifrost.Core",
        "LevelUp.Bifrost.Durable", "LevelUp.Bifrost.Durable.Client", "LevelUp.Bifrost.Durable.Http", "LevelUp.Bifrost.Durable.PostgreSql",
        "LevelUp.Bifrost.Durable.Quartz", "LevelUp.Bifrost.HealthChecks", "LevelUp.Bifrost.OpenTelemetry", "LevelUp.Bifrost.Resilience",
        "LevelUp.Bifrost.Scheduling", "LevelUp.Bifrost.Scheduling.Core", "LevelUp.Bifrost.Scheduling.Testing"];

    internal static void Verify(string original, string archives, string version, string rid, string dependencySource)
    {
        string host = OperatingSystem.IsLinux() ? "linux" : OperatingSystem.IsMacOS() ? "osx" : OperatingSystem.IsWindows() ? "win" : throw new InvalidDataException("Unsupported NativeAOT host.");
        var arch = (Environment.GetEnvironmentVariable("RUNNER_ARCH") ?? RuntimeInformation.ProcessArchitecture.ToString()).ToLowerInvariant() switch
        {
            "x86_64" or "x64" or "amd64" => "x64",
            "arm64" or "aarch64" => "arm64",
            var value => value,
        };
        string local = host + "-" + arch;
        if (rid != local) throw new InvalidDataException($"{rid} does not match this runner ({local})");
        if (!Regex.IsMatch(version, @"^[0-9]+\.[0-9]+\.[0-9]+(?:-[0-9A-Za-z.-]+)?$")) throw new InvalidDataException("Expected a package version without a v prefix.");
        string root = Path.GetFullPath(original), feed = Path.GetFullPath(archives);
        bool revisionTwo = File.Exists(Path.Combine(root, "packages/runtime-components.json"));
        var versions = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase);
        var owners = new Dictionary<string, string>(StringComparer.Ordinal);
        if (revisionTwo)
        {
            ProcessRevisionTwoConsumers(version, root, feed, versions, owners);
        }
        else
        {
            foreach (var id in StableIds) versions.Add(id, version);
        }

        var roster = versions.Select(e => $"{e.Key}.{e.Value}.nupkg").ToHashSet(StringComparer.Ordinal);
        if (!roster.SetEquals(Directory.EnumerateFiles(feed, "*.nupkg").Select(p => Path.GetFileName(p)!))) throw new InvalidDataException("Package roster mismatch.");
        var hashes = versions.ToDictionary(p => p.Key, p => Hash(Path.Combine(feed, $"{p.Key}.{p.Value}.nupkg")), StringComparer.OrdinalIgnoreCase);
        var work = Directory.CreateTempSubdirectory("bifrost-native-consumers-");
        try
        {
            RunSamples(root, feed, version, rid, dependencySource, revisionTwo, work.FullName, owners, versions, hashes);
        }
        finally
        {
            work.Delete(true);
        }

        static void ProcessRevisionTwoConsumers(
            string version,
            string root,
            string feed,
            Dictionary<string, string> versions,
            Dictionary<string, string> owners)
        {
            var manifest = RevisionTwoConsumers.VerifyManifest(root, feed);
            if ((string?)manifest["runtimeVersion"] != version) throw new InvalidDataException("Runtime version differs from the verified candidate.");
            var catalog = JsonNode.Parse(File.ReadAllBytes(Path.Combine(root, "packages/runtime-components.json")))!;
            foreach (var (id, members) in catalog["runtime"]!.AsObject())
            {
                versions.Add(id, version);
                foreach (var path in members!.AsArray()) owners.Add(Path.GetFullPath((string)path!, root), id);
            }

            versions.Add((string)catalog["contracts"]!["id"]!, (string)manifest["contractsVersion"]!);
        }
    }

    private static void RunSamples(string root, string feed, string version, string rid, string dependencies, bool revisionTwo, string work, Dictionary<string, string> owners, Dictionary<string, string> versions, Dictionary<string, string> hashes)
    {
        foreach (string relative in new[] { "global.json", "src/Directory.Packages.props", "samples/Directory.Packages.props" })
        {
            string target = Path.Combine(work, relative);
            Directory.CreateDirectory(Path.GetDirectoryName(target)!);
            File.Copy(Path.Combine(root, relative), target);
        }

        var original = XElement.Load(Path.Combine(root, "src/Directory.Build.props"));
        var defaults = new[] { "TargetFramework", "LangVersion", "Nullable", "ImplicitUsings", "IsAotCompatible" };
        new XElement("Project", new XElement("PropertyGroup", defaults.Select(s => new XElement(s, original.Elements("PropertyGroup").Elements(s).FirstOrDefault()?.Value)))).Save(Path.Combine(work, "Directory.Build.props"));
        var config = Path.Combine(work, "NuGet.Config");
        static XElement Source(string name, string value) => new("add", new XAttribute("key", name), new XAttribute("value", value));
        static XElement Match(string name, string pattern) => new("packageSource", new XAttribute("key", name), new XElement("package", new XAttribute("pattern", pattern)));
        new XElement("configuration", new XElement("packageSources", new XElement("clear"), Source("release", feed), Source("dependencies", dependencies)),
            new XElement("packageSourceMapping", Match("release", "LevelUp.Bifrost*"), Match("dependencies", "*"))).Save(config);
        string cache = Path.Combine(work, "packages");
        string[] properties = revisionTwo ? ["-p:BifrostPackageVersion=[" + version + "]"] : [];
        string[] common = ["-p:RestorePackagesPath=" + cache, "-p:NuGetAudit=false", "-p:Configuration=Release", "-p:PublishAot=true", "-r", rid, .. properties];
        string[] samples = ["Bifrost.Concurrency.AotSmoke", revisionTwo ? "Bifrost.PortableSchedule.AotSmoke" : "Bifrost.Scheduling.AotSmoke", "Bifrost.Keyed.AotSmoke"];
        foreach (string sample in samples)
        {
            string source = Path.Combine(root, "samples", sample);
            var project = RevisionTwoConsumers.CopyProject(source, Path.Combine(work, "samples", sample));
            if (sample != "Bifrost.PortableSchedule.AotSmoke")
            {
                HandleProcessSample(version, revisionTwo, owners, versions, sample, source, project);
            }

            RevisionTwoFeed.Run(work, "dotnet", ["restore", project, "--configfile", config, .. common]);
            var graph = JsonNode.Parse(File.ReadAllBytes(Path.Combine(Path.GetDirectoryName(project)!, "obj/project.assets.json")))!;
            var own = graph["libraries"]!.AsObject().Where(p => p.Key.StartsWith("LevelUp.Bifrost", StringComparison.OrdinalIgnoreCase)).ToArray();
            if (own.Length == 0 || graph["libraries"]!.AsObject().Any(p => (string?)p.Value!["type"] != "package")) throw new InvalidDataException($"{sample} did not restore exclusively from packages.");
            foreach (var (key, _) in own)
            {
                var parts = key.ToLowerInvariant().Split('/');
                string restored = Path.Combine(cache, parts[0], parts[1], $"{parts[0]}.{parts[1]}.nupkg");
                if (!versions.TryGetValue(parts[0], out var expected) || !string.Equals(parts[1], expected, StringComparison.OrdinalIgnoreCase) || hashes[parts[0]] != Hash(restored))
                    throw new InvalidDataException($"{sample} restored different package bytes or version for {key}.");
            }

            if (revisionTwo)
            {
                ProcessSample(root, feed, version, sample, graph, own);
            }

            var output = Path.Combine(work, "native", sample);
            RevisionTwoFeed.Run(work, "dotnet", ["publish", project, "--no-restore", .. common, "-o", output]);
            if (File.Exists(Path.Combine(output, sample + ".dll"))) throw new InvalidDataException($"{sample} output contains a managed entry assembly.");
            RevisionTwoFeed.Run(output, Path.Combine(output, sample + (OperatingSystem.IsWindows() ? ".exe" : "")));
            Console.WriteLine($"{sample}: {own.Length} candidate archives verified and native executable passed.");
        }

        static void ProcessSample(
            string root,
            string feed,
            string version,
            string sample,
            JsonNode graph,
            KeyValuePair<string, JsonNode?>[] own)
        {
            string[] forbidden = ["Npgsql", "Marten", "Wolverine", "Quartz"];
            if (!own.Any(p => p.Key.StartsWith("LevelUp.Bifrost/", StringComparison.OrdinalIgnoreCase)) ||
                graph["libraries"]!.AsObject().Any(p => forbidden.Any(prefix => p.Key.StartsWith(prefix, StringComparison.OrdinalIgnoreCase))))
                throw new InvalidDataException($"{sample} must install the root Bifrost package without unrelated providers.");
            var catalog = JsonNode.Parse(File.ReadAllBytes(Path.Combine(root, "packages/runtime-components.json")))!;
            var analyzers = RevisionTwoConsumers.AnalyzerAssets(catalog);
            using var zip = ZipFile.OpenRead(Path.Combine(feed, "LevelUp.Bifrost." + version + ".nupkg"));
            if (analyzers.Any(asset => zip.GetEntry(asset) is null)) throw new InvalidDataException("Missing root analyzer assets.");
        }

        static void HandleProcessSample(
            string version,
            bool revisionTwo,
            Dictionary<string, string> owners,
            Dictionary<string, string> versions,
            string sample,
            string source,
            string project)
        {
            var document = XDocument.Load(project);
            var added = new HashSet<string>(StringComparer.Ordinal);
            foreach (var reference in document.Descendants("ProjectReference").ToArray())
            {
                var path = ((string)reference.Attribute("Include")!).Replace('\\', '/');
                var id = revisionTwo ? owners[Path.GetFullPath(path, source)] : "LevelUp." + Path.GetFileNameWithoutExtension(path);
                if (!versions.ContainsKey(id)) throw new InvalidDataException($"Unknown project reference: {id}");
                if (added.Add(id)) reference.AddAfterSelf(new XElement("PackageReference", new XAttribute("Include", id), new XAttribute("VersionOverride", "[" + version + "]")));
                reference.Remove();
            }

            if (added.Count == 0) throw new InvalidDataException($"{sample} must reference packed libraries.");
            document.Save(project);
        }
    }

    private static string Hash(string path)
    {
        using var file = File.OpenRead(path);
        return Convert.ToHexStringLower(SHA256.HashData(file));
    }
}
