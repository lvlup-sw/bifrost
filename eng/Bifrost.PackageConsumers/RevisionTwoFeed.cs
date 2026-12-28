// Copyright (c) Levelup Software. All rights reserved.
// Licensed under the Business Source License 1.1. See LICENSE in the repository root.

using System.Diagnostics;
using System.IO.Compression;
using System.Security.Cryptography;
using System.Text.Json;
using System.Text.Json.Nodes;
using System.Xml.Linq;

namespace Bifrost.PackageConsumers;

internal static class RevisionTwoFeed
{
    private static readonly uint[] CrcLookup = CreateCrcLookup();
    private static readonly XNamespace Spec = "http://schemas.microsoft.com/packaging/2013/05/nuspec.xsd";

    internal static void Pack(string repository, string destination, string runtimeVersion, string source, string index)
    {
        var root = Path.GetFullPath(repository);
        var feed = Path.GetFullPath(destination);
        var handoff = Path.GetFullPath(index);
        if ((Directory.Exists(feed) && Directory.EnumerateFileSystemEntries(feed).Any()) || File.Exists(handoff)
            || Path.GetRelativePath(feed, handoff).Split(Path.DirectorySeparatorChar)[0] != "..")
        {
            throw new InvalidDataException("Use an empty feed and a new handoff list outside it.");
        }

        var revision = ReadGit(root, "rev-parse", "HEAD");
        if (ReadGit(root, "status", "--porcelain", "--untracked-files=normal").Length != 0)
        {
            throw new InvalidDataException("The original component repository must be clean.");
        }

        if (!Directory.Exists(source))
        {
            throw new DirectoryNotFoundException(source);
        }

        var restore = "-p:RestoreSources=" + Path.GetFullPath(source);
        Run(root, "dotnet", "build", "src/Bifrost.sln", "-c", "Release", "-m:1", "-p:BifrostTestHooks=false", "-p:ContinuousIntegrationBuild=true", restore, "-p:NuGetAudit=false");
        Run(root, "dotnet", "build", "packages/Bundle.csproj", "-c", "Release", restore, "-p:NuGetAudit=false");
        var roles = JsonNode.Parse(RevisionTwoRoles.Inspect(root))!.AsObject();
        var catalog = Read(Path.Combine(root, "packages/runtime-components.json"));
        var wire = catalog["contracts"]!;
        var contracts = Path.Combine(root, "contracts");
        var wireVersion = Read(Path.Combine(contracts, "package.json"))["version"]!.GetValue<string>();
        var target = catalog["targetFramework"]!.GetValue<string>();
        var parent = Directory.CreateDirectory(Path.GetDirectoryName(feed)!).FullName;
        var staging = Directory.CreateTempSubdirectory("bifrost-r2-spec-");
        var packed = Directory.CreateDirectory(Path.Combine(parent, ".bifrost-r2-" + Guid.NewGuid().ToString("N"))).FullName;
        try
        {
            Run(contracts, "npm", "ci", "--offline");
            Run(contracts, "npm", "test");
            Run(contracts, "npm", "pack", "--pack-destination", packed);
            Run(root, "dotnet", "pack", wire["project"]!.GetValue<string>(), "-c", "Release", "--no-build", "--no-restore", "-o", packed);
            foreach (var (id, components) in catalog["runtime"]!.AsObject())
            {
                var spec = Path.Combine(staging.FullName, id + ".nuspec");
                WriteSpec(root, id, components!.AsArray(), runtimeVersion, wire["id"]!.GetValue<string>(), wireVersion, roles[id]!, revision, catalog, spec);
                Run(root, "dotnet", "pack", "packages/Bundle.csproj", "-c", "Release", "--no-build", "--no-restore", "-p:NuspecFile=" + spec, "-o", packed);
            }

            var versions = roles.ToDictionary(p => p.Key, _ => runtimeVersion, StringComparer.Ordinal);
            versions.Add(wire["id"]!.GetValue<string>(), wireVersion);
            var rows = new SortedDictionary<string, object>(StringComparer.Ordinal);
            var artifacts = new SortedDictionary<string, object>(StringComparer.Ordinal);
            void Record(string name, string id, string kind, string version)
            {
                var file = new FileInfo(Path.Combine(packed, name));
                using var stream = file.OpenRead();
                var digest = Convert.ToHexStringLower(SHA256.HashData(stream));
                rows.Add(name, new { file = name, id, kind, sha256 = digest, size = file.Length, version });
                artifacts.Add(name, new { bytes = file.Length, sha256 = digest });
            }

            ProcessZipFile(revision, target, packed, versions, rows, artifacts);

            Record($"lvlup-sw-bifrost-contracts-{wireVersion}.tgz", "@lvlup-sw/bifrost-contracts", "tgz", wireVersion);
            if (!rows.Keys.ToHashSet(StringComparer.Ordinal).SetEquals(Directory.EnumerateFiles(packed).Select(path => Path.GetFileName(path)!)))
            {
                throw new InvalidDataException("Packed archives differ from the release roster.");
            }

            var candidate = new { artifacts, commit = revision, contractsVersion = wireVersion, roles, runtimeVersion };
            File.WriteAllText(Path.Combine(packed, "candidate.json"), JsonSerializer.Serialize(candidate, new JsonSerializerOptions { WriteIndented = true }) + "\n");
            var handoffDocument = new { commit = revision, contracts_version = wireVersion, packages = rows.Values, schema = "lvlup-bifrost-packages/v2", tag = "v" + runtimeVersion, version = runtimeVersion };
            using var indexFile = new FileStream(handoff, FileMode.CreateNew, FileAccess.Write, FileShare.None);
            try
            {
                JsonSerializer.Serialize(indexFile, handoffDocument);
                indexFile.WriteByte((byte)'\n');
                indexFile.Flush();
                CheckExists(feed);

                Directory.Move(packed, feed);
            }
            catch
            {
                indexFile.Close();
                File.Delete(handoff);
                throw;
            }
        }
        finally
        {
            staging.Delete(recursive: true);
            if (Directory.Exists(packed))
            {
                Directory.Delete(packed, recursive: true);
            }
        }

        static void CheckExists(string feed)
        {
            if (Directory.Exists(feed))
            {
                Directory.Delete(feed);
            }
        }

        void ProcessZipFile(
            string revision,
            string target,
            string packed,
            Dictionary<string, string> versions,
            SortedDictionary<string, object>? rows,
            SortedDictionary<string, object>? artifacts)
        {
            foreach (var (id, version) in versions)
            {
                foreach (var kind in new[] { "nupkg", "snupkg" })
                {
                    ProcessKind(revision, target, packed, id, version, kind);
                }
            }

            static void ProcessKind(string revision, string target, string packed, string id, string version, string kind)
            {
                var name = $"{id}.{version}.{kind}";
                using var zip = ZipFile.OpenRead(Path.Combine(packed, name));
                InspectIdentity(zip, id, version, revision);
                VerifyEntries(zip);
                var suffix = kind == "nupkg" ? ".dll" : ".pdb";
                if (!zip.Entries.Any(e => e.FullName.StartsWith("lib/" + target + "/", StringComparison.Ordinal) && e.FullName.EndsWith(suffix, StringComparison.Ordinal)))
                {
                    throw new InvalidDataException($"{name} has no {target} {suffix}.");
                }

                Record(name, id, kind, version);
            }
        }
    }

    internal static void InspectIdentity(ZipArchive zip, string id, string version, string revision)
    {
        var entry = zip.Entries.Single(e => e.Name.EndsWith(".nuspec", StringComparison.Ordinal) && e.Name == e.FullName);
        using var contents = entry.Open();
        var root = XElement.Load(contents);
        var ns = root.Name.Namespace;
        var metadata = root.Element(ns + "metadata")!;
        if ((string?)metadata.Element(ns + "id") != id || (string?)metadata.Element(ns + "version") != version ||
            (string?)metadata.Element(ns + "repository")?.Attribute("commit") != revision)
        {
            throw new InvalidDataException($"Historical package identity differs for {id}/{version}.");
        }
    }

    private static uint[] CreateCrcLookup()
    {
        var table = new uint[256];
        for (uint i = 0; i < table.Length; i++)
        {
            var remainder = i;
            for (var bit = 0; bit < 8; bit++)
            {
                remainder = (remainder & 1) != 0 ? (remainder >> 1) ^ 0xedb88320U : remainder >> 1;
            }

            table[i] = remainder;
        }

        return table;
    }

    internal static void VerifyEntries(ZipArchive archive)
    {
        var buffer = new byte[64 * 1024];
        foreach (var entry in archive.Entries)
        {
            ProcessEntry(buffer, entry);
        }

        static void ProcessEntry(byte[] buffer, ZipArchiveEntry entry)
        {
            using var stream = entry.Open();
            uint crc = uint.MaxValue;
            long length = 0;
            int count;
            while ((count = stream.Read(buffer)) > 0)
            {
                length += count;
                foreach (var value in buffer.AsSpan(0, count))
                {
                    crc = (crc >> 8) ^ CrcLookup[(crc ^ value) & 255];
                }
            }

            if (length != entry.Length || ~crc != entry.Crc32)
            {
                throw new InvalidDataException($"Corrupt ZIP entry {entry.FullName}.");
            }
        }
    }

    private static void WriteSpec(string root, string id, JsonArray components, string version, string wire, string wireVersion,
        JsonNode role, string revision, JsonNode catalog, string path)
    {
        var target = catalog["targetFramework"]!.GetValue<string>();
        var dependencies = new SortedDictionary<string, string>(StringComparer.Ordinal);
        foreach (var (package, value) in role["packages"]!.AsObject())
        {
            dependencies.Add(package, value!.GetValue<string>());
        }

        foreach (var node in role["uses"]!.AsArray())
        {
            var package = node!.GetValue<string>();
            dependencies[package] = "[" + (package == wire ? wireVersion : version) + "]";
        }

        var metadata = new XElement(Spec + "metadata", new XElement(Spec + "id", id), new XElement(Spec + "version", version),
            new XElement(Spec + "authors", "Levelup Software"), new XElement(Spec + "description", $"{id} for the unified Bifrost runtime on .NET 10."),
            new XElement(Spec + "license", new XAttribute("type", "expression"), "Apache-2.0"), new XElement(Spec + "projectUrl", "https://github.com/lvlup-sw/bifrost"),
            new XElement(Spec + "repository", new XAttribute("type", "git"), new XAttribute("url", "https://github.com/lvlup-sw/bifrost"), new XAttribute("commit", revision)),
            new XElement(Spec + "readme", "README.md"), new XElement(Spec + "dependencies", new XElement(Spec + "group", new XAttribute("targetFramework", target),
                dependencies.Select(p => new XElement(Spec + "dependency", new XAttribute("id", p.Key), new XAttribute("version", p.Value))))));
        if (role["frameworks"]!.AsArray().Count > 0)
        {
            metadata.Add(new XElement(Spec + "frameworkReferences", new XElement(Spec + "group", new XAttribute("targetFramework", target),
                role["frameworks"]!.AsArray().Select(f => new XElement(Spec + "frameworkReference", new XAttribute("name", f!.GetValue<string>()))))));
        }

        var files = new XElement(Spec + "files");
        void Add(string file, string destination)
        {
            if (!File.Exists(file))
            {
                throw new FileNotFoundException(file);
            }

            files.Add(new XElement(Spec + "file", new XAttribute("src", file), new XAttribute("target", destination)));
        }

        string Binary(string project, string extension) => Path.Combine(root, Path.GetDirectoryName(project)!, "bin", "Release", target, Path.GetFileNameWithoutExtension(project) + extension);
        Add(Path.Combine(root, "README.md"), "README.md");
        foreach (var node in components)
        {
            var component = node!.GetValue<string>();
            foreach (var ext in new[] { ".dll", ".pdb", ".xml" })
            {
                var file = Binary(component, ext);
                if (!(ext != ".xml" || File.Exists(file)))
                {
                    continue;
                }

                Add(file, "lib/" + target);
            }
        }

        if (id == "LevelUp.Bifrost")
        {
            var analyzer = catalog["analyzer"]!;
            var projects = analyzer["projects"]!.AsArray();
            foreach (var project in projects)
            {
                Add(Binary(project!.GetValue<string>(), ".dll"), "analyzers/dotnet/cs");
            }

            var assets = Read(Path.Combine(root, Path.GetDirectoryName(projects[0]!.GetValue<string>())!, "obj/project.assets.json"));
            foreach (var (name, asset) in analyzer["assets"]!.AsObject())
            {
                ProcessAsObject(target, files, assets, name, asset);
            }

            Add(Path.Combine(root, (string)analyzer["buildProps"]!), "buildTransitive/" + id + ".props");
        }

        new XDocument(new XElement(Spec + "package", metadata, files)).Save(path);

        void ProcessAsObject(string target, XElement? files, JsonNode assets, string? name, JsonNode asset)
        {
            var package = assets["targets"]![target]!.AsObject().Single(p => p.Key.Split('/')[0] == name && (string?)p.Value!["type"] == "package").Key;
            var relative = Path.Combine((string)assets["libraries"]![package]!["path"]!, (string)asset!);
            var installed = assets["packageFolders"]!.AsObject().Select(p => Path.Combine(p.Key, relative)).First(File.Exists);
            Add(installed, "analyzers/dotnet/cs");
        }
    }

    private static JsonNode Read(string path) => JsonNode.Parse(File.ReadAllBytes(path)) ?? throw new InvalidDataException($"Empty JSON at {path}.");

    internal static string ReadGit(string directory, params string[] args) => Run(directory, "git", args, capture: true).Trim();

    internal static void Run(string directory, string command, params string[] args) => Run(directory, command, args, capture: false);

    internal static string Run(string directory, string command, string[] args, bool capture, bool installedContracts = false)
    {
        var start = new ProcessStartInfo(command) { WorkingDirectory = directory, UseShellExecute = false, RedirectStandardOutput = capture };
        if (installedContracts)
        {
            start.Environment["BIFROST_CONTRACTS_INSTALLED"] = "true";
        }

        foreach (var arg in args)
        {
            start.ArgumentList.Add(arg);
        }

        using var process = Process.Start(start) ?? throw new IOException($"Cannot start {command}.");
        var output = capture ? process.StandardOutput.ReadToEnd() : "";
        process.WaitForExit();
        if (process.ExitCode != 0)
        {
            throw new InvalidDataException($"{command} exited {process.ExitCode}.");
        }

        return output;
    }
}
