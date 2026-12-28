// Copyright (c) Levelup Software. All rights reserved.
// Licensed under the Business Source License 1.1. See LICENSE in the repository root.

using System.Formats.Tar;
using System.IO.Compression;
using System.Security.Cryptography;
using System.Text.Encodings.Web;
using System.Text.Json;
using System.Text.Json.Nodes;
using System.Text.RegularExpressions;
using System.Xml;
using System.Xml.Linq;

namespace Bifrost.PackageConsumers;

/// <summary>Read-only verification of a captured release dispatch, final build and job-bound artifact responses.</summary>
internal static class HistoricalHandoff
{
    private const int ManifestLimit = 1024 * 1024;
    private const int PackageLimit = 64 * ManifestLimit;
    private const string Repository = "lvlup-sw/bifrost";
    private const string PackIndex = "bifrost-packages.json";
    private const string Manifest = "bifrost-release-manifest.json";
    private const string Pack = "release-pack";
    private const string Handoff = "release-handoff";
    private static readonly string[] Stable = ["", ".Concurrency", ".Core", ".Durable", ".Durable.Client", ".Durable.Http", ".Durable.PostgreSql", ".Durable.Quartz", ".HealthChecks", ".OpenTelemetry", ".Resilience", ".Scheduling", ".Scheduling.Core", ".Scheduling.Testing"];
    private static readonly string[] RevisionTwo = ["", ".Agents", ".AspNetCore", ".Client", ".Durable", ".Knowledge", ".Mcp", ".Quartz", ".Testing", ".Contracts"];
    private static readonly JsonSerializerOptions Format = new() { Encoder = JavaScriptEncoder.UnsafeRelaxedJsonEscaping };
    private sealed record Archive(string Id, string Version, string Kind);

    private static void Check(bool accept, string reason)
    {
        if (!accept) throw new InvalidDataException(reason);
    }

    private static string Text(JsonNode n, string field) => n[field]?.GetValue<string>() ?? throw new InvalidDataException($"Missing {field}.");
    private static JsonObject Obj(JsonNode n, string field) => n[field]?.AsObject() ?? throw new InvalidDataException($"Missing {field}.");
    private static JsonArray Arr(JsonNode n, string field) => n[field]?.AsArray() ?? throw new InvalidDataException($"Missing {field}.");
    private static void Keys(JsonNode obj, params string[] keys) => Check(obj.AsObject().Select(p => p.Key).ToHashSet(StringComparer.Ordinal).SetEquals(keys), "Unexpected or missing fields.");
    private static string Hash(byte[] bytes) => Convert.ToHexStringLower(SHA256.HashData(bytes));
    private static bool Same(JsonNode a, string field, JsonNode b, string other) => JsonNode.DeepEquals(a[field], b[other]);
    private static bool RepoUrl(string? url) => url is "https://github.com/lvlup-sw/bifrost" or "https://github.com/lvlup-sw/bifrost.git";
    private static bool Id(string id) => Guid.TryParseExact(id, "D", out var value) && value.ToString("D") == id;
    private static byte[] Read(string path, int limit)
    {
        var f = new FileInfo(path);
        Check(f.Exists && f.LinkTarget is null && f.Length <= limit, $"Missing or oversized artifact {f.Name}.");
        return File.ReadAllBytes(path);
    }

    internal static JsonNode Parse(byte[] data)
    {
        using var doc = JsonDocument.Parse(data, new JsonDocumentOptions { AllowDuplicateProperties = false });
        return JsonNode.Parse(doc.RootElement.GetRawText()) ?? throw new InvalidDataException("Empty document.");
    }

    private static string Canonical(JsonNode? n) => n switch
    {
        JsonObject o => "{" + string.Join(",", o.OrderBy(p => p.Key, StringComparer.Ordinal).Select(p => JsonSerializer.Serialize(p.Key, Format) + ":" + Canonical(p.Value))) + "}",
        JsonArray a => "[" + string.Join(",", a.Select(Canonical)) + "]",
        _ => n?.ToJsonString(Format) ?? "null"
    };

    private static JsonNode CanonicalInput(byte[] data)
    {
        var n = Parse(data);
        Check(System.Text.Encoding.UTF8.GetString(data) == Canonical(n) + "\n", "Document is not canonical JSON.");
        return n;
    }

    private static Dictionary<string, Archive> Roster(string version, string? wire)
    {
        var result = new Dictionary<string, Archive>(StringComparer.Ordinal);
        foreach (var suffix in wire is null ? Stable : RevisionTwo)
        {
            string id = "LevelUp.Bifrost" + suffix, v = suffix == ".Contracts" ? wire! : version;
            foreach (var kind in new[] { "nupkg", "snupkg" }) result.Add($"{id}.{v}.{kind}", new(id, v, kind));
        }

        if (wire != null) result.Add($"lvlup-sw-bifrost-contracts-{wire}.tgz", new("@lvlup-sw/bifrost-contracts", wire, "tgz"));
        return result;
    }

    private static void Inspect(byte[] bytes, Archive item, string commit)
    {
        using var stream = new MemoryStream(bytes);
        if (item.Kind == "tgz")
        {
            using var gzip = new GZipStream(stream, CompressionMode.Decompress);
            using var tar = new TarReader(gzip);
            JsonNode? meta = null;
            int count = 0;
            long total = 0;
            while (tar.GetNextEntry() is { } entry)
            {
                Check(++count <= 4096 && (total += entry.Length) <= PackageLimit, "Oversized tar.");
                if (entry.Name != "package/package.json") continue;
                Check(meta is null && entry.Length <= ManifestLimit && entry.EntryType is TarEntryType.RegularFile or TarEntryType.V7RegularFile && entry.DataStream != null, "Invalid npm metadata.");
                using var buffer = new MemoryStream();
                entry.DataStream!.CopyTo(buffer);
                meta = Parse(buffer.ToArray());
            }

            Check(meta != null && Text(meta, "name") == item.Id && Text(meta, "version") == item.Version && RepoUrl((string?)meta["repository"]?["url"]) && (string?)meta["repository"]?["directory"] == "contracts", "Wrong npm identity.");
            return;
        }

        using var zip = new ZipArchive(stream);
        Check(zip.Entries.Count <= 4096, "Oversized zip directory.");
        var spec = zip.Entries.Single(e => !e.FullName.Contains('/') && e.FullName.EndsWith(".nuspec", StringComparison.Ordinal));
        Check(spec.Length <= ManifestLimit, "Oversized nuspec.");
        using var content = spec.Open();
        using var reader = XmlReader.Create(content, new XmlReaderSettings { DtdProcessing = DtdProcessing.Prohibit, MaxCharactersInDocument = ManifestLimit });
        var root = XElement.Load(reader);
        Check(root.Name.LocalName == "package", "Wrong nuspec root.");
        var metadata = root.Elements().Single(e => e.Name.LocalName == "metadata");
        XElement Field(string name) => metadata.Elements().Single(e => e.Name.LocalName == name);
        var repository = Field("repository");
        Check(Field("id").Value.Trim() == item.Id && Field("version").Value.Trim() == item.Version && RepoUrl((string?)repository.Attribute("url")) && (string?)repository.Attribute("commit") == commit, "Wrong nuspec identity.");
        var types = metadata.Elements().Where(e => e.Name.LocalName == "packageTypes").Elements().Where(e => e.Name.LocalName == "packageType").Select(e => (string?)e.Attribute("name")).ToHashSet(StringComparer.Ordinal);
        Check(item.Kind == "snupkg" ? types.SetEquals(["SymbolsPackage"]) : !types.Contains("SymbolsPackage"), "Wrong package type.");
    }

    internal static void InstallVerified(string source, string destination)
    {
        string target = Path.GetFullPath(destination);
        if (new DirectoryInfo(target).LinkTarget != null) throw new InvalidDataException("Verified directory must not be a link.");
        var parent = Directory.CreateDirectory(Path.GetDirectoryName(target) ?? throw new InvalidDataException("Output must name a subdirectory."));
        string staged = Directory.CreateDirectory(Path.Combine(parent.FullName, ".bifrost-handoff-" + Guid.NewGuid().ToString("N"))).FullName;
        try
        {
            foreach (var file in Directory.EnumerateFiles(source)) File.Copy(file, Path.Combine(staged, Path.GetFileName(file)));
            if (Directory.Exists(target)) Directory.Delete(target, recursive: false);
            Directory.Move(staged, target);
        }
        finally
        {
            if (Directory.Exists(staged)) Directory.Delete(staged, recursive: true);
        }
    }

    internal static Dictionary<string, (string Id, string Version)> PackageNames(string version, string? contracts) =>
        Roster(version, contracts).Where(p => p.Value.Kind == "nupkg").ToDictionary(p => p.Key, p => (p.Value.Id, p.Value.Version), StringComparer.Ordinal);

    internal static void Nuget(byte[] bytes, string id, string version, string commit) => Inspect(bytes, new Archive(id, version, "nupkg"), commit);

    internal static string Summary(JsonNode dispatch, string directory, string version, string? contracts)
    {
        var lines = new List<string>
        {
            $"### Verified Buildkite release {Text(dispatch, "tag")}", "",
            $"- Commit `{Text(dispatch, "commit")}` ({Text(dispatch, "release_class")})",
            $"- Buildkite `{Text(dispatch, "organization")}/{Text(dispatch, "pipeline")}` build {dispatch["build_number"]} (`{Text(dispatch, "build_id")}`)",
            $"- Manifest SHA-256 `{Text(dispatch, "manifest_sha256")}`", "", "| Package | SHA-256 |", "| --- | --- |"
        };
        foreach (var name in Roster(version, contracts).Keys.Order(StringComparer.Ordinal)) lines.Add($"| `{name}` | `{Hash(Read(Path.Combine(directory, name), PackageLimit))}` |");
        return string.Join('\n', lines) + "\n";
    }

    private static bool ValidTag(string value)
    {
        if (value.Length > 128 || !Regex.IsMatch(value, @"\Av(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)(-[0-9A-Za-z-]+(\.[0-9A-Za-z-]+)*)?\z")) return false;
        var suffix = value.IndexOf('-');
        return suffix < 0 || value[(suffix + 1)..].Split('.').All(t => t.Length == 1 || t[0] != '0' || !t.All(char.IsAsciiDigit));
    }

    internal static void Run(string action, string capture, string directory)
    {
        var dispatch = Parse(Read(Path.Combine(capture, "dispatch.json"), ManifestLimit));
        string tag = Text(dispatch, "tag"), commit = Text(dispatch, "commit");
        Check(ValidTag(tag), "Invalid release tag.");
        string version = tag[1..];
        string? contracts = (string?)dispatch["contracts_version"];
        bool v2 = contracts != null;
        Check(!v2 || ValidTag("v" + contracts) && Regex.IsMatch(Text(dispatch, "control_revision"), @"\A[a-f0-9]{40}\z"), "Invalid Contracts or control revision.");
        Check(new[] { "commit", "tag_object" }.All(f => Regex.IsMatch(Text(dispatch, f), @"\A[a-f0-9]{40}\z")) &&
            Regex.IsMatch(Text(dispatch, "manifest_sha256"), @"\A[a-f0-9]{64}\z") &&
            new[] { "organization", "pipeline" }.All(f => Regex.IsMatch(Text(dispatch, f), @"\A[a-z0-9][a-z0-9-]{0,99}\z")) &&
            Id(Text(dispatch, "pipeline_id")) && Id(Text(dispatch, "build_id")) && (long?)dispatch["build_number"] is > 0 and <= 9999999999,
            "Malformed immutable dispatch identity.");
        if (action == "dispatch") return;
        var roster = Roster(version, contracts);
        if (action == "confirm-replay")
        {
            string name = Path.GetFileName(directory);
            Check(name == directory && roster.TryGetValue(name, out _), "Unknown NuGet conflict.");
            var archive = roster[name];
            Check(archive.Kind == "nupkg", "Conflict is not a NuGet package.");
            string events = Path.Combine(capture, "nuget", archive.Id.ToLowerInvariant(), "conflict");
            foreach (string response in Directory.GetFiles(events).Order(StringComparer.Ordinal))
            {
                if (response.EndsWith(".missing", StringComparison.Ordinal)) continue;
                Check(response.EndsWith(".nupkg", StringComparison.Ordinal), "Unexpected registry response.");
                Inspect(Read(response, PackageLimit), archive, commit);
                Console.WriteLine($"{archive.Id} {archive.Version} is already on nuget.org from this release; push skipped");
                return;
            }

            throw new InvalidDataException("The conflicting NuGet version was never served.");
        }

        if (action == "summary")
        {
            Run("roster", capture, directory);
            Console.Write(Summary(dispatch, directory, version, contracts));
            return;
        }

        if (action == "nuget-replay")
        {
            foreach (var item in roster.Values.Where(item => item.Kind == "nupkg").OrderBy(item => item.Id, StringComparer.Ordinal))
            {
                ProcessItem(capture, commit, item);
            }

            return;
        }

        if (action == "roster")
        {
            var names = Directory.GetFileSystemEntries(directory);
            var allowed = roster.Keys.ToHashSet(StringComparer.Ordinal);
            if (v2) allowed.Add("candidate.json");
            Check(new DirectoryInfo(directory).LinkTarget is null && names.All(f => File.Exists(f) && new FileInfo(f).LinkTarget is null) && allowed.SetEquals(names.Select(Path.GetFileName)!), "Wrong verified directory roster.");
            if (!v2) return;
            var candidate = Parse(Read(Path.Combine(directory, "candidate.json"), ManifestLimit));
            Check(Text(candidate, "commit") == commit && Text(candidate, "runtimeVersion") == version && Text(candidate, "contractsVersion") == contracts, "Wrong local index.");
            var hashes = Obj(candidate, "artifacts");
            Keys(hashes, roster.Keys.ToArray());
            foreach (string name in roster.Keys)
            {
                var bytes = Read(Path.Combine(directory, name), PackageLimit);
                Check(bytes.Length > 0 && (int?)hashes[name]?["bytes"] == bytes.Length && (string?)hashes[name]?["sha256"] == Hash(bytes), "Package size or digest changed.");
            }

            return;
        }

        if (action == "npm-replay")
        {
            Run("roster", capture, directory);
            Check(v2, "No npm release for this schema.");
            var name = roster.Single(r => r.Value.Kind == "tgz").Key;
            string published = Path.Combine(capture, "published.tgz");
            if (!File.Exists(published))
            {
                Console.WriteLine("missing");
                return;
            }

            Check(Read(Path.Combine(directory, name), PackageLimit).SequenceEqual(Read(published, PackageLimit)), "Existing npm version has different bytes.");
            Console.WriteLine("present");
            return;
        }

        Check(action is "verify" or "build", "Expected verify, roster, summary, nuget-replay, confirm-replay or npm-replay.");
        string releaseClass = version.Contains('-') ? "prerelease" : "stable";
        Check(Text(dispatch, "release_class") == releaseClass, "Unexpected release class.");
        var required = new HashSet<string>(StringComparer.Ordinal) { "dotnet-coverage" };
        if (releaseClass == "stable") required.UnionWith(["invariants", "soak", "aot-scheduling", "aot-concurrency"]);
        var build = Parse(Read(Path.Combine(capture, "build.json"), 8 * ManifestLimit));
        Check(Text(build, "state") == "passed" && Text(build, "source") == "webhook" && Same(build, "branch", dispatch, "tag") && (build["tag"] == null || Same(build, "tag", dispatch, "tag")) && build["pull_request"] == null && Same(build, "id", dispatch, "build_id") && Same(build, "number", dispatch, "build_number") && Same(build, "commit", dispatch, "commit") && Same(Obj(build, "pipeline"), "slug", dispatch, "pipeline") && Same(Obj(build, "pipeline"), "id", dispatch, "pipeline_id"), "Build authority mismatch.");
        var jobs = new Dictionary<string, string>(StringComparer.Ordinal);
        foreach (var job in Arr(build, "jobs").Select(n => n?.AsObject() ?? throw new InvalidDataException("Invalid job.")))
        {
            if (Text(job, "type") == "waiter") continue;
            Check(Text(job, "type") == "script", "Unexpected job type.");
            if ((bool?)job["retried"] == true)
            {
                Check(Id(Text(job, "retried_in_job_id")), "Retried job lacks replacement.");
                continue;
            }

            Check(Text(job, "state") == "passed" && Id(Text(job, "id")) && jobs.TryAdd(Text(job, "step_key"), Text(job, "id")), "Invalid final job.");
        }

        Check(jobs.Keys.ToHashSet().SetEquals(required.Concat(["release-admission", Pack, Handoff])), "Unexpected final job roster.");
        if (action == "build") return;
        var responses = Parse(Read(Path.Combine(capture, "artifacts.json"), 8 * ManifestLimit));
        Dictionary<string, JsonNode> Members(string key)
        {
            var rows = new Dictionary<string, JsonNode>(StringComparer.Ordinal);
            foreach (var row in Arr(responses, jobs[key]))
            {
                Check(row != null && Text(row, "job_id") == jobs[key] && Text(row, "state") == "finished" && Id(Text(row, "id")) && rows.TryAdd(Text(row, "path"), row), "Invalid job artifact.");
            }

            return rows;
        }

        byte[] Download(JsonNode row, int limit) => Read(Path.Combine(capture, "bytes", Text(row, "job_id"), Text(row, "id")), limit);
        var hand = Members(Handoff);
        Check(hand.Count == 1 && hand.ContainsKey(Manifest), "Wrong handoff roster.");
        var raw = Download(hand[Manifest], ManifestLimit);
        Check(Hash(raw) == Text(dispatch, "manifest_sha256"), "Incorrect manifest digest.");
        var m = CanonicalInput(raw);
        string[] fields = ["schema", "repository", "repository_id", "tag", "tag_object", "commit", "version", "release_class", "control_revision", "image", "buildkite", "certification", "packages"];
        Keys(m, v2 ? [.. fields, "contracts_version"] : fields);
        Check(Text(m, "schema") == "lvlup-bifrost-release-manifest/" + (v2 ? "v2" : "v1") && Text(m, "repository") == Repository && (int?)m["repository_id"] == 1148478806 && Text(m, "version") == version && Regex.IsMatch(Text(m, "image"), @"^[a-z0-9][a-z0-9._/:-]{0,255}@sha256:[0-9a-f]{64}$"), "Wrong manifest identity.");
        foreach (var field in new[] { "tag", "tag_object", "commit", "release_class" }) Check(Same(m, field, dispatch, field), $"Wrong manifest {field}.");
        Check(Regex.IsMatch(Text(m, "control_revision"), "^[a-f0-9]{40}$") && (!v2 || Same(m, "control_revision", dispatch, "control_revision") && Same(m, "contracts_version", dispatch, "contracts_version")), "Wrong controller or Contracts revision.");
        var bk = Obj(m, "buildkite");
        Keys(bk, "organization", "pipeline_slug", "pipeline_id", "build_id", "build_number", "pack_job_id", "handoff_job_id");
        foreach (var field in new[] { "organization", "pipeline_id", "build_id", "build_number" }) Check(Same(bk, field, dispatch, field), "Wrong Buildkite identity.");
        Check(Same(bk, "pipeline_slug", dispatch, "pipeline") && Text(bk, "pack_job_id") == jobs[Pack] && Text(bk, "handoff_job_id") == jobs[Handoff], "Wrong release job identity.");
        var certified = new HashSet<string>();
        foreach (var suite in Arr(m, "certification").Select(n => n?.AsObject() ?? throw new InvalidDataException("Invalid suite.")))
        {
            Keys(suite, "suite", "job_id", "native_stress");
            var label = Text(suite, "suite");
            Check(required.Contains(label) && certified.Add(label) && Text(suite, "job_id") == jobs[label] && (bool?)suite["native_stress"] == (label == "dotnet-coverage"), "Wrong certification job.");
        }

        Check(required.SetEquals(certified), "Missing certification suite.");
        var pack = Members(Pack);
        Check(pack.Keys.ToHashSet().SetEquals(roster.Keys.Append(PackIndex)), "Wrong pack artifacts.");
        var items = Arr(m, "packages").ToDictionary(x => Text(x!, "file"), x => x!, StringComparer.Ordinal);
        Check(roster.Keys.ToHashSet().SetEquals(items.Keys), "Wrong packages in manifest.");
        if (v2)
        {
            var idx = CanonicalInput(Download(pack[PackIndex], ManifestLimit));
            Keys(idx, "schema", "tag", "commit", "version", "contracts_version", "packages");
            Check(Text(idx, "schema") == "lvlup-bifrost-packages/v2" && new[] { "tag", "commit", "version", "contracts_version" }.All(k => Same(idx, k, m, k)) && JsonNode.DeepEquals(Arr(idx, "packages"), new JsonArray(items.OrderBy(p => p.Key, StringComparer.Ordinal).Select(p => p.Value.DeepClone()).ToArray())), "Pack job index differs from certified handoff.");
        }

        Check(!Directory.Exists(directory) || !Directory.EnumerateFileSystemEntries(directory).Any(), "Output must be empty.");
        var hashesOut = new JsonObject();
        string temp = Directory.CreateTempSubdirectory("bifrost-handoff-").FullName;
        try
        {
            foreach (var (name, item) in roster)
            {
                var record = items[name];
                string[] keys = ["file", "id", "kind", "size", "sha256"];
                Keys(record, v2 ? [.. keys, "version"] : keys);
                var bytes = Download(pack[name], PackageLimit);
                string sha = Hash(bytes);
                Check(Text(record, "id") == item.Id && Text(record, "kind") == item.Kind && (!v2 || Text(record, "version") == item.Version) && bytes.Length > 0 && (int?)record["size"] == bytes.Length && (int?)pack[name]["file_size"] == bytes.Length && Text(record, "sha256") == sha && (pack[name]["sha256sum"] == null || Text(pack[name], "sha256sum") == sha), "Package identity or bytes differ.");
                Inspect(bytes, item, commit);
                File.WriteAllBytes(Path.Combine(temp, name), bytes);
                hashesOut[name] = new JsonObject { ["bytes"] = bytes.Length, ["sha256"] = sha };
            }

            if (v2) File.WriteAllText(Path.Combine(temp, "candidate.json"), Canonical(new JsonObject { ["artifacts"] = hashesOut, ["commit"] = commit, ["runtimeVersion"] = version, ["contractsVersion"] = contracts }) + "\n");
            InstallVerified(temp, directory);
        }
        finally
        {
            Directory.Delete(temp, true);
        }

        static void ProcessItem(string capture, string commit, Archive item)
        {
            var folder = Path.Combine(capture, "nuget", item.Id.ToLowerInvariant());
            var indexPath = Path.Combine(folder, "index.json");
            if (!File.Exists(indexPath)) return;
            var versions = Arr(Parse(Read(indexPath, ManifestLimit * 8)), "versions");
            if (!versions.Any(v => (string?)v == item.Version.ToLowerInvariant())) return;
            var archive = Read(Path.Combine(folder, "published.nupkg"), PackageLimit);
            Inspect(archive, item, commit);
            Console.WriteLine(item.Id);
        }
    }
}
