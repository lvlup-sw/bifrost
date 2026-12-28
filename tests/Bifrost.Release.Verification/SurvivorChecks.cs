// Copyright (c) Levelup Software. All rights reserved.
// Licensed under the Business Source License 1.1. See LICENSE in the repository root.
using System.IO.Compression;
using System.Security.Cryptography;
using System.Text;
using System.Text.Json.Nodes;

namespace Bifrost.Release.Verification;

internal static class SurvivorChecks
{
    private const string Commit = "cccccccccccccccccccccccccccccccccccccccc";

    internal static void Verify(string profile, string tag, DirectoryInfo source)
    {
        var fixture = new Services(profile, tag, source);
        Release.Program.Probe(fixture, profile);
        var calls = fixture.Requests;
        if (calls != (profile == "product" ? 0 : 2)) throw new InvalidDataException("Probe exchanged an unexpected credential.");
        fixture.Legacy = true;
        Reject(() => Release.Program.Probe(fixture, profile));
        Reject(() => Release.Program.Handoff(fixture, profile, "unused"));
        fixture.Legacy = false;
        fixture.ForeignIssuer = true;
        int requestsBeforeForeign = fixture.Requests;
        if (profile == "product")
        {
            Release.Program.Probe(fixture, profile);
        }
        else
        {
            Reject(() => Release.Program.Probe(fixture, profile));
        }

        if (fixture.Requests != requestsBeforeForeign) throw new InvalidDataException("Foreign-issuer probe sent a request.");
        fixture.ForeignIssuer = false;

        fixture.TagMode = true;
        var scratch = Directory.CreateTempSubdirectory();
        try
        {
            var target = Path.Combine(scratch.FullName, "certified");
            Release.Program.Handoff(fixture, profile, target);
            OfflineChecks(profile, target, scratch.FullName);
            fixture.SoftFail = true;
            Reject(() => Release.Program.Handoff(fixture, profile, target + "-soft"));
            fixture.SoftFail = false;
            fixture.Corrupt = true;
            Reject(() => Release.Program.Handoff(fixture, profile, target + "-corrupt"));
            fixture.Corrupt = false;
            fixture.Unlisted = true;
            Release.Program.Publish(fixture, profile, Path.GetRelativePath(Environment.CurrentDirectory, target));
            if (fixture.Pushed.Count == 0) throw new InvalidDataException("Accepted-but-unlisted fixture executed no pushes.");
            fixture.Unlisted = false;
            fixture.Pushed.Clear();
            Release.Program.Publish(fixture, profile, Path.GetRelativePath(Environment.CurrentDirectory, target));
            var pushes = fixture.Pushed.Count;
            if (pushes == 0) throw new InvalidDataException("Registry fixture executed no pushes.");
            Release.Program.Publish(fixture, profile, Path.GetRelativePath(Environment.CurrentDirectory, target));
            if (fixture.Pushed.Count != pushes) throw new InvalidDataException("Registry replay duplicated a push.");
            fixture.PublishedEmpty = true;
            Reject(() => Release.Program.Finish(fixture, target));
            if (fixture.Uploads != 0) throw new InvalidDataException("Finish uploaded into an already published release.");
            fixture.PublishedEmpty = false;
            if (!Release.Program.Finish(fixture, target)) throw new InvalidDataException("Finish did not report that it made the release public.");
            if (!fixture.Completed) throw new InvalidDataException("Offline release did not reconcile.");
            if (Release.Program.Finish(fixture, target)) throw new InvalidDataException("A replay of a public release reported a new release.");
            fixture.CorruptAsset = true;
            Reject(() => Release.Program.Finish(fixture, target));
            fixture.CorruptAsset = false;
            var file = Directory.GetFiles(target, "*.nupkg").First();
            fixture.SignedDigest = Convert.ToBase64String(SHA256.HashData(File.ReadAllBytes(file)));
            using var buffer = new MemoryStream();
            using (var zip = new ZipArchive(buffer, ZipArchiveMode.Create, true)) zip.CreateEntry(".signature.p7s");
            if (!Release.Program.MatchesRegistryArchive(fixture, file, buffer.ToArray())) throw new InvalidDataException("Signed replay refused.");
            fixture.SignedDigest = "wrong";
            if (Release.Program.MatchesRegistryArchive(fixture, file, buffer.ToArray())) throw new InvalidDataException("Uncertified signed bytes passed.");
        }
        finally
        {
            scratch.Delete(true);
        }
    }

    // The certified directory is exactly what a release build hands off, so the offline verifier must
    // accept it, and must refuse it once a contract value in the manifest or a file name drifts.
    private static void OfflineChecks(string profile, string certified, string scratch)
    {
        Release.Program.Handoff(new OfflineIO(certified), profile, Path.Combine(scratch, "offline"));
        var manifest = Release.ReleaseContract.ManifestFile;
        Reject(() => Release.Program.Handoff(new OfflineIO(Drift(certified, scratch, "slug", manifest, Release.ReleaseContract.Pipeline, "retired-release")), profile, Path.Combine(scratch, "offline-slug")));
        Reject(() => Release.Program.Handoff(new OfflineIO(Drift(certified, scratch, "schema", manifest, Release.ReleaseContract.ManifestSchema, "lvlup-bifrost-release-manifest/v9")), profile, Path.Combine(scratch, "offline-schema")));
        var renamed = Copy(certified, Path.Combine(scratch, "renamed"));
        File.Move(Path.Combine(renamed, Release.ReleaseContract.PackagesFile), Path.Combine(renamed, "renamed-packages.json"));
        Reject(() => Release.Program.Handoff(new OfflineIO(renamed), profile, Path.Combine(scratch, "offline-renamed")));
    }

    private static string Drift(string source, string scratch, string name, string file, string from, string to)
    {
        var copy = Copy(source, Path.Combine(scratch, "drift-" + name));
        var path = Path.Combine(copy, file);
        var text = File.ReadAllText(path);
        if (!text.Contains('"' + from + '"', StringComparison.Ordinal)) throw new InvalidDataException($"Manifest lacks {from}; the drift check would prove nothing.");
        File.WriteAllText(path, text.Replace('"' + from + '"', '"' + to + '"', StringComparison.Ordinal));
        return copy;
    }

    private static string Copy(string source, string target)
    {
        Directory.CreateDirectory(target);
        foreach (var file in Directory.EnumerateFiles(source)) File.Copy(file, Path.Combine(target, Path.GetFileName(file)));
        return target;
    }

    private static void Reject(Action action)
    {
        try
        {
            action();
        }
        catch (InvalidDataException)
        {
            return;
        }

        throw new InvalidDataException("Expected the release operation to refuse the fixture.");
    }

    private sealed class Services(string profile, string tag, DirectoryInfo source) : ReleaseIO
    {
        private static readonly string Manifest = Release.ReleaseContract.ManifestFile;
        private static readonly string Record = Release.ReleaseContract.PackagesFile;
        private static readonly string[] Steps =
            [Release.ReleaseContract.StepKey("admission"), Release.ReleaseContract.StepKey("pack"), Release.ReleaseContract.StepKey("handoff"), "unit"];
        private readonly Dictionary<string, string> assets = [];
        internal bool Legacy { get; set; }
        internal bool ForeignIssuer { get; set; }
        internal bool TagMode { get; set; }
        internal bool SoftFail { get; set; }
        internal bool Corrupt { get; set; }
        internal bool CorruptAsset { get; set; }
        internal bool Completed { get; set; }
        internal bool PublishedEmpty { get; set; }

        /// <summary>Gets or sets whether a push succeeds while the registry does not list the package yet.</summary>
        /// <remarks>nuget.org validates and indexes a package for many minutes after it accepts the push.
        /// A registry read for a pushed file in this mode means the publisher polls, so the fixture refuses it.</remarks>
        internal bool Unlisted { get; set; }
        internal int Uploads { get; private set; }
        internal int Requests { get; set; }
        internal HashSet<string> Pushed { get; } = [];
        internal string SignedDigest { get; set; } = "";
        private static string Id(int i) => Guid.Parse($"00000000-0000-4000-8000-{i:D12}").ToString("D");
        private string[] Files => Directory.GetFiles(source.FullName).Select(Path.GetFileName).Cast<string>().Order(StringComparer.Ordinal).ToArray();
        private JsonNode Packages => JsonNode.Parse(File.ReadAllText(Path.Combine(source.FullName, Record)))!["packages"]!;
        private byte[] ManifestBytes()
        {
            var result = new JsonObject
            {
                ["buildkite"] = new JsonObject { ["build_id"] = Id(8), ["build_number"] = 1, ["handoff_job_id"] = Id(2), ["organization"] = Release.ReleaseContract.Organization, ["pack_job_id"] = Id(1), ["pipeline_id"] = Id(9), ["pipeline_slug"] = Release.ReleaseContract.Pipeline },
                ["certification"] = new JsonArray(new JsonObject { ["job_id"] = Id(3), ["suite"] = "unit" }),
                ["commit"] = Commit,
                ["packages"] = Packages.DeepClone(),
                ["profile"] = profile,
                ["release_class"] = "prerelease",
                ["repository"] = "lvlup-sw/bifrost",
                ["repository_id"] = 1128754495,
                ["schema"] = Release.ReleaseContract.ManifestSchema,
                ["tag"] = tag,
                ["tag_object"] = Commit,
                ["version"] = "1.2.3-beta.1",
            };
            return Encoding.UTF8.GetBytes(result.ToJsonString() + "\n");
        }

        internal override string Env(string key) => key switch
        {
            "NUGET_API_KEY" => "local-fixture",
            "GITHUB_REPOSITORY_ID" => Legacy ? "1148478806" : "1128754495",
            "GITHUB_REPOSITORY" => "lvlup-sw/bifrost",
            "GITHUB_EVENT_NAME" => "workflow_dispatch",
            "GITHUB_REF" => TagMode ? "refs/tags/" + tag : "refs/heads/main",
            "GITHUB_WORKFLOW_REF" => "lvlup-sw/bifrost/.github/workflows/" + profile switch { "product" => "publish", _ => "publish-bifrost-contracts" } + ".yml@refs/heads/main",
            "ACTIONS_ID_TOKEN_REQUEST_URL" => ForeignIssuer ? "https://foreign.invalid/token" : "https://issuer.actions.githubusercontent.com/token?audience=wrong",
            "ACTIONS_ID_TOKEN_REQUEST_TOKEN" => "runner",
            "RELEASE_TAG" => tag,
            "RELEASE_COMMIT" or "GITHUB_SHA" => Commit,
            "RELEASE_BUILD_NUMBER" => "1",
            "RELEASE_BUILD_ID" => Id(8),
            "BIFROST_RELEASE_PIPELINE_ID" => Id(9),
            "BUILDKITE_RELEASE_READ_TOKEN" => "reader",
            "RELEASE_MANIFEST_SHA256" => Convert.ToHexStringLower(SHA256.HashData(ManifestBytes())),
            _ => throw new InvalidDataException("Unexpected environment key " + key),
        };

        internal override (int Code, string Output, string Error) Execute(string binary, string[] args, byte[]? input = null)
        {
            if (binary == "npm" && args[0] == "publish" || binary == "dotnet" && args is ["nuget", "push", ..])
            {
                var archive = args[binary == "npm" ? 1 : 2];
                if (!Path.IsPathFullyQualified(archive)) throw new InvalidDataException("Expected an absolute package path.");
                var name = Path.GetFileName(archive);
                if (!Pushed.Add(name)) throw new InvalidDataException("Duplicate publication.");
                return Unlisted ? (0, "accepted", "") : (1, "", "lost fixture response after accepting bytes");
            }

            if (binary == "git") return (0, Commit, "");
            if (binary == "dotnet" && args is ["nuget", "verify", "--all", _]) return (0, "", "");
            if (binary == "openssl") return (0, "Version:1\n2.16.840.1.101.3.4.2.1-Hash:" + SignedDigest, "");
            if (binary == "gh" && args[1] == "view")
            {
                var rows = assets.Select(a => (JsonNode)new JsonObject { ["name"] = a.Key, ["digest"] = CorruptAsset ? "wrong" : a.Value }).ToArray();
                if (PublishedEmpty) rows = [];
                return (0, new JsonObject { ["tagName"] = tag, ["isDraft"] = !Completed && !PublishedEmpty, ["assets"] = new JsonArray(rows) }.ToJsonString(), "");
            }

            if (binary == "gh" && args[1] == "upload")
            {
                Uploads++;
                assets.Add(Path.GetFileName(args[3]), "sha256:" + Convert.ToHexStringLower(SHA256.HashData(File.ReadAllBytes(args[3]))));
                return (0, "", "");
            }

            if (binary == "gh" && args[1] == "edit")
            {
                Completed = true;
                return (0, "", "");
            }

            throw new InvalidDataException("Unexpected external command " + binary);
        }

        internal override byte[]? Fetch(Uri uri, int limit, string? bearer = null, bool post = false, bool redirect = false, bool allowMissing = false)
        {
            Requests++;
            byte[] Json(JsonNode node) => Encoding.UTF8.GetBytes(node.ToJsonString());
            if (uri.Host == "issuer.actions.githubusercontent.com" && bearer == "runner" && !post && !redirect
                && Uri.UnescapeDataString(uri.Query).Contains("audience=npm:registry.npmjs.org", StringComparison.Ordinal)) return "{\"value\":\"issued\"}"u8.ToArray();
            if (uri.Host == "registry.npmjs.org" && bearer == "issued" && post && !redirect
                && Uri.UnescapeDataString(uri.AbsolutePath).EndsWith(profile == "product" ? "@lvlup-sw/bifrost" : "@lvlup-sw/" + profile, StringComparison.Ordinal)) return "{\"token\":\"approved\"}"u8.ToArray();
            if (uri.Host == "api.buildkite.com" && bearer == "reader")
            {
                var path = uri.Segments.Select(s => s.Trim('/')).ToArray();
                if (uri.Query.StartsWith("?include", StringComparison.Ordinal))
                {
                    return ProcessSelect(tag);
                }

                var job = path[Array.IndexOf(path, "jobs") + 1];
                var names = job == Id(2) ? new[] { Manifest } : Files;
                if (path[^1] == "artifacts")
                {
                    return Json(new JsonArray(names.Select((n, i) => (JsonNode)new JsonObject
                { ["id"] = Id(100 + i), ["path"] = n, ["state"] = "finished", ["job_id"] = job }).ToArray()));
                }

                for (var i = 0; i < names.Length; i++)
                {
                    if (!(Id(100 + i) == path[^2]))
                    {
                        continue;
                    }

                    var name = names[i];
                    var data = name == Manifest ? ManifestBytes() : File.ReadAllBytes(Path.Combine(source.FullName, name));
                    ProcessNames(name, ref data);
                    return data;
                }
            }

            foreach (var row in Packages.AsArray().Select(r => r!))
            {
                var name = (string)row["file"]!;
                var id = ((string)row["id"]!).ToLowerInvariant();
                var path = Uri.UnescapeDataString(uri.AbsolutePath);
                var bytes = File.ReadAllBytes(Path.Combine(source.FullName, name));
                if (Unlisted && Pushed.Contains(name) && path.Contains(id, StringComparison.Ordinal))
                    throw new InvalidDataException("Publish polled the registry for " + name + " after an accepted push.");
                if ((string?)row["kind"] == "npm" && uri.Host == "registry.npmjs.org")
                {
                    if (path == "/" + name) return bytes;
                    if (path.StartsWith("/" + id + "/", StringComparison.Ordinal))
                    {
                        if (!Pushed.Contains(name)) return null;
                        return Json(new JsonObject
                    {
                        ["dist"] = new JsonObject
                        {
                            ["integrity"] = "sha512-" + Convert.ToBase64String(SHA512.HashData(bytes)),
                            ["tarball"] = "https://registry.npmjs.org/" + name,
                            ["attestations"] = new JsonObject { ["provenance"] = new JsonObject { ["predicateType"] = "fixture" } }
                        }
                    });
                    }
                }
                else if (uri.Host == "api.nuget.org" && path.EndsWith("/" + name.ToLowerInvariant(), StringComparison.Ordinal))
                {
                    return Pushed.Contains(name) ? bytes : null;
                }
                else if (uri.Host == "www.nuget.org" && (string?)row["kind"] == "symbols" && path.Contains("/" + id + "/", StringComparison.Ordinal))
                {
                    return Pushed.Contains(name) ? bytes : null;
                }
            }

            throw new InvalidDataException("Unexpected fixture URI " + uri.AbsolutePath);

            byte[]? ProcessSelect(string tag)
            {
                var jobs = Steps.Select((s, i) => (JsonNode)new JsonObject { ["id"] = Id(i), ["step_key"] = s, ["type"] = "script", ["state"] = "passed", ["exit_status"] = 0, ["soft_failed"] = SoftFail && i == 2 }).ToArray();
                return Json(new JsonObject
                {
                    ["id"] = Id(8),
                    ["number"] = 1,
                    ["commit"] = Commit,
                    ["branch"] = tag,
                    ["source"] = "webhook",
                    ["state"] = "passed",
                    ["pipeline"] = new JsonObject { ["id"] = Id(9), ["slug"] = Release.ReleaseContract.Pipeline },
                    ["jobs"] = new JsonArray(jobs)
                });
            }

            void ProcessNames(string name, ref byte[]? data)
            {
                if (Corrupt && name.EndsWith(".nupkg", StringComparison.Ordinal)) data = [1, 2, 3];
            }
        }
    }
}
