// Copyright (c) Levelup Software. All rights reserved.
// Licensed under the Business Source License 1.1. See LICENSE in the repository root.
using System.Globalization;
using System.Text;
using System.Text.Json.Nodes;
using System.Text.RegularExpressions;

namespace Bifrost.Release;

internal static partial class Program
{
    private static string ManifestFile => ReleaseContract.ManifestFile;
    private static string PackagesFile => ReleaseContract.PackagesFile;
    private static string Pipeline => ReleaseContract.Pipeline;

    private static string Uuid(string value)
    {
        Require(Guid.TryParseExact(value, "D", out var id) && id.ToString("D") == value, "Expected a canonical UUID.");
        return value;
    }

    private static string Field(JsonNode node, string key) => (string?)node[key] ?? throw new InvalidDataException("Missing " + key);
    private static JsonArray Rows(JsonNode node, string key) => node[key] as JsonArray ?? throw new InvalidDataException("Missing " + key);
    private static JsonNode Ordered(JsonNode source)
    {
        if (source is JsonObject obj)
        {
            var result = new JsonObject();
            foreach (var (key, value) in obj.OrderBy(pair => pair.Key, StringComparer.Ordinal)) result.Add(key, value is null ? null : Ordered(value));
            return result;
        }

        return source is JsonArray array ? new JsonArray(array.Select(item => item is null ? null : Ordered(item)).ToArray()) : source.DeepClone();
    }

    internal static void Handoff(ReleaseIO io, string profile, string target)
    {
        var tag = io.Env("RELEASE_TAG");
        var version = Version(profile, tag);
        var commit = io.Env("RELEASE_COMMIT");
        var number = io.Env("RELEASE_BUILD_NUMBER");
        var buildId = Uuid(io.Env("RELEASE_BUILD_ID"));
        var pipelineId = Uuid(io.Env("BIFROST_RELEASE_PIPELINE_ID"));
        var tagRef = "refs/tags/" + tag;
        Require(io.Env("GITHUB_REPOSITORY_ID") == ReleaseContract.RepositoryId.ToString(CultureInfo.InvariantCulture) && io.Env("GITHUB_REPOSITORY") == ReleaseContract.Repository
            && io.Env("GITHUB_EVENT_NAME") == "workflow_dispatch" && io.Env("GITHUB_REF") == tagRef
            && Revision().IsMatch(commit) && io.Env("GITHUB_SHA") == commit && io.Run("git", "rev-parse", "HEAD") == commit
            && io.Run("git", "rev-parse", tagRef + "^{commit}") == commit
            && io.Run("git", "rev-list", "--first-parent", "refs/remotes/origin/main").Split('\n').Contains(commit), "Unadmitted release identity.");
        Require(Regex.IsMatch(number, @"\A[1-9][0-9]{0,9}\z") && Regex.IsMatch(io.Env("RELEASE_MANIFEST_SHA256"), @"\A[a-f0-9]{64}\z"), "Invalid build or manifest identity.");
        var token = io.Env("BUILDKITE_RELEASE_READ_TOKEN");
        Require(token.Length > 0 && !token.Any(char.IsControl), "Invalid read credential.");
        var endpoint = "https://api.buildkite.com/v2/organizations/" + ReleaseContract.Organization + "/pipelines/" + Pipeline + "/builds/" + number;
        byte[] Get(string path, int limit) => io.Fetch(new Uri(endpoint + path), limit, token, redirect: path.EndsWith("/download", StringComparison.Ordinal))!;
        JsonNode build;
        var deadline = System.Diagnostics.Stopwatch.StartNew();
        while (true)
        {
            build = ReleaseIO.Json(Get("?include_retried_jobs=true", 8 * MetadataLimit));
            if (Field(build, "state") is not ("scheduled" or "creating" or "running")) break;
            Require(deadline.Elapsed < TimeSpan.FromMinutes(15), "Build did not finish.");
            Thread.Sleep(TimeSpan.FromSeconds(10));
        }

        Require(Field(build, "id") == buildId && (long?)build["number"] == long.Parse(number, CultureInfo.InvariantCulture)
            && Field(build, "commit") == commit && Field(build, "branch") == tag && ((string?)build["tag"] ?? tag) == tag
            && Field(build, "source") == "webhook" && (build["pull_request"] is null || build["pull_request"]!.ToJsonString() is "false" or "\"\"") && Field(build, "state") == "passed"
            && (string?)build["pipeline"]?["id"] == pipelineId && (string?)build["pipeline"]?["slug"] == Pipeline, "Foreign or unsuccessful Buildkite build.");
        var jobs = new Dictionary<string, string>();
        foreach (var job in Rows(build, "jobs").Select(j => j!))
        {
            if (Field(job, "type") == "waiter" || (bool?)job["retried"] == true) continue;
            Require(Field(job, "type") == "script" && Field(job, "state") == "passed" && (int?)job["exit_status"] == 0
                && (bool?)job["soft_failed"] == false && jobs.TryAdd(Field(job, "step_key"), Uuid(Field(job, "id"))), "Release job did not pass.");
        }

        string admissionKey = ReleaseContract.StepKey("admission"), packKey = ReleaseContract.StepKey("pack"), handoffKey = ReleaseContract.StepKey("handoff");
        var pack = jobs[packKey];
        var handoff = jobs[handoffKey];
        Require(jobs.ContainsKey(admissionKey), "Missing release admission.");
        Dictionary<string, string> Artifacts(string job, IEnumerable<string> names)
        {
            var rows = ReleaseIO.Json(Get($"/jobs/{job}/artifacts?per_page=100", MetadataLimit)).AsArray();
            var map = new Dictionary<string, string>();
            foreach (var row in rows.Select(r => r!))
            {
                Require(Field(row, "state") == "finished" && Field(row, "job_id") == job, "Foreign or unfinished artifact.");
                map.Add(Field(row, "path"), Uuid(Field(row, "id")));
            }

            Require(map.Count < 100 && map.Keys.ToHashSet().SetEquals(names), "Artifact roster differs.");
            return map;
        }

        byte[] Download(string job, string id, int limit) => Get($"/jobs/{job}/artifacts/{id}/download", limit);
        var raw = Download(handoff, Artifacts(handoff, [ManifestFile])[ManifestFile], MetadataLimit);
        Require(Digest(raw) == io.Env("RELEASE_MANIFEST_SHA256"), "Handoff digest differs.");
        var manifest = ReleaseIO.Json(raw);
        Require(raw.AsSpan().SequenceEqual(Encoding.UTF8.GetBytes(Ordered(manifest).ToJsonString(Canonical) + "\n"))
            && Field(manifest, "schema") == ReleaseContract.ManifestSchema && Field(manifest, "repository") == io.Env("GITHUB_REPOSITORY")
            && (long?)manifest["repository_id"] == ReleaseContract.RepositoryId && Field(manifest, "tag") == tag && Field(manifest, "commit") == commit
            && Field(manifest, "tag_object") == io.Run("git", "rev-parse", tagRef) && Field(manifest, "version") == version
            && Field(manifest, "profile") == profile && Field(manifest, "release_class") == (version.Contains('-') ? "prerelease" : "stable"), "Handoff release identity differs.");
        var binding = new JsonObject
        {
            ["organization"] = ReleaseContract.Organization,
            ["pipeline_slug"] = Pipeline,
            ["pipeline_id"] = pipelineId,
            ["build_id"] = buildId,
            ["build_number"] = long.Parse(number, CultureInfo.InvariantCulture),
            ["pack_job_id"] = pack,
            ["handoff_job_id"] = handoff
        };
        Require(JsonNode.DeepEquals(manifest["buildkite"], binding), "Handoff job identities differ.");
        var suites = new HashSet<string>();
        foreach (var proof in Rows(manifest, "certification").Select(p => p!))
        {
            var suite = Field(proof, "suite");
            Require(suites.Add(suite) && jobs.GetValueOrDefault(suite) == Field(proof, "job_id"), "Certification job differs.");
        }

        Require(suites.Count > 0 && suites.SetEquals(jobs.Keys.Except([admissionKey, packKey, handoffKey])), "Certification is incomplete.");
        var names = Roster(profile, version).Keys;
        var artifacts = Artifacts(pack, names.Append(PackagesFile));
        var record = Download(pack, artifacts[PackagesFile], MetadataLimit);
        var absoluteTarget = Path.GetFullPath(target);
        var scratch = Directory.CreateDirectory(Path.Combine(Path.GetDirectoryName(absoluteTarget)!, ".handoff-" + Guid.NewGuid().ToString("N")));
        try
        {
            foreach (var name in names) File.WriteAllBytes(Path.Combine(scratch.FullName, name), Download(pack, artifacts[name], ArchiveLimit));
            var snapshot = Snapshot(scratch.FullName, profile, tag, commit);
            Require(record.AsSpan().SequenceEqual(snapshot) && JsonNode.DeepEquals(ReleaseIO.Json(snapshot)["packages"], manifest["packages"]), "Certified archive bytes differ.");
            File.WriteAllBytes(Path.Combine(scratch.FullName, PackagesFile), record);
            File.WriteAllBytes(Path.Combine(scratch.FullName, ManifestFile), raw);
            Directory.Move(scratch.FullName, absoluteTarget);
        }
        finally
        {
            if (Directory.Exists(scratch.FullName)) scratch.Delete(true);
        }
    }
}
