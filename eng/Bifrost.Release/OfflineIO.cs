// Copyright (c) Levelup Software. All rights reserved.
// Licensed under the Business Source License 1.1. See LICENSE in the repository root.
using System.Globalization;
using System.Security.Cryptography;
using System.Text;
using System.Text.Json.Nodes;

namespace Bifrost.Release;

/// <summary>
/// Serves a release handoff from a directory instead of Buildkite, GitHub and git, so the real
/// <see cref="Program.Handoff"/> can verify what the release control produced before any tag exists.
/// The directory holds what a release build uploads: the archives and the packages record from the pack
/// job, and the manifest from the handoff job. The build itself is rebuilt from the manifest's
/// <c>buildkite</c> binding and <c>certification</c> list, so every name, schema and identity check in
/// the handoff still runs against the control's output and this repository's contract.
/// </summary>
internal sealed class OfflineIO : ReleaseIO
{
    private readonly string directory;
    private readonly JsonNode manifest;
    private readonly byte[] manifestBytes;
    private readonly string endpoint;
    private readonly string admissionJob = Guid.NewGuid().ToString("D");
    private readonly Dictionary<string, string> artifactIds = new(StringComparer.Ordinal);

    internal OfflineIO(string directory)
    {
        this.directory = Path.GetFullPath(directory);
        var path = Path.Combine(this.directory, ReleaseContract.ManifestFile);
        if (!File.Exists(path)) throw new InvalidDataException("Missing " + ReleaseContract.ManifestFile + " in the handoff directory.");
        manifestBytes = File.ReadAllBytes(path);
        manifest = Json(manifestBytes);
        var binding = manifest["buildkite"] ?? throw new InvalidDataException("Manifest lacks a buildkite binding.");
        endpoint = "https://api.buildkite.com/v2/organizations/" + ReleaseContract.Organization + "/pipelines/" + ReleaseContract.Pipeline
            + "/builds/" + Number(binding);
    }

    private JsonNode Binding => manifest["buildkite"]!;

    private string Tag => Text(manifest, "tag");

    private string Commit => Text(manifest, "commit");

    internal override string Env(string key) => key switch
    {
        "RELEASE_TAG" => Tag,
        "RELEASE_COMMIT" => Commit,
        "RELEASE_BUILD_NUMBER" => Number(Binding),
        "RELEASE_BUILD_ID" => Text(Binding, "build_id"),
        "BIFROST_RELEASE_PIPELINE_ID" => Text(Binding, "pipeline_id"),
        "RELEASE_MANIFEST_SHA256" => Convert.ToHexStringLower(SHA256.HashData(manifestBytes)),
        "BUILDKITE_RELEASE_READ_TOKEN" => "offline",
        "GITHUB_REPOSITORY_ID" => ReleaseContract.RepositoryId.ToString(CultureInfo.InvariantCulture),
        "GITHUB_REPOSITORY" => ReleaseContract.Repository,
        "GITHUB_EVENT_NAME" => "workflow_dispatch",
        "GITHUB_REF" => "refs/tags/" + Tag,
        "GITHUB_SHA" => Commit,
        _ => throw new InvalidDataException("The offline handoff has no " + key + "."),
    };

    internal override (int Code, string Output, string Error) Execute(string binary, string[] args, byte[]? input = null)
    {
        var tagRef = "refs/tags/" + Tag;
        return (binary, args) switch
        {
            ("git", ["rev-parse", "HEAD"]) => (0, Commit, ""),
            ("git", ["rev-parse", var name]) when name == tagRef + "^{commit}" => (0, Commit, ""),
            ("git", ["rev-parse", var name]) when name == tagRef => (0, Text(manifest, "tag_object"), ""),
            ("git", ["rev-list", "--first-parent", "refs/remotes/origin/main"]) => (0, Commit, ""),
            _ => throw new InvalidDataException("The offline handoff cannot run " + binary + " " + string.Join(' ', args) + "."),
        };
    }

    internal override byte[]? Fetch(Uri uri, int limit, string? bearer = null, bool post = false, bool redirect = false, bool allowMissing = false)
    {
        var url = uri.ToString();
        if (post || !url.StartsWith(endpoint, StringComparison.Ordinal))
        {
            throw new InvalidDataException("The offline handoff does not serve " + url + ".");
        }

        var path = url[endpoint.Length..];
        var parts = path.Split('/', StringSplitOptions.RemoveEmptyEntries);
        var body = (path, parts) switch
        {
            ("?include_retried_jobs=true", _) => Encoding.UTF8.GetBytes(Build().ToJsonString()),
            (_, ["jobs", var job, var list]) when list == "artifacts?per_page=100" => Encoding.UTF8.GetBytes(Artifacts(job).ToJsonString()),
            (_, ["jobs", var job, "artifacts", var id, "download"]) => Download(job, id),
            _ => throw new InvalidDataException("The offline handoff does not serve " + url + "."),
        };
        if (body.Length > limit) throw new InvalidDataException("Response exceeds limit.");
        return body;
    }

    private JsonObject Build()
    {
        var jobs = new JsonArray(
            Job(ReleaseContract.StepKey("admission"), admissionJob),
            Job(ReleaseContract.StepKey("pack"), Text(Binding, "pack_job_id")),
            Job(ReleaseContract.StepKey("handoff"), Text(Binding, "handoff_job_id")));
        foreach (var proof in manifest["certification"]?.AsArray() ?? [])
        {
            jobs.Add(Job(Text(proof!, "suite"), Text(proof!, "job_id")));
        }

        return new JsonObject
        {
            ["id"] = Text(Binding, "build_id"),
            ["number"] = long.Parse(Number(Binding), CultureInfo.InvariantCulture),
            ["commit"] = Commit,
            ["branch"] = Tag,
            ["tag"] = Tag,
            ["source"] = "webhook",
            ["pull_request"] = null,
            ["state"] = "passed",
            ["pipeline"] = new JsonObject { ["id"] = Text(Binding, "pipeline_id"), ["slug"] = Text(Binding, "pipeline_slug") },
            ["jobs"] = jobs,
        };
    }

    private static JsonObject Job(string key, string id) => new()
    {
        ["id"] = id,
        ["type"] = "script",
        ["state"] = "passed",
        ["exit_status"] = 0,
        ["soft_failed"] = false,
        ["retried"] = false,
        ["step_key"] = key,
    };

    // The handoff job uploads the manifest; the pack job uploads everything else in the directory.
    private JsonArray Artifacts(string job)
    {
        var files = Directory.EnumerateFiles(directory).Select(Path.GetFileName).Cast<string>().Order(StringComparer.Ordinal);
        var names = job == Text(Binding, "handoff_job_id")
            ? [ReleaseContract.ManifestFile]
            : job == Text(Binding, "pack_job_id")
                ? files.Where(name => name != ReleaseContract.ManifestFile).ToArray()
                : throw new InvalidDataException("The offline handoff has no artifacts for job " + job + ".");
        var rows = new JsonArray();
        foreach (var name in names)
        {
            var id = Id(job, name);
            rows.Add(new JsonObject { ["id"] = id, ["job_id"] = job, ["path"] = name, ["state"] = "finished" });
        }

        return rows;
    }

    private byte[] Download(string job, string id)
    {
        var name = artifactIds.Single(pair => pair.Value == id && pair.Key.StartsWith(job + "/", StringComparison.Ordinal)).Key[(job.Length + 1)..];
        return File.ReadAllBytes(Path.Combine(directory, name));
    }

    private string Id(string job, string name)
    {
        var key = job + "/" + name;
        if (!artifactIds.TryGetValue(key, out var id))
        {
            id = Guid.NewGuid().ToString("D");
            artifactIds.Add(key, id);
        }

        return id;
    }

    private static string Number(JsonNode binding) =>
        ((long?)binding["build_number"] ?? throw new InvalidDataException("Manifest lacks build_number.")).ToString(CultureInfo.InvariantCulture);

    private static string Text(JsonNode node, string key) => (string?)node[key] ?? throw new InvalidDataException("Manifest lacks " + key + ".");
}
