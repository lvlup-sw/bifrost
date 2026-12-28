// Copyright (c) Levelup Software. All rights reserved.
// Licensed under the Business Source License 1.1. See LICENSE in the repository root.

using System.Diagnostics;
using System.Net;
using System.Net.Http.Headers;
using System.Text.Json.Nodes;
using System.Text.RegularExpressions;

namespace Bifrost.PackageConsumers;

internal sealed class HistoricalReleaseTransport(HttpClient client, string token, Action<TimeSpan> wait, Func<TimeSpan> elapsed)
{
    private const int ManifestLimit = 1024 * 1024;
    private const int ApiLimit = 8 * ManifestLimit;
    private const int ArchiveLimit = 64 * ManifestLimit;
    private const string Api = "https://api.buildkite.com/v2/";
    private readonly record struct Response(HttpStatusCode Status, byte[] Bytes, string? Next, Uri? Location);
    private sealed class Transient(string message, int delay) : IOException(message)
    {
        internal int Delay { get; } = delay;
    }

    internal static void Acquire(string capture, string output)
    {
        using var handler = new HttpClientHandler { AllowAutoRedirect = false, UseCookies = false };
        using var http = new HttpClient(handler) { Timeout = TimeSpan.FromSeconds(60) };
        string key = Environment.GetEnvironmentVariable("BUILDKITE_RELEASE_READ_TOKEN") ?? string.Empty;
        if (key.Length == 0) throw new InvalidDataException("BUILDKITE_RELEASE_READ_TOKEN is required.");
        var timer = Stopwatch.StartNew();
        new HistoricalReleaseTransport(http, key, Thread.Sleep, () => timer.Elapsed).Capture(capture, output);
    }

    internal void Capture(string capture, string output)
    {
        if (Directory.EnumerateFileSystemEntries(capture).Select(Path.GetFileName).Single() != "dispatch.json")
            throw new InvalidDataException("Start with a directory containing only the independently validated dispatch.");
        HistoricalHandoff.Run("dispatch", capture, output);
        var dispatch = HistoricalHandoff.Parse(File.ReadAllBytes(Path.Combine(capture, "dispatch.json")));
        string buildPath = Api + $"organizations/{dispatch["organization"]}/pipelines/{dispatch["pipeline"]}/builds/{dispatch["build_number"]}";
        var deadline = elapsed() + TimeSpan.FromMinutes(15);
        JsonNode build;
        while (true)
        {
            build = HistoricalHandoff.Parse(ApiGet(buildPath).Bytes);
            string state = (string?)build["state"] ?? string.Empty;
            if (state is "passed" or "failed" or "canceled" or "skipped" or "not_run" or "blocked") break;
            if (state is not ("creating" or "scheduled" or "running" or "canceling" or "failing") || elapsed() >= deadline)
                throw new InvalidDataException("Build did not finish in a supported state.");
            Console.WriteLine($"Waiting for Buildkite build {dispatch["build_number"]} (state {state})");
            wait(TimeSpan.FromSeconds(15));
        }

        File.WriteAllText(Path.Combine(capture, "build.json"), build.ToJsonString());
        HistoricalHandoff.Run("build", capture, output);
        var releaseJobs = build["jobs"]!.AsArray().Select(n => n!.AsObject()).Where(n => (bool?)n["retried"] != true &&
            (string?)n["step_key"] is "release-pack" or "release-handoff").ToArray();
        var listings = new JsonObject();
        foreach (var job in releaseJobs)
        {
            ProcessJob(buildPath, listings, job);
        }

        File.WriteAllText(Path.Combine(capture, "artifacts.json"), listings.ToJsonString());
        foreach (var job in releaseJobs)
        {
            string id = (string)job["id"]!;
            var artifacts = listings[id]!.AsArray();
            var names = new HashSet<string>(StringComparer.Ordinal);
            int max = (string?)job["step_key"] == "release-handoff" ? 1 : 29;
            if (artifacts.Count == 0 || artifacts.Count > max) throw new InvalidDataException("Wrong artifact count.");
            string folder = Directory.CreateDirectory(Path.Combine(capture, "bytes", id)).FullName;
            foreach (var row in artifacts)
            {
                string artifact = (string?)row?["id"] ?? string.Empty;
                string name = (string?)row?["path"] ?? string.Empty;
                if (!Guid.TryParseExact(artifact, "D", out var uuid) || uuid.ToString("D") != artifact || (string?)row?["job_id"] != id ||
                    (string?)row?["state"] != "finished" || !names.Add(name)) throw new InvalidDataException("Invalid artifact identity.");
                if (dispatch["contracts_version"] == null && name == "bifrost-packages.json") continue;
                string path = buildPath + "/jobs/" + id + "/artifacts/" + artifact + "/download";
                File.WriteAllBytes(Path.Combine(folder, artifact), Download(path, name.EndsWith(".json", StringComparison.Ordinal) ? ManifestLimit : ArchiveLimit));
            }
        }

        HistoricalHandoff.Run("verify", capture, output);

        void ProcessJob(string buildPath, JsonObject listings, JsonObject job)
        {
            string jobId = (string)job["id"]!;
            string jobPath = buildPath + "/jobs/" + jobId + "/artifacts";
            string? page = jobPath + "?per_page=100";
            var artifacts = new JsonArray();
            for (var count = 0; page != null; count++)
            {
                if (count == 5) throw new InvalidDataException("Artifact listing has too many pages.");
                var list = ApiGet(page);
                foreach (var artifact in HistoricalHandoff.Parse(list.Bytes).AsArray()) artifacts.Add(artifact?.DeepClone());
                page = list.Next;
            }

            listings.Add(jobId, artifacts);
        }
    }

    internal byte[]? Public(string url, int limit)
    {
        var response = Retry(() => Send(new Uri(url), false, limit, false, true));
        return response.Status == HttpStatusCode.NotFound ? null : response.Bytes;
    }

    private Response ApiGet(string url) => Retry(() => Send(new Uri(url), true, ApiLimit, false));
    internal byte[] Download(string url, int limit) => Retry(() =>
    {
        var redirect = Send(new Uri(url), true, 0, true);
        if (redirect.Location is not { IsAbsoluteUri: true, Scheme: "https" } location) throw new InvalidDataException("Invalid artifact storage redirect.");
        return Send(location, false, limit, false).Bytes;
    });

    private T Retry<T>(Func<T> attempt)
    {
        for (int number = 1; ; number++)
        {
            try
            {
                return attempt();
            }
            catch (Exception error) when (error is HttpRequestException or OperationCanceledException or Transient)
            {
                if (number == 4) throw new InvalidDataException("Release service failed after four attempts.");
                var seconds = error is Transient { Delay: > 0 } transient ? Math.Min(transient.Delay, 60) : number * 5;
                wait(TimeSpan.FromSeconds(seconds));
            }
        }
    }

    private Response Send(Uri url, bool authorized, int limit, bool redirect, bool allowMissing = false)
    {
        if (url.Scheme != Uri.UriSchemeHttps || !string.IsNullOrEmpty(url.UserInfo)) throw new InvalidDataException("Unexpected release service origin.");
        using var request = new HttpRequestMessage(HttpMethod.Get, url);
        if (authorized)
        {
            if (url.Host != "api.buildkite.com" || !url.IsDefaultPort) throw new InvalidDataException("Foreign Buildkite API origin.");
            request.Headers.Authorization = new AuthenticationHeaderValue("Bearer", token);
        }

        request.Headers.UserAgent.ParseAdd("bifrost-release-verifier");
        request.Headers.Accept.Add(new MediaTypeWithQualityHeaderValue("application/json"));
        using var cancellation = new CancellationTokenSource(TimeSpan.FromSeconds(60));
        using var response = client.Send(request, HttpCompletionOption.ResponseHeadersRead, cancellation.Token);
        int status = (int)response.StatusCode;
        if (status == 429 || status >= 500)
        {
            int pause = 0;
            foreach (string key in new[] { "RateLimit-Reset", "RateLimit-User-Reset" })
            {
                if (!(response.Headers.TryGetValues(key, out var values) && long.TryParse(values.FirstOrDefault(), out var raw)))
                {
                    continue;
                }

                pause = Math.Max(pause, (int)Math.Clamp(raw, 0, 60));
            }

            throw new Transient($"Release service returned HTTP {status}.", pause);
        }

        if (allowMissing && status == 404) return new(response.StatusCode, [], null, null);
        if (redirect && status is 301 or 302 or 303 or 307 or 308) return new(response.StatusCode, [], null, response.Headers.Location);
        if (redirect || status != 200) throw new InvalidDataException($"Unexpected release service status {status}.");
        using var stream = response.Content.ReadAsStream(cancellation.Token);
        using var stopRead = cancellation.Token.Register(stream.Dispose);
        using var buffer = new MemoryStream();
        if (response.Content.Headers.ContentLength > limit) throw new InvalidDataException("Response exceeds its bound.");
        byte[] block = new byte[65536];
        while (true)
        {
            int read;
            try
            {
                read = stream.Read(block);
                cancellation.Token.ThrowIfCancellationRequested();
            }
            catch (Exception error) when (error is IOException || error is ObjectDisposedException && cancellation.IsCancellationRequested)
            {
                throw new Transient("Incomplete release response.", 0);
            }

            if (read == 0) break;
            if (buffer.Length + read > limit) throw new InvalidDataException("Response exceeds its bound.");
            buffer.Write(block, 0, read);
        }

        if (response.Content.Headers.ContentLength is long length && buffer.Length < length) throw new Transient("Truncated release response.", 0);
        string? next = null;
        if (response.Headers.TryGetValues("Link", out var links))
        {
            foreach (string part in string.Join(",", links).Split(','))
            {
                var match = Regex.Match(part, """^\s*<([^>]+)>\s*;\s*rel="next"\s*$""");
                if (!match.Success) continue;
                next = match.Groups[1].Value;
                break;
            }
        }

        return new(response.StatusCode, buffer.ToArray(), next, null);
    }
}
