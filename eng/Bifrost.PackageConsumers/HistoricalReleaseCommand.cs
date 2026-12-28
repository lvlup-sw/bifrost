// Copyright (c) Levelup Software. All rights reserved.
// Licensed under the Business Source License 1.1. See LICENSE in the repository root.

using System.Diagnostics;
using System.Text.Json.Nodes;

namespace Bifrost.PackageConsumers;

internal static class HistoricalReleaseCommand
{
    private const int ApiLimit = 8 * 1024 * 1024;
    private const int PackageLimit = 64 * 1024 * 1024;
    private const string Npm = "https://registry.npmjs.org/@lvlup-sw/bifrost-contracts/-/bifrost-contracts-";

    internal static void Execute(string schema, string source, string action, string[] options)
    {
        using var handler = new HttpClientHandler { AllowAutoRedirect = false, UseCookies = false };
        using var http = new HttpClient(handler) { Timeout = TimeSpan.FromSeconds(60) };
        var timer = Stopwatch.StartNew();
        Run(schema, source, action, options, Environment.GetEnvironmentVariable, http, Thread.Sleep, () => timer.Elapsed);
    }

    internal static void Run(string schema, string source, string action, string[] options, Func<string, string?> environment,
        HttpClient http, Action<TimeSpan> wait, Func<TimeSpan> elapsed)
    {
        string Get(string key) => environment(key) is { Length: > 0 } value ? value : throw new InvalidDataException($"Missing {key}.");
        if (schema is not ("v1" or "v2")) throw new InvalidDataException("Expected v1 or v2 release schema.");
        string tag = Get("RELEASE_TAG");
        var dispatch = new JsonObject
        {
            ["tag"] = tag,
            ["commit"] = Get("RELEASE_COMMIT"),
            ["tag_object"] = Get("RELEASE_TAG_OBJECT"),
            ["build_number"] = long.TryParse(Get("RELEASE_BUILD_NUMBER"), out var number) && number.ToString(System.Globalization.CultureInfo.InvariantCulture) == Get("RELEASE_BUILD_NUMBER") ? number : 0,
            ["build_id"] = Get("RELEASE_BUILD_ID"),
            ["manifest_sha256"] = Get("RELEASE_MANIFEST_SHA256"),
            ["organization"] = Get("BUILDKITE_ORG"),
            ["pipeline"] = Get("BUILDKITE_PIPELINE"),
            ["pipeline_id"] = Get("BUILDKITE_PIPELINE_ID"),
            ["release_class"] = tag.Contains('-') ? "prerelease" : "stable"
        };
        string? contracts = null;
        if (schema == "v2")
        {
            var meta = HistoricalHandoff.Parse(File.ReadAllBytes(Path.Combine(source, "contracts", "package.json")));
            if ((string?)meta["name"] != "@lvlup-sw/bifrost-contracts") throw new InvalidDataException("Wrong tagged Contracts package.");
            contracts = (string?)meta["version"] ?? throw new InvalidDataException("No Contracts version.");
            dispatch["contracts_version"] = contracts;
            dispatch["control_revision"] = Get("BIFROST_RELEASE_CONTROL_SHA");
        }

        string directory = environment("PACKAGE_DIR") ?? "nupkgs";
        string flat = (environment("NUGET_FLAT_CONTAINER") ?? "https://api.nuget.org/v3-flatcontainer").TrimEnd('/');
        var root = Directory.CreateTempSubdirectory("bifrost-release-dispatch-");
        string capture = Directory.CreateDirectory(Path.Combine(root.FullName, "capture")).FullName;
        File.WriteAllText(Path.Combine(capture, "dispatch.json"), dispatch.ToJsonString());
        try
        {
            HistoricalHandoff.Run("dispatch", capture, directory);
            if (action == "roster" && options.Length == 0)
            {
                HistoricalHandoff.Run(action, capture, directory);
                return;
            }

            var transport = new HistoricalReleaseTransport(http, action == "verify" ? Get("BUILDKITE_RELEASE_READ_TOKEN") : "public-only", wait, elapsed);
            string npmName = $"lvlup-sw-bifrost-contracts-{contracts}.tgz";
            void ReadNpm()
            {
                var bytes = transport.Public(Npm + contracts + ".tgz", PackageLimit);
                if (bytes == null)
                {
                    return;
                }

                File.WriteAllBytes(Path.Combine(capture, "published.tgz"), bytes);
            }

            if (action == "npm-replay-state" && contracts != null && options.Length == 0)
            {
                HistoricalHandoff.Run("roster", capture, directory);
                ReadNpm();
                HistoricalHandoff.Run("npm-replay", capture, directory);
                return;
            }

            var packages = HistoricalHandoff.PackageNames(tag[1..], contracts);
            if (action == "confirm-replay" && options is [var name])
            {
                ResolveTryGetValue(environment, wait, elapsed, flat, capture, transport, packages, name);
                return;
            }

            if (action != "verify" || options.Length != 0) throw new InvalidDataException("Expected verify, roster, npm-replay-state or confirm-replay ARCHIVE.");
            string staged = Path.Combine(root.FullName, "verified");
            transport.Capture(capture, staged);
            var replayed = new List<string>();
            foreach (var item in packages.OrderBy(p => p.Key, StringComparer.Ordinal).Select(p => p.Value))
            {
                ProcessItem(dispatch, flat, transport, replayed, item);
            }

            if (replayed.Count > 0) Console.WriteLine("Already on nuget.org from this same release (push will skip): " + string.Join(", ", replayed));
            if (contracts != null)
            {
                ReadNpm();
                var npmPath = Path.Combine(capture, "published.tgz");
                if (File.Exists(npmPath) && !File.ReadAllBytes(npmPath).SequenceEqual(File.ReadAllBytes(Path.Combine(staged, npmName))))
                    throw new InvalidDataException("Existing npm version has different bytes.");
            }

            if (Directory.Exists(directory) && Directory.EnumerateFileSystemEntries(directory).Any()) throw new InvalidDataException("Output directory must be empty.");
            HistoricalHandoff.InstallVerified(staged, directory);
            string summary = HistoricalHandoff.Summary(dispatch, directory, tag[1..], contracts);
            Console.WriteLine(summary);
            if (environment("GITHUB_STEP_SUMMARY") is { Length: > 0 } summaryFile) File.AppendAllText(summaryFile, summary);
        }
        finally
        {
            root.Delete(true);
        }

        static void ResolveTryGetValue(
            Func<string, string?> environment,
            Action<TimeSpan> wait,
            Func<TimeSpan> elapsed,
            string flat,
            string capture,
            HistoricalReleaseTransport transport,
            Dictionary<string, (string Id, string Version)> packages,
            string name)
        {
            if (!packages.TryGetValue(name, out var item)) throw new InvalidDataException("Unknown NuGet conflict.");
            var delay = environment("NUGET_REPLAY_WAIT_SECONDS");
            int seconds = int.TryParse(delay, out var requested) && requested >= 0 ? requested : 900;
            string id = item.Id.ToLowerInvariant(), v = item.Version.ToLowerInvariant();
            var url = $"{flat}/{id}/{v}/{id}.{v}.nupkg";
            var deadline = elapsed() + TimeSpan.FromSeconds(seconds);
            string responses = Directory.CreateDirectory(Path.Combine(capture, "nuget", id, "conflict")).FullName;
            byte[]? bytes;
            while ((bytes = transport.Public(url, PackageLimit)) == null && elapsed() < deadline)
            {
                Console.WriteLine($"Waiting for nuget.org to serve {item.Id} {item.Version}");
                wait(TimeSpan.FromSeconds(30));
            }

            if (bytes != null) File.WriteAllBytes(Path.Combine(responses, "published.nupkg"), bytes);
            HistoricalHandoff.Run("confirm-replay", capture, name);
            return;
        }

        static void ProcessItem(
            JsonObject dispatch,
            string flat,
            HistoricalReleaseTransport transport,
            List<string> replayed,
            (string Id, string Version) item)
        {
            string id = item.Id.ToLowerInvariant(), v = item.Version.ToLowerInvariant();
            var index = transport.Public($"{flat}/{id}/index.json", ApiLimit);
            if (index == null) return;
            var versions = HistoricalHandoff.Parse(index)["versions"]?.AsArray() ?? throw new InvalidDataException("Malformed NuGet version index.");
            if (!versions.Any(n => (string?)n == v)) return;
            var bytes = transport.Public($"{flat}/{id}/{v}/{id}.{v}.nupkg", PackageLimit) ?? throw new InvalidDataException("Listed package is missing.");
            HistoricalHandoff.Nuget(bytes, item.Id, item.Version, (string)dispatch["commit"]!);
            replayed.Add(item.Id);
        }
    }
}
