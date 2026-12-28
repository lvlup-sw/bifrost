using System.Net;
using System.Net.Http.Json;
using System.Security.Cryptography;
using System.Text.Json;

namespace Bifrost.Recovery;

internal static class DiagnosticCommands
{
    internal static async Task<int> RunAsync(string[] args)
    {
        using var stop = new CancellationTokenSource();
        ConsoleCancelEventHandler cancel = (_, e) =>
        {
            e.Cancel = true;
            stop.Cancel();
        };
        Console.CancelKeyPress += cancel;
        try
        {
            if (args is ["verify-bundle", var directory]) return await VerifyAsync(directory, stop.Token);
            if (args.Length < 3 || !Uri.TryCreate(args[1], UriKind.Absolute, out var endpoint) ||
                (endpoint.Scheme != "https" && !(endpoint.IsLoopback && endpoint.Scheme == "http")) ||
                endpoint.UserInfo.Length != 0 || endpoint.Query.Length != 0 || endpoint.Fragment.Length != 0) return 2;
            using var handler = new HttpClientHandler { AllowAutoRedirect = false };
            using var http = new HttpClient(handler) { BaseAddress = new Uri(endpoint.AbsoluteUri.TrimEnd('/') + "/bifrost/v1/operations/") };
            if (Environment.GetEnvironmentVariable("BIFROST_OPERATOR_TOKEN") is { } bearer)
                http.DefaultRequestHeaders.Authorization = new("Bearer", bearer);
            if (args is ["task-log", _, var key] && Guid.TryParseExact(key, "D", out var launch))
            {
                var report = await ReadAsync(http, launch, Console.OpenStandardOutput(), stop.Token);
                return report.Complete ? 0 : 4;
            }

            if (args is ["run-bundle", _, var destination, var runKey] && Guid.TryParseExact(runKey, "D", out var run))
            {
                using var trace = await PostAsync(http, "trace", new { runId = run }, stop.Token);
                var root = trace.RootElement;
                if (root.GetProperty("runId").GetGuid() != run || root.GetProperty("truncated").GetBoolean())
                    throw new InvalidDataException();
                var keys = FailedLaunchKeys(root);
                if (keys.Length == 0) return 2;
                return await ExportAsync(http, destination, keys, stop.Token, run);
            }

            if (args.Length is < 4 or > 130 || args[0] != "failure-bundle") return 2;
            return await ExportAsync(http, args[2], args[3..], stop.Token);
        }
        catch (HttpRequestException ex) when (ex.StatusCode is HttpStatusCode.Unauthorized or HttpStatusCode.Forbidden)
        {
            return 3;
        }
        catch (OperationCanceledException)
        {
            return 130;
        }
        catch (Exception error) when (error is IOException or InvalidDataException or HttpRequestException or
            ArgumentException or FormatException or JsonException or InvalidOperationException or KeyNotFoundException)
        {
            await Console.Error.WriteLineAsync("Diagnostic export failed or integrity check failed.");
            return 5;
        }
        finally
        {
            Console.CancelKeyPress -= cancel;
        }

        static string[] FailedLaunchKeys(JsonElement root)
        {
            var keys = root.GetProperty("visits").EnumerateArray().Where(v => v.GetProperty("failed").GetBoolean())
                .Select(v => v.GetProperty("launchId").GetGuid().ToString("D")).ToArray();

            return keys;
        }
    }

    private static async Task<LogInfo> ReadAsync(HttpClient http, Guid launch, Stream output, CancellationToken token)
    {
        string? cursor = null;
        int sequence = 0;
        int retained = 0;
        var missing = new List<MissingRange>();
        using var digest = IncrementalHash.CreateHash(HashAlgorithmName.SHA256);
        do
        {
            using var page = await PostAsync(http, "logs", new { launchId = launch, cursor }, token);
            var root = page.RootElement;
            if (root.GetProperty("launchId").GetGuid() != launch) throw new InvalidDataException();
            var before = sequence;
            foreach (var segment in root.GetProperty("segments").EnumerateArray())
            {
                var bytes = segment.GetProperty("bytes").GetBytesFromBase64();
                int current = segment.GetProperty("sequence").GetInt32();
                if (current < sequence || current >= root.GetProperty("expected").GetInt32() ||
                    segment.GetProperty("sha256").GetString() != Convert.ToHexString(SHA256.HashData(bytes)))
                    throw new InvalidDataException();
                RecordMissingSegments(output, sequence, missing, current);
                sequence = current + 1;
                retained++;
                digest.AppendData(bytes);
                await output.WriteAsync(bytes, token);
            }

            cursor = root.TryGetProperty("cursor", out var next) ? next.GetString() : null;
            if (cursor is null)
            {
                var expected = ValidateExpectedCount(output, sequence, missing, root);
                return new(launch, root.GetProperty("runId").GetGuid(), root.GetProperty("taskId").GetGuid(),
                    root.GetProperty("attempt").GetInt32(), retained, expected,
                    missing.Count == 0 && root.GetProperty("complete").GetBoolean(), Convert.ToHexString(digest.GetHashAndReset()),
                    missing.ToArray(), !root.GetProperty("complete").GetBoolean() && missing.Count == 0);
            }

            if (before == sequence) throw new InvalidDataException();
        }
        while (true);

        static int ValidateExpectedCount(Stream output, int sequence, List<MissingRange> missing, JsonElement root)
        {
            var expected = root.GetProperty("expected").GetInt32();
            if (expected < sequence) throw new InvalidDataException();
            if (expected > sequence) missing.Add(new(sequence, expected - 1, output.CanSeek ? output.Position : null));

            return expected;
        }

        static void RecordMissingSegments(Stream output, int sequence, List<MissingRange> missing, int current)
        {
            if (current > sequence) missing.Add(new(sequence, current - 1, output.CanSeek ? output.Position : null));
        }
    }

    private static async Task<JsonDocument> PostAsync(HttpClient http, string path, object request, CancellationToken token)
    {
        using var response = await http.PostAsJsonAsync(path, request, token);
        response.EnsureSuccessStatusCode();
        return await response.Content.ReadFromJsonAsync<JsonDocument>(token) ?? throw new InvalidDataException();
    }

    private static async Task<int> ExportAsync(HttpClient http, string directory, string[] keys, CancellationToken token, Guid? run = null)
    {
        var ids = keys.Select(x => Guid.ParseExact(x, "D")).Distinct().ToArray();
        if (ids.Length != keys.Length || Directory.Exists(directory)) return 2;
        var path = Path.GetFullPath(directory);
        var staging = Directory.CreateDirectory(Path.Combine(Path.GetDirectoryName(path)!, "bifrost-export-" + Guid.NewGuid().ToString("N")));
        try
        {
            var manifest = new List<Entry>();
            foreach (var id in ids)
            {
                using var failure = await PostAsync(http, "failure", new { launchId = id }, token);
                var name = Path.Combine(staging.FullName, id.ToString("N"));
                await using var output = File.Open(name + ".log", FileMode.CreateNew, FileAccess.Write);
                var log = await ReadAsync(http, id, output, token);
                if ((run.HasValue && run != log.Run) || failure.RootElement.GetProperty("workId").GetGuid() != log.Task ||
                    (manifest.Count > 0 && manifest[0].Log.Run != log.Run) ||
                    failure.RootElement.GetProperty("launchId").GetGuid() != id ||
                    failure.RootElement.GetProperty("attempt").GetInt32() != log.Attempt)
                    throw new InvalidDataException();
                var bytes = JsonSerializer.SerializeToUtf8Bytes(failure.RootElement);
                await File.WriteAllBytesAsync(name + ".json", bytes, token);
                manifest.Add(new(log, Convert.ToHexString(SHA256.HashData(bytes))));
            }

            var contents = JsonSerializer.SerializeToUtf8Bytes(manifest);
            await File.WriteAllBytesAsync(Path.Combine(staging.FullName, "manifest.json"), contents, token);
            await File.WriteAllTextAsync(Path.Combine(staging.FullName, "manifest.sha256"), Convert.ToHexString(SHA256.HashData(contents)), token);
            staging.MoveTo(path);
            return manifest.All(x => x.Log.Complete) ? 0 : 4;
        }
        finally
        {
            if (staging.Name.StartsWith("bifrost-export-", StringComparison.Ordinal) && staging.FullName != path)
                staging.Delete(recursive: true);
        }
    }

    private static async Task<int> VerifyAsync(string directory, CancellationToken token)
    {
        var bytes = await File.ReadAllBytesAsync(Path.Combine(directory, "manifest.json"), token);
        if (Convert.ToHexString(SHA256.HashData(bytes)) != await File.ReadAllTextAsync(Path.Combine(directory, "manifest.sha256"), token))
            throw new InvalidDataException();
        var manifest = JsonSerializer.Deserialize<Entry[]>(bytes);
        if (manifest is not { Length: > 0 and <= 200 }) throw new InvalidDataException();
        foreach (var item in manifest)
        {
            var name = Path.Combine(directory, item.Log.Launch.ToString("N"));
            await using var log = File.OpenRead(name + ".log");
            await using var error = File.OpenRead(name + ".json");
            if (Convert.ToHexString(await SHA256.HashDataAsync(log, token)) != item.Log.Digest ||
                Convert.ToHexString(await SHA256.HashDataAsync(error, token)) != item.FailureDigest)
                throw new InvalidDataException();
        }

        return manifest.All(x => x.Log.Complete) ? 0 : 4;
    }

    private sealed record LogInfo(Guid Launch, Guid Run, Guid Task, int Attempt, int Read, int Expected, bool Complete, string Digest,
        MissingRange[]? Missing = null, bool OpenTail = false);
    private sealed record MissingRange(int First, int Last, long? ByteOffset);
    private sealed record Entry(LogInfo Log, string FailureDigest);
}
