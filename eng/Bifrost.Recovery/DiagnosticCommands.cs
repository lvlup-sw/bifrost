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
    }

    private static async Task<LogInfo> ReadAsync(HttpClient http, Guid launch, Stream output, CancellationToken token)
    {
        string? cursor = null;
        int sequence = 0;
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
                if (segment.GetProperty("sequence").GetInt32() != sequence++ ||
                    segment.GetProperty("sha256").GetString() != Convert.ToHexString(SHA256.HashData(bytes)))
                    throw new InvalidDataException();
                digest.AppendData(bytes);
                await output.WriteAsync(bytes, token);
            }

            cursor = root.TryGetProperty("cursor", out var next) ? next.GetString() : null;
            if (cursor is null)
            {
                var expected = root.GetProperty("expected").GetInt32();
                return new(launch, root.GetProperty("runId").GetGuid(), root.GetProperty("taskId").GetGuid(),
                    root.GetProperty("attempt").GetInt32(), sequence, expected,
                    sequence == expected && root.GetProperty("complete").GetBoolean(), Convert.ToHexString(digest.GetHashAndReset()));
            }

            if (before == sequence) throw new InvalidDataException();
        }
        while (true);
    }

    private static async Task<JsonDocument> PostAsync(HttpClient http, string path, object request, CancellationToken token)
    {
        using var response = await http.PostAsJsonAsync(path, request, token);
        response.EnsureSuccessStatusCode();
        return await response.Content.ReadFromJsonAsync<JsonDocument>(token) ?? throw new InvalidDataException();
    }

    private static async Task<int> ExportAsync(HttpClient http, string directory, string[] keys, CancellationToken token)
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
                if ((manifest.Count > 0 && manifest[0].Log.Run != log.Run) ||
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
        if (manifest is not { Length: > 0 and <= 127 }) throw new InvalidDataException();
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

    private sealed record LogInfo(Guid Launch, Guid Run, Guid Task, int Attempt, int Read, int Expected, bool Complete, string Digest);
    private sealed record Entry(LogInfo Log, string FailureDigest);
}
