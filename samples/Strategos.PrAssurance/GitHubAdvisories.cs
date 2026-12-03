using System.Globalization;
using System.Net.Http.Json;
using System.Text.Json;

namespace Strategos.PrAssurance;

internal sealed record PullVersion(string Head, string Base);

internal sealed record ExistingCheck(long Id, string Fingerprint);

internal sealed class GitHubAdvisories(HttpClient github, long appId)
{
    internal const string CheckName = "Bifrost PR Assurance";
    private const string Marker = "<!-- bifrost-advisory:";
    private const string MarkerEnd = " -->";

    internal async Task<PullVersion> ReadVersionAsync(ReviewSnapshot review, CancellationToken cancellationToken)
    {
        using var response = await github.GetAsync(
            $"repos/{review.Repository}/pulls/{review.Pull.ToString(CultureInfo.InvariantCulture)}", cancellationToken).ConfigureAwait(false);
        response.EnsureSuccessStatusCode();
        using var body = await ReadAsync(response, cancellationToken).ConfigureAwait(false);
        return new(body.RootElement.GetProperty("head").GetProperty("sha").GetString()!,
            body.RootElement.GetProperty("base").GetProperty("sha").GetString()!);
    }

    internal async Task<IReadOnlyList<ExistingCheck>> FindAsync(ReviewSnapshot review, string slot, CancellationToken cancellationToken)
    {
        var checks = new List<ExistingCheck>();
        for (var page = 1; page <= 100; page++)
        {
            var uri = $"repos/{review.Repository}/commits/{review.Head}/check-runs?check_name={Uri.EscapeDataString(CheckName)}&app_id={appId.ToString(CultureInfo.InvariantCulture)}&filter=all&per_page=100&page={page.ToString(CultureInfo.InvariantCulture)}";
            using var response = await github.GetAsync(uri, cancellationToken).ConfigureAwait(false);
            response.EnsureSuccessStatusCode();
            using var body = await ReadAsync(response, cancellationToken).ConfigureAwait(false);
            var entries = body.RootElement.GetProperty("check_runs");
            foreach (var check in entries.EnumerateArray())
            {
                if (check.GetProperty("external_id").GetString() != slot || check.GetProperty("head_sha").GetString() != review.Head ||
                    check.GetProperty("app").GetProperty("id").GetInt64() != appId)
                {
                    continue;
                }

                var summary = check.GetProperty("output").GetProperty("summary").GetString() ?? string.Empty;
                var validAdvisory = check.GetProperty("status").GetString() == "completed" &&
                    check.GetProperty("conclusion").GetString() == "neutral";
                checks.Add(new(check.GetProperty("id").GetInt64(), validAdvisory ? FingerprintFrom(summary) : string.Empty));
            }

            var hasNext = response.Headers.TryGetValues("Link", out var links) &&
                links.Any(link => link.Contains("rel=\"next\"", StringComparison.Ordinal));
            if (!hasNext && entries.GetArrayLength() < 100)
            {
                return checks;
            }
        }

        throw new InvalidOperationException("The advisory lookup exceeded the verified page limit.");
    }

    internal async Task<long> WriteAsync(
        ReviewSnapshot review, string slot, string fingerprint, ReviewEvidence evidence, long? checkId, CancellationToken cancellationToken)
    {
        var summary = string.Join("\n", evidence.Observations.Select(note => "- " + note)) + $"\n\n{Marker}{fingerprint}{MarkerEnd}";
        var properties = new Dictionary<string, object>
        {
            ["name"] = CheckName,
            ["external_id"] = slot,
            ["status"] = "completed",
            ["conclusion"] = "neutral",
            ["output"] = new { title = "Static advisory review", summary },
        };
        var target = $"repos/{review.Repository}/check-runs";
        if (checkId.HasValue)
        {
            target += "/" + checkId.Value.ToString(CultureInfo.InvariantCulture);
        }
        else
        {
            properties["head_sha"] = review.Head;
        }

        using var request = new HttpRequestMessage(checkId.HasValue ? HttpMethod.Patch : HttpMethod.Post, target)
        {
            Content = JsonContent.Create(properties, options: AssuranceJson.Options),
        };
        using var response = await github.SendAsync(request, cancellationToken).ConfigureAwait(false);
        response.EnsureSuccessStatusCode();
        using var receipt = await ReadAsync(response, cancellationToken).ConfigureAwait(false);
        if (!receipt.RootElement.TryGetProperty("id", out var id) || !id.TryGetInt64(out long returned) ||
            returned <= 0 || checkId is { } expected && expected != returned)
        {
            throw new JsonException("The advisory response did not confirm the expected check ID.");
        }

        return returned;
    }

    private static string FingerprintFrom(string summary)
    {
        var offset = summary.LastIndexOf(Marker, StringComparison.Ordinal);
        if (offset < 0)
        {
            return string.Empty;
        }

        var encoded = summary.AsSpan(offset + Marker.Length);
        return encoded.Length == 64 + MarkerEnd.Length && encoded.EndsWith(MarkerEnd, StringComparison.Ordinal)
            ? encoded[..64].ToString() : string.Empty;
    }

    private static async Task<JsonDocument> ReadAsync(HttpResponseMessage response, CancellationToken cancellationToken)
    {
        await using var body = await response.Content.ReadAsStreamAsync(cancellationToken).ConfigureAwait(false);
        return await JsonDocument.ParseAsync(body, cancellationToken: cancellationToken).ConfigureAwait(false);
    }
}
