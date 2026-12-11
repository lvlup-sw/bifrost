using System.Collections.Immutable;
using System.Globalization;
using System.Security.Cryptography;
using System.Text;
using System.Text.Json;
using System.Text.Json.Serialization;
using Bifrost.Services;

namespace PrDelivery.Catalog;

/// <summary>
/// One revision of a pull request. The workflow, the worker and the publisher all act on this exact head and base.
/// </summary>
/// <param name="Repository">The repository as <c>owner/name</c>, in lowercase.</param>
/// <param name="Number">The pull request number.</param>
/// <param name="Head">The head commit SHA that the patch is built on.</param>
/// <param name="Base">The base commit SHA.</param>
/// <param name="Generation">The intake order of this head for the pull request. A newer head has a larger generation.</param>
public sealed record PullRequestRevision(string Repository, int Number, string Head, string Base, long Generation)
{
    /// <summary>The run scope: one per repository and pull request.</summary>
    public string Scope => ScopeFor(this.Repository, this.Number);

    /// <summary>The digest of the scope, generation, head and base.</summary>
    public string Digest() => DeliveryIdentity.Digest(
        this.Scope, this.Generation.ToString(CultureInfo.InvariantCulture), this.Head, this.Base);

    /// <summary>The run scope for a repository and pull request.</summary>
    public static string ScopeFor(string repository, int number) =>
        "pr." + DeliveryIdentity.Digest(repository, number.ToString(CultureInfo.InvariantCulture));
}

/// <summary>A file of the pull request at its head, given to the worker.</summary>
/// <param name="Path">The repository-relative path with forward slashes.</param>
/// <param name="Content">The UTF-8 content at the head.</param>
public sealed record SourceFile(string Path, string Content);

/// <summary>A whole-file replacement that applies only when the file still has its original content.</summary>
/// <param name="Path">The repository-relative path.</param>
/// <param name="OriginalSha256">The SHA-256 of the file content at the revision head.</param>
/// <param name="Content">The new content.</param>
public sealed record FileEdit(string Path, string OriginalSha256, string Content);

/// <summary>The input of the <c>prepare-patch</c> job.</summary>
/// <param name="Revision">The revision to work on.</param>
/// <param name="Files">The files at the revision head.</param>
public sealed record PatchRequest(PullRequestRevision Revision, ImmutableArray<SourceFile> Files);

/// <summary>The result of the <c>prepare-patch</c> job: the edits for one revision.</summary>
/// <param name="Revision">The revision the edits were built on.</param>
/// <param name="Edits">One edit for each changed file. An empty list means no change.</param>
public sealed record Patch(PullRequestRevision Revision, ImmutableArray<FileEdit> Edits);

/// <summary>The state of one <c>deliver-pull-request</c> run.</summary>
/// <param name="Revision">The revision of the run.</param>
/// <param name="Files">The files at the revision head.</param>
/// <param name="Deadline">The admission deadline of the worker job.</param>
/// <param name="Patch">The verified patch, after the worker returns it.</param>
/// <param name="PendingReview">The review code, while the prepare-patch job waits for an operator review.</param>
public sealed record DeliveryState(PullRequestRevision Revision, ImmutableArray<SourceFile> Files, DateTimeOffset Deadline, Patch? Patch = null,
    string? PendingReview = null);

/// <summary>The terminal message of a run: the patch is ready to publish to its revision.</summary>
/// <param name="EmissionId">The stable identity of this terminal occurrence.</param>
/// <param name="Revision">The revision the patch was built on.</param>
/// <param name="Patch">The patch.</param>
public sealed record PatchReady(Guid EmissionId, PullRequestRevision Revision, Patch Patch) : IWorkflowTerminalMessage;

/// <summary>The limits and checks that intake and the worker share.</summary>
public static class DeliveryLimits
{
    /// <summary>The most files in one request.</summary>
    public const int MaxFiles = 64;

    /// <summary>The most UTF-8 bytes in one file.</summary>
    public const int MaxFileBytes = 128 * 1024;

    /// <summary>The most UTF-8 bytes in all files of one request.</summary>
    public const int MaxTotalBytes = 1024 * 1024;

    /// <summary>Returns the reason a request is refused, or null when it is valid.</summary>
    public static string? Refusal(string? repository, int number, string? head, string? @base, IReadOnlyList<SourceFile>? files)
    {
        if (!IsRepository(repository))
        {
            return "Use an owner/name repository.";
        }

        if (number <= 0)
        {
            return "Use a positive pull request number.";
        }

        if (!IsSha(head) || !IsSha(@base))
        {
            return "Use 40-character lowercase hex SHAs for head and base.";
        }

        if (files is null || files.Count is 0 or > MaxFiles)
        {
            return $"Send 1 to {MaxFiles} files.";
        }

        var paths = new HashSet<string>(StringComparer.Ordinal);
        long total = 0;
        foreach (var file in files)
        {
            if (file is null || !IsRelativePath(file.Path) || !paths.Add(file.Path) || file.Content is null)
            {
                return "Use unique relative file paths with forward slashes and no '.' or '..' segment.";
            }

            var bytes = Encoding.UTF8.GetByteCount(file.Content);
            total += bytes;
            if (bytes > MaxFileBytes || total > MaxTotalBytes)
            {
                return $"Keep each file within {MaxFileBytes} bytes and all files within {MaxTotalBytes} bytes.";
            }
        }

        return null;
    }

    /// <summary>Returns true for a 40-character lowercase hex SHA.</summary>
    public static bool IsSha(string? value) => value is { Length: 40 } && value.All(char.IsAsciiHexDigitLower);

    /// <summary>Returns true for a 64-character lowercase hex SHA-256.</summary>
    public static bool IsSha256(string? value) => value is { Length: 64 } && value.All(char.IsAsciiHexDigitLower);

    /// <summary>Returns true for an <c>owner/name</c> repository in lowercase.</summary>
    public static bool IsRepository(string? value)
    {
        if (value is null || value != value.ToLowerInvariant())
        {
            return false;
        }

        var parts = value.Split('/');
        return parts.Length == 2 && parts.All(part => part.Length is >= 1 and <= 100 && part is not ("." or "..") &&
            part.All(character => char.IsAsciiLetterOrDigit(character) || character is '.' or '_' or '-'));
    }

    /// <summary>Returns true for a relative path with forward slashes and no empty, '.' or '..' segment.</summary>
    public static bool IsRelativePath(string? path) =>
        path is { Length: > 0 and <= 512 } && !path.StartsWith('/') && !path.Contains('\\') && !path.Contains(':') &&
        !path.Any(char.IsControl) && path.Split('/').All(segment => segment is not ("" or "." or ".."));
}

/// <summary>Digests that identify runs, deliveries and file content.</summary>
public static class DeliveryIdentity
{
    /// <summary>The SHA-256 of a length-prefixed join of the parts, in lowercase hex.</summary>
    public static string Digest(params string[] parts)
    {
        var value = new StringBuilder();
        foreach (var part in parts)
        {
            value.Append(part.Length.ToString(CultureInfo.InvariantCulture)).Append(':').Append(part);
        }

        return Sha256(value.ToString());
    }

    /// <summary>The SHA-256 of the UTF-8 bytes of a text, in lowercase hex.</summary>
    public static string Sha256(string text) => Convert.ToHexStringLower(SHA256.HashData(Encoding.UTF8.GetBytes(text)));
}

/// <summary>The JSON options of the workflow state, the job contracts and the terminal message.</summary>
public static class DeliveryJson
{
    /// <summary>Web defaults with a reflection resolver.</summary>
    public static JsonSerializerOptions Options { get; } = new(JsonSerializerDefaults.Web)
    {
        TypeInfoResolver = new System.Text.Json.Serialization.Metadata.DefaultJsonTypeInfoResolver(),
        DefaultIgnoreCondition = JsonIgnoreCondition.Never,
    };

    /// <summary>Reads a typed value.</summary>
    public static T Read<T>(JsonElement value) => value.Deserialize<T>(Options) ??
        throw new JsonException($"Expected a {typeof(T).Name}.");

    /// <summary>Writes a typed value.</summary>
    public static JsonElement Element<T>(T value) => JsonSerializer.SerializeToElement(value, Options);
}
