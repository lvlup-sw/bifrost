// Copyright (c) Levelup Software. All rights reserved.
// Licensed under the Business Source License 1.1. See LICENSE in the repository root.
using System.Text.Json;

namespace Bifrost.Release;

/// <summary>
/// The values the release control (lvlup-sw/.github) and this repository must agree on, read from
/// <c>eng/release/contract.json</c>. The control reads the same file from the released commit and refuses
/// a release whose contract differs from its own, so a rename on one side fails before a tag exists.
/// </summary>
internal static class ReleaseContract
{
    internal const string Schema = "lvlup-bifrost-release-contract/v1";

    private static JsonElement? cached;

    private static JsonElement Root => cached ??= Load();

    internal static string Repository => Text(Root, "repository");

    internal static long RepositoryId => Root.GetProperty("repository_id").GetInt64();

    internal static string RepositoryUrl => "https://github.com/" + Repository;

    internal static string Organization => Text(Root.GetProperty("buildkite"), "organization");

    internal static string Pipeline => Text(Root.GetProperty("buildkite"), "pipeline_slug");

    internal static string PackagesFile => Text(Root.GetProperty("artifacts"), "packages");

    internal static string ManifestFile => Text(Root.GetProperty("artifacts"), "manifest");

    internal static string PackagesSchema => Text(Root.GetProperty("schemas"), "packages");

    internal static string ManifestSchema => Text(Root.GetProperty("schemas"), "manifest");

    internal static IReadOnlyList<string> Profiles => [.. Root.GetProperty("profiles").EnumerateObject().Select(p => p.Name)];

    internal static IReadOnlyList<string> DispatchInputs => [.. Root.GetProperty("dispatch_inputs").EnumerateArray().Select(e => e.GetString()!)];

    internal static string StepKey(string step) =>
        Root.GetProperty("buildkite").GetProperty("step_keys").TryGetProperty(step, out var key) && key.ValueKind == JsonValueKind.String
            ? key.GetString()!
            : throw new InvalidDataException("Unknown release step " + step + ".");

    internal static string TagPrefix(string profile) => Text(Profile(profile), "tag_prefix");

    internal static string Workflow(string profile) => Text(Profile(profile), "workflow");

    private static JsonElement Profile(string profile) =>
        Root.GetProperty("profiles").TryGetProperty(profile, out var row) ? row : throw new InvalidDataException("Unknown release profile.");

    private static string Text(JsonElement node, string key) =>
        node.TryGetProperty(key, out var value) && value.ValueKind == JsonValueKind.String && value.GetString()!.Length > 0
            ? value.GetString()!
            : throw new InvalidDataException("Release contract lacks " + key + ".");

    private static JsonElement Load()
    {
        using var stream = typeof(ReleaseContract).Assembly.GetManifestResourceStream("release-contract.json")
            ?? throw new InvalidDataException("Release contract is not embedded.");
        using var document = JsonDocument.Parse(stream, new JsonDocumentOptions { AllowDuplicateProperties = false });
        var root = document.RootElement.Clone();
        if (Text(root, "schema") != Schema) throw new InvalidDataException("Unsupported release contract schema.");
        return root;
    }
}
