// =============================================================================
// <copyright file="ContractFamilies.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Text.Json.Nodes;

namespace Bifrost.Contracts.Codegen;

/// <summary>
/// Reads the family documents that <c>scripts/bundle-families.mjs</c> writes.
/// </summary>
/// <remarks>
/// A family document holds each member type under <c>$defs</c>. This class
/// gives each member back as a separate document, named <c>&lt;Member&gt;.json</c>,
/// and changes each reference into a family (<c>#/$defs/M</c> or
/// <c>F.json#/$defs/M</c>) back to <c>M.json</c>. The record emitter then
/// classifies the members as it classifies any other document, and writes the
/// members of one family into one file.
/// </remarks>
internal static class ContractFamilies
{
    /// <summary>The extension that names the family of a document.</summary>
    public const string FamilyKey = "x-bifrost-family-v1";

    private const string DefsPrefix = "#/$defs/";

    /// <summary>
    /// Gives the documents in one schema file. A family file gives one document
    /// for each member, with the family name. Any other file gives itself, with
    /// no family name and with each reference into a family made plain.
    /// </summary>
    /// <param name="fileName">The schema file name, for example <c>Foo.json</c>.</param>
    /// <param name="text">The JSON text of the file.</param>
    /// <returns>The member file name, its family or null, and its JSON text.</returns>
    public static IEnumerable<(string FileName, string? Family, string Json)> Expand(string fileName, string text)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(fileName);
        ArgumentNullException.ThrowIfNull(text);

        if (!text.Contains(FamilyKey, StringComparison.Ordinal) && !text.Contains(DefsPrefix, StringComparison.Ordinal))
        {
            return [(fileName, null, text)];
        }

        var root = JsonNode.Parse(text) as JsonObject
            ?? throw new InvalidOperationException($"{fileName}: a schema document must be a JSON object.");
        if (!root.TryGetPropertyValue(FamilyKey, out var marker))
        {
            return [(fileName, null, Plain(root, fileName).ToJsonString())];
        }

        return ExpandFamily(fileName, root, marker);
    }

    /// <summary>Gives each member of a family document as its own document.</summary>
    private static List<(string FileName, string? Family, string Json)> ExpandFamily(
        string fileName, JsonObject root, JsonNode? marker)
    {
        var family = marker is JsonValue value && value.TryGetValue<string>(out var name) ? name : null;
        if (family is null || !string.Equals(fileName, family + ".json", StringComparison.Ordinal))
        {
            throw new InvalidOperationException(
                $"{fileName}: {FamilyKey} must name the family of the file, {Path.GetFileNameWithoutExtension(fileName)}.");
        }

        if (root["$defs"] is not JsonObject defs)
        {
            throw new InvalidOperationException(
                $"{fileName}: family {family} has no $defs. Run scripts/bundle-families.mjs after tsp compile.");
        }

        CheckRoot(fileName, family, root, defs);

        var members = new List<(string FileName, string? Family, string Json)>();
        foreach (var (member, body) in defs)
        {
            if (body is not JsonObject memberObject)
            {
                throw new InvalidOperationException($"{fileName}: member {member} must be a JSON object.");
            }

            members.Add((member + ".json", family, Plain(memberObject, fileName).ToJsonString()));
        }

        return members;
    }

    /// <summary>
    /// Checks the root of a family document. A family with a root type has a
    /// member with the family name and refers to it with
    /// <c>"$ref": "#/$defs/&lt;Family&gt;"</c>. A family without a root type has
    /// neither the member nor a <c>$ref</c>.
    /// </summary>
    private static void CheckRoot(string fileName, string family, JsonObject root, JsonObject defs)
    {
        var hasRef = root.TryGetPropertyValue("$ref", out var rootRef);
        if (!defs.ContainsKey(family))
        {
            if (hasRef)
            {
                throw new InvalidOperationException(
                    $"{fileName}: family {family} has no root type, so it must not have a $ref.");
            }

            return;
        }

        if (rootRef is not JsonValue value
            || !value.TryGetValue<string>(out var rootTarget)
            || !string.Equals(rootTarget, DefsPrefix + family, StringComparison.Ordinal))
        {
            throw new InvalidOperationException(
                $"{fileName}: family {family} must refer to its root type with \"$ref\": \"{DefsPrefix}{family}\".");
        }
    }

    /// <summary>Returns a copy of <paramref name="node"/> with each family reference made plain.</summary>
    private static JsonNode Plain(JsonNode node, string fileName)
    {
        var copy = node.DeepClone();
        Rewrite(copy, fileName);
        return copy;
    }

    private static void Rewrite(JsonNode? node, string fileName)
    {
        switch (node)
        {
            case JsonArray array:
                foreach (var item in array)
                {
                    Rewrite(item, fileName);
                }

                break;
            case JsonObject obj:
                RewriteObject(obj, fileName);
                break;
        }
    }

    private static void RewriteObject(JsonObject obj, string fileName)
    {
        foreach (var (key, child) in obj.ToList())
        {
            if (key == "$ref" && child is JsonValue reference && reference.TryGetValue<string>(out var target))
            {
                obj[key] = PlainReference(target, fileName);
                continue;
            }

            Rewrite(child, fileName);
        }
    }

    /// <summary>
    /// Changes <c>#/$defs/M</c> and <c>F.json#/$defs/M</c> to <c>M.json</c>.
    /// A plain reference stays as it is. Any other fragment is an error.
    /// </summary>
    private static string PlainReference(string target, string fileName)
    {
        var hash = target.IndexOf('#', StringComparison.Ordinal);
        if (hash < 0)
        {
            return target;
        }

        var fragment = target[hash..];
        var member = fragment.StartsWith(DefsPrefix, StringComparison.Ordinal) ? fragment[DefsPrefix.Length..] : string.Empty;
        if (member.Length == 0 || member.Contains('/', StringComparison.Ordinal))
        {
            throw new InvalidOperationException(
                $"{fileName}: unsupported $ref '{target}'. Only '<Name>.json', '#/$defs/<Name>' and '<Family>.json#/$defs/<Name>' are read.");
        }

        return member + ".json";
    }
}
