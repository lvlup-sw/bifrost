// =============================================================================
// <copyright file="PortableDeclarationFixtures.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Text;
using System.Text.Json;

namespace Bifrost.Tests.Shared;

/// <summary>One shared format 4 fixture: a declaration with the canonical bytes and the digest that it states.</summary>
/// <param name="Name">The stable name of the case.</param>
/// <param name="Valid">True when the declaration is valid. A wrong-type declaration is still JSON and has canonical bytes.</param>
/// <param name="Document">The UTF-8 bytes of the declaration, as the fixture writes it.</param>
/// <param name="Canonical">The canonical bytes that the fixture states.</param>
/// <param name="Digest">The digest that the fixture states: the lowercase SHA-256 of the canonical bytes.</param>
internal sealed record PortableDeclarationFixture(string Name, bool Valid, byte[] Document, byte[] Canonical, string Digest)
{
    /// <summary>Gets the case that the fixture belongs to: the name without its last segment.</summary>
    internal string Case { get; init; } = string.Empty;

    /// <summary>Gets the root model of the document: <c>ServiceDefinitionV4</c> or <c>ServiceSchemaAdapterV4</c>.</summary>
    internal string Root { get; init; } = "ServiceDefinitionV4";

    /// <summary>Gets a value indicating whether the JSON Schema of the root accepts the document.</summary>
    internal bool SchemaValid { get; init; } = true;

    /// <summary>Gets the JSON pointer of the member that the case is about.</summary>
    internal string Pointer { get; init; } = string.Empty;

    /// <summary>Gets the diagnostic id that the fixture states for a wrong-type document, or null.</summary>
    internal string? ErrorId { get; init; }

    /// <summary>Gets the JSON pointer that the fixture states for the diagnostic, or null.</summary>
    internal string? ErrorPath { get; init; }

    /// <summary>Gets the first feature name of the document, or null when the document lists no feature.</summary>
    internal string? FirstFeature { get; init; }
}

/// <summary>
/// Reads the shared format 4 fixtures from the contracts fixture directory. The runtime tests and the generator
/// tests both compile this reader, and the TypeScript SDK reads the same files.
/// </summary>
/// <remarks>
/// <para>
/// The directory is <see cref="RelativeDirectory"/> below the repository root. Each <c>*.json</c> file in it, at any
/// depth, is a JSON array of cases. A case is an object with five required members: <c>name</c> (a string that is
/// unique in the directory), <c>valid</c> (a boolean), <c>document</c> (the declaration, an object),
/// <c>canonical</c> (the RFC 8785 text of the declaration, as a string) and <c>digest</c> (64 lowercase hexadecimal
/// characters). The reader also reads the optional members <c>case</c>, <c>root</c>, <c>schemaValid</c>,
/// <c>pointer</c> and <c>error</c> (with <c>id</c> and <c>path</c>). It does not read other members.
/// </para>
/// <para>
/// To add fixtures, put the files into the directory. No test and no project file changes. A directory that is
/// absent or that holds no case is an error, so that a moved directory cannot pass as "nothing to test".
/// </para>
/// </remarks>
internal static class PortableDeclarationFixtures
{
    /// <summary>The fixture directory, relative to the repository root.</summary>
    internal const string RelativeDirectory = "src/Bifrost.Platform.Contracts/fixtures/service-definition-v4";

    private static readonly UTF8Encoding Utf8 = new(encoderShouldEmitUTF8Identifier: false, throwOnInvalidBytes: true);

    private static readonly Lazy<Func<string, string?>> ProgramLookup = new(BuildPrograms);

    private static readonly Lazy<Func<string, string?>> ShapeLookup = new(BuildShapes);

    /// <summary>Gets the absolute path of the fixture directory. The directory does not have to exist.</summary>
    internal static string Directory { get; } = Path.Combine(FindRepositoryRoot(), RelativeDirectory.Replace('/', Path.DirectorySeparatorChar));

    /// <summary>Reads every case of the directory.</summary>
    /// <returns>The cases, in the ordinal order of their names.</returns>
    /// <exception cref="InvalidOperationException">The directory is absent or empty, or a case does not have the required members.</exception>
    internal static IReadOnlyList<PortableDeclarationFixture> Load()
    {
        if (!System.IO.Directory.Exists(Directory))
        {
            throw new InvalidOperationException($"The shared format 4 fixtures are absent: the directory '{RelativeDirectory}' does not exist.");
        }

        var fixtures = new SortedDictionary<string, PortableDeclarationFixture>(StringComparer.Ordinal);
        foreach (var file in System.IO.Directory.EnumerateFiles(Directory, "*.json", SearchOption.AllDirectories).Order(StringComparer.Ordinal))
        {
            using var cases = JsonDocument.Parse(File.ReadAllBytes(file));
            if (cases.RootElement.ValueKind != JsonValueKind.Array)
            {
                throw new InvalidOperationException($"'{file}' must hold a JSON array of cases.");
            }

            foreach (var entry in cases.RootElement.EnumerateArray())
            {
                var fixture = Read(entry, file);
                if (!fixtures.TryAdd(fixture.Name, fixture))
                {
                    throw new InvalidOperationException($"'{file}' repeats the case name '{fixture.Name}'.");
                }
            }
        }

        return fixtures.Count != 0
            ? [.. fixtures.Values]
            : throw new InvalidOperationException($"The shared format 4 fixtures are absent: '{RelativeDirectory}' holds no case.");
    }

    /// <summary>
    /// Gives the canonical text of each valid service fixture by its digest. A run migration of a fixture names the
    /// digest of another fixture program as its source.
    /// </summary>
    /// <returns>The lookup. It gives null for a digest that no valid service fixture has.</returns>
    internal static Func<string, string?> Programs() => ProgramLookup.Value;

    /// <summary>Gives the shape of each schema that a fixture program pins, by the digest of the schema.</summary>
    /// <returns>The lookup. It gives null for a digest that no fixture program pins.</returns>
    internal static Func<string, string?> Shapes() => ShapeLookup.Value;

    private static Func<string, string?> BuildPrograms()
    {
        var programs = new Dictionary<string, string>(StringComparer.Ordinal);
        foreach (var fixture in Load())
        {
            if (fixture.Valid && fixture.Root == "ServiceDefinitionV4")
            {
                programs[fixture.Digest] = Utf8.GetString(fixture.Canonical);
            }
        }

        return digest => programs.TryGetValue(digest, out var text) ? text : null;
    }

    private static Func<string, string?> BuildShapes()
    {
        var shapes = new Dictionary<string, string>(StringComparer.Ordinal);
        foreach (var fixture in Load())
        {
            using var document = JsonDocument.Parse(fixture.Document);
            if (!document.RootElement.TryGetProperty("schemas", out var schemas))
            {
                continue;
            }

            foreach (var schema in schemas.EnumerateArray())
            {
                shapes[schema.GetProperty("digest").GetString()!] = schema.GetProperty("shape").GetRawText();
            }
        }

        return digest => shapes.TryGetValue(digest, out var text) ? text : null;
    }

    private static PortableDeclarationFixture Read(JsonElement entry, string file)
    {
        if (entry.ValueKind == JsonValueKind.Object &&
            entry.TryGetProperty("name", out var name) && name.ValueKind == JsonValueKind.String &&
            entry.TryGetProperty("valid", out var valid) && valid.ValueKind is JsonValueKind.True or JsonValueKind.False &&
            entry.TryGetProperty("document", out var document) && document.ValueKind == JsonValueKind.Object &&
            entry.TryGetProperty("canonical", out var canonical) && canonical.ValueKind == JsonValueKind.String &&
            entry.TryGetProperty("digest", out var digest) && digest.ValueKind == JsonValueKind.String)
        {
            return new(
                name.GetString()!,
                valid.GetBoolean(),
                Utf8.GetBytes(document.GetRawText()),
                Utf8.GetBytes(canonical.GetString()!),
                digest.GetString()!)
            {
                Case = Text(entry, "case") ?? string.Empty,
                Root = Text(entry, "root") ?? "ServiceDefinitionV4",
                SchemaValid = !entry.TryGetProperty("schemaValid", out var schemaValid) || schemaValid.ValueKind != JsonValueKind.False,
                Pointer = Text(entry, "pointer") ?? string.Empty,
                ErrorId = entry.TryGetProperty("error", out var error) ? Text(error, "id") : null,
                ErrorPath = entry.TryGetProperty("error", out var at) ? Text(at, "path") : null,
                FirstFeature = document.TryGetProperty("features", out var features) && features.ValueKind == JsonValueKind.Array && features.GetArrayLength() > 0
                    ? features[0].GetString()
                    : null,
            };
        }

        throw new InvalidOperationException($"A case in '{file}' needs the members name, valid, document, canonical and digest.");
    }

    private static string? Text(JsonElement owner, string name) =>
        owner.TryGetProperty(name, out var value) && value.ValueKind == JsonValueKind.String ? value.GetString() : null;

    private static string FindRepositoryRoot()
    {
        for (var directory = new DirectoryInfo(AppContext.BaseDirectory); directory is not null; directory = directory.Parent)
        {
            if (File.Exists(Path.Combine(directory.FullName, "bifrost.slnx")))
            {
                return directory.FullName;
            }
        }

        throw new DirectoryNotFoundException("bifrost.slnx was not found above " + AppContext.BaseDirectory);
    }
}
