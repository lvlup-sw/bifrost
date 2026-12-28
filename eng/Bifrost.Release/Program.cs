// Copyright (c) Levelup Software. All rights reserved.
// Licensed under the Business Source License 1.1. See LICENSE in the repository root.
using System.Formats.Tar;
using System.IO.Compression;
using System.Numerics;
using System.Security.Cryptography;
using System.Text;
using System.Text.Encodings.Web;
using System.Text.Json;
using System.Text.RegularExpressions;
using System.Xml;
using System.Xml.Linq;

namespace Bifrost.Release;

internal static partial class Program
{
    private const int MetadataLimit = 1024 * 1024;
    private const int ArchiveLimit = 64 * MetadataLimit;
    private static readonly JsonSerializerOptions Canonical = new() { Encoder = JavaScriptEncoder.UnsafeRelaxedJsonEscaping };

    internal static int Main(string[] args)
    {
        try
        {
            return HandleProbe(args);
        }
        catch (Exception error) when (error is IOException or InvalidDataException or UnauthorizedAccessException or ArgumentException
            or KeyNotFoundException or InvalidOperationException or JsonException or XmlException or FormatException)
        {
            Console.Error.WriteLine(error.Message);
            return 1;
        }

        static int HandleProbe(string[] args)
        {
            switch (args)
            {
                case ["probe", var probeProfile]:
                    Probe(new ReleaseIO(), probeProfile);
                    return 0;
                case ["handoff", var handoffProfile, var target]:
                    Handoff(new ReleaseIO(), handoffProfile, target);
                    return 0;
                case ["publish", var publishProfile, var source]:
                    Publish(new ReleaseIO(), publishProfile, source);
                    return 0;
                case ["finish", var assets]:
                    var released = Finish(new ReleaseIO(), assets);
                    Console.WriteLine(released ? "Release made public." : "Release was already public.");
                    WriteStepOutput("released", released ? "true" : "false");
                    return 0;
                case ["verify-sdk", var sdkTag, var contractsVersion, var staging]:
                    VerifySdk(staging, Version("product", sdkTag), contractsVersion);
                    return 0;
                case ["verify-offline", var offlineProfile, var bundle]:
                    var scratch = Path.Combine(Path.GetTempPath(), "bifrost-offline-" + Guid.NewGuid().ToString("N"));
                    try
                    {
                        Handoff(new OfflineIO(bundle), offlineProfile, scratch);
                    }
                    finally
                    {
                        CheckExists(scratch);
                    }

                    Console.WriteLine("Offline handoff verified: " + Path.GetFullPath(bundle));
                    return 0;
                case ["latest-stable", var index]:
                    Console.WriteLine(LatestStable(index));
                    return 0;
                case ["version", var profile, var tag]:
                    Console.WriteLine(Version(profile, tag));
                    return 0;
                case ["files", var profile, var version]:
                    foreach (var name in Roster(profile, version).Keys)
                    {
                        Console.WriteLine(name);
                    }

                    return 0;
                case [var action and ("record" or "verify"), ..] when args.Length == 9:
                    var options = new Dictionary<string, string>(StringComparer.Ordinal);
                    for (var i = 1; i < args.Length; i += 2)
                    {
                        options.Add(args[i], args[i + 1]);
                    }

                    var directory = options["--directory"];
                    var snapshot = Snapshot(directory, options["--profile"], options["--tag"], options["--commit"]);
                    var manifest = Path.Combine(directory, ReleaseContract.PackagesFile);
                    if (action == "record")
                    {
                        using var stream = new FileStream(manifest, FileMode.CreateNew, FileAccess.Write);
                        stream.Write(snapshot);
                    }
                    else
                    {
                        Require(File.ReadAllBytes(manifest).AsSpan().SequenceEqual(snapshot), "The archive bytes differ from the certified manifest.");
                    }

                    Console.WriteLine(Digest(snapshot));
                    return 0;
                default:
                    Console.Error.WriteLine("Usage: bifrost-release record|verify --profile PROFILE --tag TAG --commit SHA --directory DIR | verify-offline PROFILE DIR | verify-sdk TAG CONTRACTS_VERSION DIR");
                    return 2;
            }

            static void CheckExists(string scratch)
            {
                if (Directory.Exists(scratch)) Directory.Delete(scratch, recursive: true);
            }
        }
    }

    internal static string LatestStable(string index)
    {
        using var file = File.OpenRead(index);
        using var document = JsonDocument.Parse(file, new JsonDocumentOptions { AllowDuplicateProperties = false });
        return document.RootElement.GetProperty("versions").EnumerateArray()
            .Select(v => v.GetString() ?? throw new InvalidDataException("Invalid registry version."))
            .Where(v => !v.Contains('-') && NormalizedVersion().IsMatch(v))
            .MaxBy(v =>
            {
                var parts = v.Split('.');
                return (BigInteger.Parse(parts[0], System.Globalization.CultureInfo.InvariantCulture),
                    BigInteger.Parse(parts[1], System.Globalization.CultureInfo.InvariantCulture),
                    BigInteger.Parse(parts[2], System.Globalization.CultureInfo.InvariantCulture));
            }) ?? throw new InvalidDataException("No normalized stable version in package index.");
    }

    /// <summary>Appends one output to the GitHub Actions step output file, when the step has one.</summary>
    private static void WriteStepOutput(string name, string value)
    {
        var path = Environment.GetEnvironmentVariable("GITHUB_OUTPUT");
        if (!string.IsNullOrEmpty(path)) File.AppendAllText(path, name + "=" + value + "\n");
    }

    private static string Version(string profile, string tag)
    {
        var prefix = ReleaseContract.TagPrefix(profile);
        Require(tag.StartsWith(prefix, StringComparison.Ordinal), "The tag does not match the release profile.");
        var version = tag[prefix.Length..];
        var match = NormalizedVersion().Match(version);
        Require(version.Length <= 127 && match.Success, "Invalid release version.");
        Require(!match.Groups[1].Value.Split('.').Any(s => s.Length > 1 && s[0] == '0' && s.All(char.IsAsciiDigit)), "Leading zero in prerelease.");
        return version;
    }

    private static SortedDictionary<string, (string Id, string Kind)> Roster(string profile, string version)
    {
        using var stream = typeof(Program).Assembly.GetManifestResourceStream("release-roster.json")!;
        using var doc = JsonDocument.Parse(stream, new JsonDocumentOptions { AllowDuplicateProperties = false });
        var rows = new SortedDictionary<string, (string, string)>(StringComparer.Ordinal);
        foreach (var item in doc.RootElement.GetProperty(profile).EnumerateArray())
        {
            var id = item.GetProperty("id").GetString()!;
            var kind = item.GetProperty("kind").GetString()!;
            var file = kind switch
            {
                "npm" => NpmArchiveName(id, version),
                "nuget" => $"{id}.{version}.nupkg",
                "symbols" => $"{id}.{version}.snupkg",
                _ => throw new InvalidDataException("Unknown archive kind."),
            };
            rows.Add(file, (id, kind));
        }

        return rows;
    }

    private static byte[] Snapshot(string directory, string profile, string tag, string commit)
    {
        Require(Revision().IsMatch(commit), "The release commit must be a full SHA.");
        var version = Version(profile, tag);
        var expected = Roster(profile, version);
        var actual = Directory.EnumerateFileSystemEntries(directory)
            .Where(p => Path.GetExtension(p) is ".nupkg" or ".snupkg" or ".tgz").Select(Path.GetFileName).ToHashSet(StringComparer.Ordinal);
        Require(actual.SetEquals(expected.Keys), "Archive directory differs from the release roster.");
        var packages = new List<object>();
        var paired = profile == "bifrost-contracts";
        var schemas = new Dictionary<string, Dictionary<string, string>>();
        foreach (var (name, identity) in expected)
        {
            var path = Path.Combine(directory, name);
            var info = new FileInfo(path);
            Require(info.Exists && info.LinkTarget is null && info.Length is > 0 and <= ArchiveLimit, $"Invalid archive {name}.");
            var bytes = File.ReadAllBytes(path);
            Require(bytes.Length is > 0 and <= ArchiveLimit, $"Invalid archive size for {name}.");
            using var input = new MemoryStream(bytes, writable: false);
            var wire = new Dictionary<string, string>(StringComparer.Ordinal);
            if (identity.Kind == "npm")
            {
                CheckNpm(input, identity.Id, version, paired ? wire : null);
            }
            else
            {
                CheckNuget(input, identity.Id, identity.Kind, version, commit, paired && identity.Kind == "nuget" ? wire : null);
                HandleCheckFrameworks(name, identity, bytes);
            }

            if (paired && identity.Kind != "symbols")
            {
                schemas.Add(identity.Kind, wire);
            }

            packages.Add(new { file = name, id = identity.Id, kind = identity.Kind, sha256 = Digest(bytes), size = bytes.Length, version });
        }

        if (paired)
        {
            var wire = schemas["nuget"];
            var other = schemas["npm"];
            Require(wire.Count > 0 && wire.Count == other.Count && wire.All(p => other.GetValueOrDefault(p.Key) == p.Value),
                "Paired wire archives contain different schemas.");
        }

        var manifest = new { commit, packages, profile, schema = ReleaseContract.PackagesSchema, tag, version };
        return Encoding.UTF8.GetBytes(JsonSerializer.Serialize(manifest, Canonical) + "\n");

        static void HandleCheckFrameworks(string name, (string Id, string Kind) identity, byte[] bytes)
        {
            if (identity.Kind == "nuget")
            {
                CheckFrameworks(bytes, name);
            }
        }
    }

    /// <summary>
    /// A released library carries every target framework a release builds. A pack made without the
    /// .NET 11 SDK (for example with <c>BifrostAllowNet10OnlyPack</c>) lacks <c>lib/net11.0</c> and is refused.
    /// Tool packages carry <c>tools/</c> only and are not checked.
    /// </summary>
    internal static void CheckFrameworks(byte[] bytes, string name)
    {
        using var archive = new ZipArchive(new MemoryStream(bytes, writable: false));
        var libraries = archive.Entries.Select(e => e.FullName.Split('/'))
            .Where(parts => parts.Length > 2 && parts[0] == "lib")
            .Select(parts => parts[1]).ToHashSet(StringComparer.OrdinalIgnoreCase);
        if (libraries.Count == 0)
        {
            return;
        }

        Require(ReleaseFrameworks.All(libraries.Contains),
            $"{name} must carry lib/{string.Join(" and lib/", ReleaseFrameworks)}; it has lib/{string.Join(", lib/", libraries.Order(StringComparer.Ordinal))}.");
    }

    private static readonly string[] ReleaseFrameworks = ["net10.0", "net11.0"];

    internal static void CheckNuget(Stream input, string id, string kind, string version, string commit, Dictionary<string, string>? schemas)
    {
        using var archive = new ZipArchive(input);
        Require(archive.Entries.Count <= 4096 && archive.Entries.Select(e => e.FullName).Distinct(StringComparer.Ordinal).Count() == archive.Entries.Count,
            "Ambiguous ZIP entries.");
        var spec = archive.Entries.Single(e => e.Name == e.FullName && e.FullName.EndsWith(".nuspec", StringComparison.Ordinal));
        Require(spec.Length <= MetadataLimit, "Nuspec too large.");
        using var content = spec.Open();
        using var reader = XmlReader.Create(content, new XmlReaderSettings { DtdProcessing = DtdProcessing.Prohibit, MaxCharactersInDocument = MetadataLimit });
        var root = XDocument.Load(reader).Root!;
        var ns = root.Name.Namespace;
        var meta = root.Element(ns + "metadata") ?? throw new InvalidDataException("Missing NuGet metadata.");
        var repository = meta.Element(ns + "repository");
        var types = meta.Element(ns + "packageTypes")?.Elements(ns + "packageType").Select(t => (string?)t.Attribute("name")) ?? [];
        Require(types.SequenceEqual(["SymbolsPackage"]) == (kind == "symbols"), "Wrong package type.");
        Require((string?)meta.Element(ns + "id") == id && (string?)meta.Element(ns + "version") == version
            && ValidRepository((string?)repository?.Attribute("url")) && (string?)repository?.Attribute("commit") == commit, "Wrong embedded NuGet identity.");
        if (kind != "symbols")
        {
            CheckNugetLicense(archive, meta.Element(ns + "license"), id);
        }

        if (schemas is null)
        {
            return;
        }

        const string prefix = "contentFiles/any/any/schemas/";
        foreach (var entry in archive.Entries.Where(e => IsSchema(e.FullName, prefix)))
        {
            Require(entry.Length <= MetadataLimit, "Schema too large.");
            using var schema = entry.Open();
            schemas.Add(entry.FullName[prefix.Length..], Convert.ToHexString(SHA256.HashData(schema)));
        }
    }

    private static void CheckNugetLicense(ZipArchive archive, XElement? license, string id)
    {
        var type = (string?)license?.Attribute("type");
        var value = (string?)license;
        if (id is "LevelUp.Bifrost.Contracts" or "LevelUp.Bifrost.Client" or "LevelUp.Bifrost.Aspire" or "LevelUp.Bifrost.Templates" or "LevelUp.Bifrost.Server.Sdk")
        {
            Require(type == "expression" && value == "Apache-2.0", $"Expected Apache-2.0 license expression for {id}.");
            return;
        }

        Require(id.StartsWith("LevelUp.Bifrost", StringComparison.Ordinal), $"Unexpected NuGet package identity {id}.");
        CheckEmbeddedLicenseFile(archive, type, value, "LICENSE", "Business Source License 1.1", id);
    }

    private static void CheckEmbeddedLicenseFile(ZipArchive archive, string? type, string? value, string expectedFile, string expectedMarker, string id)
    {
        Require(type == "file" && value == expectedFile, $"Expected license file {expectedFile} in nuspec for {id}.");
        var entry = archive.Entries.SingleOrDefault(e => e.FullName == expectedFile);
        Require(entry is not null && entry.Length is > 0 and <= MetadataLimit, $"Missing embedded {expectedFile} in {id}.");
        using var stream = entry!.Open();
        using var reader = new StreamReader(stream, Encoding.UTF8, detectEncodingFromByteOrderMarks: true);
        Require(reader.ReadToEnd().Contains(expectedMarker, StringComparison.OrdinalIgnoreCase), $"Embedded {expectedFile} in {id} lacks '{expectedMarker}'.");
    }

    /// <summary>Use the same npm archive name in staging and in a release record.</summary>
    private static string NpmArchiveName(string id, string version) => $"{id.TrimStart('@').Replace('/', '-')}-{version}.tgz";

    /// <summary>Check the staged SDK against the product tag and the contracts of this tree before selecting release files.</summary>
    private static void VerifySdk(string staging, string version, string contractsVersion)
    {
        var archive = new FileInfo(Path.Combine(staging, NpmArchiveName(SdkPackage, version)));
        Require(archive.Exists && archive.LinkTarget is null && archive.Length is > 0 and <= ArchiveLimit, $"Invalid SDK archive {archive.Name}.");
        using var input = archive.OpenRead();
        CheckNpm(input, SdkPackage, version, schemas: null, expectedContracts: contractsVersion);
        Console.WriteLine($"Verified {archive.Name} against {ContractsPackage} {contractsVersion} offline.");
    }

    private static void CheckNpm(Stream input, string id, string version, Dictionary<string, string>? schemas, string? expectedContracts = null)
    {
        using var decompressed = new GZipStream(input, CompressionMode.Decompress);
        using var tar = new TarReader(decompressed);
        var found = false;
        const string prefix = "package/schemas/";
        while (tar.GetNextEntry() is { } entry)
        {
            if (entry.Name != "package/package.json" && !(schemas != null && IsSchema(entry.Name, prefix)))
            {
                continue;
            }

            Require(entry.EntryType is TarEntryType.RegularFile or TarEntryType.V7RegularFile && entry.Length <= MetadataLimit, "Invalid TAR metadata.");
            if (entry.Name == "package/package.json")
            {
                HandleRequire(id, version, expectedContracts, ref found, entry);
            }
            else
            {
                schemas!.Add(entry.Name[prefix.Length..], Convert.ToHexString(SHA256.HashData(entry.DataStream!)));
            }
        }

        Require(found, "Missing package.json.");

        static void HandleRequire(string id, string version, string? expectedContracts, ref bool found, TarEntry entry)
        {
            Require(!found, "Duplicate package.json.");
            using var doc = JsonDocument.Parse(entry.DataStream!, new JsonDocumentOptions { AllowDuplicateProperties = false });
            var pkg = doc.RootElement;
            var repo = pkg.GetProperty("repository").GetProperty("url").GetString();
            Require(pkg.GetProperty("name").GetString() == id && pkg.GetProperty("version").GetString() == version
                && pkg.GetProperty("license").GetString() == "Apache-2.0" && ValidRepository(repo?.StartsWith("git+", StringComparison.Ordinal) == true ? repo[4..] : repo),
                "Wrong embedded npm identity.");
            if (id == SdkPackage)
            {
                CheckSdkManifest(pkg, expectedContracts);
            }

            found = true;
        }
    }

    internal const string SdkPackage = "@lvlup-sw/bifrost";

    internal const string ContractsPackage = "@lvlup-sw/bifrost-contracts";

    /// <summary>
    /// The SDK archive is publishable and stands on its own: it is not private, and it needs the contracts package
    /// at one exact released version, not a range, a tag or a link to a folder of the source tree.
    /// </summary>
    private static void CheckSdkManifest(JsonElement manifest, string? expectedContracts)
    {
        Require(!manifest.TryGetProperty("private", out var isPrivate) || isPrivate.ValueKind == JsonValueKind.False, "The SDK archive is private.");
        Require(manifest.TryGetProperty("dependencies", out var dependencies) && dependencies.TryGetProperty(ContractsPackage, out var contracts)
            && contracts.ValueKind == JsonValueKind.String && NormalizedVersion().IsMatch(contracts.GetString()!),
            "The SDK archive must depend on one exact version of " + ContractsPackage + ".");
        Require(expectedContracts is null || dependencies.GetProperty(ContractsPackage).GetString() == expectedContracts,
            "The SDK archive depends on a different contracts version from this tree.");
    }

    private static bool ValidRepository(string? value) => value == ReleaseContract.RepositoryUrl || value == ReleaseContract.RepositoryUrl + ".git";

    private static bool IsSchema(string name, string prefix) => name.StartsWith(prefix, StringComparison.Ordinal) && name.EndsWith(".json", StringComparison.Ordinal);

    private static string Digest(byte[] bytes) => Convert.ToHexStringLower(SHA256.HashData(bytes));

    private static void Require(bool condition, string message)
    {
        if (!condition)
        {
            throw new InvalidDataException(message);
        }
    }

    [GeneratedRegex(@"\A(?:0|[1-9][0-9]*)\.(?:0|[1-9][0-9]*)\.(?:0|[1-9][0-9]*)(?:-([0-9a-z-]+(?:\.[0-9a-z-]+)*))?\z")]
    private static partial Regex NormalizedVersion();

    [GeneratedRegex(@"\A[0-9a-f]{40}\z")]
    private static partial Regex Revision();
}
