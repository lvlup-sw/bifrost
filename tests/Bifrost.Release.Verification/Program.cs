// Copyright (c) Levelup Software. All rights reserved.
// Licensed under the Business Source License 1.1. See LICENSE in the repository root.
using System.Formats.Tar;
using System.IO.Compression;
using System.Text;
using System.Text.Json;
using System.Xml.Linq;

namespace Bifrost.Release.Verification;

internal static class Program
{
    private const string Version = "1.2.3-beta.1";
    private const string Revision = "cccccccccccccccccccccccccccccccccccccccc";
    private const string Repository = "https://github.com/lvlup-sw/bifrost";

    private static void Main(string[] args)
    {
        if (args is ["historical-command", var schema, var source, var action, var requests, var env, .. var switches])
        {
            HistoricalTransportChecks.Command(schema, source, action, requests, env, switches);
            return;
        }

        if (args is ["historical-transport", var trace, var capture, var output])
        {
            HistoricalTransportChecks.Run(trace, capture, output);
            return;
        }

        RestoredArchiveChecks.Run();
        FrameworkChecks();
        var index = Path.GetTempFileName();
        try
        {
            File.WriteAllText(index, """{"versions":["1.10.0","1.9.99","01.11.0","2.0.0-beta.1","1.10.0+local"]}""");
            Require(Release.Program.LatestStable(index) == "1.10.0", "Stable schema baseline selection differs.");
            File.WriteAllText(index, """{"versions":["1.10.0-beta.1"]}""");
            Require(Release.Program.Main(["latest-stable", index]) == 1, "Missing stable baseline passed.");
        }
        finally
        {
            File.Delete(index);
        }

        using var stream = typeof(Release.Program).Assembly.GetManifestResourceStream("release-roster.json")!;
        using var roster = JsonDocument.Parse(stream);
        var names = new HashSet<string>(StringComparer.Ordinal);
        foreach (var profile in roster.RootElement.EnumerateObject())
        {
            var temp = Directory.CreateTempSubdirectory();
            try
            {
                string? first = null;
                foreach (var item in profile.Value.EnumerateArray())
                {
                    var id = item.GetProperty("id").GetString()!;
                    Require(id.StartsWith("LevelUp.Bifrost", StringComparison.Ordinal) || id == "@lvlup-sw/bifrost-contracts",
                        "The release roster contains a package outside the Bifrost family.");
                    var kind = item.GetProperty("kind").GetString()!;
                    var path = kind == "npm" ? WriteNpm(temp, id) : WriteNuget(temp, id, kind);
                    if (kind == "nuget")
                    {
                        first ??= path;
                    }

                    Require(names.Add(Path.GetFileName(path)), "Release profiles overlap.");
                }

                var tag = profile.Name switch
                {
                    "product" => "v" + Version,
                    "bifrost-contracts" => "bifrost-contracts-v" + Version,
                    _ => throw new InvalidOperationException("Unknown profile."),
                };
                string[] options = ["--profile", profile.Name, "--tag", tag, "--directory", temp.FullName, "--commit", Revision];
                Require(Release.Program.Main(["record", .. options]) == 0, "Record failed.");
                Require(Release.Program.Main(["verify", .. options]) == 0, "Certified archives failed verification.");
                SurvivorChecks.Verify(profile.Name, tag, temp);
                Require(Release.Program.Main(["record", .. options]) == 1, "Record overwrote a certified manifest.");
                using (var archive = ZipFile.Open(first!, ZipArchiveMode.Update))
                {
                    var entry = archive.GetEntry("content.txt")!;
                    entry.Delete();
                    using var writer = new StreamWriter(archive.CreateEntry("content.txt", CompressionLevel.NoCompression).Open());
                    writer.Write("other");
                }

                Require(Release.Program.Main(["verify", .. options]) == 1, "Substituted archive verified.");
                VerifyMultiRingLicenseGates(profile.Name, tag, temp);
            }
            finally
            {
                temp.Delete(recursive: true);
            }
        }

        VerifyInspectorLicenseGate();
        Require(Release.Program.Main(["version", "product", "contracts-v1.2.3"]) == 1, "Accepted foreign tag.");
        Require(Release.Program.Main(["version", "bifrost-contracts", "bifrost-contracts-v1.2.3-01"]) == 1, "Accepted leading-zero prerelease.");
    }

    // Restore clean roster first, then test negative core & client license mismatches against both record and verify.
    //
    // Restore valid core package, break Client with LICENSE instead of Apache-2.0.
    //
    // Re-record valid product baseline, then prove verify also rejects core package downgraded to Apache-2.0.
    private static void VerifyMultiRingLicenseGates(string profile, string tag, DirectoryInfo folder)
    {
        var manifest = Path.Combine(folder.FullName, "bifrost-packages.json");
        string[] options = ["--profile", profile, "--tag", tag, "--directory", folder.FullName, "--commit", Revision];
        if (profile == "product")
        {
            File.Delete(manifest);
            WriteNuget(folder, "LevelUp.Bifrost", "nuget", licenseOverride: ("expression", "Apache-2.0"), embeddedLicenseOverride: null);
            Require(Release.Program.Main(["record", .. options]) == 1, "Core BSL package packed as Apache-2.0 passed record.");

            WriteNuget(folder, "LevelUp.Bifrost", "nuget", licenseOverride: ("file", "LICENSE"), embeddedLicenseOverride: ("", ""));
            Require(Release.Program.Main(["record", .. options]) == 1, "Core BSL package missing embedded LICENSE passed record.");

            WriteNuget(folder, "LevelUp.Bifrost", "nuget", licenseOverride: ("file", "LICENSE"), embeddedLicenseOverride: ("LICENSE", "Apache License 2.0"));
            Require(Release.Program.Main(["record", .. options]) == 1, "Core BSL package with non-BSL LICENSE text passed record.");

            WriteNuget(folder, "LevelUp.Bifrost", "nuget");
            WriteNuget(folder, "LevelUp.Bifrost.Client", "nuget", licenseOverride: ("file", "LICENSE"), embeddedLicenseOverride: ("LICENSE", "# Business Source License 1.1"));
            Require(Release.Program.Main(["record", .. options]) == 1, "LevelUp.Bifrost.Client packed with LICENSE passed record.");

            WriteNuget(folder, "LevelUp.Bifrost.Client", "nuget");
            Require(Release.Program.Main(["record", .. options]) == 0, "Clean product re-record failed.");
            WriteNuget(folder, "LevelUp.Bifrost", "nuget", licenseOverride: ("expression", "Apache-2.0"), embeddedLicenseOverride: null);
            Require(Release.Program.Main(["verify", .. options]) == 1, "Core BSL package packed as Apache-2.0 passed verify.");
        }
        else if (profile == "bifrost-contracts")
        {
            File.Delete(manifest);
            WriteNuget(folder, "LevelUp.Bifrost.Contracts", "nuget", licenseOverride: ("file", "LICENSE"), embeddedLicenseOverride: ("LICENSE", "# Business Source License 1.1"));
            Require(Release.Program.Main(["record", .. options]) == 1, "LevelUp.Bifrost.Contracts packed with LICENSE passed record.");

            WriteNuget(folder, "LevelUp.Bifrost.Contracts", "nuget");
            Require(Release.Program.Main(["record", .. options]) == 0, "Clean contracts re-record failed.");
            WriteNuget(folder, "LevelUp.Bifrost.Contracts", "nuget", licenseOverride: ("file", "LICENSE"), embeddedLicenseOverride: ("LICENSE", "# Business Source License 1.1"));
            Require(Release.Program.Main(["verify", .. options]) == 1, "LevelUp.Bifrost.Contracts packed with LICENSE passed verify.");
        }
    }

    /// <remarks>The Inspector ships under the BSL like the rest of the runtime; the enterprise license is gone.</remarks>
    private static void VerifyInspectorLicenseGate()
    {
        const string Id = "LevelUp.Bifrost.Inspector";
        var temp = Directory.CreateTempSubdirectory();
        try
        {
            var valid = WriteNuget(temp, Id, "nuget");
            using (var stream = File.OpenRead(valid))
            {
                Release.Program.CheckNuget(stream, Id, "nuget", Version, Revision, schemas: null);
            }

            var retiredLicense = WriteNuget(
                temp, Id, "nuget", licenseOverride: ("file", "LICENSE-ENTERPRISE"), embeddedLicenseOverride: ("LICENSE-ENTERPRISE", "# Levelup Software Enterprise License\n"));
            ExpectInvalidData(() =>
            {
                using var stream = File.OpenRead(retiredLicense);
                Release.Program.CheckNuget(stream, Id, "nuget", Version, Revision, schemas: null);
            }, $"{Id} packed with LICENSE-ENTERPRISE passed CheckNuget.");

            var wrongExpression = WriteNuget(temp, Id, "nuget", licenseOverride: ("expression", "Apache-2.0"), embeddedLicenseOverride: null);
            ExpectInvalidData(() =>
            {
                using var stream = File.OpenRead(wrongExpression);
                Release.Program.CheckNuget(stream, Id, "nuget", Version, Revision, schemas: null);
            }, $"{Id} packed as Apache-2.0 passed CheckNuget.");
        }
        finally
        {
            temp.Delete(recursive: true);
        }
    }

    private static void FrameworkChecks()
    {
        static byte[] Zip(params string[] entries)
        {
            using var buffer = new MemoryStream();
            using (var zip = new ZipArchive(buffer, ZipArchiveMode.Create, leaveOpen: true))
            {
                foreach (var entry in entries)
                {
                    zip.CreateEntry(entry);
                }
            }

            return buffer.ToArray();
        }

        Release.Program.CheckFrameworks(Zip("lib/net10.0/a.dll", "lib/net11.0/a.dll"), "both.nupkg");
        Release.Program.CheckFrameworks(Zip("tools/net10.0/any/a.dll"), "tool.nupkg");
        Release.Program.CheckFrameworks(Zip("content.txt"), "content.nupkg");
        ExpectInvalidData(() => Release.Program.CheckFrameworks(Zip("lib/net10.0/a.dll"), "net10.nupkg"),
            "A library packed without net11.0 passed CheckFrameworks.");
        ExpectInvalidData(() => Release.Program.CheckFrameworks(Zip("lib/net11.0/a.dll"), "net11.nupkg"),
            "A library packed without net10.0 passed CheckFrameworks.");
    }

    private static void ExpectInvalidData(Action action, string failureMessage)
    {
        try
        {
            action();
        }
        catch (InvalidDataException)
        {
            return;
        }

        throw new InvalidOperationException(failureMessage);
    }

    private static string WriteNuget(
        DirectoryInfo folder,
        string id,
        string kind,
        (string Type, string Value)? licenseOverride = null,
        (string EntryName, string Content)? embeddedLicenseOverride = null)
    {
        var symbols = kind == "symbols";
        var path = Path.Combine(folder.FullName, id + "." + Version + (symbols ? ".snupkg" : ".nupkg"));
        if (File.Exists(path))
        {
            File.Delete(path);
        }

        using var archive = ZipFile.Open(path, ZipArchiveMode.Create);
        var meta = new XElement("metadata", new XElement("id", id), new XElement("version", Version),
            new XElement("repository", new XAttribute("url", Repository), new XAttribute("commit", Revision)));
        if (symbols)
        {
            meta.Add(new XElement("packageTypes", new XElement("packageType", new XAttribute("name", "SymbolsPackage"))));
        }
        else
        {
            var (defaultLicense, defaultEmbedded) = DefaultLicenseFor(id);
            var (licenseType, licenseValue) = licenseOverride ?? defaultLicense;
            meta.Add(new XElement("license", new XAttribute("type", licenseType), licenseValue));
            var embedded = embeddedLicenseOverride ?? defaultEmbedded;
            if (embedded is { EntryName.Length: > 0 } licenseEntry)
            {
                Write(licenseEntry.EntryName, licenseEntry.Content);
            }
        }

        Write("product.nuspec", new XElement("package", meta).ToString());
        Write("contentFiles/any/any/schemas/contracts.json", "{}");
        Write("content.txt", "first");
        return path;

        void Write(string name, string content)
        {
            using var writer = new StreamWriter(archive.CreateEntry(name, CompressionLevel.NoCompression).Open());
            writer.Write(content);
        }
    }

    private static ((string Type, string Value) License, (string EntryName, string Content)? Embedded) DefaultLicenseFor(string id)
    {
        if (id is "LevelUp.Bifrost.Contracts" or "LevelUp.Bifrost.Client" or "LevelUp.Bifrost.Aspire" or "LevelUp.Bifrost.Templates" or "LevelUp.Bifrost.Server.Sdk")
        {
            return (("expression", "Apache-2.0"), null);
        }

        return (("file", "LICENSE"), ("LICENSE", "# Business Source License 1.1\n"));
    }

    private static string WriteNpm(DirectoryInfo folder, string id)
    {
        var path = Path.Combine(folder.FullName, id.TrimStart('@').Replace('/', '-') + "-" + Version + ".tgz");
        using var output = File.Create(path);
        using var gzip = new GZipStream(output, CompressionLevel.Optimal);
        using var tar = new TarWriter(gzip);
        Write("package/package.json", JsonSerializer.Serialize(new { name = id, version = Version, license = "Apache-2.0", repository = new { url = Repository } }));
        Write("package/schemas/contracts.json", "{}");
        return path;

        void Write(string name, string content)
        {
            using var bytes = new MemoryStream(Encoding.UTF8.GetBytes(content));
            tar.WriteEntry(new PaxTarEntry(TarEntryType.RegularFile, name) { DataStream = bytes });
        }
    }

    private static void Require(bool condition, string message)
    {
        if (!condition)
        {
            throw new InvalidOperationException(message);
        }
    }
}
