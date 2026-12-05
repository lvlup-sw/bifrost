// Copyright (c) Levelup Software. All rights reserved.
// Licensed under the Apache License, Version 2.0.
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
            }
            finally
            {
                temp.Delete(recursive: true);
            }
        }

        Require(Release.Program.Main(["version", "product", "contracts-v1.2.3"]) == 1, "Accepted foreign tag.");
        Require(Release.Program.Main(["version", "bifrost-contracts", "bifrost-contracts-v1.2.3-01"]) == 1, "Accepted leading-zero prerelease.");
    }

    private static string WriteNuget(DirectoryInfo folder, string id, string kind)
    {
        var symbols = kind == "symbols";
        var path = Path.Combine(folder.FullName, id + "." + Version + (symbols ? ".snupkg" : ".nupkg"));
        using var archive = ZipFile.Open(path, ZipArchiveMode.Create);
        var meta = new XElement("metadata", new XElement("id", id), new XElement("version", Version),
            new XElement("license", "Apache-2.0"), new XElement("repository", new XAttribute("url", Repository), new XAttribute("commit", Revision)));
        if (symbols)
        {
            meta.Add(new XElement("packageTypes", new XElement("packageType", new XAttribute("name", "SymbolsPackage"))));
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
