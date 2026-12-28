// Copyright (c) Levelup Software. All rights reserved.
// Licensed under the Business Source License 1.1. See LICENSE in the repository root.
using System.IO.Compression;
using System.Security.Cryptography;
using System.Text;
using System.Text.Json.Nodes;

namespace Bifrost.Release;

internal static partial class Program
{
    private const string NpmRegistry = "https://registry.npmjs.org";
    internal static bool MatchesRegistryArchive(ReleaseIO io, string path, byte[] data)
    {
        var local = File.ReadAllBytes(path);
        if (local.AsSpan().SequenceEqual(data)) return true;
        if (Path.GetExtension(path) != ".nupkg") return false;
        using var stream = new MemoryStream(data, false);
        using var archive = new ZipArchive(stream);
        var signatures = archive.Entries.Where(e => e.FullName == ".signature.p7s").ToArray();
        if (signatures.Length != 1 || signatures[0].Length > MetadataLimit) return false;
        using var signature = signatures[0].Open();
        using var buffer = new MemoryStream();
        signature.CopyTo(buffer);
        var temp = Directory.CreateTempSubdirectory();
        try
        {
            var remote = Path.Combine(temp.FullName, Path.GetFileName(path));
            File.WriteAllBytes(remote, data);
            io.Run("dotnet", "nuget", "verify", "--all", remote);
            var result = io.Execute("openssl", ["cms", "-verify", "-binary", "-noverify", "-inform", "DER"], buffer.ToArray());
            var digest = Convert.ToBase64String(SHA256.HashData(local));
            return result.Code == 0 && result.Output.Split((char[]?)null, StringSplitOptions.RemoveEmptyEntries)
                .SequenceEqual(["Version:1", "2.16.840.1.101.3.4.2.1-Hash:" + digest]);
        }
        finally
        {
            temp.Delete(true);
        }
    }

    /// <summary>Reports whether the registry already serves the certified file for a roster row.</summary>
    /// <remarks>npm answers for a version before its CDN serves the tarball, so a missing tarball means not yet served.</remarks>
    private static bool Served(ReleaseIO io, JsonNode row, string directory)
    {
        var path = Path.Combine(directory, Field(row, "file"));
        var name = Field(row, "id").ToLowerInvariant();
        var version = Field(row, "version");
        var kind = Field(row, "kind");
        if (kind == "npm")
        {
            var metadata = io.Fetch(new Uri($"{NpmRegistry}/{name.Replace("/", "%2F", StringComparison.Ordinal)}/{version}"), MetadataLimit, allowMissing: true);
            if (metadata is null) return false;
            var dist = ReleaseIO.Json(metadata)["dist"] ?? throw new InvalidDataException("No npm distribution.");
            Require(Field(dist, "integrity") == "sha512-" + Convert.ToBase64String(SHA512.HashData(File.ReadAllBytes(path)))
                && !string.IsNullOrEmpty((string?)dist["attestations"]?["provenance"]?["predicateType"]), "npm integrity or provenance differs.");
            var url = new Uri(Field(dist, "tarball"));
            Require(url.Scheme == "https" && url.Authority == "registry.npmjs.org" && url.UserInfo.Length == 0, "Unknown npm artifact origin.");
            var tarball = io.Fetch(url, ArchiveLimit, allowMissing: true);
            if (tarball is null) return false;
            Require(Digest(tarball) == Field(row, "sha256"), "Published tarball differs.");
            return true;
        }

        var registry = kind == "symbols" ? $"https://www.nuget.org/api/v2/symbolpackage/{name}/{version}" :
            $"https://api.nuget.org/v3-flatcontainer/{name}/{version}/{name}.{version}.nupkg";
        var data = io.Fetch(new Uri(registry), ArchiveLimit, redirect: true, allowMissing: true);
        if (data is null) return false;
        Require(MatchesRegistryArchive(io, path, data), "Registry archive differs from the certified file " + Path.GetFileName(path));
        return true;
    }

    private static string Redact(string text, string? secret) =>
        string.IsNullOrEmpty(secret) ? text : text.Replace(secret, "***", StringComparison.Ordinal);

    /// <summary>Pushes every certified file the registries do not serve yet.</summary>
    /// <remarks>
    /// A successful push counts as published: nuget.org validates and indexes a package for many minutes
    /// before it lists it, and <c>eng/release/release.sh</c> waits for the listing on the operator's machine.
    /// A failed push prints its redacted output first, then passes only if the registry serves the file anyway.
    /// </remarks>
    internal static void Publish(ReleaseIO io, string profile, string directory)
    {
        directory = Path.GetFullPath(directory);
        var manifest = ReleaseIO.Json(File.ReadAllBytes(Path.Combine(directory, ManifestFile)));
        var snapshot = Snapshot(directory, profile, io.Env("RELEASE_TAG"), io.Env("RELEASE_COMMIT"));
        var record = ReleaseIO.Json(snapshot);
        Require(snapshot.AsSpan().SequenceEqual(File.ReadAllBytes(Path.Combine(directory, PackagesFile)))
            && JsonNode.DeepEquals(record["packages"], manifest["packages"]), "Archive bytes differ from certification.");
        var needed = Rows(record, "packages").Select(r => r!).OrderBy(r => Field(r, "kind") == "symbols")
            .Where(r => !Served(io, r, directory)).ToArray();
        foreach (var row in needed)
        {
            var path = Path.Combine(directory, Field(row, "file"));
            var kind = Field(row, "kind");
            var command = kind == "npm" ? "npm" : "dotnet";
            var args = kind == "npm" ? new List<string> { "publish", path, "--access", "public", "--registry", NpmRegistry, "--ignore-scripts", "--provenance" }
                : ["nuget", "push", path, "--source", "https://api.nuget.org/v3/index.json", "--api-key", io.Env("NUGET_API_KEY")];
            if (kind == "npm" && Field(row, "version").Contains('-')) args.AddRange(["--tag", "next"]);
            if (kind == "nuget") args.Add("--no-symbols");
            var result = io.Execute(command, args.ToArray());
            if (result.Code == 0)
            {
                continue;
            }

            var key = kind == "nuget" ? io.Env("NUGET_API_KEY") : null;
            Console.Error.WriteLine($"{command} exited {result.Code} for {Path.GetFileName(path)}:");
            Console.Error.WriteLine(Redact(result.Output + result.Error, key));
            Require(Served(io, row, directory), "Registry did not confirm " + Path.GetFileName(path));
        }
    }

    /// <summary>Attaches the certified assets to the tag's GitHub release and makes the release public.</summary>
    /// <returns><see langword="true"/> when this call made the release public; <see langword="false"/> when it was public already.</returns>
    internal static bool Finish(ReleaseIO io, string directory)
    {
        var manifest = ReleaseIO.Json(File.ReadAllBytes(Path.Combine(directory, ManifestFile)));
        var tag = io.Env("RELEASE_TAG");
        Require(Field(manifest, "tag") == tag && Field(manifest, "commit") == io.Env("RELEASE_COMMIT"), "Release identity changed.");
        var files = Directory.EnumerateFiles(directory).ToDictionary(f => Path.GetFileName(f), f => "sha256:" + Digest(File.ReadAllBytes(f)));
        var packages = Rows(manifest, "packages").Select(r => r!).ToArray();
        Require(files.Keys.ToHashSet().SetEquals(packages.Select(r => Field(r, "file")).Append(PackagesFile).Append(ManifestFile))
            && packages.All(r => files[Field(r, "file")] == "sha256:" + Field(r, "sha256")), "Release asset set or bytes differ.");
        string[] view = ["release", "view", tag, "--json", "tagName,isDraft,assets"];
        var probe = io.Execute("gh", view);
        if (probe.Code != 0)
        {
            Require(probe.Error.Contains("release not found", StringComparison.OrdinalIgnoreCase) || probe.Error.Contains("http 404", StringComparison.OrdinalIgnoreCase), "Could not read GitHub release.");
            string[] flags = Field(manifest, "release_class") == "prerelease" ? ["--prerelease", "--latest=false"] : [];
            io.Run("gh", ["release", "create", tag, "--verify-tag", "--draft", "--generate-notes", .. flags]);
        }

        JsonNode Read() => ReleaseIO.Json(Encoding.UTF8.GetBytes(io.Run("gh", view)));
        HashSet<string> Present(JsonNode info)
        {
            Require(Field(info, "tagName") == tag, "GitHub release tag differs.");
            var present = new HashSet<string>();
            foreach (var asset in Rows(info, "assets").Select(a => a!))
            {
                var name = Field(asset, "name");
                Require(files.GetValueOrDefault(name) == Field(asset, "digest") && present.Add(name), "Release asset differs or repeats.");
            }

            return present;
        }

        var current = Read();
        foreach (var missing in files.Keys.Except(Present(current)).Order(StringComparer.Ordinal))
        {
            Require((bool?)current["isDraft"] == true, "Published release is incomplete.");
            io.Run("gh", "release", "upload", tag, Path.Combine(directory, missing));
        }

        var complete = Read();
        Require(Present(complete).SetEquals(files.Keys), "Release assets are incomplete.");
        if ((bool?)complete["isDraft"] != true) return false;
        io.Run("gh", "release", "edit", tag, "--draft=false");
        return true;
    }
}
