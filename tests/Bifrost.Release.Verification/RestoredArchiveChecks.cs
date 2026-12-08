// Copyright (c) Levelup Software. All rights reserved.
// Licensed under the Business Source License 1.1. See LICENSE in the repository root.

using System.IO.Compression;
using System.Text.Json;

namespace Bifrost.Release.Verification;

internal static class RestoredArchiveChecks
{
    internal static void Run()
    {
        VerifyZipIntegrity();
        const string Identity = "LevelUp.Bifrost.Contracts/0.1.0";
        var relative = Identity.ToLowerInvariant();
        var name = relative.Replace('/', '.') + ".nupkg";
        var temp = Directory.CreateTempSubdirectory();
        try
        {
            var first = temp.CreateSubdirectory("primary").FullName;
            var second = temp.CreateSubdirectory("fallback").FullName;
            var folders = JsonSerializer.SerializeToElement(new Dictionary<string, object> { [first] = new(), [second] = new() });
            var expected = Path.Combine(temp.FullName, name);
            using (var package = ZipFile.Open(expected, ZipArchiveMode.Create))
            using (var text = new StreamWriter(package.CreateEntry("content.txt").Open()))
            {
                text.Write("candidate");
            }

            var fallback = Path.Combine(Directory.CreateDirectory(Path.Combine(second, relative)).FullName, name);
            File.Copy(expected, fallback);
            void Check() => PackageConsumers.Program.VerifyRestoredArchive(folders, relative, Identity, expected);
            Check();
            var primary = Path.Combine(Directory.CreateDirectory(Path.Combine(first, relative)).FullName, name);
            File.Copy(expected, primary);
            Check();
            using (var package = ZipFile.Open(primary, ZipArchiveMode.Update))
            {
                package.CreateEntry("substitution.txt");
            }

            try
            {
                Check();
            }
            catch (InvalidDataException ex) when (ex.Message.Contains("different bytes", StringComparison.Ordinal))
            {
                Console.WriteLine("Verified the first restored NuGet archive, including fallback and same-ID substitution.");
                return;
            }

            throw new InvalidDataException("Unexpected success for substituted primary NuGet archive.");
        }
        finally
        {
            temp.Delete(recursive: true);
        }
    }

    private static void VerifyZipIntegrity()
    {
        using var source = new MemoryStream();
        using (var zip = new ZipArchive(source, ZipArchiveMode.Create, leaveOpen: true))
        {
            using var file = zip.CreateEntry("fixture.txt", CompressionLevel.NoCompression).Open();
            file.Write("checked archive payload"u8);
        }

        source.Position = 0;
        using (var good = new ZipArchive(source, ZipArchiveMode.Read, leaveOpen: true))
        {
            PackageConsumers.RevisionTwoFeed.VerifyEntries(good);
        }

        var bytes = source.ToArray();
        var offset = bytes.AsSpan().IndexOf("checked archive payload"u8);
        bytes[offset] ^= 1;
        using var changed = new ZipArchive(new MemoryStream(bytes), ZipArchiveMode.Read);
        try
        {
            PackageConsumers.RevisionTwoFeed.VerifyEntries(changed);
        }
        catch (InvalidDataException)
        {
            Console.WriteLine("Verified ZIP entries and rejected a changed stored payload.");
            return;
        }

        throw new InvalidDataException("Damaged ZIP data passed verification.");
    }
}
