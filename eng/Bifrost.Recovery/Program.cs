// Copyright (c) Levelup Software. All rights reserved.
// Licensed under the Business Source License 1.1. See LICENSE in the repository root.
using System.ComponentModel;
using System.Runtime.InteropServices;
using System.Security.Cryptography;
using System.Text.RegularExpressions;
using Microsoft.Win32.SafeHandles;

namespace Bifrost.Recovery;

internal static partial class Program
{
    private static async Task<int> Main(string[] args)
    {
        if (args is [("task-log" or "run-bundle" or "failure-bundle" or "verify-bundle"), ..]) return await DiagnosticCommands.RunAsync(args);
        if (args is [("backup" or "verify-backup" or "health" or "restore-point" or "check" or "handover" or "reconnect" or "verify-artifacts"), ..])
        {
            return await Operator.RunAsync(args);
        }

        if (args.Length != 4 || args[0] is not ("publish" or "restore"))
        {
            await Console.Error.WriteLineAsync("Usage: bifrost-recovery publish|restore ARCHIVE_DIRECTORY WAL_NAME PATH");
            return 2;
        }

        try
        {
            return ProcessOperatingSystem(args);
        }
        catch (Exception error) when (error is IOException or UnauthorizedAccessException or ArgumentException)
        {
            await Console.Error.WriteLineAsync(error.Message);
            return 1;
        }

        static int ProcessOperatingSystem(string[] args)
        {
            if (!OperatingSystem.IsLinux())
            {
                throw new IOException("The WAL hook requires a Linux POSIX archive mount.");
            }

            if (!WalName().IsMatch(args[2]))
            {
                throw new IOException("Invalid PostgreSQL archive file name.");
            }

            var archived = Path.Combine(args[1], args[2]);
            if (args[0] == "publish")
            {
                using var original = File.OpenRead(args[3]);
                var expected = SHA256.HashData(original);
                original.Position = 0;
                Transfer(original, archived, staged =>
                {
                    if (!HashFile(staged).AsSpan().SequenceEqual(expected))
                    {
                        throw new IOException("Archive source changed during transfer.");
                    }

                    if (Link(staged, archived) == 0)
                    {
                        return;
                    }

                    const int alreadyExists = 17;
                    var error = Marshal.GetLastPInvokeError();
                    if (error != alreadyExists)
                    {
                        throw new IOException("Could not link the staged archive.", new Win32Exception(error));
                    }

                    if (new FileInfo(archived).LinkTarget is not null || !HashFile(archived).AsSpan().SequenceEqual(expected))
                    {
                        throw new IOException("Archive already contains different bytes at this name.");
                    }
                });
            }
            else
            {
                if (!File.Exists(archived) || new FileInfo(archived).LinkTarget is not null)
                {
                    throw new IOException("Requested PostgreSQL archive file is absent.");
                }

                using var source = File.OpenRead(archived);
                Transfer(source, args[3], staged => File.Move(staged, args[3], overwrite: true));
            }

            return 0;
        }
    }

    private static byte[] HashFile(string path)
    {
        using var input = File.OpenRead(path);
        return SHA256.HashData(input);
    }

    [System.Runtime.Versioning.SupportedOSPlatform("linux")]
    private static void Transfer(Stream input, string destination, Action<string> commit)
    {
        var directory = Path.GetDirectoryName(Path.GetFullPath(destination))!;
        var staged = Path.Combine(directory, $".archive-{Guid.NewGuid():N}");
        using var parent = new SafeFileHandle(OpenDirectory(directory, 0x10000), ownsHandle: true);
        if (parent.IsInvalid)
        {
            throw new IOException("Could not open archive directory for sync.");
        }

        var options = new FileStreamOptions
        {
            Mode = FileMode.CreateNew,
            Access = FileAccess.Write,
            UnixCreateMode = UnixFileMode.UserRead | UnixFileMode.UserWrite,
        };
        try
        {
            using (var output = new FileStream(staged, options))
            {
                input.CopyTo(output);
                output.Flush(flushToDisk: true);
            }

            commit(staged);
        }
        finally
        {
            File.Delete(staged);
        }

        if (Fsync(parent) != 0)
        {
            throw new IOException("Could not sync the directory entry.");
        }
    }

    [GeneratedRegex(@"\A(?:[A-F0-9]{24}(?:\.[A-F0-9]{8}\.backup|\.partial)?|[A-F0-9]{8}\.history)\z")]
    private static partial Regex WalName();

    [LibraryImport("libc", EntryPoint = "link", SetLastError = true, StringMarshalling = StringMarshalling.Utf8)]
    private static partial int Link(string source, string destination);

    [LibraryImport("libc", EntryPoint = "open", SetLastError = true, StringMarshalling = StringMarshalling.Utf8)]
    private static partial int OpenDirectory(string path, int flags);

    [LibraryImport("libc", EntryPoint = "fsync", SetLastError = true)]
    private static partial int Fsync(SafeFileHandle handle);
}
