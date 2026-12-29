// Copyright (c) Levelup Software. All rights reserved.
// Licensed under the Business Source License 1.1. See LICENSE in the repository root.
using System.Runtime.InteropServices;
using System.Security.Cryptography;
using System.Text.Json;
using System.Text.Json.Nodes;
using System.Text.RegularExpressions;
using Microsoft.Win32.SafeHandles;
using static Bifrost.Recovery.Operator;

namespace Bifrost.Recovery;

internal static partial class Artifacts
{
    private const int Maximum = 16 * 1024 * 1024;

    internal static JsonObject Verify(JsonArray inventory, string objects, string keys)
    {
        Require(inventory.Count > 0, "Expected nonempty restored reference inventory.");
        var failures = new JsonArray();
        for (var index = 0; index < inventory.Count; index++)
        {
            try
            {
                HandleAsObject(inventory, objects, keys, index);
            }
            catch (Exception error) when (error is IOException or InvalidDataException or ArgumentException or CryptographicException or InvalidOperationException or FormatException)
            {
                failures.Add(new JsonObject { ["reference"] = index, ["reason"] = error is AuthenticationTagMismatchException ? "Authenticated decryption failed." : error.Message });
            }
        }

        return new JsonObject { ["referenced"] = inventory.Count, ["verified"] = inventory.Count - failures.Count, ["failures"] = failures, ["integrity_passed"] = failures.Count == 0 };

        static void HandleAsObject(JsonArray inventory, string objects, string keys, int index)
        {
            var reference = inventory[index]?.AsObject() ?? throw new InvalidDataException("Missing reference.");
            Fields(reference.Select(r => r.Key), ["object_id", "version", "key_id", "length", "sha256"]);
            var identity = new[] { Text(reference, "object_id"), Text(reference, "version"), Text(reference, "key_id") };
            Require(identity.All(id => Identifier().IsMatch(id)), "Invalid reference identity.");
            var length = reference["length"]?.GetValue<int>() ?? -1;
            Require(length is >= 0 and <= Maximum && Sha().IsMatch(Text(reference, "sha256")), "Invalid digest or length.");
            var associated = JsonSerializer.SerializeToUtf8Bytes(identity);
            var name = Convert.ToHexStringLower(SHA256.HashData(associated));
            var key = RegularBytes(Path.Combine(keys, identity[2]), 32);
            try
            {
                Require(key.Length == 32, "Expected AES-256 key.");
                var encrypted = RegularBytes(Path.Combine(objects, name), Maximum + 28);
                Require(encrypted.Length >= 28 && encrypted.Length - 28 == length, "Encrypted object length differs from reference.");
                using var aes = new AesGcm(key, 16);
                var plain = new byte[length];
                aes.Decrypt(encrypted.AsSpan(0, 12), encrypted.AsSpan(12, length), encrypted.AsSpan(12 + length), plain, associated);
                Require(Convert.ToHexStringLower(SHA256.HashData(plain)) == Text(reference, "sha256"), "Object digest differs from restored reference.");
            }
            finally
            {
                CryptographicOperations.ZeroMemory(key);
            }
        }
    }

    private static byte[] RegularBytes(string path, int maximum)
    {
        const int noFollowNonBlocking = 0x20000 | 0x800;
        using var file = new SafeFileHandle(Open(path, noFollowNonBlocking), ownsHandle: true);
        Require(!file.IsInvalid, $"Required file missing or unreadable in {Path.GetFileName(Path.GetDirectoryName(path))}.");
        const int emptyPath = 0x1000;
        const uint type = 1;
        Require(Statx(file, "", emptyPath, type, out var stat) == 0 && (stat.Mask & type) == type && (stat.Mode & 0xF000) == 0x8000, "Expected regular file.");
        var length = RandomAccess.GetLength(file);
        Require(length >= 0 && length <= maximum, "File exceeds verified bound.");
        var bytes = new byte[(int)length];
        using var stream = new FileStream(file, FileAccess.Read);
        stream.ReadExactly(bytes);
        Require(stream.ReadByte() == -1, "File grew during verification.");
        return bytes;
    }

    [GeneratedRegex(@"\A[a-zA-Z0-9][a-zA-Z0-9._:-]{0,127}\z")]
    private static partial Regex Identifier();

    [LibraryImport("libc", EntryPoint = "open", SetLastError = true, StringMarshalling = StringMarshalling.Utf8)]
    private static partial int Open(string path, int flags);

    [LibraryImport("libc", EntryPoint = "statx", StringMarshalling = StringMarshalling.Utf8)]
    private static partial int Statx(SafeFileHandle file, string path, int flags, uint mask, out Stat data);

    [StructLayout(LayoutKind.Explicit, Size = 256)]
    private struct Stat
    {
        [FieldOffset(0)]
        internal uint Mask;

        [FieldOffset(28)]
        internal ushort Mode;
    }
}
