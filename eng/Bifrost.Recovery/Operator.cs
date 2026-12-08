// Copyright (c) Levelup Software. All rights reserved.
// Licensed under the Business Source License 1.1. See LICENSE in the repository root.
using System.ComponentModel;
using System.Diagnostics;
using System.Globalization;
using System.Runtime.InteropServices;
using System.Security.Cryptography;
using System.Text.Json;
using System.Text.Json.Nodes;
using System.Text.RegularExpressions;
using Microsoft.Win32.SafeHandles;

namespace Bifrost.Recovery;

internal static partial class Operator
{
    internal static async Task<int> RunAsync(string[] args)
    {
        try
        {
            if (!OperatingSystem.IsLinux())
            {
                throw new IOException("Recovery commands require Linux.");
            }

            var options = new Dictionary<string, string>(StringComparer.Ordinal);
            for (var i = 1; i < args.Length; i += 2)
            {
                if (!args[i].StartsWith("--", StringComparison.Ordinal) || i + 1 == args.Length || !options.TryAdd(args[i][2..], args[i + 1]))
                {
                    throw new InvalidDataException("Invalid or duplicate option.");
                }
            }

            JsonObject result;
            switch (args[0])
            {
                case "backup":
                    Fields(options.Keys, ["store", "backup-id", "service", "system-identifier"]);
                    result = await BackupAsync(options["store"], options["backup-id"], options["service"], options["system-identifier"]);
                    break;
                case "verify-backup":
                    Fields(options.Keys, ["base", "backup-id", "system-identifier", "manifest-sha256"]);
                    result = await VerifyBackupAsync(options["base"], options["backup-id"], options["system-identifier"], options["manifest-sha256"]);
                    break;
                case "check" or "handover" or "reconnect":
                    result = await WriterControl.ExecuteAsync(args[0], options);
                    break;
                case "verify-artifacts":
                    Fields(options.Keys, ["inventory", "objects", "keys"]);
                    var inventory = JsonNode.Parse(await File.ReadAllTextAsync(options["inventory"]), documentOptions: new JsonDocumentOptions { AllowDuplicateProperties = false });
                    result = Artifacts.Verify(inventory?.AsArray() ?? throw new InvalidDataException("Missing inventory."), options["objects"], options["keys"]);
                    break;
                case "restore-point":
                    result = await RestorePoint.VerifyAsync(options);
                    break;
                case "health":
                    Fields(options.Keys, ["profile", "timeline", "max-point-age-seconds", "min-retention-remaining-seconds"]);
                    result = await HealthAsync(options);
                    break;
                default:
                    throw new InvalidDataException("Unknown operator command.");
            }

            Console.WriteLine(result.ToJsonString(new JsonSerializerOptions { WriteIndented = true }));
            return result["integrity_passed"]?.GetValue<bool>() == false ? 1 : 0;
        }
        catch (Exception error) when (error is IOException or InvalidDataException or InvalidOperationException or UnauthorizedAccessException or ArgumentException
            or KeyNotFoundException or JsonException or Win32Exception or FormatException or OverflowException or OperationCanceledException)
        {
            await Console.Error.WriteLineAsync(error.Message);
            return 1;
        }
    }

    internal static void Fields(IEnumerable<string> actual, string[] expected) =>
        Require(actual.ToHashSet(StringComparer.Ordinal).SetEquals(expected), "Unexpected or missing fields.");

    internal static void Require(bool condition, string message)
    {
        if (!condition)
        {
            throw new InvalidDataException(message);
        }
    }

    internal static string Text(JsonObject obj, string key) => obj[key]?.GetValue<string>() ?? throw new InvalidDataException($"Missing {key}.");

    internal static ulong Lsn(string text)
    {
        Require(LsnPattern().IsMatch(text), "Invalid WAL LSN.");
        var parts = text.Split('/');
        return ((ulong)uint.Parse(parts[0], NumberStyles.HexNumber, CultureInfo.InvariantCulture) << 32) +
               uint.Parse(parts[1], NumberStyles.HexNumber, CultureInfo.InvariantCulture);
    }

    internal static JsonObject Parse(string json) => JsonNode.Parse(json, documentOptions: new JsonDocumentOptions { AllowDuplicateProperties = false })?.AsObject()
        ?? throw new InvalidDataException("Expected JSON object.");

    internal static async Task<string> ExecuteAsync(string program, IEnumerable<string> args, int seconds, string? input = null)
    {
        var start = new ProcessStartInfo(program) { RedirectStandardOutput = true, RedirectStandardError = true, RedirectStandardInput = true };
        foreach (var arg in args)
        {
            start.ArgumentList.Add(arg);
        }

        start.Environment["LC_ALL"] = "C";
        using var child = Process.Start(start) ?? throw new IOException("Could not start recovery command.");
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(seconds));
        var output = child.StandardOutput.ReadToEndAsync(timeout.Token);
        var error = child.StandardError.ReadToEndAsync(timeout.Token);
        try
        {
            if (input != null)
            {
                await child.StandardInput.WriteAsync(input.AsMemory(), timeout.Token);
            }

            child.StandardInput.Close();
            await child.WaitForExitAsync(timeout.Token);
            await Task.WhenAll(output, error);
            Require(child.ExitCode == 0, $"{Path.GetFileName(program)} failed, exit {child.ExitCode}.");
            return await output;
        }
        finally
        {
            if (!child.HasExited)
            {
                child.Kill(entireProcessTree: true);
                await child.WaitForExitAsync();
            }
        }
    }

    internal static async Task<JsonObject> ObserveAsync(JsonObject profile, string verb, JsonObject request)
    {
        var controller = profile["controller"]!.AsArray().Select(n => n!.GetValue<string>()).ToArray();
        return Parse(await ExecuteAsync(controller[0], controller.Skip(1).Append(verb), 45, request.ToJsonString()));
    }

    internal static JsonObject Profile(string path)
    {
        var profile = Parse(File.ReadAllText(path));
        Fields(profile.Select(p => p.Key), ["installation", "system_identifier", "writer_service", "nodes", "controller"]);
        Require(Identity().IsMatch(Text(profile, "installation")) && Identity().IsMatch(Text(profile, "writer_service")), "Invalid installation or writer service.");
        CheckSystem(Text(profile, "system_identifier"));
        var controller = profile["controller"]!.AsArray();
        Require(controller.Count > 0 && controller.All(v => !string.IsNullOrEmpty(v?.GetValue<string>())) && Path.IsPathFullyQualified(controller[0]!.GetValue<string>()),
            "Expected absolute controller executable.");
        var nodes = profile["nodes"]!.AsArray();
        Require(nodes.Count >= 3, "Expected writer, successor and repair standby.");
        var ids = new HashSet<string>(StringComparer.Ordinal);
        var services = new HashSet<string>(StringComparer.Ordinal) { Text(profile, "writer_service") };
        foreach (var value in nodes)
        {
            var node = value!.AsObject();
            Fields(node.Select(p => p.Key), ["id", "failure_domain", "service"]);
            Require(node.All(n => n.Value != null && Identity().IsMatch(n.Value.GetValue<string>())), "Invalid node identity.");
            Require(ids.Add(Text(node, "id")) && services.Add(Text(node, "service")), "Node and service names must be unique.");
        }

        return profile;
    }

    private static async Task<JsonObject> HealthAsync(Dictionary<string, string> options)
    {
        var profile = Profile(options["profile"]);
        var timeline = uint.Parse(options["timeline"], CultureInfo.InvariantCulture);
        var maxAge = int.Parse(options["max-point-age-seconds"], CultureInfo.InvariantCulture);
        var minRemaining = int.Parse(options["min-retention-remaining-seconds"], CultureInfo.InvariantCulture);
        Require(timeline > 0 && maxAge > 0 && minRemaining > 0, "Expected positive timeline, age and retention.");
        var request = new JsonObject
        {
            ["installation"] = Text(profile, "installation"), ["system_identifier"] = Text(profile, "system_identifier"), ["timeline"] = timeline,
        };
        var witness = await ObserveAsync(profile, "observe-catalog", request);
        Require(request.All(kv => JsonNode.DeepEquals(kv.Value, witness[kv.Key])) && witness["independent"]?.GetValue<bool>() == true
            && witness["archive_continuous"]?.GetValue<bool>() == true && witness["inventory_verified"]?.GetValue<bool>() == true
            && Identity().IsMatch(Text(witness, "backup_id")), "Catalog returned no matching verified recovery point.");
        var utc = DateTimeOffset.UtcNow;
        var age = (utc - Utc(Text(witness, "recorded_at"))).TotalSeconds;
        var remaining = (Utc(Text(witness, "retained_through")) - utc).TotalSeconds;
        Require(age >= 0 && age <= maxAge && remaining >= minRemaining, "Recovery point is outside freshness or retention limits.");
        _ = Lsn(Text(witness, "lsn"));
        return new JsonObject
        {
            ["backup_id"] = Text(witness, "backup_id"), ["timeline"] = timeline, ["lsn"] = Text(witness, "lsn"),
            ["point_age_seconds"] = Math.Round(age, 3), ["retention_remaining_seconds"] = Math.Round(remaining, 3),
        };
    }

    private static DateTimeOffset Utc(string value)
    {
        Require(UtcSuffix().IsMatch(value) && DateTimeOffset.TryParse(value, CultureInfo.InvariantCulture, DateTimeStyles.None, out _), "Expected UTC evidence timestamp.");
        return DateTimeOffset.Parse(value, CultureInfo.InvariantCulture);
    }

    private static void CheckSystem(string value) =>
        Require(SystemId().IsMatch(value) && ulong.TryParse(value, NumberStyles.None, CultureInfo.InvariantCulture, out _), "Invalid cluster system identifier.");

    private static async Task<JsonObject> BackupAsync(string store, string id, string service, string system)
    {
        Require(Identity().IsMatch(id) && Identity().IsMatch(service), "Invalid backup or service identity.");
        CheckSystem(system);
        var directory = Path.Combine(store, id);
        Require(Mkdir(directory, 0x1c0) == 0, "Could not reserve an unused backup directory.");
        var path = Path.Combine(directory, "base");
        await ExecuteAsync("pg_basebackup", ["--no-password", "--format=plain", "--wal-method=stream", "--manifest-checksums=SHA256", "--dbname", "service=" + service, "--pgdata", path], 3600);
        var receipt = await InspectBackupAsync(path, id, system);
        receipt["verifiedAt"] = DateTimeOffset.UtcNow.ToString("O", CultureInfo.InvariantCulture);
        WriteReceipt(directory, receipt);
        Sync(directory);
        Sync(store);
        return receipt;
    }

    private static void WriteReceipt(string directory, JsonObject receipt)
    {
        var staged = Path.Combine(directory, ".verified.tmp");
        using (var output = new FileStream(staged, FileMode.CreateNew, FileAccess.Write))
        {
            JsonSerializer.Serialize(output, receipt);
            output.WriteByte((byte)'\n');
            output.Flush(flushToDisk: true);
        }

        File.Move(staged, Path.Combine(directory, "verified.json"));
    }

    internal static async Task<JsonObject> VerifyBackupAsync(string path, string id, string system, string digest)
    {
        Require(Identity().IsMatch(id) && Sha().IsMatch(digest), "Invalid backup ID or digest.");
        CheckSystem(system);
        var directory = new DirectoryInfo(path);
        Require(directory.Name == "base" && directory.Parent?.Name == id, "Backup path differs from receipt.");
        var receipt = await InspectBackupAsync(path, id, system);
        Require(Text(receipt, "manifestSha256") == digest, "Retained backup manifest digest differs.");
        return receipt;
    }

    private static async Task<JsonObject> InspectBackupAsync(string path, string id, string system)
    {
        await ExecuteAsync("pg_verifybackup", [path], 900);
        var control = await ExecuteAsync("pg_controldata", [path], 45);
        Require(ClusterId().Match(control).Groups[1].Value == system, "Backup system identifier differs.");
        var raw = await File.ReadAllBytesAsync(Path.Combine(path, "backup_manifest"));
        var manifest = Parse(System.Text.Encoding.UTF8.GetString(raw));
        var ranges = manifest["WAL-Ranges"]!.AsArray();
        Require(ranges.Count > 0, "Backup lacks WAL ranges.");
        foreach (var span in ranges.Select(r => r!.AsObject()))
        {
            Require(span["Timeline"]!.GetValue<uint>() > 0 && Lsn(Text(span, "Start-LSN")) < Lsn(Text(span, "End-LSN")), "Invalid WAL range.");
        }

        return new JsonObject { ["backupId"] = id, ["systemIdentifier"] = system, ["manifestSha256"] = Convert.ToHexStringLower(SHA256.HashData(raw)), ["walRanges"] = ranges.DeepClone() };
    }

    private static void Sync(string directory)
    {
        using var fd = new SafeFileHandle(Open(directory, 0x10000), ownsHandle: true);
        Require(!fd.IsInvalid && Fsync(fd) == 0, "Could not sync the backup directory.");
    }

    [LibraryImport("libc", EntryPoint = "mkdir", SetLastError = true, StringMarshalling = StringMarshalling.Utf8)]
    private static partial int Mkdir(string path, uint mode);

    [LibraryImport("libc", EntryPoint = "open", SetLastError = true, StringMarshalling = StringMarshalling.Utf8)]
    private static partial int Open(string path, int flags);

    [LibraryImport("libc", EntryPoint = "fsync", SetLastError = true)]
    private static partial int Fsync(SafeFileHandle handle);

    [GeneratedRegex(@"\A[a-z][a-z0-9_]{0,62}\z")]
    internal static partial Regex Identity();

    [GeneratedRegex(@"\A[1-9][0-9]{0,19}\z")]
    private static partial Regex SystemId();

    [GeneratedRegex(@"\A([0-9A-F]{1,8})/([0-9A-F]{1,8})\z")]
    private static partial Regex LsnPattern();

    [GeneratedRegex(@"\A[a-f0-9]{64}\z")]
    internal static partial Regex Sha();

    [GeneratedRegex(@"(?:Z|[+]00:00|[+]0000)\z")]
    private static partial Regex UtcSuffix();

    [GeneratedRegex(@"^Database system identifier:\s+([0-9]+)\s*$", RegexOptions.Multiline)]
    private static partial Regex ClusterId();
}
