// Copyright (c) Levelup Software. All rights reserved.
// Licensed under the Business Source License 1.1. See LICENSE in the repository root.
using System.Diagnostics;
using System.Security.Cryptography;
using System.Text.Json.Nodes;

namespace Bifrost.Recovery.Rehearsal;

internal static class Program
{
    private const string Hook = "/opt/bifrost/bifrost-recovery";
    private const string Archive = "/tmp/bifrost-wal";

    // Depending on startup timing pg_ctl may observe the recovery process exit directly.
    private static async Task Main(string[] args)
    {
        if (args is ["writer-controller", var verb])
        {
            await WriterRehearsal.ControllerAsync(verb);
            return;
        }

        if (args is ["observe-catalog"])
        {
            var witness = JsonNode.Parse(await File.ReadAllTextAsync("/tmp/witness.json"))!;
            Console.WriteLine(witness.ToJsonString());
            return;
        }

        if (args is ["observe-restore"])
        {
            var observed = JsonNode.Parse(await Console.In.ReadToEndAsync())!.AsObject();
            observed["writer_route_closed"] = !File.Exists("/tmp/primary/postmaster.pid");
            observed["source_denied"] = !File.Exists("/tmp/primary/postmaster.pid");
            observed["independent_read_only_media"] = true;
            observed["evidence"] = "isolated fixture";
            Console.WriteLine(observed.ToJsonString());
            return;
        }

        Directory.SetCurrentDirectory("/tmp");
        Require(Environment.GetEnvironmentVariable("BIFROST_DISPOSABLE_FIXTURE") == "1", "Use scripts/ci/recovery-hook.sh to start a fresh container.");
        Require(!Directory.Exists(Archive) && !Directory.Exists("primary"), "Fixture paths already exist.");
        Directory.CreateDirectory(Archive);
        Require(Run("id", "-un") == "postgres", "Run inside a disposable PostgreSQL container as postgres.");
        RestoreValidation.Verify();
        await TestHookAsync();
        CheckHealth();
        Run("initdb", "-D", "primary", "-A", "trust", "--no-locale");
        File.AppendAllText("primary/postgresql.conf", $"""
            listen_addresses = ''
            unix_socket_directories = '/tmp'
            archive_mode = on
            archive_command = '{Hook} publish {Archive} "%f" "%p"'

            """);
        Run("pg_ctl", "-D", "primary", "-l", "primary.log", "-w", "start");
        string segment;
        string target;
        string digest;
        string childTarget;
        try
        {
            Sql("CREATE TABLE markers (value text)");
            Environment.SetEnvironmentVariable("PGSERVICEFILE", "/tmp/service.conf");
            File.WriteAllText("/tmp/service.conf", "[workload]\nhost=/tmp\nuser=postgres\ndbname=postgres\n");
            Directory.CreateDirectory("backups");
            var system = Sql("SELECT system_identifier FROM pg_control_system()");
            var profile = JsonNode.Parse(File.ReadAllText("/tmp/profile.json"))!.AsObject();
            profile["system_identifier"] = system;
            File.WriteAllText("/tmp/profile.json", profile.ToJsonString());
            File.AppendAllText("/tmp/service.conf", "[isolated]\nhost=/tmp\nuser=postgres\ndbname=postgres\n");
            var backup = Run(Hook, "backup", "--store", "backups", "--backup-id", "fixture", "--service", "workload", "--system-identifier", system);
            var receipt = JsonNode.Parse(backup)!.AsObject();
            digest = receipt["manifestSha256"]!.GetValue<string>();
            Run(Hook, "verify-backup", "--base", "backups/fixture/base", "--backup-id", "fixture", "--system-identifier", system, "--manifest-sha256", digest);
            var baseManifest = "backups/fixture/base/backup_manifest";
            var manifestBytes = File.ReadAllBytes(baseManifest);
            File.WriteAllText(baseManifest, "corrupt");
            Require(Fail(Hook, "verify-backup", "--base", "backups/fixture/base", "--backup-id", "fixture", "--system-identifier", system, "--manifest-sha256", digest) == 1, "Corrupt physical base passed.");
            File.WriteAllBytes(baseManifest, manifestBytes);
            Require(Fail(Hook, "verify-backup", "--base", "backups/fixture/base", "--backup-id", "fixture", "--system-identifier", system, "--manifest-sha256", new string('0', 64)) == 1, "Wrong manifest digest was accepted.");
            Run("cp", "-a", "backups/fixture/base", "base");
            EffectRehearsal.BeforePoint();
            Sql("INSERT INTO markers VALUES ('committed')");
            target = Sql("SELECT pg_create_restore_point('before_second_marker')");
            segment = Sql("SELECT pg_walfile_name(pg_current_wal_lsn())");
            EffectRehearsal.AfterPoint();
            Sql("INSERT INTO markers VALUES ('after target')");
            Sql("SELECT pg_switch_wal()");
            await WaitAsync(() => File.Exists(Path.Combine(Archive, segment)));
        }
        finally
        {
            Run("pg_ctl", "-D", "primary", "-m", "fast", "-w", "stop");
        }

        Directory.Delete("primary", recursive: true);
        var originalSegment = Path.Combine(Archive, segment);
        File.Move(originalSegment, originalSegment + ".withheld");
        Run("cp", "-a", "backups/fixture/base", "missing-wal");
        try
        {
            try
            {
                StartRestore("missing-wal", "1", "before_second_marker");
            }
            catch (InvalidOperationException) when (File.Exists("missing-wal.log"))
            {
            }

            await WaitAsync(() => File.ReadAllText("missing-wal.log").Contains("recovery ended before configured recovery target was reached", StringComparison.Ordinal));
        }
        finally
        {
            File.Move(originalSegment + ".withheld", originalSegment);
        }

        StartRestore("base", "1", "before_second_marker");
        try
        {
            await WaitAsync(() => Sql("SELECT pg_is_wal_replay_paused()") == "t");
            Require(Sql("SELECT value FROM markers ORDER BY value") == "committed", "Restore missed the named recovery point.");
            Require(Sql("SELECT pg_is_in_recovery()") == "t", "Restored server must stay in recovery.");
            Run(Hook, RestoreOptions("1", target, "before_second_marker", digest));
            Require(Fail(Hook, RestoreOptions("2", target, "before_second_marker", digest)) == 1, "Wrong target timeline passed.");
            EffectRehearsal.CheckPaused();
            Console.WriteLine($"Recovered committed marker on timeline 1 from {segment}.");
            Sql("SELECT pg_promote(true, 30)");
            Require(Fail("psql", "-h", "/tmp", "-d", "postgres", "-Xqt", "-v", "ON_ERROR_STOP=1", "-c", "INSERT INTO markers VALUES ('unexpected')") != 0,
                "Promoted recovery instance allowed a default write.");
            EffectRehearsal.ContinueOnce();
            Writable("INSERT INTO markers VALUES ('child')");
            childTarget = Sql("SELECT pg_create_restore_point('on_child')");
            var childSegment = Sql("SELECT pg_walfile_name(pg_current_wal_lsn())");
            Require(childSegment.StartsWith("00000002", StringComparison.Ordinal), "Promotion did not create timeline 2.");
            Sql("SELECT pg_switch_wal()");
            await WaitAsync(() => File.Exists(Path.Combine(Archive, childSegment)) && File.Exists(Path.Combine(Archive, "00000002.history")));
        }
        finally
        {
            Run("pg_ctl", "-D", "base", "-m", "fast", "-w", "stop");
        }

        Run("cp", "-a", "backups/fixture/base", "child");
        StartRestore("child", "2", "on_child");
        try
        {
            await WaitAsync(() => Sql("SELECT pg_is_wal_replay_paused()") == "t");
            Require(Sql("SELECT value FROM markers ORDER BY value") == "child\ncommitted", "Child timeline lost its committed marker.");
            var history = Convert.ToHexStringLower(SHA256.HashData(File.ReadAllBytes(Path.Combine(Archive, "00000002.history"))));
            string[] options = [.. RestoreOptions("2", childTarget, "on_child", digest), "--timeline-history-sha256", history];
            Run(Hook, options);
            options[^1] = new string('0', 64);
            Require(Fail(Hook, options) == 1, "Tampered history witness verified.");
            Console.WriteLine("Recovered child timeline 2 with original base backup and matching history digest.");
        }
        finally
        {
            Run("pg_ctl", "-D", "child", "-m", "fast", "-w", "stop");
        }

        Run("cp", "-a", "backups/fixture/base", "ancestor");
        StartRestore("ancestor", "2", "before_second_marker");
        try
        {
            await WaitAsync(() => Sql("SELECT pg_is_wal_replay_paused()") == "t");
            var history = Convert.ToHexStringLower(SHA256.HashData(File.ReadAllBytes(Path.Combine(Archive, "00000002.history"))));
            Require(Fail(Hook, [.. RestoreOptions("2", target, "before_second_marker", digest), "--timeline-history-sha256", history]) == 1,
                "Child timeline accepted an ancestor stop.");
        }
        finally
        {
            Run("pg_ctl", "-D", "ancestor", "-m", "fast", "-w", "stop");
        }

        await WriterRehearsal.VerifyAsync();
        await InventoryRehearsal.VerifyAsync();
        await ServerRecoveryRehearsal.VerifyAsync();
    }

    private static string[] RestoreOptions(string timeline, string lsn, string point, string digest) =>
        ["restore-point", "--profile", "/tmp/profile.json", "--service", "isolated", "--instance", "restored",
            "--base", "backups/fixture/base", "--backup-id", "fixture", "--backup-manifest-sha256", digest,
            "--timeline", timeline, "--target-lsn", lsn, "--target-name", point];

    private static void StartRestore(string path, string timeline, string point)
    {
        File.AppendAllText(Path.Combine(path, "postgresql.conf"), $"""
            cluster_name = 'restored'
            default_transaction_read_only = on
            restore_command = '{Hook} restore {Archive} "%f" "%p"'
            recovery_target_name = '{point}'
            recovery_target_timeline = '{timeline}'
            recovery_target_action = 'pause'

            """);
        File.WriteAllText(Path.Combine(path, "recovery.signal"), string.Empty);
        Run("pg_ctl", "-D", path, "-l", path + ".log", "-w", "start");
    }

    private static void CheckHealth()
    {
        const string profile = "/tmp/profile.json";
        File.WriteAllText(profile, """
            {"installation":"fixture","system_identifier":"42","writer_service":"route","nodes":[
              {"id":"writer","failure_domain":"a","service":"primary"},
              {"id":"standby","failure_domain":"b","service":"secondary"},
              {"id":"repair","failure_domain":"c","service":"repair"}],
              "controller":["/opt/dotnet/dotnet","/opt/rehearsal/Bifrost.Recovery.Rehearsal.dll"]}
            """);
        var witness = new JsonObject
        {
            ["installation"] = "fixture", ["system_identifier"] = "42", ["timeline"] = 3, ["independent"] = true,
            ["inventory_verified"] = true, ["archive_continuous"] = true, ["backup_id"] = "base",
            ["lsn"] = "0/A", ["recorded_at"] = DateTimeOffset.UtcNow.AddSeconds(-5), ["retained_through"] = DateTimeOffset.UtcNow.AddMinutes(15),
        };
        File.WriteAllText("/tmp/witness.json", witness.ToJsonString());
        string[] options = ["health", "--profile", profile, "--timeline", "3", "--max-point-age-seconds", "90", "--min-retention-remaining-seconds", "300"];
        Require(JsonNode.Parse(Run(Hook, options))!["backup_id"]!.GetValue<string>() == "base", "Catalog backup identity differs.");
        foreach (var (index, wrong) in new[] { (4, "4"), (6, "2"), (8, "1200") })
        {
            var denied = options.ToArray();
            denied[index] = wrong;
            Require(Fail(Hook, denied) == 1, "Invalid timeline, freshness or retention was accepted.");
        }
    }

    private static async Task TestHookAsync()
    {
        const string name = "FFFFFFEE.history";
        File.WriteAllText("history", "1\t0/30000\tqualification\n");
        Run(Hook, "publish", Archive, name, "history");
        Run(Hook, "publish", Archive, name, "history");
        File.WriteAllText("different", "conflicting bytes");
        Require(Fail(Hook, "publish", Archive, name, "different") == 1, "Conflicting bytes must fail.");
        Run(Hook, "restore", Archive, name, "restored-history");
        Require(File.ReadAllText("restored-history") == File.ReadAllText("history"), "Timeline bytes changed.");
        Require(Fail(Hook, "restore", Archive, "00000003.history", "restored-history") == 1, "Missing timeline must fail.");
        Require(File.ReadAllText("restored-history") == File.ReadAllText("history"), "Failed restore damaged destination.");
        const string large = "FFFFFFFF0000000000000001";
        using (var stream = File.Create("large"))
        {
            stream.SetLength(128 * 1024 * 1024);
        }

        using var child = Start(Hook, "publish", Archive, large, "large");
        await WaitAsync(() => Directory.EnumerateFiles(Archive, ".archive-*").Any());
        child.Kill();
        await child.WaitForExitAsync();
        Require(!File.Exists(Path.Combine(Archive, large)), "Interrupted transfer exposed an archive.");
        Run(Hook, "publish", Archive, large, "large");
        Run("cmp", "large", Path.Combine(Archive, large));
    }

    internal static string Writable(string sql) =>
        Run("psql", "-h", "/tmp", "-d", "postgres", "-AXqt", "-v", "ON_ERROR_STOP=1", "-c", "SET default_transaction_read_only=off", "-c", sql);

    internal static string Sql(string text) => Run("psql", "-h", "/tmp", "-d", "postgres", "-AXqt", "-v", "ON_ERROR_STOP=1", "-c", text);

    internal static Process Start(string executable, params string[] args)
    {
        var info = new ProcessStartInfo(executable) { RedirectStandardOutput = true };
        foreach (var arg in args)
        {
            info.ArgumentList.Add(arg);
        }

        return Process.Start(info) ?? throw new InvalidOperationException($"Could not start {executable}.");
    }

    internal static string Run(string executable, params string[] args)
    {
        using var child = Start(executable, args);
        var output = child.StandardOutput.ReadToEnd();
        child.WaitForExit();
        Require(child.ExitCode == 0, $"{executable} exited {child.ExitCode}: {output}");
        return output.Trim();
    }

    internal static int Fail(string executable, params string[] args)
    {
        using var child = Start(executable, args);
        child.WaitForExit();
        return child.ExitCode;
    }

    internal static async Task WaitAsync(Func<bool> ready)
    {
        var elapsed = Stopwatch.StartNew();
        while (!ready())
        {
            Require(elapsed.Elapsed < TimeSpan.FromSeconds(30), "Timed out waiting for fixture state.");
            await Task.Delay(10);
        }
    }

    internal static void Require(bool condition, string message)
    {
        if (!condition)
        {
            throw new InvalidOperationException(message);
        }
    }
}
