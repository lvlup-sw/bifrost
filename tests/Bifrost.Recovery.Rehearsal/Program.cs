// Copyright (c) Levelup Software. All rights reserved.
// Licensed under the Apache License, Version 2.0.
using System.Diagnostics;
using System.Text.Json.Nodes;

namespace Bifrost.Recovery.Rehearsal;

internal static class Program
{
    private const string Hook = "/opt/bifrost/bifrost-recovery";
    private const string Archive = "/tmp/bifrost-wal";

    private static async Task Main(string[] args)
    {
        if (args is ["observe-catalog"])
        {
            var witness = JsonNode.Parse(await File.ReadAllTextAsync("/tmp/witness.json"))!;
            Console.WriteLine(witness.ToJsonString());
            return;
        }

        Directory.SetCurrentDirectory("/tmp");
        Directory.CreateDirectory(Archive);
        Require(Run("id", "-un") == "postgres", "Run inside a disposable PostgreSQL container as postgres.");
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
        try
        {
            Sql("CREATE TABLE markers (value text)");
            Environment.SetEnvironmentVariable("PGSERVICEFILE", "/tmp/service.conf");
            File.WriteAllText("/tmp/service.conf", "[workload]\nhost=/tmp\nuser=postgres\ndbname=postgres\n");
            Directory.CreateDirectory("backups");
            var system = Sql("SELECT system_identifier FROM pg_control_system()");
            var backup = Run(Hook, "backup", "--store", "backups", "--backup-id", "fixture", "--service", "workload", "--system-identifier", system);
            var receipt = JsonNode.Parse(backup)!.AsObject();
            var digest = receipt["manifestSha256"]!.GetValue<string>();
            Run(Hook, "verify-backup", "--base", "backups/fixture/base", "--backup-id", "fixture", "--system-identifier", system, "--manifest-sha256", digest);
            Require(Fail(Hook, "verify-backup", "--base", "backups/fixture/base", "--backup-id", "fixture", "--system-identifier", system, "--manifest-sha256", new string('0', 64)) == 1, "Wrong manifest digest was accepted.");
            Run("cp", "-a", "backups/fixture/base", "base");
            Sql("INSERT INTO markers VALUES ('committed')");
            Sql("SELECT pg_create_restore_point('before_second_marker')");
            segment = Sql("SELECT pg_walfile_name(pg_current_wal_lsn())");
            Sql("INSERT INTO markers VALUES ('after target')");
            Sql("SELECT pg_switch_wal()");
            await WaitAsync(() => File.Exists(Path.Combine(Archive, segment)));
        }
        finally
        {
            Run("pg_ctl", "-D", "primary", "-m", "fast", "-w", "stop");
        }

        File.AppendAllText("base/postgresql.conf", $"""
            archive_mode = off
            restore_command = '{Hook} restore {Archive} "%f" "%p"'
            recovery_target_name = 'before_second_marker'
            recovery_target_timeline = '1'
            recovery_target_action = 'pause'

            """);
        File.WriteAllText("base/recovery.signal", string.Empty);
        Run("pg_ctl", "-D", "base", "-l", "restore.log", "-w", "start");
        try
        {
            await WaitAsync(() => Sql("SELECT pg_is_wal_replay_paused()") == "t");
            Require(Sql("SELECT value FROM markers ORDER BY value") == "committed", "Restore missed the named recovery point.");
            Require(Sql("SELECT pg_is_in_recovery()") == "t", "Restored server must stay in recovery.");
            Console.WriteLine($"Recovered committed marker on timeline 1 from {segment}.");
        }
        finally
        {
            Run("pg_ctl", "-D", "base", "-m", "fast", "-w", "stop");
        }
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
        const string name = "00000002.history";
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

    private static string Sql(string text) => Run("psql", "-h", "/tmp", "-d", "postgres", "-AXqt", "-v", "ON_ERROR_STOP=1", "-c", text);

    private static Process Start(string executable, params string[] args)
    {
        var info = new ProcessStartInfo(executable) { RedirectStandardOutput = true };
        foreach (var arg in args)
        {
            info.ArgumentList.Add(arg);
        }

        return Process.Start(info) ?? throw new InvalidOperationException($"Could not start {executable}.");
    }

    private static string Run(string executable, params string[] args)
    {
        using var child = Start(executable, args);
        var output = child.StandardOutput.ReadToEnd();
        child.WaitForExit();
        Require(child.ExitCode == 0, $"{executable} exited {child.ExitCode}: {output}");
        return output.Trim();
    }

    private static int Fail(string executable, params string[] args)
    {
        using var child = Start(executable, args);
        child.WaitForExit();
        return child.ExitCode;
    }

    private static async Task WaitAsync(Func<bool> ready)
    {
        var elapsed = Stopwatch.StartNew();
        while (!ready())
        {
            Require(elapsed.Elapsed < TimeSpan.FromSeconds(30), "Timed out waiting for fixture state.");
            await Task.Delay(10);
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
