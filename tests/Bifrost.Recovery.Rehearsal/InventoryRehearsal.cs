// Copyright (c) Levelup Software. All rights reserved.
// Licensed under the Business Source License 1.1. See LICENSE in the repository root.
using System.Globalization;
using System.Security.Cryptography;
using System.Text;
using System.Text.Json;
using System.Text.Json.Nodes;
using static Bifrost.Recovery.Rehearsal.Program;

namespace Bifrost.Recovery.Rehearsal;

internal static class InventoryRehearsal
{
    internal static async Task VerifyAsync()
    {
        var root = Directory.CreateDirectory("/tmp/inventory-rehearsal").FullName;
        Directory.SetCurrentDirectory(root);
        Directory.CreateDirectory("wal");
        Directory.CreateDirectory("backups");
        try
        {
            Initialize("catalog", 5563);
            Initialize("protected_fixture", 5561, $"""
                archive_mode = on
                archive_command = '/opt/bifrost/bifrost-recovery publish {root}/wal "%f" "%p"'

                """);
            var system = Query(5561, "SELECT system_identifier FROM pg_control_system()");
            var service = Path.Combine(root, "services.conf");
            File.WriteAllText(service, "[protected]\nhost=/tmp\nport=5561\nuser=postgres\ndbname=postgres\n");
            Environment.SetEnvironmentVariable("PGSERVICEFILE", service);
            var receipt = JsonNode.Parse(Run("/opt/bifrost/bifrost-recovery", "backup", "--store", "backups", "--backup-id", "inventory",
                "--service", "protected", "--system-identifier", system))!;
            var manifest = receipt["manifestSha256"]!.GetValue<string>();
            var identity = JsonSerializer.SerializeToUtf8Bytes(new { SystemIdentifier = system, Scope = "tenant", Kind = 6, Location = "fixture_location", Version = "object_version_1" });
            var registered = DateTimeOffset.Parse(Query(5563, "SELECT now()"), CultureInfo.InvariantCulture);
            string Seed(string name)
            {
                using var input = typeof(InventoryRehearsal).Assembly.GetManifestResourceStream(name + ".sql")!;
                using var reader = new StreamReader(input);
                return reader.ReadToEnd().Replace("@RECEIPT@", Convert.ToHexStringLower(SHA256.HashData(identity)), StringComparison.Ordinal)
                    .Replace("@REGISTERED@", registered.ToString("O", CultureInfo.InvariantCulture), StringComparison.Ordinal)
                    .Replace("@RETAIN@", registered.AddMinutes(30).ToString("O", CultureInfo.InvariantCulture), StringComparison.Ordinal);
            }

            const string catalogConnection = "BIFROST_SCHEMA_CONNECTION=Host=/tmp;Port=5563;Database=postgres;Username=postgres";
            string workloadIdentity = $"BIFROST_SCHEMA_WORKLOAD_SYSTEM={system}";
            const string schemaTool = "/opt/bifrost/bifrost-schema";
            using var plan = JsonDocument.Parse(Run("env", catalogConnection, workloadIdentity, schemaTool, "plan", "catalog"));
            var targetMigration = plan.RootElement.GetProperty("Plan").GetProperty("Target").GetString()
                ?? throw new InvalidOperationException("The installed catalog has no migration target.");
            Run("env", catalogConnection, workloadIdentity, schemaTool, "apply", "catalog", targetMigration);
            Query(5563, Seed("catalog"));
            Query(5561, Seed("primary"));
            var target = Query(5561, "SELECT pg_create_restore_point('inventory_fixture_point')");
            var segment = Query(5561, "SELECT pg_walfile_name('" + target + "'::pg_lsn)");
            var observed = DateTimeOffset.UtcNow;
            Query(5561, "SELECT pg_switch_wal()");
            await WaitAsync(() => File.Exists(Path.Combine("wal", segment)));
            Run("cp", "-a", "backups/inventory/base", "isolated_fixture");
            File.AppendAllText("isolated_fixture/postgresql.conf", $"""
                cluster_name = 'isolated_fixture'
                port = 5562
                archive_mode = off
                default_transaction_read_only = on
                restore_command = '/opt/bifrost/bifrost-recovery restore {root}/wal "%f" "%p"'
                recovery_target_name = 'inventory_fixture_point'
                recovery_target_timeline = '1'
                recovery_target_action = 'pause'

                """);
            File.WriteAllText("isolated_fixture/recovery.signal", string.Empty);
            Run("pg_ctl", "-D", "isolated_fixture", "-l", "isolated_fixture.log", "-w", "start");
            await WaitAsync(() => Query(5562, "SELECT pg_is_wal_replay_paused()") == "t");
            Require(Query(5562, "SELECT pg_last_wal_replay_lsn()") == target, "Inventory restore reached wrong LSN.");
            foreach (var (role, port) in new[] { ("PROTECTED", 5561), ("ISOLATED", 5562), ("CATALOG", 5563) })
            {
                Environment.SetEnvironmentVariable("BIFROST_INVENTORY_" + role, $"Host=/tmp;Port={port};Database=postgres;Username=postgres");
            }

            Environment.SetEnvironmentVariable("BIFROST_INVENTORY_RECOVERY_TARGET", $"{system}|1|{target}|{manifest}|{observed:O}");
            var log = Run("/opt/dotnet/dotnet", "/opt/inventory/Recovery.InventoryProbe.dll", "--treenode-filter", "/*/*/RecoveryInventoryAssemblyTests/*",
                "--results-directory", Path.Combine(root, "results"));
            Require(log.Contains("succeeded: 1", StringComparison.Ordinal), "Inventory assembly test did not execute.");
            Console.WriteLine($"Verified installed-hook physical inventory at {target} against independent PostgreSQL catalog and protected primary.");
        }
        finally
        {
            foreach (var node in new[] { "isolated_fixture", "protected_fixture", "catalog" })
            {
                if (!File.Exists(Path.Combine(node, "postmaster.pid")))
                {
                    continue;
                }

                Run("pg_ctl", "-D", node, "-m", "immediate", "-w", "stop");
            }

            Directory.SetCurrentDirectory("/tmp");
        }
    }

    private static string Query(int port, string sql) =>
        Run("psql", "-h", "/tmp", "-p", port.ToString(CultureInfo.InvariantCulture), "-d", "postgres", "-AXqt", "-v", "ON_ERROR_STOP=1", "-c", sql);

    private static void Initialize(string node, int port, string configuration = "")
    {
        Run("initdb", "-D", node, "-A", "trust", "--no-locale");
        File.AppendAllText(Path.Combine(node, "postgresql.conf"), $"\nlisten_addresses=''\ncluster_name='{node}'\nport={port}\nunix_socket_directories='/tmp'\n" + configuration);
        Run("pg_ctl", "-D", node, "-l", node + ".log", "-w", "start");
    }
}
