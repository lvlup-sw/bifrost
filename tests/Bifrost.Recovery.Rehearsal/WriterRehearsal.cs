// Copyright (c) Levelup Software. All rights reserved.
// Licensed under the Business Source License 1.1. See LICENSE in the repository root.
using System.Text.Json.Nodes;
using static Bifrost.Recovery.Rehearsal.Program;

namespace Bifrost.Recovery.Rehearsal;

internal static class WriterRehearsal
{
    private const string Work = "/tmp/writer-rehearsal";
    private const string Profile = Work + "/profile.json";
    private const string State = Work + "/state.json";
    private const string Services = Work + "/services";
    private const string Hook = "/opt/bifrost/bifrost-recovery";

    internal static async Task VerifyAsync()
    {
        Directory.CreateDirectory(Work);
        Directory.SetCurrentDirectory(Work);
        Environment.SetEnvironmentVariable("PGSERVICEFILE", Services);
        Run("initdb", "-D", "writer", "-A", "trust", "--no-locale");
        Configure("writer", 5541, null, null);
        StartNode("writer");
        try
        {
            await CreateReplicaAsync("standby", 5542, 5541, "repair");
            Query(5541, "ALTER SYSTEM SET synchronous_standby_names = 'FIRST 1 (standby)'");
            Query(5541, "SELECT pg_reload_conf()");
            await SynchronousAsync(5541, "standby");
            Query(5541, "CREATE TABLE receipts(id text PRIMARY KEY)");
            Query(5541, "INSERT INTO receipts VALUES ('one'), ('two'), ('three')");
            var lsn = Query(5541, "SELECT flush_lsn FROM pg_stat_replication WHERE application_name='standby'");
            var system = Query(5541, "SELECT system_identifier FROM pg_control_system()");
            var profile = JsonNode.Parse(File.ReadAllText("/tmp/profile.json"))!.AsObject();
            profile["system_identifier"] = system;
            profile["controller"] = new JsonArray("/opt/dotnet/dotnet", "/opt/rehearsal/Bifrost.Recovery.Rehearsal.dll", "writer-controller");
            File.WriteAllText(Profile, profile.ToJsonString());
            File.WriteAllText(State, """{"epoch":0,"route":"writer","sole_writer":"writer","former_fenced":false,"old_sessions_revoked":false}""");
            WriteServices(5541);
            var negative = profile.DeepClone().AsObject();
            negative["nodes"]![1]!["failure_domain"] = "a";
            File.WriteAllText("invalid-profile.json", negative.ToJsonString());
            Require(Fail(Hook, "check", "--profile", "invalid-profile.json", "--writer", "writer", "--standby", "standby", "--epoch", "0") == 1,
                "Accepted a nominal standby in the writer's failure domain.");
            negative["nodes"]![0]!["service"] = "route";
            File.WriteAllText("invalid-profile.json", negative.ToJsonString());
            Require(Fail(Hook, "check", "--profile", "invalid-profile.json", "--writer", "writer", "--standby", "standby", "--epoch", "0") == 1,
                "Accepted a node address identical to the writer route.");
            Run(Hook, "check", "--profile", Profile, "--writer", "writer", "--standby", "standby", "--epoch", "0", "--required-lsn", lsn);

            StopNode("standby", "immediate");
            using var pending = Start("psql", "-XqAtw", "-h", "/tmp", "-p", "5541", "-d", "postgres", "-c",
                "INSERT INTO receipts VALUES ('uncertain') ON CONFLICT DO NOTHING");
            await WaitAsync(() => Query(5541, "SELECT count(*) FROM pg_stat_activity WHERE wait_event='SyncRep'") == "1");
            Require(!pending.HasExited, "Client acknowledged after synchronous peer loss.");
            StopNode("writer", "immediate");
            await pending.WaitForExitAsync();
            Require(pending.ExitCode != 0, "Interrupted producer acknowledged.");
            string[] handover = ["handover", "--profile", Profile, "--former", "writer", "--writer", "standby", "--repair", "repair",
                "--epoch", "0", "--operation", "local_handover", "--required-timeline", "1", "--required-lsn", lsn];
            Require(Fail(Hook, handover) == 1, "Unproved fence allowed promotion.");
            var closed = JsonNode.Parse(File.ReadAllText(State))!.AsObject();
            Require(closed["route"] == null && closed["epoch"]!.GetValue<int>() == 0, "Fence refusal reopened ingress.");
            File.WriteAllText("allow-fence", "authorized disposable fixture");
            var result = JsonNode.Parse(Run(Hook, handover))!.AsObject();
            Require(result["epoch"]!.GetValue<int>() == 1 && result["timeline"]!.GetValue<int>() > 1, "Fenced handover failed.");
            Require(Query(5542, "SELECT string_agg(id, ',' ORDER BY id) FROM receipts WHERE id IN ('one','two','three')") == "one,three,two",
                "Promoted primary lost acknowledged writes.");
            Query(5542, "INSERT INTO receipts VALUES ('uncertain') ON CONFLICT DO NOTHING");
            Require(Query(5542, "SELECT count(*) FROM receipts WHERE id='uncertain'") == "1", "Replay created duplicate effects.");
            Run(Hook, "check", "--profile", Profile, "--writer", "standby", "--standby", "repair", "--epoch", "1", "--required-lsn", lsn);
            Console.WriteLine("Recovered three acknowledged rows, fenced the old writer and reconnected after synchronous peer repair.");
        }
        finally
        {
            foreach (var node in new[] { "repair", "standby", "writer" })
            {
                if (!File.Exists(Path.Combine(node, "postmaster.pid")))
                {
                    continue;
                }

                StopNode(node, "immediate");
            }

            Directory.SetCurrentDirectory("/tmp");
        }
    }

    internal static async Task ControllerAsync(string verb)
    {
        Directory.SetCurrentDirectory(Work);
        var request = JsonNode.Parse(await Console.In.ReadToEndAsync())!.AsObject();
        var state = JsonNode.Parse(await File.ReadAllTextAsync(State))!.AsObject();
        if (request["expected_epoch"] is { } expected)
        {
            Require(expected.GetValue<long>() == state["epoch"]!.GetValue<long>(), "Stale writer epoch.");
        }

        switch (verb)
        {
            case "close":
                WriteServices(5599);
                state["route"] = null;
                state["old_sessions_revoked"] = !File.Exists("writer/postmaster.pid");
                break;
            case "fence" when File.Exists("allow-fence"):
                Require(!File.Exists("writer/postmaster.pid") && state["route"] == null, "Former writer is reachable.");
                Directory.Move("writer", "fenced-data");
                Require(Fail("pg_isready", "-h", "/tmp", "-p", "5541") != 0, "Fenced writer accepted connections.");
                StartNode("standby");
                await WaitAsync(() => Query(5542, "SELECT pg_last_wal_replay_lsn() >= '" + request["required_lsn"]!.GetValue<string>() + "'::pg_lsn") == "t");
                state["epoch"] = 1;
                state["former_fenced"] = true;
                state["sole_writer"] = null;
                break;
            case "promote":
                Require(state["former_fenced"]!.GetValue<bool>() && state["route"] == null, "Promotion before fence.");
                Require(Query(5542, "SELECT pg_promote(true, 20)") == "t", "Promotion failed.");
                state["sole_writer"] = "standby";
                break;
            case "repair":
                using (var pending = Start("psql", "-XqAtw", "-h", "/tmp", "-p", "5542", "-d", "postgres", "-c", "INSERT INTO receipts VALUES ('repair-probe')"))
                {
                    await HandleWaitAsync(pending);
                }

                break;
            case "open":
                Require(state["former_fenced"]!.GetValue<bool>(), "Route opened before fence.");
                WriteServices(5542);
                state["route"] = "standby";
                break;
            case "observe" or "observe-handover" or "fence":
                break;
            default:
                throw new InvalidOperationException("Unknown fixture controller operation.");
        }

        await File.WriteAllTextAsync(State, state.ToJsonString());
        state["installation"] = request["installation"]!.DeepClone();
        if (request["operation"] != null)
        {
            state["operation"] = request["operation"]!.DeepClone();
        }

        state["evidence"] = "disposable-postgres/" + verb;
        Console.WriteLine(state.ToJsonString());

        static async ValueTask HandleWaitAsync(System.Diagnostics.Process pending)
        {
            await WaitAsync(() => Query(5542, "SELECT count(*) FROM pg_stat_activity WHERE wait_event='SyncRep'") == "1");
            Require(!pending.HasExited, "Promoted writer acknowledged before repair.");
            await CreateReplicaAsync("repair", 5543, 5542, null);
            await SynchronousAsync(5542, "repair");
            await pending.WaitForExitAsync();
            Require(pending.ExitCode == 0, "Pending write failed after repair.");
        }
    }

    private static void Configure(string node, int port, int? sourcePort, string? peer)
    {
        var config = $"""
            port = {port}
            unix_socket_directories = '/tmp'
            listen_addresses = '127.0.0.1'
            cluster_name = '{node}'

            """;
        if (sourcePort != null)
        {
            config += $"primary_conninfo = 'host=127.0.0.1 port={sourcePort} user=postgres application_name={node}'\n";
            File.WriteAllText(Path.Combine(node, "standby.signal"), string.Empty);
        }

        config += peer != null ? $"synchronous_standby_names = 'FIRST 1 ({peer})'\n" : "synchronous_standby_names = ''\n";
        File.AppendAllText(Path.Combine(node, "postgresql.auto.conf"), config);
    }

    private static async Task CreateReplicaAsync(string node, int port, int sourcePort, string? peer)
    {
        Run("pg_basebackup", "-h", "/tmp", "-p", sourcePort.ToString(System.Globalization.CultureInfo.InvariantCulture), "-D", node, "-c", "fast", "-X", "stream");
        Configure(node, port, sourcePort, peer);
        StartNode(node);
        await WaitAsync(() => Query(port, "SELECT pg_is_in_recovery() AND EXISTS (SELECT FROM pg_stat_wal_receiver WHERE status='streaming')") == "t");
    }

    private static void WriteServices(int routedPort)
    {
        var entries = new (string Name, int Port)[] { ("primary", 5541), ("secondary", 5542), ("repair", 5543), ("route", routedPort) };
        File.WriteAllText(Services, string.Concat(entries.Select(e => $"[{e.Name}]\nhost=/tmp\nport={e.Port}\nuser=postgres\ndbname=postgres\n")));
    }

    private static void StartNode(string node) => Run("pg_ctl", "-D", node, "-l", node + ".log", "-t", "20", "-w", "start");

    private static void StopNode(string node, string mode) => Run("pg_ctl", "-D", node, "-m", mode, "-t", "20", "-w", "stop");

    private static string Query(int port, string sql) => Run("psql", "-XqAtw", "-h", "/tmp", "-p", port.ToString(System.Globalization.CultureInfo.InvariantCulture), "-d", "postgres", "-v", "ON_ERROR_STOP=1", "-c", sql);

    private static Task SynchronousAsync(int port, string node) =>
        WaitAsync(() => Query(port, $"SELECT count(*) FROM pg_stat_replication WHERE application_name='{node}' AND state='streaming' AND sync_state='sync'") == "1");
}
