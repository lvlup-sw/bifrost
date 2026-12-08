// Copyright (c) Levelup Software. All rights reserved.
// Licensed under the Business Source License 1.1. See LICENSE in the repository root.
using System.Globalization;
using System.Security.Cryptography;
using System.Text;
using System.Text.Json.Nodes;
using System.Text.RegularExpressions;
using static Bifrost.Recovery.Operator;

namespace Bifrost.Recovery;

internal static partial class RestorePoint
{
    internal static async Task<JsonObject> VerifyAsync(Dictionary<string, string> options)
    {
        Fields(options.Keys.Except(["target-name", "timeline-history-sha256"]),
            ["profile", "service", "instance", "base", "backup-id", "backup-manifest-sha256", "timeline", "target-lsn"]);
        var profile = Profile(options["profile"]);
        var service = options["service"];
        var instance = options["instance"];
        var timeline = uint.Parse(options["timeline"], CultureInfo.InvariantCulture);
        var lsn = options["target-lsn"];
        var name = options.GetValueOrDefault("target-name");
        var history = options.GetValueOrDefault("timeline-history-sha256");
        var system = Text(profile, "system_identifier");
        Require(timeline > 0 && Lsn(lsn) > 0 && Identity().IsMatch(service) && Identity().IsMatch(instance) &&
            Text(profile, "writer_service") != service && profile["nodes"]!.AsArray().All(n => Text(n!.AsObject(), "service") != service),
            "Invalid or non-isolated restore target.");
        var target = new JsonObject
        {
            ["installation"] = Text(profile, "installation"), ["restore_instance"] = instance, ["system_identifier"] = system, ["timeline"] = timeline,
            ["target_lsn"] = lsn, ["target_name"] = name, ["backup_id"] = options["backup-id"], ["backup_manifest_sha256"] = options["backup-manifest-sha256"],
            ["timeline_history_sha256"] = history,
        };
        var observation = await ObserveAsync(profile, "observe-restore", target);
        Require(target.All(kv => observation.ContainsKey(kv.Key) && JsonNode.DeepEquals(kv.Value, observation[kv.Key]))
            && observation["writer_route_closed"]?.GetValue<bool>() == true && observation["source_denied"]?.GetValue<bool>() == true
            && observation["independent_read_only_media"]?.GetValue<bool>() == true && Text(observation, "evidence").Length > 0, "Restore isolation lacks independent evidence.");
        var backup = await VerifyBackupAsync(options["base"], options["backup-id"], system, options["backup-manifest-sha256"]);
        using var stream = typeof(RestorePoint).Assembly.GetManifestResourceStream("restore-probe.sql")!;
        using var reader = new StreamReader(stream);
        var sql = await reader.ReadToEndAsync();
        if (timeline > 1)
        {
            sql = sql.Replace("'receivers',", $"'history', encode(pg_read_binary_file('pg_wal/{timeline:X8}.history', 0, 1048577, true), 'hex'), 'receivers',", StringComparison.Ordinal);
        }

        var state = Parse(await ExecuteAsync("psql", ["-XqAtw", "-v", "ON_ERROR_STOP=1", "-d", "service=" + service, "-c", sql], 12));
        ValidateState(state, system, instance, timeline, lsn, name);
        Lineage(timeline, Lsn(lsn), state["history"]?.GetValue<string>(), history, backup["walRanges"]!.AsArray());
        target["base_verified"] = true;
        target["paused_read_only"] = true;
        target["isolation_evidence"] = Text(observation, "evidence");
        return target;
    }

    internal static void ValidateState(JsonObject state, string system, string instance, uint timeline, string lsn, string? name)
    {
        Require(Text(state, "system_identifier") == system && Text(state, "instance") == instance, "Recovered cluster or node differs.");
        Require(state["in_recovery"]?.GetValue<bool>() == true && state["paused"]?.GetValue<bool>() == true && state["read_only"]?.GetValue<bool>() == true
            && Text(state, "target_action") == "pause", "PostgreSQL is not paused and read-only in recovery.");
        Require(state["primary_disconnected"]?.GetValue<bool>() == true && state["receivers"]?.GetValue<int>() == 0, "Restored node is connected to a primary.");
        Require(Text(state, "target_timeline") == timeline.ToString(CultureInfo.InvariantCulture) && Lsn(Text(state, "replay_lsn")) == Lsn(lsn),
            "Replay did not pause on the required timeline and LSN.");
        Require(name == null ? Text(state, "target_name") == "" && Lsn(Text(state, "target_lsn")) == Lsn(lsn) :
            Text(state, "target_name") == name && Text(state, "target_lsn") == "", "PostgreSQL requested a different target.");
    }

    internal static void Lineage(uint timeline, ulong target, string? hex, string? witness, JsonArray ranges)
    {
        var intervals = new Dictionary<uint, (ulong Start, ulong End)>();
        ulong fork = 0;
        uint previous = 0;
        if (timeline > 1)
        {
            Require(hex != null && hex.Length is > 0 and <= 2097152 && hex.Length % 2 == 0 && hex.All(char.IsAsciiHexDigitLower)
                && witness != null && Sha().IsMatch(witness), "Missing timeline history or certified digest.");
            var bytes = Convert.FromHexString(hex!);
            Require(Convert.ToHexStringLower(SHA256.HashData(bytes)) == witness, "Recovered timeline history differs from the archived witness.");
            foreach (var raw in Encoding.ASCII.GetString(bytes).Split('\n'))
            {
                var text = raw.Trim();
                if (text.Length == 0 || text.StartsWith('#'))
                {
                    continue;
                }

                var columns = Spaces().Split(text, 3);
                Require(columns.Length >= 2 && columns[0].Length is > 0 and <= 10 && columns[0].All(char.IsAsciiDigit), "Invalid timeline history entry.");
                var ancestor = uint.Parse(columns[0], CultureInfo.InvariantCulture);
                var end = Lsn(columns[1].ToUpperInvariant());
                Require(ancestor > previous && ancestor < timeline && end >= fork && end != 0, "Timeline history does not establish ordered ancestry.");
                intervals.Add(ancestor, (fork, end));
                previous = ancestor;
                fork = end;
            }

            Require(intervals.ContainsKey(1), "Ancestry does not reach the original timeline.");
        }
        else
        {
            Require(hex is null && witness is null, "Original timeline cannot have fork history.");
        }

        Require(target > fork, "Replay stopped at or before the timeline fork.");
        intervals.Add(timeline, (fork, target));
        foreach (var entry in ranges.Select(n => n!.AsObject()))
        {
            var start = Lsn(Text(entry, "Start-LSN"));
            var end = Lsn(Text(entry, "End-LSN"));
            Require(intervals.TryGetValue(entry["Timeline"]!.GetValue<uint>(), out var interval) && interval.Start <= start && start < end && end <= interval.End,
                "Backup WAL range is outside the restored timeline ancestry.");
        }
    }

    [GeneratedRegex(@"\s+")]
    private static partial Regex Spaces();
}
