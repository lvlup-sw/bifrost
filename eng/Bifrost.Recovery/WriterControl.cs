// Copyright (c) Levelup Software. All rights reserved.
// Licensed under the Business Source License 1.1. See LICENSE in the repository root.
using System.Diagnostics;
using System.Globalization;
using System.Text.Json;
using System.Text.Json.Nodes;
using static Bifrost.Recovery.Operator;

namespace Bifrost.Recovery;

internal sealed class WriterControl(JsonObject profile)
{
    private readonly Dictionary<string, JsonObject> nodes = profile["nodes"]!.AsArray().Select(n => n!.AsObject()).ToDictionary(n => Text(n, "id"), StringComparer.Ordinal);

    internal static async Task<JsonObject> ExecuteAsync(string action, Dictionary<string, string> options)
    {
        var control = new WriterControl(Profile(options["profile"]));
        var writer = options["writer"];
        var epoch = long.Parse(options["epoch"], NumberStyles.None, CultureInfo.InvariantCulture);
        if (action == "check")
        {
            Fields(options.Keys.Except(["required-lsn"]), ["profile", "writer", "standby", "epoch"]);
            var standby = options["standby"];
            return new JsonObject
            {
                ["writer"] = writer, ["standby"] = standby, ["standby_flush_lsn"] = await control.ProtectedAsync(writer, standby, options.GetValueOrDefault("required-lsn")),
                ["route_evidence"] = await control.RoutedAsync(writer, epoch),
            };
        }

        Fields(options.Keys, ["profile", "writer", "former", "repair", "operation", "epoch", "required-timeline", "required-lsn"]);
        var former = options["former"];
        var repair = options["repair"];
        var operation = options["operation"];
        var timeline = uint.Parse(options["required-timeline"], NumberStyles.None, CultureInfo.InvariantCulture);
        var required = options["required-lsn"];
        control.Pair(former, writer);
        control.Pair(writer, repair);
        Require(former != repair && timeline > 0 && Identity().IsMatch(operation) && (epoch > 0 || action == "handover"), "Invalid topology or transition identity.");
        _ = Lsn(required);
        var request = new JsonObject
        {
            ["operation"] = operation, ["expected_epoch"] = epoch, ["former"] = former, ["writer"] = writer, ["repair"] = repair,
            ["required_timeline"] = timeline, ["required_lsn"] = required,
        };
        if (action == "handover")
        {
            await control.CloseAsync(request, epoch);
            var fenced = await control.ControlAsync("fence", request);
            epoch = checked(epoch + 1);
            Require(Epoch(fenced) == epoch && Closed(fenced) && Confirmed(fenced, "former_fenced"), "The external fence is unproved.");
            request["expected_epoch"] = epoch;
            var successor = await control.NodeAsync(writer);
            Require(Confirmed(successor, "in_recovery") && Confirmed(successor, "read_only") && successor["timeline"]?.GetValue<uint>() == timeline,
                "Successor is not read-only on the required acknowledgment timeline.");
            var replay = await QueryAsync(Text(control.nodes[writer], "service"), "SELECT json_build_object('replayed', pg_last_wal_replay_lsn());");
            Require(Lsn(Text(replay, "replayed")) >= Lsn(required), "Successor has not replayed the acknowledged WAL.");
            var promoted = await control.ControlAsync("promote", request);
            Require(Epoch(promoted) == epoch && Closed(promoted) && Text(promoted, "sole_writer") == writer && Confirmed(promoted, "former_fenced"),
                "Promotion did not keep the route closed and the former writer fenced.");
        }

        return await control.ReconnectAsync(request, writer, repair, epoch, timeline, required);
    }

    private static bool Confirmed(JsonObject response, string field) => response[field]?.GetValue<bool>() == true;

    private static bool Closed(JsonObject response) => response.ContainsKey("route") && response["route"] is null;

    private static long Epoch(JsonObject response) => response["epoch"]?.GetValue<long>() ?? throw new InvalidDataException("Missing fence epoch.");

    private static async Task<JsonObject> QueryAsync(string service, string sql) =>
        Parse(await Operator.ExecuteAsync("psql", ["-XqAtw", "-v", "ON_ERROR_STOP=1", "-d", "service=" + service, "-c", sql], 12));

    private static bool Writable(JsonObject state) => state["in_recovery"]?.GetValue<bool>() == false && state["read_only"]?.GetValue<bool>() == false
        && Text(state, "synchronous_commit") is "on" or "remote_apply";

    private void Pair(string writer, string standby)
    {
        Require(nodes.ContainsKey(writer) && nodes.ContainsKey(standby) && writer != standby, "Invalid writer/standby pair.");
        Require(Text(nodes[writer], "failure_domain") != Text(nodes[standby], "failure_domain"), "Writer and standby share a failure domain.");
    }

    private async Task<JsonObject> NodeAsync(string node, string? service = null)
    {
        using var stream = typeof(WriterControl).Assembly.GetManifestResourceStream("writer-probe.sql")!;
        using var reader = new StreamReader(stream);
        var state = await QueryAsync(service ?? Text(nodes[node], "service"), await reader.ReadToEndAsync());
        Require(Text(state, "system_identifier") == Text(profile, "system_identifier") && Text(state, "instance") == node, "Probe reached a different cluster or node.");
        return state;
    }

    private async Task<JsonObject> ControlAsync(string verb, JsonObject request)
    {
        var fields = request.DeepClone().AsObject();
        fields["installation"] = Text(profile, "installation");
        var reply = await ObserveAsync(profile, verb, fields);
        Require(Text(reply, "installation") == Text(profile, "installation") && Epoch(reply) >= 0 && Text(reply, "evidence").Length > 0,
            "Controller returned no bound installation, epoch or evidence reference.");
        if (request.ContainsKey("operation"))
        {
            Require(Text(reply, "operation") == Text(request, "operation"), "Controller returned another operation.");
        }

        return reply;
    }

    private async Task CloseAsync(JsonObject request, long epoch)
    {
        var closed = await ControlAsync("close", request);
        Require(Epoch(closed) == epoch && Closed(closed) && Confirmed(closed, "old_sessions_revoked"), "Could not verify route closure and former session revocation.");
    }

    private async Task<string> ProtectedAsync(string writer, string standby, string? required)
    {
        Pair(writer, standby);
        var active = await NodeAsync(writer);
        var passive = await NodeAsync(standby);
        Require(Writable(active) && Confirmed(passive, "in_recovery") && Confirmed(passive, "read_only")
            && passive["receivers"]?.AsArray().Select(r => r?.GetValue<string>()).SequenceEqual(["streaming"]) == true,
            "Selected pair is not a writable protected primary and streaming standby.");
        Require(Confirmed(active, "fsync") && Confirmed(passive, "fsync") && Text(active, "synchronous_standby_names") == $"FIRST 1 ({standby})",
            "Pair does not require fsync and acknowledgment from the designated standby.");
        var peers = active["standbys"]!.AsArray().Select(r => r!.AsObject()).Where(r => Text(r, "id") == standby).ToArray();
        Require(peers.Length == 1 && Text(peers[0], "state") == "streaming" && Text(peers[0], "sync_state") == "sync", "Required synchronous peer is unavailable.");
        var flush = Text(peers[0], "flush_lsn");
        var observed = Lsn(flush);
        Require(required is null || observed >= Lsn(required), "Standby has not flushed the acknowledged WAL.");
        return flush;
    }

    private async Task<string> RoutedAsync(string writer, long epoch)
    {
        var state = await ControlAsync("observe", []);
        Require(Text(state, "route") == writer && Epoch(state) == epoch && Text(state, "sole_writer") == writer, "Controller did not identify one routed writer.");
        Require(Writable(await NodeAsync(writer, Text(profile, "writer_service"))), "Writer route allows unprotected acknowledgment.");
        return Text(state, "evidence");
    }

    private async Task<JsonObject> ReconnectAsync(JsonObject request, string writer, string repair, long epoch, uint timeline, string required)
    {
        var staged = await ControlAsync("observe-handover", request);
        Require(Epoch(staged) == epoch && Text(staged, "sole_writer") == writer && Closed(staged) && Confirmed(staged, "former_fenced"),
            "Reconnect requires a closed route and fenced former writer.");
        var repaired = await ControlAsync("repair", request);
        Require(Epoch(repaired) == epoch && Closed(repaired), "Repair reopened the route.");
        var deadline = Stopwatch.StartNew();
        string flush;
        while (true)
        {
            try
            {
                flush = await ProtectedAsync(writer, repair, required);
                break;
            }
            catch (Exception error) when (deadline.Elapsed < TimeSpan.FromMinutes(1) && error is InvalidDataException or IOException or OperationCanceledException)
            {
                await Task.Delay(500);
            }
        }

        var actual = (await NodeAsync(writer))["timeline"]!.GetValue<uint>();
        Require(actual > timeline, "The promoted writer lacks a new timeline.");
        string evidence;
        try
        {
            var opened = await ControlAsync("open", request);
            Require(Epoch(opened) == epoch && Text(opened, "route") == writer && Confirmed(opened, "former_fenced") && Text(opened, "sole_writer") == writer,
                "Controller did not confirm the protected route at the fenced epoch.");
            evidence = await RoutedAsync(writer, epoch);
        }
        catch
        {
            await CloseAsync(request, epoch);
            throw;
        }

        return new JsonObject
        {
            ["installation"] = Text(profile, "installation"), ["writer"] = writer, ["epoch"] = epoch, ["synchronous_standby"] = repair,
            ["standby_flush_lsn"] = flush, ["route_evidence"] = evidence, ["fence_evidence"] = Text(staged, "evidence"), ["operation"] = Text(request, "operation"),
            ["timeline"] = actual, ["system_identifier"] = Text(profile, "system_identifier"),
        };
    }
}
