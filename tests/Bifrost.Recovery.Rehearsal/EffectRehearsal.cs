// Copyright (c) Levelup Software. All rights reserved.
// Licensed under the Business Source License 1.1. See LICENSE in the repository root.
using System.Security.Cryptography;
using System.Text;
using System.Text.Json;
using System.Text.Json.Nodes;
using static Bifrost.Recovery.Rehearsal.Program;

namespace Bifrost.Recovery.Rehearsal;

internal static class EffectRehearsal
{
    private const string Hook = "/opt/bifrost/bifrost-recovery";

    internal static void BeforePoint()
    {
        Run("initdb", "-D", "external", "-A", "trust", "--no-locale");
        File.AppendAllText("external/postgresql.conf", "\nlisten_addresses=''\nunix_socket_directories='/tmp'\nport=5560\n");
        Run("pg_ctl", "-D", "external", "-l", "external.log", "-w", "start");
        Independent("CREATE TABLE ingress(id text PRIMARY KEY, effect text NOT NULL); CREATE TABLE destination(effect text PRIMARY KEY, id text NOT NULL); CREATE TABLE quarantine(id text PRIMARY KEY); INSERT INTO ingress VALUES ('original','effect_one')");
        Sql("CREATE TABLE receipts(id text PRIMARY KEY, effect text UNIQUE NOT NULL, advances int NOT NULL); INSERT INTO receipts VALUES ('original','effect_one',0)");
        Sql("CREATE TABLE object_refs(reference jsonb NOT NULL)");
        Directory.CreateDirectory("objects");
        Directory.CreateDirectory("keys");
        foreach (var (version, payload) in new[] { ("v1", "original"), ("v2", "result"), ("v3", "unreferenced") })
        {
            var bytes = Encoding.UTF8.GetBytes(payload);
            var keyId = "key_" + version;
            var key = RandomNumberGenerator.GetBytes(32);
            File.WriteAllBytes("keys/" + keyId, key);
            var reference = new JsonObject { ["object_id"] = "object", ["version"] = version, ["key_id"] = keyId, ["length"] = bytes.Length, ["sha256"] = Hash(bytes) };
            File.WriteAllBytes(ObjectPath(reference), Seal(reference, bytes));
            if (version != "v3")
            {
                Sql($"INSERT INTO object_refs VALUES ('{reference.ToJsonString()}')");
            }
        }
    }

    internal static void AfterPoint()
    {
        Sql("INSERT INTO receipts VALUES ('unknown','effect_two',0)");
        Independent("INSERT INTO ingress VALUES ('unknown','effect_two'); INSERT INTO destination VALUES ('effect_one','original')");
    }

    internal static void CheckPaused()
    {
        var inventory = Sql("SELECT json_agg(reference ORDER BY reference->>'version') FROM object_refs");
        var parsed = JsonNode.Parse(inventory)!.AsArray();
        Require(parsed.Count == 2 && Directory.GetFiles("objects").Length == 3, "Wrong restored inventory or unreferenced object set.");
        File.WriteAllText("inventory.json", inventory);
        string[] args = ["verify-artifacts", "--inventory", "inventory.json", "--objects", "objects", "--keys", "keys"];
        var reference = parsed[1]!.AsObject();
        var path = ObjectPath(reference);
        var saved = File.ReadAllBytes(path);
        File.Delete(path);
        Require(Fail(Hook, args) == 1, "Missing object passed.");
        File.WriteAllBytes(path, Seal(reference, "alterd"u8.ToArray()));
        Require(Fail(Hook, args) == 1, "Wrong digest passed.");
        File.WriteAllBytes(path, saved);
        var keyPath = "keys/" + reference["key_id"]!.GetValue<string>();
        File.Move(keyPath, keyPath + ".retained");
        Require(Fail(Hook, args) == 1, "Missing key passed.");
        File.WriteAllBytes(keyPath, RandomNumberGenerator.GetBytes(32));
        Require(Fail(Hook, args) == 1, "Wrong key passed.");
        File.Move(keyPath + ".retained", keyPath, overwrite: true);
        Require(JsonNode.Parse(Run(Hook, args))!["verified"]!.GetValue<int>() == 2, "Repaired artifacts failed.");

        var known = Sql("SELECT id||':'||effect FROM receipts ORDER BY id").Split('\n').ToHashSet(StringComparer.Ordinal);
        var destination = Independent("SELECT id||':'||effect FROM destination").Split('\n').ToHashSet(StringComparer.Ordinal);
        var allowed = new List<string>();
        foreach (var receipt in Independent("SELECT id||':'||effect FROM ingress ORDER BY id").Split('\n'))
        {
            if (known.Contains(receipt) && destination.Contains(receipt))
            {
                allowed.Add(receipt);
            }
            else
            {
                Independent($"INSERT INTO quarantine VALUES ('{receipt.Split(':')[0]}')");
            }
        }

        Require(allowed.SequenceEqual(["original:effect_one"]) && Independent("SELECT id FROM quarantine") == "unknown", "Unproved receipt escaped quarantine.");
    }

    internal static void ContinueOnce()
    {
        const string advance = "UPDATE receipts SET advances=advances+1 WHERE id='original' AND effect='effect_one' AND advances=0 RETURNING advances";
        Require(Writable(advance) == "1" && Writable(advance) == "", "Continuation advanced more than once.");
        Require(Independent("SELECT count(*) FROM destination") == "1", "Recovered an ineligible effect.");
        Run("pg_ctl", "-D", "external", "-m", "fast", "-w", "stop");
        Console.WriteLine("Verified exact object versions, rejected missing and mismatched keys and bytes, quarantined one uncertain effect, and continued the eligible effect once.");
    }

    private static string Independent(string query) => Run("psql", "-h", "/tmp", "-p", "5560", "-d", "postgres", "-AXqt", "-v", "ON_ERROR_STOP=1", "-c", query);

    private static string Hash(byte[] bytes) => Convert.ToHexStringLower(SHA256.HashData(bytes));

    private static byte[] Identity(JsonObject reference) =>
        JsonSerializer.SerializeToUtf8Bytes(new[] { "object_id", "version", "key_id" }.Select(k => reference[k]!.GetValue<string>()));

    private static string ObjectPath(JsonObject reference) => Path.Combine("objects", Hash(Identity(reference)));

    private static byte[] Seal(JsonObject reference, byte[] bytes)
    {
        var key = File.ReadAllBytes("keys/" + reference["key_id"]!.GetValue<string>());
        var data = new byte[bytes.Length + 28];
        RandomNumberGenerator.Fill(data.AsSpan(0, 12));
        using var aes = new AesGcm(key, 16);
        aes.Encrypt(data.AsSpan(0, 12), bytes, data.AsSpan(12, bytes.Length), data.AsSpan(12 + bytes.Length), Identity(reference));
        return data;
    }
}
