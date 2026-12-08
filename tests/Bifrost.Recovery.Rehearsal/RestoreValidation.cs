// Copyright (c) Levelup Software. All rights reserved.
// Licensed under the Business Source License 1.1. See LICENSE in the repository root.
using System.Security.Cryptography;
using System.Text;
using System.Text.Json.Nodes;

namespace Bifrost.Recovery.Rehearsal;

internal static class RestoreValidation
{
    internal static void Verify()
    {
        var baseline = JsonNode.Parse("""
            {"system_identifier":"42","instance":"restored","in_recovery":true,"read_only":true,
             "paused":true,"target_action":"pause","primary_disconnected":true,"receivers":0,
             "target_timeline":"2","replay_lsn":"0/A","target_name":"point","target_lsn":""}
            """)!.AsObject();
        RestorePoint.ValidateState(baseline, "42", "restored", 2, "0/A", "point");
        var bad = new JsonObject
        {
            ["system_identifier"] = "43", ["target_timeline"] = "1", ["replay_lsn"] = "0/B", ["receivers"] = 1,
            ["primary_disconnected"] = false, ["paused"] = false, ["target_name"] = "another", ["instance"] = "primary",
        };
        foreach (var (field, value) in bad)
        {
            var altered = baseline.DeepClone().AsObject();
            altered[field] = value!.DeepClone();
            Reject(() => RestorePoint.ValidateState(altered, "42", "restored", 2, "0/A", "point"));
        }

        var bytes = Encoding.ASCII.GetBytes("1\t0/300\tthe original timeline\n2\t0/500\tpromotion after a second fork\n");
        var history = Convert.ToHexStringLower(bytes);
        var digest = Convert.ToHexStringLower(SHA256.HashData(bytes));
        var ranges = JsonNode.Parse("""[{"Timeline":2,"Start-LSN":"0/350","End-LSN":"0/455"}]""")!.AsArray();
        RestorePoint.Lineage(4, 0x700, history, digest, ranges);
        Reject(() => RestorePoint.Lineage(4, 0x500, history, digest, ranges));
        ranges[0]!["Timeline"] = 3U;
        Reject(() => RestorePoint.Lineage(4, 0x700, history, digest, ranges));
        Reject(() => RestorePoint.Lineage(4, 0x700, history, new string('0', 64), []));
    }

    private static void Reject(Action verify)
    {
        try
        {
            verify();
        }
        catch (InvalidDataException)
        {
            return;
        }

        throw new InvalidOperationException("Invalid recovery evidence passed.");
    }
}
