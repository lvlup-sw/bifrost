// =============================================================================
// <copyright file="LockWaitGateTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Diagnostics;

namespace Bifrost.Architecture.Tests;

/// <summary>
/// The CI gate of the lock-wait cases (plan task 0.2, DR-17, DR-19). <c>require_lock_wait_cases</c> in
/// <c>scripts/ci/lib.sh</c> passes only when the ledger of <c>tests/Shared/LockWaitHarness.cs</c> has every case that
/// <c>scripts/ci/lock-wait-cases.tsv</c> names for an assembly. The broken controls are ledgers that the gate must
/// reject: an empty one, one with only the self-tests of the harness, and one that lacks a single product case.
/// </summary>
[NotInParallel("lock-wait-gate")]
public sealed class LockWaitGateTests
{
    private const string Manifest = "scripts/ci/lock-wait-cases.tsv";

    private static readonly string[] Assemblies =
    [
        "Bifrost.Durable.Tests",
        "Bifrost.Server.Tests",
        "Bifrost.Agents.AgentFramework.Npgsql.Tests",
    ];

    /// <summary>The manifest names, for each assembly that runs lock-wait cases, each of its writes and the SQL from before the fix.</summary>
    [Test]
    public async Task Manifest_NamesTheSixWritesAndTheirBrokenControls()
    {
        var cases = ReadManifest();

        foreach (var (assembly, name) in new[]
        {
            ("Bifrost.Durable.Tests", "carrier rotate"),
            ("Bifrost.Durable.Tests", "carrier rotate, SQL from before the fix"),
            ("Bifrost.Durable.Tests", "carrier park"),
            ("Bifrost.Durable.Tests", "carrier park, SQL from before the fix"),
            ("Bifrost.Agents.AgentFramework.Npgsql.Tests", "agent session commit"),
            ("Bifrost.Agents.AgentFramework.Npgsql.Tests", "agent session commit, SQL from before the fix"),
            ("Bifrost.Agents.AgentFramework.Npgsql.Tests", "agent session renewal"),
            ("Bifrost.Agents.AgentFramework.Npgsql.Tests", "agent session renewal, SQL from before the fix"),
            ("Bifrost.Server.Tests", "server memo, carrier lease"),
            ("Bifrost.Server.Tests", "server memo, carrier lease, SQL from before the fix"),
            ("Bifrost.Server.Tests", "server memo, kernel lease"),
            ("Bifrost.Server.Tests", "server memo, kernel lease, SQL from before the fix"),
        })
        {
            await Assert.That(cases).Contains((assembly, name));
        }

        await Assert.That(cases.Select(c => c.Assembly).Distinct().Order(StringComparer.Ordinal).ToList())
            .IsEquivalentTo(Assemblies.Order(StringComparer.Ordinal).ToList());
        await Assert.That(cases.Any(c => c.Name.StartsWith("scratch table", StringComparison.Ordinal))).IsFalse()
            .Because("the self-tests of the harness never count toward the gate");
    }

    /// <summary>A ledger with every named case passes the gate for each assembly.</summary>
    [Test]
    public async Task Gate_CompleteLedger_Passes()
    {
        foreach (var assembly in Assemblies)
        {
            var run = await RunGateAsync(assembly, LedgerLines(assembly));
            await Assert.That(run.ExitCode).IsEqualTo(0).Because(run.Output);
        }
    }

    /// <summary>Broken control: an empty ledger, as when the database is missing, fails the gate.</summary>
    [Test]
    public async Task Gate_EmptyLedger_Fails()
    {
        var run = await RunGateAsync("Bifrost.Server.Tests", []);

        await Assert.That(run.ExitCode).IsNotEqualTo(0);
        await Assert.That(run.Output).Contains("no lock-wait case ran");
    }

    /// <summary>Broken control: a ledger with only the self-tests of the harness fails the gate.</summary>
    [Test]
    public async Task Gate_OnlyHarnessSelfTests_Fails()
    {
        string[] selfTests =
        [
            "Bifrost.Server.Tests\tscratch table, a write that waits for the lock",
            "Bifrost.Server.Tests\tscratch table, commit",
        ];

        var run = await RunGateAsync("Bifrost.Server.Tests", selfTests);

        await Assert.That(run.ExitCode).IsNotEqualTo(0);
        await Assert.That(run.Output).Contains("server memo, carrier lease");
    }

    /// <summary>Broken control: a ledger without one product case, as when it is skipped, deleted or renamed, fails the gate.</summary>
    [Test]
    public async Task Gate_OneProductCaseMissing_Fails()
    {
        foreach (var assembly in Assemblies)
        {
            var lines = LedgerLines(assembly);
            var missing = lines[^1].Split('\t')[1];

            var run = await RunGateAsync(assembly, lines[..^1]);

            await Assert.That(run.ExitCode).IsNotEqualTo(0).Because($"the ledger of {assembly} lacks '{missing}'");
            await Assert.That(run.Output).Contains(missing);
        }
    }

    /// <summary>Broken control: a line of another assembly does not count for this one.</summary>
    [Test]
    public async Task Gate_LinesOfAnotherAssembly_DoNotCount()
    {
        var foreign = LedgerLines("Bifrost.Server.Tests")
            .Select(line => "Other." + line)
            .ToArray();

        var run = await RunGateAsync("Bifrost.Server.Tests", foreign);

        await Assert.That(run.ExitCode).IsNotEqualTo(0);
    }

    private static List<(string Assembly, string Name)> ReadManifest() =>
        File.ReadAllLines(RepoTree.RequireFile(Manifest))
            .Where(line => line.Length > 0 && !line.StartsWith('#'))
            .Select(line => line.Split('\t'))
            .Select(parts => parts.Length == 2
                ? (parts[0], parts[1])
                : throw new InvalidOperationException($"{Manifest} has a line without exactly one tab: {string.Join("\\t", parts)}"))
            .ToList();

    private static string[] LedgerLines(string assembly) =>
        ReadManifest().Where(c => c.Assembly == assembly).Select(c => c.Assembly + "\t" + c.Name).ToArray();

    private static async Task<(int ExitCode, string Output)> RunGateAsync(string assembly, IReadOnlyList<string> ledgerLines)
    {
        var ledger = Path.Combine(Directory.CreateTempSubdirectory("bifrost-lock-wait-gate-").FullName, "ledger.tsv");
        try
        {
            await File.WriteAllLinesAsync(ledger, ledgerLines);
            var startInfo = new ProcessStartInfo("bash")
            {
                WorkingDirectory = RepoTree.Root,
                RedirectStandardOutput = true,
                RedirectStandardError = true,
                UseShellExecute = false,
                CreateNoWindow = true,
            };
            foreach (var argument in new[] { "-c", "source scripts/ci/lib.sh && require_lock_wait_cases \"$1\" \"$2\"", "gate", ledger, assembly })
            {
                startInfo.ArgumentList.Add(argument);
            }

            using var process = Bifrost.Tests.Shared.AsyncResourceStack.StartTrackedProcess(startInfo) ?? throw new InvalidOperationException("Failed to launch 'bash'.");
            var output = process.StandardOutput.ReadToEndAsync();
            var error = process.StandardError.ReadToEndAsync();
            await process.WaitForExitAsync();
            return (process.ExitCode, await output + await error);
        }
        finally
        {
            Directory.Delete(Path.GetDirectoryName(ledger)!, recursive: true);
        }
    }
}
