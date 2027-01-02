// =============================================================================
// <copyright file="BifrostServerTests.LogicalRestore.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Diagnostics;
using System.Globalization;
using System.Security.Cryptography;
using Bifrost.Tests.Shared;
using Npgsql;

namespace Bifrost.Server.Tests;

public sealed partial class BifrostServerTests
{
    // The source and target are disposable databases. No host has started on either.
    // Keep owners, ACLs and all histories. The installed server must adopt the restored versions.
    private static async Task RestoreFencedRunsAsync(string source, string target)
    {
        const string inventory = """
            SELECT concat_ws('|',
                (SELECT count(*) FROM bifrost_server.workflow_run),
                (SELECT count(*) FROM bifrost_server.workflow_checkpoint),
                (SELECT count(*) FROM bifrost_server.workflow_signal),
                (SELECT md5(jsonb_agg(to_jsonb(r) ORDER BY r.run_id)::text) FROM bifrost_server.workflow_run r),
                (SELECT md5(jsonb_agg(to_jsonb(c) ORDER BY c.run_id,c.revision)::text) FROM bifrost_server.workflow_checkpoint c),
                (SELECT md5(jsonb_agg(to_jsonb(s) ORDER BY s.tenant,s.scope,s.deduplication_id)::text) FROM bifrost_server.workflow_signal s),
                (SELECT md5(jsonb_agg(to_jsonb(d) ORDER BY d.tenant,d.deployment_id)::text) FROM bifrost_server.deployment d))
            """;
        string expected = await ScalarOfAsync<string>(source, inventory);
        await Assert.That(source).IsNotEqualTo(target);
        await CheckCheckpointLinksAsync(source);
        string folder = Environment.GetEnvironmentVariable("BIFROST_EVIDENCE")
            ?? throw new InvalidOperationException("Logical qualification requires a private BIFROST_EVIDENCE directory.");
        string archive = Path.Combine(folder, $"fenced-{Guid.NewGuid():N}.dump");
        using var deadline = new CancellationTokenSource(TimeSpan.FromMinutes(2));
        await RunPgClientAsync(source, "pg_dump", ["--format=custom", "--file", archive], deadline.Token);
        await using var dump = File.OpenRead(archive);
        string hash = Convert.ToHexStringLower(await SHA256.HashDataAsync(dump, deadline.Token));
        await RunPgClientAsync(target, "pg_restore", ["--single-transaction", "--exit-on-error", archive], deadline.Token);
        await Assert.That(await ScalarOfAsync<string>(target, inventory)).IsEqualTo(expected);
        foreach (string store in (string[])["allocator", "effects", "workflow"])
        {
            await Assert.That((await PlanStoreAsync(target, store)).State).IsEqualTo("current");
        }

        await CheckCheckpointLinksAsync(target);
        Console.WriteLine($"logical_archive={Path.GetFileName(archive)} sha256={hash} restored_inventory={expected} orphans=0");
    }

    private static async Task RunPgClientAsync(string connectionString, string name, string[] arguments, CancellationToken token)
    {
        var database = new NpgsqlConnectionStringBuilder(connectionString);
        if (database.Host is not ("127.0.0.1" or "localhost") || database.Database?.StartsWith("bifrost_srv_", StringComparison.Ordinal) != true)
        {
            throw new InvalidOperationException("Only a loopback, disposable server database can participate in this drill.");
        }

        var start = new ProcessStartInfo(name)
        {
            UseShellExecute = false,
            RedirectStandardError = true,
            ArgumentList = { "--no-password", "--dbname", database.Database },
            Environment =
            {
                ["PGHOST"] = database.Host,
                ["PGPORT"] = database.Port.ToString(CultureInfo.InvariantCulture),
                ["PGUSER"] = database.Username,
                ["PGPASSWORD"] = database.Password,
            },
        };
        foreach (string argument in arguments)
        {
            start.ArgumentList.Add(argument);
        }

        await using var resources = new AsyncResourceStack();
        var sw = Stopwatch.StartNew();
        var process = resources.StartProcess(start);
        var error = process.StandardError.ReadToEndAsync(token);
        await process.WaitForExitAsync(token);
        await Assert.That(process.ExitCode).IsEqualTo(0).Because(await error);
        Console.WriteLine($"client={name} database={database.Database} elapsed_ms={sw.ElapsedMilliseconds}");
    }

    private static async Task CheckCheckpointLinksAsync(string direct)
    {
        await Assert.That(await ScalarOfAsync<long>(direct,
            """
            SELECT (SELECT count(*) FROM bifrost_server.workflow_run r
                    LEFT JOIN bifrost_server.workflow_checkpoint c
                      ON c.run_id = r.run_id AND c.revision = r.revision AND c.generation = r.generation
                    WHERE c.run_id IS NULL)
                 + (SELECT count(*) FROM bifrost_server.workflow_checkpoint c
                    LEFT JOIN bifrost_server.workflow_run r ON r.run_id = c.run_id
                    WHERE r.run_id IS NULL OR c.revision > r.revision)
            """)).IsEqualTo(0L);
    }

    private static async Task ResumeRestoredSignalAsync(string direct, ServerWorkflowRuntime runtime, CancellationToken token)
    {
        var before = await runtime.QueryWorkflowStateAsync(ReleasedTenant, ReleasedTableFlow, 1, "signal-fresh", token)
            ?? throw new InvalidOperationException("Missing restored waiting run.");
        await Assert.That(before.Status).IsEqualTo(ServerWorkflowRunStatus.Waiting);
        var paid = await runtime.SignalWorkflowAsync(ReleasedTenant, ReleasedTableFlow, 1, "signal-fresh", SignalOf(PaymentSignal, "restore-s1"), token);
        await Assert.That(paid.Status).IsEqualTo(ServerWorkflowRunStatus.Succeeded);
        await WaitForStageAsync(runtime, ReleasedTableFlow, "signal-fresh", "paid", token);
        await Assert.That(paid.RunId).IsEqualTo(before.RunId);
        await Assert.That(paid.Revision).IsEqualTo(before.Revision + 1);
        await Assert.That(await ScalarOfAsync<long>(direct,
            """
            SELECT count(*) FROM bifrost_server.workflow_signal
            WHERE scope = 'signal-fresh' AND consumed AND deduplication_id = 'restore-s1'
            """)).IsEqualTo(1L);
        await CheckCheckpointLinksAsync(direct);
        Console.WriteLine($"resumed={paid.RunId} before={before.Revision} after={paid.Revision} consumed=1 orphans=0");
    }
}
