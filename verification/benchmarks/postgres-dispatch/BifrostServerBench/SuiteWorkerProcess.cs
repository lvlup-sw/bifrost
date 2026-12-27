// =============================================================================
// <copyright file="SuiteWorkerProcess.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Text.Json;

using Npgsql;
using PostgresDispatchBench;

namespace BifrostServerBench;

/// <summary>What a worker process gets.</summary>
/// <param name="Cell">The cell of the matrix.</param>
/// <param name="Port">The port of the worker, or 0 for any free one.</param>
/// <param name="Callbacks">Where the worker sends its callbacks.</param>
/// <param name="Keys">The secrets of the cell.</param>
/// <param name="Harness">The connection string of the durability barrier.</param>
/// <param name="Checks">Whether the handlers check the durability barrier.</param>
internal sealed record SuiteWorkerSettings(JsonElement Cell, int Port, Uri Callbacks, SuiteKeys? Keys, string Harness, bool Checks)
{
    /// <summary>The number of the process, from 0. Process <c>n</c> is the victim of trial <c>n</c>, so it never finishes a held step of that trial.</summary>
    public int Number { get; init; }

    /// <summary>The runs of one trial.</summary>
    public int TrialRuns { get; init; } = 1;

    /// <summary>The database for the handler entries of a process that is killed, or null to keep them in memory.</summary>
    public string? Entries { get; init; }
}

/// <summary>One handler entry in a cell.</summary>
internal readonly record struct SuiteCellEntry(string Tenant, int Run, string Step, int Attempt);

/// <summary>What a worker process says about itself.</summary>
/// <param name="Broken">The first durability check that failed.</param>
/// <param name="Peak">The largest number of handlers at the same time, if the entries are in memory.</param>
/// <param name="Entries">The handler entries, if they are in memory.</param>
/// <param name="Holds">The holds that ended, if the entries are in a table.</param>
internal sealed record SuiteWorkerReport(string? Broken, int Peak, SuiteCellEntry[] Entries, HandlerBody[] Holds);

/// <summary>A process with only a worker. It has the CPUs of the driver.</summary>
internal static class SuiteWorkerProcess
{
    private const string Command = "suite-worker";
    private const string Reset = "reset";

    public static bool Matches(string[] args) => args is [Command];

    /// <summary>Starts a worker. It answers with its port.</summary>
    public static Task<SuiteProcess> StartAsync(SuiteWorkerSettings settings) => SuiteProcess.StartAsync(Command, settings);

    /// <summary>Drops what the worker recorded in the warm-up.</summary>
    public static Task ResetAsync(SuiteProcess worker) => worker.AskAsync(Reset);

    /// <summary>Asks a worker for its report. A durability check that failed there is a fault here.</summary>
    public static async Task<SuiteWorkerReport> ReportAsync(SuiteProcess worker)
    {
        SuiteWorkerReport report = (await worker.AskAsync("report")).Deserialize<SuiteWorkerReport>()!;
        return report.Broken is { } broken ? throw new InvalidOperationException(broken) : report;
    }

    /// <summary>The worker process itself. It does not stop its host at the end: when its input closes, the driver is gone or done with it.</summary>
    public static async Task<int> RunAsync()
    {
        BenchProfile profile = BenchProfile.FromEnvironment();
        SuiteWorkerSettings settings = JsonSerializer.Deserialize<SuiteWorkerSettings>((await Console.In.ReadLineAsync())!)!;
        var cell = new SuiteCell(settings.Cell);
        int capacity = profile.Int("contract.max_executing_handlers");
        SuiteBarrier? barrier = settings.Checks ? new SuiteBarrier(settings.Harness) : null;
        var log = new HandlerLog();
        await using NpgsqlDataSource? table = settings.Entries is { } entries ? await SuitePool.OpenEntriesAsync(entries) : null;

        SuiteEntryTable? killed = table is null ? null : new SuiteEntryTable(table, settings.Number, run => run / settings.TrialRuns == settings.Number, cell, barrier, log);
        var kept = new Memory(log, barrier);
        Program.RunningApp worker = await SuiteWorker.StartAsync(
            profile,
            SuiteWorkload.Create(profile, cell, capacity, capacity),
            settings.Callbacks,
            settings.Keys,
            settings.Port,
            killed is null ? kept : killed,
            killed is null ? kept.AroundAsync : killed.AroundAsync);
        Console.WriteLine(worker.BaseUri.Port);
        while (await Console.In.ReadLineAsync() is { } question)
        {
            if (question == Reset)
            {
                log.Reset();
                Console.WriteLine("true");
                continue;
            }

            Console.WriteLine(JsonSerializer.Serialize(killed is null
                ? new SuiteWorkerReport(barrier?.Broken, log.Peak, [.. log.Entries.Select(entry => new SuiteCellEntry(entry.Step.Split('/')[0], entry.Run, entry.Step.Split('/')[1], entry.Attempt))], [])
                : new SuiteWorkerReport(barrier?.Broken, 0, [], [.. log.Bodies.Where(hold => hold.Run < SuiteWorkload.WarmBase)])));
        }

        return 0;
    }

    /// <summary>The handler entries of a process that is not killed.</summary>
    private sealed class Memory(HandlerLog log, SuiteBarrier? barrier) : ISuiteSite
    {
        public async Task<SuiteState> AroundAsync(SuiteStep step, Func<Task<SuiteState>> body)
        {
            using HandlerLog.Scope entry = log.Enter(step.State.Index, $"{step.Context.Tenant}/{step.Name}", step.Context.Attempt);
            if (barrier is not null)
            {
                await barrier.EnteredAsync(step);
            }

            return await body();
        }

        public Task HoldAsync(SuiteStep step, int holdMs, CancellationToken cancellationToken) => Task.CompletedTask;

        public Task TurnsDoneAsync(SuiteStep step, double elapsedMs, int ran) => throw new NotSupportedException("No cell has memoized turns.");

        public Task EmitAsync(SuiteStep step, CancellationToken cancellationToken) => throw new NotSupportedException("No cell writes an outbox row.");
    }
}
