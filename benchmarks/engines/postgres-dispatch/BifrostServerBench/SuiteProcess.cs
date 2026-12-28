// =============================================================================
// <copyright file="SuiteProcess.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Diagnostics;
using System.Globalization;
using System.Text.Json;

using Npgsql;
using PostgresDispatchBench;

namespace BifrostServerBench;

/// <summary>
/// A child process of the driver that the driver can kill. It reads its settings from the first line of its input, and its
/// first line of output says that it is ready. It ends when its input closes, so it does not outlive the driver.
/// </summary>
internal sealed class SuiteProcess : IDisposable
{
    /// <summary>The exit code of a process that SIGKILL ended: 128 and the number of the signal.</summary>
    private const int Killed = 128 + 9;

    private readonly Process _process;
    private long _cpuNs;
    private long _peakMemoryMb;

    private SuiteProcess(Process process) => _process = process;

    /// <summary>What the process said when it was ready.</summary>
    public JsonElement Ready { get; private set; }

    /// <summary>Starts the process <paramref name="command"/>. With <paramref name="pin"/> it runs only on these CPUs, and .NET sees their number. All others have the CPUs of the driver.</summary>
    public static async Task<SuiteProcess> StartAsync<T>(string command, T settings, (string Cpus, int Count)? pin = null)
    {
        string[] program = [Environment.ProcessPath!, .. Path.GetFileNameWithoutExtension(Environment.ProcessPath) == "dotnet" ? (string[])[typeof(SuiteProcess).Assembly.Location] : [], command];
        string[] line = pin is { } to ? ["taskset", "-c", to.Cpus, .. program] : program;
        var start = new ProcessStartInfo(line[0], line[1..]) { RedirectStandardInput = true, RedirectStandardOutput = true };
        if (pin is { } cpus)
        {
            start.Environment["DOTNET_PROCESSOR_COUNT"] = cpus.Count.ToString(CultureInfo.InvariantCulture);
        }

        var child = new SuiteProcess(Process.Start(start)!);
        try
        {
            child.Ready = await child.AskAsync(JsonSerializer.Serialize(settings));
            return child;
        }
        catch
        {
            child.Dispose();
            throw;
        }
    }

    /// <summary>Writes one line to the process and reads the line that answers it.</summary>
    public async Task<JsonElement> AskAsync(string line)
    {
        await _process.StandardInput.WriteLineAsync(line);
        await _process.StandardInput.FlushAsync();
        return await _process.StandardOutput.ReadLineAsync() is { } answer
            ? JsonDocument.Parse(answer).RootElement
            : throw new InvalidOperationException($"The child process {string.Join(' ', _process.StartInfo.ArgumentList.TakeLast(1))} ended.");
    }

    /// <summary>The CPU of the process. For a killed process it is the last reading, from just before the kill.</summary>
    public long CpuNs() => _process.HasExited ? _cpuNs : BenchCpu.ProcessCpuNs(_process.Id);

    /// <summary>The peak resident memory of the process. For a killed process it is the last reading, from just before the kill.</summary>
    public long PeakMemoryMb() => _process.HasExited ? _peakMemoryMb : SuiteRuntime.PeakMemoryMb(_process.Id);

    /// <summary>Sends SIGKILL and waits for the end of the process.</summary>
    public void Kill()
    {
        if (_process.HasExited)
        {
            return;
        }

        (_cpuNs, _peakMemoryMb) = (CpuNs(), PeakMemoryMb());
        _process.Kill();
        _process.WaitForExit();
    }

    /// <summary>The kill of a crash cell. The signals go out one directly after the other, and they must be what ended the processes.</summary>
    public static void Crash(params SuiteProcess[] victims)
    {
        foreach (SuiteProcess victim in victims)
        {
            (victim._cpuNs, victim._peakMemoryMb) = victim._process.HasExited ? throw new InvalidOperationException("A process ended before the driver killed it.") : (victim.CpuNs(), victim.PeakMemoryMb());
        }

        foreach (SuiteProcess victim in victims)
        {
            victim._process.Kill();
        }

        foreach (SuiteProcess victim in victims)
        {
            victim._process.WaitForExit();
            SuiteCensus.Equal("exit code of a killed process", Killed, victim._process.ExitCode);
        }
    }

    public void Dispose()
    {
        Kill();
        _process.Dispose();
    }
}

/// <summary>One handler entry of a process that is killed. <paramref name="Turns"/> and <paramref name="ElapsedMs"/> belong to the memoized turns.</summary>
internal sealed record SuiteEntry(int Run, string Step, int Worker, int Attempt, int Turns, double ElapsedMs, long AtNs);

/// <summary>The handler entries of a process that is killed. They go to an append-only table, because its memory does not survive.</summary>
/// <param name="table">The connections for the inserts.</param>
/// <param name="worker">The number of the process.</param>
/// <param name="victims">Whether a held step of this run must not end in this process, because the driver kills it.</param>
/// <param name="cell">The cell, with the time and the turns of a held step.</param>
/// <param name="barrier">The durability barrier of a probe.</param>
/// <param name="holds">Takes the bodies of the holds that ended in this process.</param>
internal sealed class SuiteEntryTable(NpgsqlDataSource table, int worker, Func<int, bool> victims, SuiteCell cell, SuiteBarrier? barrier, HandlerLog holds) : ISuiteSite
{
    public const string Create = """
        CREATE TABLE bench_entries (run integer NOT NULL, step text NOT NULL, worker integer NOT NULL, attempt integer NOT NULL, turns integer NOT NULL,
            elapsed_ms double precision NOT NULL, at timestamptz NOT NULL DEFAULT clock_timestamp())
        """;

    /// <summary>Counts the measured runs from <paramref name="first"/> that entered a step in one process.</summary>
    public static string Inside(string step, int worker, int first) => string.Create(
        CultureInfo.InvariantCulture, $"SELECT count(*) FROM bench_entries WHERE step = '{step}' AND worker = {worker} AND run >= {first} AND run < {SuiteWorkload.WarmBase}");

    /// <summary>All entries of the measured runs.</summary>
    public static Task<List<SuiteEntry>> ReadAsync(string connectionString) => SuiteStore.ReadAsync(
        connectionString,
        $"SELECT run, step, worker, attempt, turns, elapsed_ms, (extract(epoch FROM at) * 1000000000)::bigint FROM bench_entries WHERE run < {SuiteWorkload.WarmBase}",
        row => new SuiteEntry(row.GetInt32(0), row.GetString(1), row.GetInt32(2), row.GetInt32(3), row.GetInt32(4), row.GetDouble(5), row.GetInt64(6)));

    /// <summary>
    /// Writes the entry of a step before its body runs. The step with the turns writes its entry after the last one, so that the
    /// write is not in the measured time.
    /// </summary>
    public async Task<SuiteState> AroundAsync(SuiteStep step, Func<Task<SuiteState>> body)
    {
        if (barrier is not null)
        {
            await barrier.EnteredAsync(step);
        }

        if (step.Name != "turns")
        {
            await WriteAsync(step, 0, 0);
        }

        return await body();
    }

    public async Task TurnsDoneAsync(SuiteStep step, double elapsedMs, int ran)
    {
        if (barrier is not null)
        {
            await barrier.TurnsDoneAsync(step, cell.Int("turns"));
        }

        await WriteAsync(step, ran, elapsedMs);
    }

    public async Task HoldAsync(SuiteStep step, int holdMs, CancellationToken cancellationToken)
    {
        int run = step.State.Index;
        using HandlerLog.Scope hold = holds.Enter(run, step.Name, step.Context.Attempt);
        await (run < SuiteWorkload.WarmBase && victims(run) ? Task.Delay(Timeout.Infinite, cancellationToken) : SuiteDelay.WaitAsync(holdMs, cancellationToken));
    }

    public Task EmitAsync(SuiteStep step, CancellationToken cancellationToken) => throw new NotSupportedException("No killed worker writes an outbox row.");

    private async Task WriteAsync(SuiteStep step, int turns, double elapsedMs)
    {
        await using NpgsqlCommand insert = table.CreateCommand("INSERT INTO bench_entries (run, step, worker, attempt, turns, elapsed_ms) VALUES ($1, $2, $3, $4, $5, $6)");
        Bifrost.Postgres.PgParamBuilder.For(insert.Parameters)
            .Int(step.State.Index)
            .Text(step.Name)
            .Int(worker)
            .Int(step.Context.Attempt)
            .Int(turns)
            .Double(elapsedMs);
        await insert.ExecuteNonQueryAsync();
    }
}
