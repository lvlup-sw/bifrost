// =============================================================================
// <copyright file="SuiteCellNode.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using PostgresDispatchBench;

namespace BifrostServerBench;

/// <summary>
/// One of the two cells of a multi-cell arm: its database, the process of its server on the store CPUs and the process of its worker. The ports
/// stay the same for each new process, because the peer has the address of the server and a deployment is bound to the address of its worker.
/// </summary>
/// <param name="name">The identity of the cell.</param>
/// <param name="domain">The domain of the cell.</param>
/// <param name="database">The database of the cell.</param>
/// <param name="keys">The secrets of both cells.</param>
/// <param name="ports">The ports of the clients, of the callbacks and of the worker.</param>
/// <param name="context">The cell of the matrix.</param>
/// <param name="clients">The limit of the open calls to both cells.</param>
internal sealed class SuiteCellNode(string name, string domain, SuiteDatabase database, SuiteKeys keys, int[] ports, SuiteContext context, SuiteClients clients) : IDisposable
{
    private readonly List<SuiteProcess> _workers = [];
    private readonly List<SuiteServer> _servers = [];

    public string Name => name;

    public string Domain => domain;

    public SuiteDatabase Database => database;

    public Uri Server { get; } = new($"http://127.0.0.1:{ports[0]}/");

    public Uri Worker { get; } = new($"{(keys.Tls is null ? "http" : "https")}://127.0.0.1:{ports[2]}/");

    public SuiteClient Client { get; } = new(new Uri($"http://127.0.0.1:{ports[0]}/"), context.Profile, clients);

    /// <summary>The server that runs now.</summary>
    public SuiteServer Running => _servers[^1];

    /// <summary>The CPU of all servers that the cell had.</summary>
    public long ServerCpuNs() => _servers.Sum(server => server.CpuNs());

    /// <summary>The CPU of all workers that the cell had.</summary>
    public long WorkerCpuNs() => _workers.Sum(worker => worker.CpuNs());

    /// <summary>
    /// Starts the first two processes of the cell, or the next ones after <see cref="Crash"/>. The worker starts before the server: a
    /// recovered step then finds it, and loses no attempt on a closed port.
    /// </summary>
    /// <param name="peer">The other cell.</param>
    /// <param name="entries">The database for the handler entries of a process that is killed, or null to keep them in memory.</param>
    /// <param name="checks">Whether the handlers check the durability barrier.</param>
    public async Task StartAsync(SuiteCellNode peer, SuiteDatabase? entries, bool checks)
    {
        var settings = new SuiteServerSettings(database.Worker("bifrost-" + name), database.Harness, context.Cell.Number("lease_s"), ports[0], Worker, keys)
        {
            CallbackPort = ports[1],
            Name = name,
            Domain = domain,
            Peer = new SuitePeer(peer.Name, peer.Domain, peer.Server),
            RelayPollMs = context.Cell.Int("relay_poll_ms"),
            FillPool = _servers.Count == 0,
        };
        _workers.Add(await SuiteWorkerProcess.StartAsync(new SuiteWorkerSettings(context.Cell.Json, ports[2], settings.Callbacks, keys, database.Harness, checks)
        {
            Number = _workers.Count, TrialRuns = 2 * context.Cell.Depth, Entries = entries?.Harness,
        }));
        _servers.Add(await SuiteServer.StartAsync(context.Store, settings));
    }

    /// <summary>Drops the handler entries of the warm-up.</summary>
    public Task ResetAsync() => SuiteWorkerProcess.ResetAsync(_workers[^1]);

    /// <summary>Flushes pending PostgreSQL backend statistics on the active server process pool.</summary>
    public Task FlushServerPoolAsync() => _servers[^1].FlushPoolAsync();

    public Task<SuiteWorkerReport> ReportAsync() => SuiteWorkerProcess.ReportAsync(_workers[^1]);

    /// <summary>Sends SIGKILL to the server and directly after it to the worker, so that the server cannot store that its worker is gone.</summary>
    public void Crash() => SuiteProcess.Crash(_servers[^1].Process, _workers[^1]);

    /// <summary>Stops both processes at the end of the cell.</summary>
    public void Stop()
    {
        _servers.ForEach(server => server.Process.Kill());
        _workers.ForEach(worker => worker.Kill());
    }

    public void Dispose()
    {
        Client.Dispose();
        _servers.ForEach(server => server.Dispose());
        _workers.ForEach(worker => worker.Dispose());
    }
}
