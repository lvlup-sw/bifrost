using System.Collections.Concurrent;
using System.Security.Cryptography;
using System.Text;

using Microsoft.Extensions.DependencyInjection;

using Bifrost.Contracts;
using Bifrost.Durable.Workflow;
using Bifrost.Durable.Workflow.Supervisor;
using Bifrost.Execution;

using PostgresDispatchBench;

namespace BifrostWorkflowBench;

/// <summary>The handlers of the arms that wait. All arms share the service and its handlers.</summary>
internal abstract class SuiteBWork : SuiteWork
{
    private static readonly SuiteService Shared = new(
        SuiteBService.CompiledService, SuiteBJson.Default.Options, new SuiteBServiceContinuationBindings(SuiteBJson.Default.Options).Activate);

    public override SuiteService Service => Shared;

    public override void Bind(SuiteHost host, DurableWorkerHandlerBuilder worker)
    {
        host.Step(worker, SuiteBService.Jobs.BeforeV1, "before", static input => input.Run);
        host.Step(worker, SuiteBService.Jobs.AfterV1, "after", static input => input.Value + 1, static _ => true);
        host.Step(worker, SuiteBService.Jobs.RequestV1, "request", static input => input.Run);
        host.Step(worker, SuiteBService.Jobs.ApplyV1, "apply", static input => input.Value + input.Operand, static _ => true);
    }

    /// <summary>The time from the release of each run of the parked load to the entry of its first handler after the wait.</summary>
    protected static Action<SuiteRow> WakeLag(SuiteHost host, string step)
    {
        double[] wakeLag = [.. host.Cell.Log.Entries.Where(entry => entry.Step == step).Select(entry => (entry.EnteredNs - host.Cell.Load.DueNs(entry.Run)) / 1e6)];
        return row => row.SetLatency("wake_lag_", wakeLag);
    }

    /// <summary>Compares the one wait row of each run. The first column is the run and the second its facts.</summary>
    protected static async Task CheckWaitsAsync(SuiteHost host, string what, Func<int, string> want, string facts, string table) =>
        SuiteCensus.Same(what, Enumerable.Range(0, host.Cell.Load.Started).Select(run => (run, want(run))), await host.ReadAsync(
            $"SELECT split_part(scope, '-', 2)::int, concat_ws(' ', {facts}) FROM bifrost_server.{table} WHERE scope LIKE 'run-%'",
            row => (row.GetInt32(0), row.GetString(1))));
}

/// <summary>A durable timer until the due time of the run.</summary>
internal sealed class SleepWork : SuiteBWork
{
    public override string WaitTable => "workflow_timer";

    public override Task StartAsync(SuiteHost host, string scope, int run, DateTimeOffset due) =>
        host.StartRunAsync(SuiteBService.Workflows.SleepV1, new SleepState(run, host.Deadline, 0, due), scope);

    public override IEnumerable<WantRun> Want(int run) => [new(string.Empty, "sleep", "Succeeded", run + 1, "before sleep after end", "before after")];

    public override async Task<Action<SuiteRow>> CensusAsync(SuiteHost host, IReadOnlyList<StoredRun> runs)
    {
        await CheckWaitsAsync(host, "timers", static _ => "sleep Fired", "node_key, status", WaitTable);
        SuiteLoad load = host.Cell.Load;
        List<double> timerLag = await host.ReadAsync(
            $"SELECT split_part(scope, '-', 2)::int, {SuiteHost.Ns("resolved_at")} FROM bifrost_server.{WaitTable} WHERE scope LIKE 'run-%'",
            row => (row.GetInt64(1) - load.DueNs(row.GetInt32(0))) / 1e6);
        return WakeLag(host, "after") + (row => row.SetLatency("timer_lag_", timerLag));
    }
}

/// <summary>A durable wait for a signal. An early signal goes out as soon as the start call returns, and can come before the wait.</summary>
internal sealed class SignalWork(bool early) : SuiteBWork
{
    private int _resends;

    public override string WaitTable => "workflow_signal_cursor";

    public override async Task StartAsync(SuiteHost host, string scope, int run, DateTimeOffset due)
    {
        await host.StartRunAsync(SuiteBService.Workflows.SignalV1, new SignalState(run, host.Deadline, 0, 0), scope);
        if (early)
        {
            while (await SendAsync(host, scope, run) is DurableSignalDeliveryStatus.Ignored)
            {
                Interlocked.Add(ref _resends, scope.StartsWith(SuiteDriver.Run, StringComparison.Ordinal) ? 1 : 0);
                await Task.Delay(host.Cell.Load.ClientPollMs);
            }
        }
    }

    public override async Task ReleaseAsync(SuiteHost host, string scope, int run)
    {
        if (await SendAsync(host, scope, run) is not DurableSignalDeliveryStatus.Consumed and var status)
        {
            throw new InvalidOperationException($"The signal for the parked run {scope} was {status}.");
        }
    }

    public override IEnumerable<WantRun> Want(int run) => [new(string.Empty, "signal", "Succeeded", run + 100 + run, "request wait apply end", "request apply")];

    public override async Task<Action<SuiteRow>> CensusAsync(SuiteHost host, IReadOnlyList<StoredRun> runs)
    {
        await CheckWaitsAsync(host, "signal waits", static run => $"wait Signaled signal-{run}", "node_key, status, delivery_id", WaitTable);
        await CheckWaitsAsync(host, "signals", static run => $"signal-{run} {100 + run} t", "deduplication_id, payload, consumed", "workflow_signal");
        return early ? row => row.Set("resends", _resends) : WakeLag(host, "apply");
    }

    private static async Task<DurableSignalDeliveryStatus> SendAsync(SuiteHost host, string scope, int run)
    {
        await using AsyncServiceScope services = host.Services.CreateAsyncScope();
        var signal = new WorkflowSignal { Name = SuiteBService.Ready.Name, PayloadSchema = SuiteBService.Ready.Contract.Schema, DeliveryKey = $"signal-{run}" };
        DurableWorkflowClient client = services.ServiceProvider.GetRequiredService<DurableWorkflowClient>();
        return (await host.Clients.CallAsync(() => client.SendSignalAsync(host.Identity("signal", scope), signal, 100 + run).AsTask())).Status;
    }
}

/// <summary>A durable approval. The engine opens it with its own identity and gives the decision to no handler, so the census checks the decision.</summary>
internal sealed class ApprovalWork : SuiteBWork
{
    private readonly ConcurrentDictionary<string, Guid> _open = new();

    public override string WaitTable => "workflow_approval";

    public override Task StartAsync(SuiteHost host, string scope, int run, DateTimeOffset due) =>
        host.StartRunAsync(SuiteBService.Workflows.ApprovalV1, new RunState(run, host.Deadline, 0), scope);

    /// <summary>Reads what a list of open approvals shows to a reviewer.</summary>
    public override async Task ParkedAsync(SuiteHost host, string scope)
    {
        foreach ((string run, Guid approval) in await host.ReadAsync(
            $"SELECT scope, approval_id FROM bifrost_server.{WaitTable} WHERE status = 'Pending' AND scope LIKE '{scope}%'", row => (row.GetString(0), row.GetGuid(1))))
        {
            _open[run] = approval;
        }
    }

    public override async Task ReleaseAsync(SuiteHost host, string scope, int run)
    {
        await using AsyncServiceScope services = host.Services.CreateAsyncScope();
        var decision = new WorkflowApprovalDecision(DecisionId(run), $"reviewer-{run}", Approved: true, new HashSet<string> { SuiteBService.ApprovalGrant });
        DurableCoordinator coordinator = services.ServiceProvider.GetRequiredService<DurableCoordinator>();
        DurableApprovalResult result = await host.Clients.CallAsync(() => coordinator.DecideApprovalAsync(host.Identity("approval", scope), _open[scope], decision));
        if (result.Receipt?.Outcome != DurableApprovalOutcome.Approved)
        {
            throw new InvalidOperationException($"The approval of the parked run {scope} was refused.");
        }
    }

    public override IEnumerable<WantRun> Want(int run) => [new(string.Empty, "approval", "Succeeded", run + 1, "request wait apply end", "request apply")];

    public override async Task<Action<SuiteRow>> CensusAsync(SuiteHost host, IReadOnlyList<StoredRun> runs)
    {
        await CheckWaitsAsync(host, "approvals", static run => $"wait Approved {DecisionId(run)} reviewer-{run}", "node_key, status, decision_id, actor", WaitTable);
        return WakeLag(host, "apply");
    }

    /// <summary>The engine needs a UUID, so the name <c>decision-i</c> gives one.</summary>
    private static Guid DecisionId(int run) => new(SHA256.HashData(Encoding.UTF8.GetBytes($"decision-{run}")).AsSpan(0, 16));
}
