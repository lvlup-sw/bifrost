using System.Collections.Concurrent;
using System.Text.Json.Serialization;

using Bifrost.Durable.Allocation;
using Bifrost.Durable.Workflow;
using Bifrost.Durable.Workflow.Supervisor;
using Bifrost.Execution;
using Bifrost.Services;
using Bifrost.Services.Compilation;
using Bifrost.Services.Routes;

using PostgresDispatchBench;

// Benchmark graphs intentionally use simplified non-review terminal edges.
#pragma warning disable BF113

namespace BifrostWorkflowBench;

internal sealed record TenantState(int Run, DateTimeOffset Deadline, int Value, string Tenant, string Body);

/// <summary>The input of the step. <paramref name="Body"/> is the payload of the run.</summary>
internal sealed record TenantInput(int Run, string Tenant, string Body);

/// <summary>The driver replaces the ordering of the pool with the policy of the arm, and drops the fairness key of the arms that have none.</summary>
[Bifrost.Services.Service("bench-tenants")]
[IncludesWorkflow<TenantFlow>]
internal static partial class TenantService
{
    internal const string InputSchema = "bench.tenant.v1";

    public static Pool Work { get; } = new(SuiteHost.PoolKey) { Ordering = PoolOrdering.TenantRotationRelaxedPriority, FairnessKey = new PoolKeySelector<TenantInput>(InputSchema, KeyOf) };

    public static Job<TenantInput, int> Serve { get; } = new("serve", 1) { InputSchema = InputSchema, ResultSchema = SuiteHost.NumberSchema, Pool = Work, HandlerKey = "bench.serve", Recovery = JobRecovery.Idempotent };

    [Binding("bench.tenant-key")]
    internal static string KeyOf(TenantInput input) => input.Tenant;
}

[Workflow("tenant", 1, "bench.tenant-run.v1")]
internal sealed class TenantFlow : Workflow<TenantState>
{
    public override WorkflowPlan<TenantState> Flow =>
    [
        Dispatch("serve", TenantService.Serve, static s => new TenantInput(s.Run, s.Tenant, s.Body), static s => s.Deadline, static (s, r) => s with { Value = r }),
        Finish("done"),
    ];
}

[JsonSourceGenerationOptions(PropertyNamingPolicy = JsonKnownNamingPolicy.CamelCase)]
[JsonSerializable(typeof(TenantState))]
[JsonSerializable(typeof(TenantInput))]
[JsonSerializable(typeof(string))]
[JsonSerializable(typeof(DateTimeOffset))]
[JsonSerializable(typeof(int))]
internal sealed partial class TenantJson : JsonSerializerContext;

/// <summary>What gives the quiet tenants their share of the pool.</summary>
internal enum TenantPolicy
{
    /// <summary>The default rotation between tenants, with a limit for each tenant.</summary>
    Cap,

    /// <summary>The control: one queue in start order, and no limit.</summary>
    Fifo,

    /// <summary>The relaxed rotation, and no limit.</summary>
    Relaxed,

    /// <summary>The relaxed rotation, with a limit for each fairness key.</summary>
    Keyed,
}

/// <summary>
/// One tenant holds a backlog while the quiet tenants send open-loop work. All producers fill the first backlog, and then each load has half of them. A noisy run has an
/// index from <see cref="FirstNoisy"/>, and quiet run <c>i</c> belongs to tenant <c>i % quiet_tenants</c>.
/// </summary>
internal sealed class TenantWork(SuiteContext cell, TenantPolicy policy) : SuiteWork
{
    private const int FirstNoisy = 1_000_000_000;
    private const string Noisy = "noisy";

    private static readonly SuiteService Shared = new(
        TenantService.CompiledService, TenantJson.Default.Options, new TenantServiceContinuationBindings(TenantJson.Default.Options).Activate);

    private readonly int _tenants = cell.Cell.Int("quiet_tenants");
    private readonly int _cap = cell.Cell.Int("per_tenant_cap");
    private readonly int _delayMs = cell.Cell.Int("handler_delay_ms");
    private readonly SuiteLoad _quiet = new(cell.Profile, cell.Load.Producers / 2) { Name = "quiet runs" };
    private readonly SuiteLoad _noisy = new(cell.Profile, cell.Load.Producers / 2) { Name = "noisy runs" };
    private readonly ConcurrentDictionary<string, HandlerLog> _served = new();

    /// <summary>Holds the handlers of the probe.</summary>
    private SemaphoreSlim _gate = new(int.MaxValue);

    public override SuiteService Service => Shared;

    /// <summary>The settings of the relaxed rotation. The server arms read the same ones.</summary>
    private DurableRelaxedPriority Relaxation => new(cell.Cell.Int("relaxed_selectors"), cell.Cell.Int("relaxed_stripes"));

    private bool Capped => policy is TenantPolicy.Cap or TenantPolicy.Keyed;

    public override ServiceDefinition Configure(ServiceDefinition graph) => graph with
    {
        Pools = [graph.Pools.Single() with
        {
            Ordering = policy switch
            {
                TenantPolicy.Cap => PoolOrdering.TenantRotation,
                TenantPolicy.Fifo => PoolOrdering.FirstInFirstOut,
                _ => PoolOrdering.TenantRotationRelaxedPriority,
            },
            FairnessKey = policy == TenantPolicy.Keyed ? graph.Pools.Single().FairnessKey : null,
        }],
    };

    public override AllocationLimits Limits(int slots) => policy switch
    {
        TenantPolicy.Cap => new() { Pool = slots, PerTenant = _cap },
        TenantPolicy.Fifo => new() { Pool = slots, PerTenant = slots, FirstInFirstOut = true },
        TenantPolicy.Relaxed => new() { Pool = slots, PerTenant = slots, RelaxedPriority = Relaxation },
        _ => new() { Pool = slots, PerTenant = slots, RelaxedPriority = Relaxation, FairnessKey = new() { Pending = int.MaxValue, Concurrency = _cap } },
    };

    public override IEnumerable<DurableFairnessBinding> Fairness(CompiledService service) => policy == TenantPolicy.Keyed
        ? [DurableFairnessBinding.Create(service.Digest, SuiteHost.PoolKey, service.Dispatcher.Pools.Single().FairnessKey!.Id,
            new Schema<TenantInput>(TenantService.InputSchema), TenantJson.Default.TenantInput, TenantService.KeyOf)]
        : [];

    public override void Bind(SuiteHost host, DurableWorkerHandlerBuilder worker) =>
        worker.Bind(TenantService.Jobs.ServeV1, (_, input, _, cancellationToken) => host.HandleAsync(input.Run, 0, "serve", 1, true, async () =>
        {
            using (_served.GetOrAdd(input.Tenant, static _ => new HandlerLog()).Enter(input.Run, "serve", 1))
            {
                await _gate.WaitAsync(cancellationToken);
                await SuiteDelay.WaitAsync(_delayMs, cancellationToken);
                return input.Run;
            }
        }));

    /// <summary>The warm-up has the indexes of the quiet runs, and its last share goes to the noisy tenant.</summary>
    public override Task StartAsync(SuiteHost host, string scope, int run, DateTimeOffset due) =>
        StartForAsync(host, scope, run, scope.StartsWith(SuiteDriver.Warm, StringComparison.Ordinal) && run % (_tenants + 1) == _tenants ? Noisy : TenantOf(run));

    public override void Returned(SuiteLoad load, int run)
    {
        if (run >= FirstNoisy)
        {
            _noisy.RunReturned(run - FirstNoisy);
        }
    }

    public override void NameFinished(SuiteHost host)
    {
        base.NameFinished(host);
        (host.Cell.Load.Beside, _quiet.Beside) = (_quiet, _noisy);
        _quiet.Finished = async _ => (await host.FinishedAsync(SuiteDriver.Run)).Where(run => run < FirstNoisy);
        _noisy.Finished = async _ => (await host.FinishedAsync(SuiteDriver.Run)).Where(run => run >= FirstNoisy).Select(run => run - FirstNoisy);
    }

    public override IEnumerable<int> Runs(SuiteLoad load) => [.. Enumerable.Range(0, load.Started + _quiet.Started), .. Enumerable.Range(FirstNoisy, _noisy.Started)];

    public override IEnumerable<WantRun> Want(int run) => [new(string.Empty, "tenant", "Succeeded", run, "serve end", "serve")];

    public override async Task DriveAsync(SuiteHost host)
    {
        await _noisy.BacklogAsync(cell.Cell.Depth, cell.Cell.Int("noisy_low_water"), run => StartNoisyAsync(host, run), () => _quiet.OpenAsync(
            _tenants * cell.Cell.Number("quiet_rate_per_s"), cell.Cell.Number("ramp_s"), cell.Cell.Number("window_s"), run => StartAsync(host, SuiteDriver.Run + run, run, default)));
        await DrainAsync(host);
    }

    public override void Measure(SuiteHost host, SuiteRow row, IReadOnlyCollection<RunTimes> runs) => SuiteTenants.Set(
        row, _quiet, _tenants, _cap, [.. runs.Where(run => run.Run < FirstNoisy)], [.. runs.Where(run => run.Run >= FirstNoisy).Select(run => run with { Run = run.Run - FirstNoisy })]);

    public override async Task<Action<SuiteRow>> CensusAsync(SuiteHost host, IReadOnlyList<StoredRun> runs)
    {
        SuiteCensus.Same("tenants of the runs", Runs(host.Cell.Load).Select(run => (run, TenantOf(run))), await host.ReadAsync(
            "SELECT split_part(scope, '-', 2)::int, tenant FROM bifrost_server.workflow_run WHERE scope LIKE 'run-%'", row => (row.GetInt32(0), row.GetString(1))));
        SuiteCensus.Same("tenants with more handlers than their limit", [], _served.Where(tenant => Capped && tenant.Value.Peak > _cap).Select(tenant => (tenant.Key, tenant.Value.Peak)));
        SuiteCensus.Same("stored payloads", Runs(host.Cell.Load).SelectMany(run => Enumerable.Repeat((run, SuitePayload.Checksum(Payload(run))), 2)), await host.ReadAsync("""
            SELECT split_part(r.scope, '-', 2)::int, left(encode(sha256(convert_to(c.state_envelope::jsonb->>'body', 'UTF8')), 'hex'), 16)
            FROM bifrost_server.workflow_checkpoint c JOIN bifrost_server.workflow_run r USING (run_id) WHERE r.scope LIKE 'run-%'
            """, row => (row.GetInt32(0), row.GetString(1))));
        SuiteCensus.Delayed(Runs(host.Cell.Load).Count(), _delayMs, host.Cell.Log.Bodies);
        return static _ => { };
    }

    /// <summary>
    /// Proves that the pool has the policy of the arm. The noisy tenant starts more runs than there are slots, and none returns. Then one
    /// quiet run starts. A limit keeps slots free for it. Without a limit it waits, and only the first-in-first-out queue serves the earlier runs first.
    /// </summary>
    /// <remarks>A pool without its limit fills the other slots during the wait before the check.</remarks>
    public override async Task<string> ProbeAsync(SuiteHost host)
    {
        int slots = cell.Profile.Int("contract.max_executing_handlers");
        int noisy = 3 * slots;
        int full = Capped ? _cap : slots;
        HandlerLog served = _served.GetOrAdd(Noisy, static _ => new HandlerLog());
        _gate = new SemaphoreSlim(0);
        await _noisy.FixedAsync(noisy, noisy, run => StartNoisyAsync(host, run));
        await UntilAsync(() => served.Entries.Count >= full);
        int quietRun = host.Cell.Load.Started;
        await _quiet.FixedAsync(1, 1, _ => StartAsync(host, SuiteDriver.Run + quietRun, quietRun, default));
        await UntilAsync(() => !Capped || Entries().Any(entry => entry.Run == quietRun));

        await Task.Delay(cell.Profile.Int("contract.settle_ms"));
        int held = served.Entries.Count;
        _gate.Release(noisy + 1);
        await DrainAsync(host);
        int ahead = Entries().OrderBy(entry => entry.EnteredNs).TakeWhile(entry => entry.Run != quietRun).Count(entry => entry.Run >= FirstNoisy);
        bool asAuthored = policy switch
        {
            TenantPolicy.Fifo => ahead >= noisy - slots,
            TenantPolicy.Relaxed => ahead >= slots && ahead <= noisy - slots,
            _ => ahead == _cap,
        };
        return held == full && asAuthored
            ? $", and the {policy} pool gave {held} of {slots} slots to {noisy} noisy runs, and {ahead} of them ran before a quiet run that started after all of them"
            : throw new InvalidOperationException($"The pool does not have the policy {policy}: the noisy tenant had {held} slots, and {ahead} of its {noisy} runs ran before the quiet run.");

        IEnumerable<HandlerEntry> Entries() => host.Cell.Log.Entries;
    }

    private static async Task UntilAsync(Func<bool> done)
    {
        for (int i = 0; !done(); i++)
        {
            await (i < 3000 ? Task.Delay(10) : throw new TimeoutException("The pool did not reach its limit."));
        }
    }

    private Task StartNoisyAsync(SuiteHost host, int run) => StartForAsync(host, SuiteDriver.Run + (FirstNoisy + run), FirstNoisy + run, Noisy);

    private Task StartForAsync(SuiteHost host, string scope, int run, string tenant) =>
        host.StartRunAsync(TenantService.Workflows.TenantV1, new TenantState(run, host.Deadline, 0, tenant, Payload(run)), scope, tenant);

    private Task DrainAsync(SuiteHost host) =>
        _quiet.DrainAsync(async () => await host.CountAsync(SuiteDriver.FinishedSql(this, SuiteDriver.Run)) - _noisy.Started - host.Cell.Load.Started);

    /// <summary>A noisy run has the payload of its index in the noisy load.</summary>
    private string Payload(int run) =>
        SuitePayload.Create(cell.Cell.Text("payload_kind"), cell.Profile.Int("contract.seed"), run % FirstNoisy, cell.Cell.Int("payload_bytes"));

    private string TenantOf(int run) => run >= FirstNoisy ? Noisy : $"quiet-{run % _tenants}";
}

#pragma warning restore BF113
