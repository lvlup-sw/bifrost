using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Linq;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;

using Microsoft.Extensions.DependencyInjection;

using Bifrost.Execution;
using Bifrost.Execution.Scheduling;
using Bifrost.Services;
using R = Bifrost.Services.Routes;
using Bifrost.Services.Compilation;
using Bifrost.Services.Scheduling;

// The handler timed out. A timeout waiting for the smoke case itself fails the probe.
var compiled = RuntimeProbe.CompiledService;
var portable = Require(ServiceCompiler.CompileJson(compiled.PortableJson));
var generated = Bifrost.Generated.ServiceCatalog.For(RuntimeProbe.Name);
Check(portable.Digest == compiled.Digest && generated.GraphDigest == compiled.Digest && generated.Role == "Worker",
    "Installed generator and portable runtime compiled different service identities.");
var dispatcher = RoleArtifacts.ReadDispatcher(RoleArtifacts.Write(portable.Dispatcher), 1, generated.GraphDigest);
var worker = RoleArtifacts.ReadWorker(generated.ManifestJson ?? throw new InvalidOperationException("Worker manifest is missing."), 1, generated.GraphDigest);
var direct = new TypedJob<string, string>(new("direct", 1), RuntimeProbe.Schema, RuntimeProbe.Schema);
var scheduled = new TypedJob<string, string>(new("scheduled", 1), RuntimeProbe.Schema, RuntimeProbe.Schema);
var keyed = new TypedJob<string, string>(new("keyed", 1), RuntimeProbe.Schema, RuntimeProbe.Schema);
var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
var enteredKey = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
var releaseKey = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
var timedCancellation = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
var releaseTimedKey = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
var keyedOrder = new ConcurrentQueue<string>();
var delivered = new TaskCompletionSource<(string Input, string Operation)>(TaskCreationOptions.RunContinuationsAsynchronously);
var bindings = new WorkerBindings(worker, compiled.Digest)
    .Bind(direct, "probe.direct", async (_, input, cancellation) =>
    {
        entered.SetResult();
        await release.Task.WaitAsync(cancellation);
        return input;
    })
    .Bind(scheduled, "probe.scheduled", (context, input, _) =>
    {
        if (input == "report")
        {
            delivered.SetResult((input, context.Operation.Value));
        }

        return ValueTask.FromResult("scheduled:" + input);
    })
    .Bind(keyed, "probe.keyed", async (_, input, cancellation) =>
    {
        keyedOrder.Enqueue(input);
        if (input == "A1")
        {
            enteredKey.SetResult();
            await releaseKey.Task.WaitAsync(cancellation);
        }

        if (input == "A-timeout")
        {
            try
            {
                await releaseTimedKey.Task.WaitAsync(cancellation);
            }
            catch (OperationCanceledException) when (cancellation.IsCancellationRequested)
            {
                timedCancellation.TrySetResult();
                await releaseTimedKey.Task;
                throw;
            }
        }

        return input;
    }).Build();
var deliveryBindings = new LocalScheduleBindings(dispatcher,
    [LocalScheduleBinding.Create("report", "probe.input", scheduled, RuntimeProbe.Project)]);
var clock = new ProbeClock();
await using var local = new LocalDispatcher(dispatcher, bindings, compiled.Digest,
    new Dictionary<string, LocalPoolLimits>
    {
        ["probe"] = new() { Pending = 1, PendingPerTenant = 1, Concurrency = 1 },
        ["keyed"] = new() { Pending = 4, PendingPerTenant = 4, Concurrency = 2, FairnessKey = new() { Pending = 2, Concurrency = 1 } },
    }, clock, capabilities: null, schedules: deliveryBindings,
    fairness: [LocalFairnessBinding.Create("keyed", "probe.key", RuntimeProbe.Schema, RuntimeProbe.KeyOf)]);
local.SetPoolConcurrencyTarget("probe", 0);
var first = local.TryDispatch(direct, Request("busy", "first"));
try
{
    Check(first.Outcome == LocalAdmissionOutcome.Accepted && local.ReadPoolConcurrency("probe") == new LocalPoolConcurrency(0, 0, 1),
        "The installed dispatcher did not queue work with its concurrency target at zero.");
    local.SetPoolConcurrencyTarget("probe", 1);
    await entered.Task.WaitAsync(TimeSpan.FromSeconds(10));
    var second = local.TryDispatch(scheduled, Request("quiet", "second"));
    Check(second.Outcome == LocalAdmissionOutcome.Accepted, "An independent tenant could not enter the pending queue.");
    Check(local.TryDispatch(scheduled, Request("other", "third")).Outcome == LocalAdmissionOutcome.PoolFull,
        "The local dispatcher exceeded its pending limit.");
    local.SetPoolConcurrencyTarget("probe", 0);
    Check(local.ReadPoolConcurrency("probe") == new LocalPoolConcurrency(0, 1, 1),
        "Lowering the active target did not allow the original worker slot to drain.");
    release.TrySetResult();
    Check(await first.Ticket!.Completion.WaitAsync(TimeSpan.FromSeconds(10)) == "first",
        "The retiring slot did not complete its original typed job.");
    using var retirement = new CancellationTokenSource(TimeSpan.FromSeconds(10));
    while (local.ReadPoolConcurrency("probe").Active != 0)
    {
        await Task.Delay(1, retirement.Token);
    }

    Check(!second.Ticket!.Completion.IsCompleted, "The retiring slot ran queued work after the target reached zero.");
    local.SetPoolConcurrencyTarget("probe", 1);
    Check(await second.Ticket.Completion.WaitAsync(TimeSpan.FromSeconds(10)) == "scheduled:second",
        "The installed dispatcher lost queued work when the active target increased.");
    Console.WriteLine("Installed Bifrost local scale-up and worker retirement passed.");
}
finally
{
    release.TrySetResult();
}

try
{
    var held = local.TryDispatch(keyed, Request("one-tenant", "A1"));
    await enteredKey.Task.WaitAsync(TimeSpan.FromSeconds(10));
    var second = local.TryDispatch(keyed, Request("one-tenant", "A2"));
    var third = local.TryDispatch(keyed, Request("one-tenant", "A3"));
    Check(second.Outcome == LocalAdmissionOutcome.Accepted && third.Outcome == LocalAdmissionOutcome.Accepted &&
        local.TryDispatch(keyed, Request("one-tenant", "A4")).Outcome == LocalAdmissionOutcome.FairnessKeyFull,
        "The installed dispatcher did not enforce the arbitrary key pending limit.");
    var other = local.TryDispatch(keyed, Request("one-tenant", "B1"));
    Check(await other.Ticket!.Completion.WaitAsync(TimeSpan.FromSeconds(10)) == "B1" && !held.Ticket!.Completion.IsCompleted,
        "A saturated key consumed the slot available to another key in the same tenant.");
    releaseKey.SetResult();
    await Task.WhenAll(held.Ticket!.Completion, second.Ticket!.Completion, third.Ticket!.Completion).WaitAsync(TimeSpan.FromSeconds(10));
    Check(keyedOrder.Where(value => value[0] == 'A').SequenceEqual(new[] { "A1", "A2", "A3" }),
        "The installed dispatcher did not preserve per-key admission order.");
}
finally
{
    releaseKey.TrySetResult();
}

var smokeDeadline = TimeSpan.FromSeconds(10);
try
{
    var timed = local.TryDispatch(keyed, Request("one-tenant", "A-timeout") with
    {
        AttemptTimeout = TimeSpan.FromMilliseconds(100),
    });
    Check(timed.Outcome == LocalAdmissionOutcome.Accepted, "The timed keyed attempt was not admitted.");
    var timedCompletion = timed.Ticket!.Completion;
    await timedCancellation.Task.WaitAsync(smokeDeadline);

    var successor = local.TryDispatch(keyed, Request("one-tenant", "A-successor"));
    Check(successor.Outcome == LocalAdmissionOutcome.Accepted, "The same-key successor did not queue.");
    var independent = local.TryDispatch(keyed, Request("one-tenant", "B2"));
    Check(independent.Outcome == LocalAdmissionOutcome.Accepted &&
        await independent.Ticket!.Completion.WaitAsync(smokeDeadline) == "B2" &&
        !timedCompletion.IsCompleted && !keyedOrder.Contains("A-successor"),
        "A timed attempt did not keep its original key occupied until the handler exited.");

    releaseTimedKey.TrySetResult();
    try
    {
        await timedCompletion.WaitAsync(smokeDeadline);
        throw new InvalidOperationException("The timed attempt returned successfully.");
    }
    catch (TimeoutException error) when (ReferenceEquals(timedCompletion.Exception?.InnerException, error))
    {
    }

    Check(await successor.Ticket!.Completion.WaitAsync(smokeDeadline) == "A-successor" &&
        keyedOrder.Where(value => value[0] == 'A').SequenceEqual(new[] { "A1", "A2", "A3", "A-timeout", "A-successor" }),
        "The installed dispatcher retried the timeout or lost the same-key successor.");
}
finally
{
    releaseTimedKey.TrySetResult();
}

Console.WriteLine("Installed Bifrost keyed attempt timeout and successor progress passed.");

var scope = new ScheduleScope(RuntimeProbe.Name, "quiet", "report");
var definition = dispatcher.Schedules.Single();
var once = new WorkflowSchedule(scope, definition, compiled.Digest, RuntimeProbe.Now.AddMinutes(-1),
    TimeSpan.Zero, TimeSpan.FromMinutes(1));
var calendarServices = new ServiceCollection();
calendarServices.AddBifrostScheduleCadence(_ => new ProbeCadence());
using var calendars = calendarServices.BuildServiceProvider();
var journal = new InMemoryWorkflowScheduleJournal(new(), calendars.GetRequiredService<WorkflowScheduleCadences>());
Check(await journal.RegisterAsync(once) == ScheduleRegistrationOutcome.Registered &&
    await journal.RegisterAsync(once) == ScheduleRegistrationOutcome.Duplicate,
    "A repeated schedule registration did not preserve its generation.");
var delivery = new LocalScheduleDelivery(journal, local, deliveryBindings, clock);
await delivery.RunDueAsync(1);
await delivery.RunDueAsync(1);
var observed = await delivered.Task.WaitAsync(TimeSpan.FromSeconds(10));
Check(observed == ("report", ScheduleOccurrenceCalculator.OccurrenceId(scope, 1, RuntimeProbe.Now)),
    "Scheduled delivery did not preserve its typed input and original operation key.");
Check(await journal.ClaimAsync(RuntimeProbe.Name, RuntimeProbe.Now, TimeSpan.FromSeconds(1)) is null,
    "A repeated wake produced another occurrence.");

var gap = once with
{
    Definition = definition with
    {
        Cadence = CadenceDefinition.CronExpression("30 2 * * *"),
        TimeZone = "America/New_York",
        Missed = MissedOccurrencePolicy.Coalesce,
    },
    Anchor = new DateTimeOffset(2026, 3, 8, 0, 0, 0, TimeSpan.Zero),
};
Check(ScheduleOccurrenceCalculator.Initialize(gap).NextAt == new DateTimeOffset(2026, 3, 9, 6, 30, 0, TimeSpan.Zero),
    "The portable calendar scheduled a nonexistent local time.");
var fold = gap with
{
    Definition = gap.Definition with { Cadence = CadenceDefinition.CronExpression("30 1 * * *") },
    Anchor = new DateTimeOffset(2026, 11, 1, 4, 0, 0, TimeSpan.Zero),
};
var plan = ScheduleOccurrenceCalculator.Reconcile(ScheduleOccurrenceCalculator.Initialize(fold), fold.Anchor.AddMinutes(165));
Check(plan.Occurrences is [{ NominalAt: var instant }] && instant == new DateTimeOffset(2026, 11, 1, 5, 30, 0, TimeSpan.Zero) &&
    plan.State.NextAt == new DateTimeOffset(2026, 11, 2, 6, 30, 0, TimeSpan.Zero),
    "The portable calendar did not choose the earlier fold instant once.");
Console.WriteLine("Installed Bifrost dispatch, arbitrary keys, and portable scheduling passed.");

static CompiledService Require(ServiceCompilation result) => result.Service ??
    throw new InvalidOperationException(string.Join('\n', result.Diagnostics));

static void Check(bool passed, string reason)
{
    if (!passed)
    {
        throw new InvalidOperationException(reason);
    }
}

static LocalDispatchRequest<string> Request(string tenant, string input) =>
    new(tenant, Guid.NewGuid(), new(input), RuntimeProbe.Now.AddMinutes(1), input);

internal sealed class ProbeClock : TimeProvider
{
    public override DateTimeOffset GetUtcNow() => RuntimeProbe.Now;
}

[Bifrost.Services.Service("native-runtime-probe")]
public static partial class RuntimeProbe
{
    public const string Name = "native-runtime-probe";
    public static readonly DateTimeOffset Now = new(2038, 4, 27, 5, 0, 0, TimeSpan.Zero);
    public static readonly Schema<string> Schema = new("probe.value.v1");

    public static R.Pool Probe { get; } = new("probe");

    public static R.Pool KeyedPool { get; } = new("keyed")
    {
        PerTenantConcurrency = 2,
        FairnessKey = new R.PoolKeySelector<string>("probe.value.v1", KeyOf),
    };

    public static R.Job<string, string> Direct { get; } = new("direct", 1)
        { InputSchema = "probe.value.v1", ResultSchema = "probe.value.v1", Pool = Probe, HandlerKey = "probe.direct" };

    public static R.Job<string, string> Scheduled { get; } = new("scheduled", 1)
        { InputSchema = "probe.value.v1", ResultSchema = "probe.value.v1", Pool = Probe, HandlerKey = "probe.scheduled" };

    public static R.Job<string, string> Keyed { get; } = new("keyed", 1)
        { InputSchema = "probe.value.v1", ResultSchema = "probe.value.v1", Pool = KeyedPool, HandlerKey = "probe.keyed" };

    public static R.Schedule<string> Report { get; } = new("report", 1)
    {
        Target = Scheduled,
        Cadence = CadenceDefinition.Custom("utc-once", 1, "\"2038-04-27T05:00:00Z\"", TimeSpan.FromSeconds(1)),
        Input = Project,
    };

    [R.Binding("probe.input")]
    public static string Project(ScheduleOccurrence occurrence) => occurrence.Schedule;

    [R.Binding("probe.key")]
    public static string KeyOf(string input) => input[..1];
}

internal sealed class ProbeCadence : IWorkflowScheduleCadence
{
    public VersionedKey Key { get; } = new("utc-once", 1);

    public void Validate(JsonElement payload, TimeSpan minimumSpacing)
    {
        _ = payload.GetDateTimeOffset();
    }

    public DateTimeOffset? Next(JsonElement payload, DateTimeOffset exclusiveAfter)
    {
        var due = payload.GetDateTimeOffset();
        return due > exclusiveAfter ? due : null;
    }
}
