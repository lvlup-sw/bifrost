using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading.Tasks;

using Strategos.Builders;
using Strategos.Execution;
using Strategos.Execution.Scheduling;
using Strategos.Services;
using Strategos.Services.Compilation;
using Strategos.Services.Scheduling;

var builder = Service.Create(RuntimeProbe.Name);
RuntimeProbe.Define(builder);
var compiled = Require(ServiceCompiler.Compile(builder.Build()));
var portable = Require(ServiceCompiler.CompileJson(compiled.PortableJson));
var generated = Strategos.Generated.ServiceCatalog.For(RuntimeProbe.Name);
Check(portable.Digest == compiled.Digest && generated.GraphDigest == compiled.Digest && generated.Role == "Worker",
    "Installed generator and portable runtime compiled different service identities.");
var dispatcher = RoleArtifacts.ReadDispatcher(RoleArtifacts.Write(portable.Dispatcher), 1, generated.GraphDigest);
var worker = RoleArtifacts.ReadWorker(generated.ManifestJson, 1, generated.GraphDigest);
var direct = new TypedJob<string, string>(new("direct", 1), RuntimeProbe.Schema, RuntimeProbe.Schema);
var scheduled = new TypedJob<string, string>(new("scheduled", 1), RuntimeProbe.Schema, RuntimeProbe.Schema);
var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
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
    }).Build();
var deliveryBindings = new LocalScheduleBindings(dispatcher,
    [LocalScheduleBinding.Create("report", "probe.input", scheduled, RuntimeProbe.Project)]);
var clock = new ProbeClock();
await using var local = new LocalDispatcher(dispatcher, bindings, compiled.Digest,
    new Dictionary<string, LocalPoolLimits> { ["probe"] = new(1, 1, 1, TimeSpan.Zero) }, clock, schedules: deliveryBindings);
var first = local.TryDispatch(direct, Request("busy", "first"));
try
{
    await entered.Task.WaitAsync(TimeSpan.FromSeconds(10));
    var second = local.TryDispatch(scheduled, Request("quiet", "second"));
    Check(second.Outcome == LocalAdmissionOutcome.Accepted, "An independent tenant could not enter the pending queue.");
    Check(local.TryDispatch(scheduled, Request("other", "third")).Outcome == LocalAdmissionOutcome.PoolFull,
        "The local dispatcher exceeded its pending limit.");
    release.TrySetResult();
    Check(await first.Ticket!.Completion.WaitAsync(TimeSpan.FromSeconds(10)) == "first" &&
        await second.Ticket!.Completion.WaitAsync(TimeSpan.FromSeconds(10)) == "scheduled:second",
        "Versioned jobs with one CLR type did not use their own typed handlers.");
}
finally
{
    release.TrySetResult();
}

var scope = new ScheduleScope(RuntimeProbe.Name, "quiet", "report");
var definition = dispatcher.Schedules.Single();
var once = new WorkflowSchedule(scope, definition, compiled.Digest, RuntimeProbe.Now.AddMinutes(-1),
    TimeSpan.Zero, TimeSpan.FromMinutes(1));
var journal = new InMemoryWorkflowScheduleJournal();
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
Console.WriteLine("Installed Bifrost dispatch and portable scheduling passed.");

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

[Strategos.Services.Service("native-runtime-probe")]
public static partial class RuntimeProbe
{
    public const string Name = "native-runtime-probe";
    public static readonly DateTimeOffset Now = new(2038, 4, 27, 5, 0, 0, TimeSpan.Zero);
    public static readonly Schema<string> Schema = new("probe.value.v1");

    public static void Define(ServiceBuilder service)
    {
        var schema = new Schema<string>("probe.value.v1");
        var pool = service.Pool("probe");
        service.Job("direct", 1, schema, schema).In(pool).Handler("probe.direct");
        var scheduled = service.Job("scheduled", 1, schema, schema).In(pool).Handler("probe.scheduled");
        service.Schedule("report", 1, scheduled, CadenceDefinition.Once(new DateTimeOffset(2038, 4, 27, 5, 0, 0, TimeSpan.Zero)))
            .Input("probe.input", Project);
    }

    public static string Project(ScheduleOccurrence occurrence) => occurrence.Schedule;
}
