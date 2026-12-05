using System.Security.Cryptography;
using System.Text;
using System.Text.Json.Serialization;

using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;

using Strategos.Builders;
using Strategos.Execution;
using Strategos.Execution.Scheduling;
using Strategos.Services;
using Strategos.Services.Compilation;
using Strategos.Services.Scheduling;

namespace Strategos.Samples.RuntimeParity;

internal sealed partial class ParityScenario(string requestId, bool full)
{
    private const string ServiceId = "runtime-parity";
    private const string JobPool = "reports";
    private const string ScheduleKey = "daily-report";
    private const string Projection = "report.input";
    private const string Handler = "report.run";
    private const string Document = "A one-page document";
    private static readonly Schema<string> Input = new("report.document");
    private static readonly Schema<string> Output = new("report.digest");
    private readonly ScheduleScope scope = new(ServiceId, $"sample-{Hash(requestId)[..24]}-{(full ? "full" : "normal")}", ScheduleKey);

    private static (CompiledService Compiled, TypedJob<string, string> Job) Compile(DateTimeOffset anchor)
    {
        var service = Service.Create(ServiceId);
        var pool = service.Pool(JobPool).OrderBy(PoolOrdering.TenantRotationRelaxedPriority).PerTenantConcurrency(1);
        var job = service.Job("report", 1, Input, Output).In(pool).Handler(Handler);
        service.Schedule(ScheduleKey, 1, job, CadenceDefinition.Once(anchor.AddHours(1))).Input(Projection, Project);
        var graph = ServiceCompiler.Compile(service.Build()).Service
            ?? throw new InvalidOperationException("The runtime parity graph did not compile.");
        return (graph, TypedJob<string, string>.From(job));
    }

    private static HostApplicationBuilder CreateHost()
    {
        var builder = Host.CreateApplicationBuilder();
        builder.Logging.SetMinimumLevel(LogLevel.Warning);
        return builder;
    }

    private async Task<ScheduleVersion> InstallAsync(IWorkflowScheduleJournal journal, IWorkflowScheduleOperations operations,
        CompiledService graph, DateTimeOffset anchor, CancellationToken ct)
    {
        var spec = new WorkflowSchedule(this.scope, graph.Dispatcher.Schedules.Single(), graph.Digest, anchor,
            TimeSpan.Zero, TimeSpan.FromMinutes(5)) { RejectOnFull = full };
        var registration = await journal.RegisterAsync(spec, ct);
        Require(registration is ScheduleRegistrationOutcome.Registered or ScheduleRegistrationOutcome.Duplicate,
            $"The schedule registration ended as {registration}.");
        var stored = await operations.ReadScheduleAsync(this.scope, ct)
            ?? throw new InvalidOperationException("The installed schedule was not readable.");
        Require(stored.NextAt == anchor.AddHours(1) && stored.Schedule.GraphDigest == graph.Digest &&
            stored.Schedule.RejectOnFull == full, "The read schedule did not retain the original generation and settings.");

        return new(stored.Schedule.Definition.Generation, stored.Revision);
    }

    private async Task<WorkflowOccurrenceReceipt> TriggerAsync(IWorkflowScheduleOperations operations, ScheduleVersion version,
        string request, bool reject, bool report, CancellationToken ct)
    {
        var now = DateTimeOffset.UtcNow;
        var trigger = await operations.TriggerAsync(this.scope, version, request, now, ct);
        Require(trigger.Outcome is ManualScheduleOutcome.Accepted or ManualScheduleOutcome.Duplicate,
            $"Manual trigger ended as {trigger.Outcome}.");
        var occurrenceId = trigger.OccurrenceId ?? throw new InvalidOperationException("Manual trigger did not retain an occurrence ID.");
        var replay = await operations.TriggerAsync(this.scope, version, request, now, ct);
        Require(replay == new ManualScheduleResult(ManualScheduleOutcome.Duplicate, occurrenceId),
            "Replaying the trigger changed its occurrence identity.");
        Require(await operations.ReadOccurrenceAsync(this.scope with { Tenant = "other-tenant" }, occurrenceId, ct) is null,
            "An unrelated tenant could read the occurrence.");
        if (report)
        {
            Console.WriteLine($"trigger={trigger.Outcome}");
            Console.WriteLine($"occurrence_id={occurrenceId}");
        }

        WorkflowOccurrenceReceipt receipt;
        do
        {
            receipt = await operations.ReadOccurrenceAsync(this.scope, occurrenceId, ct)
                ?? throw new InvalidOperationException("The triggered occurrence was not readable.");
            if (receipt.Status == WorkflowOccurrenceStatus.Pending)
            {
                await Task.Delay(25, ct);
            }
        }
        while (receipt.Status == WorkflowOccurrenceStatus.Pending);

        var expected = reject ? WorkflowOccurrenceStatus.Rejected : WorkflowOccurrenceStatus.Delivered;
        Require(receipt.Status == expected && receipt.WorkId.HasValue == !reject, $"Schedule delivery ended as {receipt.Status}.");
        if (report)
        {
            Console.WriteLine($"occurrence_state={receipt.Status}");
            if (receipt.Reason is { } reason) Console.WriteLine($"occurrence_reason={reason}");
            if (receipt.WorkId is { } workId)
            {
                Console.WriteLine($"work_id={workId:D}");
            }
        }

        return receipt;
    }

    private static void PrintTopology(RelaxedDispatchTopology? topology)
    {
        Require(topology is not null, "The selected host must bind the compiled relaxed priority policy.");
        Console.WriteLine("policy=PriorityRelaxed");
        Console.WriteLine($"stripes={topology!.StripeCount}");
    }

    private static void PrintSuccess(string result)
    {
        Require(result == Hash(Document), "The bound job returned a different document digest.");
        Console.WriteLine("work_state=Succeeded");
        Console.WriteLine($"result_ref={result}");
    }

    private static string Project(ScheduleOccurrence _) => Document;

    private static string Hash(string text) => Convert.ToHexStringLower(SHA256.HashData(Encoding.UTF8.GetBytes(text)));

    private static void Require(bool condition, string reason)
    {
        if (!condition)
        {
            throw new InvalidOperationException(reason);
        }
    }
}

[JsonSerializable(typeof(string))]
internal sealed partial class ParityJson : JsonSerializerContext;
