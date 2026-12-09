using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;

using Bifrost.Execution;
using Bifrost.Execution.Scheduling;
using Bifrost.Services.Compilation;
using Bifrost.Services.Scheduling;

using static Bifrost.Samples.RuntimeParity.RuntimeParityCatalog;

namespace Bifrost.Samples.RuntimeParity;

internal sealed partial class ParityScenario
{
    internal async Task RunLocalAsync(CancellationToken ct)
    {
        var anchor = ScheduleOccurrenceCalculator.CanonicalUtc(DateTimeOffset.UtcNow);
        var graph = RuntimeParityCatalog.Compile(installationAnchor: anchor);
        var job = Report.ToTypedJob();
        var running = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var scheduled = new TaskCompletionSource<(JobAttemptContext Context, string Result)>(TaskCreationOptions.RunContinuationsAsynchronously);
        var worker = new WorkerBindings(graph.Worker, graph.Digest)
            .Bind(job, Report.HandlerKey, async (context, input, token) =>
            {
                if (input == "hold")
                {
                    running.TrySetResult();
                    await release.Task.WaitAsync(token);
                }

                string result = Hash(input);
                if (input == Document)
                {
                    scheduled.TrySetResult((context, result));
                }

                return result;
            }).Build();
        var builder = CreateHost();
        builder.Services.AddBifrostHostProfile(HostProfile.Development);
        builder.Services.AddBifrostLocalExecution(graph, worker,
            new Dictionary<string, LocalPoolLimits> { [Reports.Key] = new() { Pending = 1, PendingPerTenant = 1, Concurrency = 1 } },
            schedules: new LocalScheduleBindings(graph.Dispatcher, [LocalScheduleBinding.Create(ScheduleKey, Projection, job, Project)]));
        var host = builder.Build();
        await using var disposal = (IAsyncDisposable)host;
        await host.StartAsync(ct);
        try
        {
            var dispatcher = host.Services.GetRequiredService<LocalDispatcher>();
            PrintTopology(dispatcher.GetRelaxedTopology(Reports.Key));
            var expired = dispatcher.TryDispatch(job, new(this.scope.Tenant, Guid.NewGuid(), new("expired"), anchor, "expired"), ct);
            Require(expired.Outcome == LocalAdmissionOutcome.DeadlineElapsed && expired.Ticket is null,
                "The in-memory dispatcher gave an expired request a work ID.");

            var direct = Dispatch(full ? "hold" : "direct");
            LocalDispatchTicket<string>? queued = null;
            if (full)
            {
                await running.Task.WaitAsync(ct);
                queued = Dispatch("queued");
            }
            else
            {
                Require(await direct.Completion.WaitAsync(ct) == Hash("direct"), "The direct local job failed.");
            }

            var operations = host.Services.GetRequiredService<IWorkflowScheduleOperations>();
            var version = await this.InstallAsync(host.Services.GetRequiredService<IWorkflowScheduleJournal>(),
                operations, graph, anchor, ct);
            var receipt = await this.TriggerAsync(operations, version, requestId, reject: full, report: true, ct);
            if (full)
            {
                Require(!scheduled.Task.IsCompleted && queued?.Completion.IsCompleted == false,
                    "The full local pool ran work after refusing scheduled delivery.");
                release.TrySetResult();
                await direct.Completion.WaitAsync(ct);
                await queued!.Completion.WaitAsync(ct);
            }
            else
            {
                var executed = await scheduled.Task.WaitAsync(ct);
                Require(executed.Context.WorkId == receipt.WorkId && executed.Context.Operation.Value == receipt.Occurrence.Id,
                    "The local scheduled handler ran under a different occurrence.");
                PrintSuccess(executed.Result);
            }

            LocalDispatchTicket<string> Dispatch(string input) => dispatcher.TryDispatch(job,
                new(this.scope.Tenant, Guid.NewGuid(), new(input), DateTimeOffset.UtcNow.AddMinutes(5), input), ct).Ticket
                ?? throw new InvalidOperationException("The local probe could not reserve its direct work.");
        }
        finally
        {
            release.TrySetResult();
            await host.StopAsync(CancellationToken.None);
        }
    }
}
