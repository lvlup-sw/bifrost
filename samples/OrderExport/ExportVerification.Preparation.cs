using System.Text.Json;
using Bifrost.Contracts;
using Bifrost.Durable.Workflow;
using Bifrost.Durable.Workflow.Supervisor;
using Bifrost.Execution.Continuation;
using Bifrost.Services.Compilation;

namespace Bifrost.Samples.OrderExport;

internal static partial class ExportVerification
{
    private static async Task VerifyPreparationPathsAsync(CompiledService graph, string suffix, DurableCoordinator coordinator,
        AttemptSupervisor supervisor, LocalExportWorker runner, ExportPublication publisher, ExportRuntime runtime,
        string sourcePath, string candidates, string destination, CancellationToken ct)
    {
        var source = await CaptureSourceAsync(sourcePath, "warehouse/ready",
            [new("c", 3), new("a", 1), new("a", 2), new("b", 4)], ct);
        foreach (var (mode, preview, approve) in new[] { ("approved", true, true), ("rejected", true, false), ("direct", false, false) })
        {
            await VerifyModeAsync(mode, preview, approve);
        }

        async Task VerifyModeAsync(string mode, bool preview, bool approve)
        {
            var run = new WorkflowRunIdentity(Tenant, $"warehouse:{suffix}:{mode}", 1, OrderExportDefinition.Preparation, graph.Digest);
            var initial = new PrepareExportState(new(mode, 1, DateTimeOffset.UtcNow.AddMinutes(2), source.Identity, source.Rows), preview);
            int before = runner.Starts;
            var publishedDirectory = Path.Combine(destination, run.Tenant, run.Scope);
            Require(await publisher.StartAsync(run, initial with { CheckedRows = 1 }, ct) is WorkflowStartResult.Rejected { Reason: JobStartFailure.Forbidden },
                "Intake must reject caller-supplied preparation results.");
            var start = await publisher.StartAsync(run, initial, ct);
            Require(start is WorkflowStartResult.Accepted, "Warehouse intake must start the preparation workflow.");
            var first = await WaitForCursorAsync(runtime, run, preview ? "preview" : "write", ct);
            var state = first.State.Deserialize(ExportJson.Default.PrepareExportState)
                ?? throw new InvalidOperationException("PrepareExportState deserialized to null.");
            Require(state is { RowCount: 4, TotalQuantity: 10, GroupCount: 3, CheckedRows: 4 },
                "The join, grouping child and paging loop must finish before the first dispatch.");

            var write = first;
            if (preview)
            {
                await CompleteJobAsync(first, "orders.export.preview");
                var gate = await WaitForCursorAsync(runtime, run, "preview-approval", ct);
                var gateState = gate.State.Deserialize(ExportJson.Default.PrepareExportState)
                    ?? throw new InvalidOperationException("Gate PrepareExportState deserialized to null.");
                var report = gateState.Preview
                    ?? throw new InvalidOperationException("Gate PrepareExportState is missing Preview.");
                var json = await File.ReadAllBytesAsync(LocalExportWorker.FilePath(candidates, report.Artifact.Location), ct);
                var contents = JsonSerializer.Deserialize(json, ExportJson.Default.PreviewReport);
                Require(contents?.Batch == mode && contents.RowCount == 4 && contents.Sample.SequenceEqual(source.Rows.Take(3)) &&
                    report.Artifact.Sha256 == LocalExportWorker.Digest(json) && runner.Starts == before + 1,
                    "The preview handler must produce the first three source rows and stop at approval.");
                Require((await publisher.PublishAsync(run, false, false, ct)).Disposition == PublicationDisposition.Waiting,
                    "A private preview cannot authorize publication.");

                var decision = new WorkflowApprovalDecision(Guid.NewGuid(), "warehouse-reviewer", approve,
                    new HashSet<string> { PrepareExport.ApprovalGrant });
                var gateCursorId = gate.CursorId
                    ?? throw new InvalidOperationException("Approval gate is missing CursorId.");
                await ProcessCoordinatorAsync(coordinator, ct, gate, decision, gateCursorId);

                var decided = await coordinator.DecideApprovalAsync(gate.Run, gateCursorId, decision, ct);
                var replay = await coordinator.DecideApprovalAsync(gate.Run, gateCursorId, decision, ct);
                Require(decided.Receipt?.DecisionId == decision.Id && decided.Receipt.Actor == decision.Actor &&
                    decided.Receipt.Outcome == (approve ? DurableApprovalOutcome.Approved : DurableApprovalOutcome.Rejected) &&
                    replay.Receipt == decided.Receipt && replay.NextIntent?.InvocationId == decided.NextIntent?.InvocationId,
                    "Decision replay must recover the recorded outcome and the original successor.");
                if (!approve)
                {
                    var closed = await WaitForCursorAsync(runtime, run, null, ct);
                    var closedState = closed.State.Deserialize(ExportJson.Default.PrepareExportState)
                        ?? throw new InvalidOperationException("Closed PrepareExportState deserialized to null.");
                    Require(decided.NextIntent is null && closedState.Export.Result is null &&
                        closed.CurrentInvocation is null && await runtime.Dispatcher.TryClaimNextAsync(runtime.Pool, ct) is null &&
                        (await publisher.PublishAsync(run, false, false, ct)).Disposition == PublicationDisposition.Waiting &&
                        !Directory.Exists(publishedDirectory) && runner.Starts == before + 1, "Rejection must close without a write visit or publication.");
                    Console.WriteLine("Preview rejected. One preview handler ran. No write job or published CSV.");
                    return;
                }

                write = await WaitForCursorAsync(runtime, run, "write", ct);
                Require(decided.NextIntent is not null && decided.NextIntent.InvocationId == write.CurrentInvocation,
                    "Approval must issue the write visit.");
            }

            await CompleteJobAsync(write, "orders.export.write");
            var final = await WaitForCursorAsync(runtime, run, null, ct);
            var saved = final.State.Deserialize(ExportJson.Default.PrepareExportState)
                ?? throw new InvalidOperationException("Final PrepareExportState deserialized to null.");
            var file = await publisher.PublishAsync(run, false, false, ct);
            var again = await publisher.PublishAsync(run, false, false, ct);
            Require(saved.Export.Result?.Source == source.Identity && (saved.Preview is not null) == preview &&
                file is { Disposition: PublicationDisposition.Created, Path: not null } && again.Disposition == PublicationDisposition.Existing &&
                again.Path == file.Path && Directory.EnumerateFiles(publishedDirectory, "*.csv", SearchOption.AllDirectories).Count() == 1 &&
                await File.ReadAllTextAsync(file.Path, ct) == "order,quantity\na,1\na,2\nb,4\nc,3\n" &&
                runner.Starts == before + (preview ? 2 : 1), "The write handler must publish the pinned CSV exactly once.");
            Console.WriteLine($"Export {mode}. Preview launches={(preview ? 1 : 0)}. Write launches=1. CSV bytes and replay verified.");
        }

        async Task CompleteJobAsync(WorkflowRunDocument cursor, string handler)
        {
            var (claim, intent) = await runtime.ClaimAsync(cursor.CurrentInvocation!.Value, ct);
            Require(intent.Executable?.Handler == handler, "The dispatcher selected the wrong worker binding.");
            var launch = await supervisor.AdvanceAsync(claim, ct);
            Require(launch is { LaunchId: not null, Disposition: SupervisorDisposition.Waiting }, "Expected the selected handler to run.");
            await runner.CompleteAsync(launch.LaunchId.Value, ct);
            Require((await supervisor.AdvanceAsync(claim, ct)).Disposition == SupervisorDisposition.Committed, "Expected a committed worker result.");
        }

        static async ValueTask ProcessCoordinatorAsync(
            DurableCoordinator coordinator,
            CancellationToken ct,
            WorkflowRunDocument gate,
            WorkflowApprovalDecision decision,
            Guid gateCursorId)
        {
            try
            {
                await coordinator.DecideApprovalAsync(gate.Run, gateCursorId,
                    decision with { Grants = new HashSet<string>() }, ct);
                throw new InvalidOperationException("The gate accepted a reviewer without the export grant.");
            }
            catch (UnauthorizedAccessException)
            {
            }
        }
    }

    private static async Task<WorkflowRunDocument> WaitForCursorAsync(ExportRuntime runtime, WorkflowRunIdentity run,
        string? node, CancellationToken ct)
    {
        while (true)
        {
            var saved = await runtime.History.ReadRunAsync(run, ct);
            if (saved is not null && saved.NextNode == node)
            {
                return saved;
            }

            if (saved is { NextNode: null })
            {
                throw new InvalidOperationException($"Export {run.Scope} ended before reaching '{node}'.");
            }

            await Task.Delay(PollInterval, ct);
        }
    }
}
