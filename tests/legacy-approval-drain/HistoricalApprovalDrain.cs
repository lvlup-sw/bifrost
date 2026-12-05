using System.Diagnostics;

using Bifrost.Core;
using Bifrost.Durable.PostgreSql;
using Bifrost.Execution.Continuation;

namespace Bifrost.Durable.Workflow.Tests;

/// <summary>Drives the historical workflow roles and captures their committed PostgreSQL states.</summary>
public sealed partial class DurableApprovalTests
{
    /// <summary>Finishes an original unbounded approval and its first work after process replacement.</summary>
    /// <param name="portable">Whether the original run was registered with portable allocation.</param>
    /// <returns>The asynchronous rehearsal.</returns>
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task DrainTheOriginalApprovalAcrossHostRestart(bool portable)
    {
        var root = Environment.GetEnvironmentVariable("BIFROST_APPROVAL_EVIDENCE")!;
        var carrier = portable ? "portable" : "legacy";
        var service = Compile(null);
        await using var db = await PostgresTestDatabase.CreateAsync();
        Task<WorkflowTestHost> StartOriginalAsync() => WorkflowTestHost.StartAsync(portable: portable,
            suppliedService: service, suppliedBindings: new WorkflowFixture(), existingDatabase: db);

        WorkflowRunDocument open;
        Guid cursor;
        await using (var original = await StartOriginalAsync())
        {
            open = await OpenAsync(original);
            cursor = open.CursorId!.Value;
            await using var docs = original.Documents.LightweightSession();
            docs.Delete<WorkflowApprovalDocument>(cursor);
            await docs.SaveChangesAsync();
            await SnapshotAsync("open", original);
        }

        await using var restarted = await StartOriginalAsync();
        var held = restarted.Harness.StopAt(new(Bifrost.Execution.ExecutionTransaction.Request,
            Bifrost.Execution.TransactionMoment.BeforeCommit, cursor.ToString("N")));
        var decision = restarted.Coordinator.DecideApprovalAsync(open.Run, cursor, true, Granted);
        try
        {
            await held.Reached.WaitAsync(Wait);
            await SnapshotAsync("uncommitted", restarted);
        }
        finally
        {
            held.Interrupt();
        }

        await Assert.That(async () => await decision.WaitAsync(Wait)).Throws<Bifrost.Testing.CheckpointInterruptedException>();
        await Assert.ThrowsAsync<UnauthorizedAccessException>(() => restarted.Coordinator.DecideApprovalAsync(
            open.Run, cursor, false, new HashSet<string>()));
        var successor = (await restarted.Coordinator.DecideApprovalAsync(open.Run, cursor, false, Granted))!;
        await Assert.That(successor.Node).IsEqualTo("rejected");
        var delivery = await restarted.Deliveries.Admissions.ReadAsync().AsTask().WaitAsync(Wait);
        await restarted.Dispatcher.AdmitAsync(delivery.Message, delivery.Envelope);
        delivery.Release();
        await SnapshotAsync("admitted", restarted);
        var result = WorkflowFixture.WorkResult("original-completion");
        if (portable)
        {
            var claim = (await restarted.Portable!.TryClaimAsync(restarted.Pool, TimeSpan.FromMinutes(1)))!;
            await restarted.Writer.FinishAsync(claim, DurableDispatchOutcome.Succeeded("original-result"), result);
        }
        else
        {
            var claim = await restarted.ClaimAsync();
            await restarted.Writer.FinishAsync(successor.Address, claim, AttemptOutcome.Succeeded("original-result"), result);
        }

        var notice = await restarted.Deliveries.Outcomes.ReadAsync().AsTask().WaitAsync(Wait);
        await restarted.Coordinator.ResumeAsync(notice.Message.Notification, notice.Envelope);
        notice.Release();
        await Assert.That(await restarted.Coordinator.DecideApprovalAsync(open.Run, cursor, false, Granted)).IsNull();
        await Assert.That(await CountVisitsAsync(restarted)).IsEqualTo(1L);
        await SnapshotAsync("drained", restarted);

        async Task SnapshotAsync(string stage, WorkflowTestHost host)
        {
            const string sql = """
                SELECT jsonb_build_object(
                  'runs',(SELECT jsonb_agg(data) FROM workflow_documents.mt_doc_workflowrundocument),
                  'approvals',(SELECT jsonb_agg(data) FROM workflow_documents.mt_doc_workflowapprovaldocument),
                  'visits',(SELECT jsonb_agg(data) FROM workflow_documents.mt_doc_workflowvisitdocument),
                  'generation',(SELECT jsonb_agg(to_jsonb(g)) FROM bifrost_durable.workflow_generation g),
                  'intents',(SELECT jsonb_agg(to_jsonb(i)) FROM bifrost_durable.workflow_intent i),
                  'outcomes',(SELECT jsonb_agg(to_jsonb(o)) FROM bifrost_durable.workflow_outcome o))::text
                """;
            var json = (await host.ReadScalarAsync<string>(sql))!;
            File.WriteAllText(Path.Combine(root, carrier + "-" + stage + ".json"), json);
            if (Environment.GetEnvironmentVariable("BIFROST_LEGACY_DRAIN_TOOL") is { } executable)
            {
                using var process = new Process { StartInfo = new(executable) { UseShellExecute = false } };
                string[] args = ["verify-approval-drain", WorkflowTestHost.DocumentSchema, open.Id.ToString("D"), cursor.ToString("D"), open.Run.GraphDigest];
                foreach (var value in args)
                {
                    process.StartInfo.ArgumentList.Add(value);
                }

                process.StartInfo.Environment["BIFROST_SCHEMA_CONNECTION"] = host.ConnectionString;
                process.Start();
                await process.WaitForExitAsync();
                await Assert.That(process.ExitCode).IsEqualTo(stage == "drained" ? 0 : 1);
            }
        }
    }
}
