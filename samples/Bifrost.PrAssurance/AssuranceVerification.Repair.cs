using System.Text.Json;
using Marten;
using Microsoft.Extensions.DependencyInjection;
using Bifrost.Durable.Workflow;
using Bifrost.Execution.Continuation;
using Bifrost.Services;

namespace Bifrost.PrAssurance;

internal static partial class AssuranceVerification
{
    private static async Task VerifyRepairAsync(AssuranceHost host, string database, ReviewSnapshot snapshot, PrivateEvidence evidence,
        LocalIsolatedLauncher runner, bool authorizeSpend, bool authorizePatch, CancellationToken ct)
    {
        var repair = new AssuranceRepair(host);
        var reviewRun = AssuranceDefinition.Run(snapshot, host.Service.Digest);
        var reviewed = await ReadDeliveryAsync<ReviewAssessed>(host, reviewRun, AssuranceCaseHandler.Assessed, ct);
        var evidenceState = await host.StateReader().ReadAsync(snapshot, ct);
        Require(reviewed.Message.Snapshot == snapshot && reviewed.Message.Evidence == evidenceState!.Evidence &&
            reviewed.Receipt.Completion is { End: "done", WorkId: not null, InvocationId: not null, OutcomeRevision: > 0, Approval: null },
            "ReviewAssessed must identify the committed review result and worker outcome.");
        var reader = new AssuranceAuthority(Tenant, Installation, [Repository], [AssuranceIngress.Grant]);
        var spender = new AssuranceAuthority(Tenant, Installation, [Repository], [RepairFinding.SpendGrant]);
        var approver = new AssuranceAuthority(Tenant, Installation, [Repository], [RepairFinding.ApplyGrant]);
        var foreign = new AssuranceAuthority(Tenant, Installation + 1, [Repository], [AssuranceIngress.Grant]);
        await UnauthorizedAsync(() => repair.StartAsync(snapshot, foreign, "reviewer", ct));
        var previousStarts = runner.Starts;
        var started = await repair.StartAsync(snapshot, reader, "reviewer", ct);
        var replayedStart = await repair.StartAsync(snapshot, reader, "reviewer", ct);
        var spend = await repair.StatusAsync(snapshot, reader, ct);
        Require(started == replayedStart && started.FirstInvocation is null && spend.NextNode == "authorize-repair" &&
            spend.CursorId.HasValue && runner.Starts == previousStarts, "The repair must park before launching a worker.");

        await using var viewer = await ViewerProof.OpenAsync(database, snapshot, ct);
        await viewer.ObserveAsync("ApprovalOpened", "authorize-repair", ct);

        var spendCursor = spend.CursorId!.Value;
        await UnauthorizedAsync(() => repair.DecideAsync(snapshot, approver, RepairFinding.ApplyGrant, "approver",
            spendCursor, Guid.NewGuid(), true, ct));
        var spendId = Guid.NewGuid();
        var spent = await repair.DecideAsync(snapshot, spender, RepairFinding.SpendGrant, "budget-owner", spendCursor, spendId, authorizeSpend, ct);
        var repeated = await repair.DecideAsync(snapshot, spender, RepairFinding.SpendGrant, "budget-owner", spendCursor, spendId, authorizeSpend, ct);
        Require(spent.Receipt is { Actor: "budget-owner" } && spent.Receipt.DecisionId == spendId && repeated.Receipt == spent.Receipt &&
            repeated.NextIntent?.InvocationId == spent.NextIntent?.InvocationId, "Spend decision replay changed its receipt or successor.");
        if (!authorizeSpend)
        {
            var closed = await repair.StatusAsync(snapshot, reader, ct);
            Require(spent.Receipt!.Outcome == DurableApprovalOutcome.Rejected && spent.NextIntent is null &&
                closed.NextNode is null && AssuranceJson.Read<RepairState>(closed.State).Candidate is null &&
                runner.Starts == previousStarts, "Rejected spend launched work or produced a candidate.");
            await VerifyClosureAsync(closed.Run, spendId, spendCursor, RepairFinding.SpendGrant, "budget-owner");
            await viewer.VerifyTerminalAsync(AssuranceCaseHandler.Closed, hasWorker: false, ct);
            Console.WriteLine("Repair spend rejected. Worker launches=0.");
            return;
        }

        Require(spent.Receipt!.Outcome == DurableApprovalOutcome.Approved && spent.NextIntent?.Node == "prepare-patch",
            "The spend gate must release the declared repair job.");
        var patch = await WaitForAsync(async () =>
        {
            var row = await repair.StatusAsync(snapshot, reader, ct);
            return row.NextNode == "approve-patch" ? row : null;
        }, "repair candidate awaiting approval", ct);
        await viewer.ObserveAsync("ApprovalOpened", "approve-patch", ct);
        Require(await ReadEmissionAsync(host, patch.Run, ct) is null,
            "Spend approval must park at the apply gate before emitting a terminal message.");

        var state = AssuranceJson.Read<RepairState>(patch.State);
        var artifact = state.Candidate?.Artifact ?? throw new InvalidOperationException("The reducer lost the worker result.");
        var candidate = await evidence.ReadAsync<PatchCandidate>(artifact, ct);
        Require(candidate.Snapshot == snapshot && candidate.Finding == "summary-tabs" && candidate.OriginalDigest == AssuranceIdentity.Digest(state.Summary) &&
            candidate.Proposed == state.Summary.Replace('\t', ' ') && candidate.Proposed != state.Summary &&
            runner.Starts == previousStarts + 1, "The repair worker must produce one verified candidate for this head.");

        var applyCursor = patch.CursorId!.Value;
        await UnauthorizedAsync(() => repair.DecideAsync(snapshot, spender, RepairFinding.SpendGrant, "budget-owner",
            applyCursor, Guid.NewGuid(), true, ct));
        var applyId = Guid.NewGuid();
        var decided = await repair.DecideAsync(snapshot, approver, RepairFinding.ApplyGrant, "patch-owner", applyCursor, applyId, authorizePatch, ct);
        var replay = await repair.DecideAsync(snapshot, approver, RepairFinding.ApplyGrant, "patch-owner", applyCursor, applyId, authorizePatch, ct);
        var terminal = await repair.StatusAsync(snapshot, reader, ct);
        var outcome = authorizePatch ? DurableApprovalOutcome.Approved : DurableApprovalOutcome.Rejected;
        Require(decided.Receipt is { Actor: "patch-owner" } && decided.Receipt.DecisionId == applyId && decided.Receipt.Outcome == outcome &&
            replay.Receipt == decided.Receipt && decided.NextIntent is null && terminal.NextNode is null &&
            AssuranceJson.Read<RepairState>(terminal.State).Candidate == state.Candidate && runner.Starts == previousStarts + 1,
            "The patch decision must close the same candidate exactly once.");
        if (authorizePatch)
        {
            var authorized = await ReadDeliveryAsync<PatchAuthorized>(host, terminal.Run, AssuranceCaseHandler.Authorized, ct);
            Require(authorized.Message is { Decision: { Grant: RepairFinding.ApplyGrant, Outcome: "Approved", Actor: "patch-owner" } } &&
                authorized.Message.Decision.DecisionId == applyId && authorized.Message.Decision.CursorId == applyCursor &&
                authorized.Message.Candidate == artifact && authorized.Message.Snapshot == snapshot &&
                authorized.Receipt.Completion is { End: "publication-authorized" } completion && completion.Approval == authorized.Message.Decision,
                "PatchAuthorized must carry the candidate approved by the apply authority.");
        }
        else
        {
            await VerifyClosureAsync(terminal.Run, applyId, applyCursor, RepairFinding.ApplyGrant, "patch-owner");
        }

        await viewer.VerifyTerminalAsync(authorizePatch ? AssuranceCaseHandler.Authorized : AssuranceCaseHandler.Closed, hasWorker: true, ct);
        Console.WriteLine($"Repair spend approved. Worker launches=1. Candidate={artifact.Sha256}. Patch {outcome}.");
        async Task VerifyClosureAsync(WorkflowRunIdentity run, Guid decision, Guid cursor, string grant, string actor)
        {
            var closed = await ReadDeliveryAsync<RepairClosed>(host, run, AssuranceCaseHandler.Closed, ct);
            Require(closed.Receipt.Completion.End == "closed-without-change" && closed.Message.Snapshot == snapshot &&
                closed.Message.Decision == closed.Receipt.Completion.Approval &&
                closed.Message.Decision is { Outcome: "Rejected" } winner && winner.DecisionId == decision &&
                winner.CursorId == cursor && winner.Actor == actor && winner.Grant == grant,
                "RepairClosed must identify the winning decision and its original gate.");
        }
    }

    private static async Task<WorkflowEmissionReceipt?> ReadEmissionAsync(AssuranceHost host, WorkflowRunIdentity run, CancellationToken ct)
    {
        await using var command = host.DataSource.CreateCommand(
            """
            SELECT payload::text FROM bifrost_server.workflow_emission_receipt
            WHERE service_schema = $1 AND tenant = $2 AND scope = $3 AND generation = $4
              AND workflow_name = $5 AND workflow_version = $6
            """);
        command.Parameters.AddWithValue(AssuranceHostDefinition.Documents.Schema);
        command.Parameters.AddWithValue(run.Tenant);
        command.Parameters.AddWithValue(run.Scope);
        command.Parameters.AddWithValue(run.Generation);
        command.Parameters.AddWithValue(run.Workflow.Name);
        command.Parameters.AddWithValue(run.Workflow.Version);
        await using var reader = await command.ExecuteReaderAsync(ct);
        if (!await reader.ReadAsync(ct))
        {
            return null;
        }

        var receipt = JsonSerializer.Deserialize<WorkflowEmissionReceipt>(reader.GetString(0), JsonSerializerOptions.Web);
        Require(receipt?.Completion.RunId == WorkflowRunDocument.Key(run) && !await reader.ReadAsync(ct),
            "A run must have exactly one matching terminal receipt.");
        return receipt;
    }

    private static async Task<(T Message, WorkflowEmissionReceipt Receipt)> ReadDeliveryAsync<T>(AssuranceHost host,
        WorkflowRunIdentity run, string schema, CancellationToken ct) where T : class, IWorkflowTerminalMessage
    {
        var documents = host.Services.GetRequiredService<IDocumentStore>();
        var runId = WorkflowRunDocument.Key(run);
        var update = await WaitForAsync(async () =>
        {
            await using var read = documents.QuerySession();
            return await read.Query<AssuranceCaseUpdate>().SingleOrDefaultAsync(row => row.RunId == runId, ct);
        }, schema, ct);
        await using var session = documents.QuerySession();
        var receipt = await ReadEmissionAsync(host, run, ct)
            ?? throw new InvalidOperationException("The delivery has no committed emission receipt.");
        var message = JsonSerializer.Deserialize<T>(receipt.Payload, AssuranceJson.Options)!;
        Require(message.EmissionId == update.Id && receipt.Id == update.Id && update.Schema == schema &&
            receipt is { MessageVersion: 1 } && receipt.Schema == schema && receipt.PayloadDigest == update.PayloadDigest &&
            receipt.CodecDigest == AssuranceDefinition.ComponentDigest(schema) && receipt.Completion.Tenant == run.Tenant &&
            receipt.Completion.Scope == run.Scope && receipt.Completion.Generation == run.Generation &&
            receipt.Completion.Workflow == run.Workflow && receipt.Completion.GraphDigest == host.Service.Digest &&
            receipt.Completion.ActivationId == host.Services.GetRequiredService<WorkflowActivationCatalog>().Current.Manifest.Identity,
            "The case handler and emitting coordinator must agree on the immutable terminal occurrence.");
        var intent = await session.LoadAsync<PatchPublicationIntent>(receipt.Id, ct);
        Require(message is PatchAuthorized patch
            ? intent == new PatchPublicationIntent(receipt.Id, patch.Snapshot, patch.Candidate, patch.Decision)
            : intent is null, "Only an authorized candidate may create a patch publication intent.");
        Console.WriteLine($"Delivered {typeof(T).Name} for PR {run.Scope}, generation {run.Generation}, End {receipt.Completion.End}.");
        return (message, receipt);
    }
}
