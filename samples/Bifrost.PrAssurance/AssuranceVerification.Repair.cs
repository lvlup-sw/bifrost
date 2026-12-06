using Strategos.Durable.Workflow;

namespace Strategos.PrAssurance;

internal static partial class AssuranceVerification
{
    private static async Task VerifyRepairAsync(AssuranceHost host, ReviewSnapshot snapshot, PrivateEvidence evidence,
        LocalIsolatedLauncher runner, bool authorizeSpend, bool authorizePatch, CancellationToken ct)
    {
        var repair = new AssuranceRepair(host);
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
        Console.WriteLine($"Repair spend approved. Worker launches=1. Candidate={artifact.Sha256}. Patch {outcome}.");
    }
}
