using System.Security.Cryptography;
using System.Text;
using System.Text.Json;
using Strategos.Durable.Allocation;
using Strategos.Durable.Workflow;
using Strategos.Execution;
using Strategos.Execution.Continuation;
using Wolverine;

namespace Strategos.Durable.Tests;

// Private spike contracts. The transport ID identifies an attempt, EmissionId identifies the application fact.
public sealed record ProbePatchAuthorized(Guid EmissionId, WorkflowRunIdentity Run, long Revision, string End,
    Guid Cursor, Guid Decision, string Actor, string Grant, string Candidate);
public sealed record ProbeRepairClosed(Guid EmissionId, WorkflowRunIdentity Run, long Revision, string End, Guid Cursor,
    Guid Decision, DurableApprovalOutcome Outcome, string? Actor, string Grant);
public sealed record ProbeEmissionReceipt(Guid Id, string Schema, string PayloadDigest, string Payload);
public sealed record ProbePublicationIntent(Guid Id, string Tenant, string Candidate);
public sealed record ProbeCase(Guid Id, Guid AuthorizedBy);
public sealed record ProbePublishPatch(Guid EmissionId);
public sealed record ProbePublisherDelivery(Guid Id, Guid EmissionId);

internal sealed class TerminalEmissionProbe(string activationId) : IWorkflowTerminalWriter
{
    internal const string SpendGate = "authorize-repair";
    internal const string SpendGrant = "assurance.repair.spend";
    internal const string PatchGate = "approve-patch";
    internal const string Grant = "assurance.repair.apply";
    internal const string PatchEnd = "publication-authorized";
    internal const string ClosedEnd = "closed-without-change";
    internal const string PatchSchema = "assurance.patch-authorized.v1";

    internal static string ArtifactDigest { get; } = HashProjectionAssembly();

    private static string HashProjectionAssembly()
    {
        using var file = File.OpenRead(typeof(TerminalEmissionProbe).Assembly.Location);
        return Convert.ToHexStringLower(SHA256.HashData(file));
    }

    public async Task StageAsync(WorkflowTransactionContext context, WorkflowTerminalArrival arrival, CancellationToken ct)
    {
        var run = arrival.Run;
        if (run.Run.ActivationId != activationId || arrival.Approval is not { DecisionId: { } decision } ticket ||
            ticket.Run != run.Run || (ticket.Node, arrival.Grant) is not ((PatchGate, Grant) or (SpendGate, SpendGrant)))
        {
            throw new InvalidOperationException("The terminal projection requires its pinned activation and winning approval.");
        }

        var id = EmissionId(run, arrival.End);
        switch (arrival.End)
        {
            case PatchEnd when ticket is { Node: PatchGate, Outcome: DurableApprovalOutcome.Approved, Actor: { } actor }:
                string candidate = run.State.GetString() ?? throw new JsonException("Missing approved candidate.");
                if (candidate.Length != 64 || candidate.Any(ch => !char.IsAsciiHexDigitLower(ch)))
                {
                    throw new JsonException("The candidate must be a lowercase SHA-256 digest.");
                }

                await EmitAsync(context, id, PatchSchema, new ProbePatchAuthorized(id, run.Run, run.Revision, arrival.End,
                    ticket.Id, decision, actor, Grant, candidate), ct);
                break;
            case ClosedEnd when ticket.Outcome is DurableApprovalOutcome.TimedOut or DurableApprovalOutcome.Rejected:
                await EmitAsync(context, id, "assurance.repair-closed.v1", new ProbeRepairClosed(id, run.Run, run.Revision, arrival.End, ticket.Id,
                    decision, ticket.Outcome.Value, ticket.Actor, arrival.Grant), ct);
                break;
            default:
                throw new InvalidOperationException("No pinned projection matches the terminal and winning decision.");
        }
    }

    internal static async Task EmitAsync<T>(WorkflowTransactionContext context, Guid id, string schema, T message, CancellationToken ct)
        where T : class
    {
        var payload = JsonSerializer.Serialize(message, JsonSerializerOptions.Web);
        context.Documents.Insert(new ProbeEmissionReceipt(id, schema, Digest(payload), payload));
        await context.ObserveWriteAsync("terminal-receipt", ct);
        await context.Outbox.SendAsync(message);
        await context.ObserveWriteAsync("terminal-envelope", ct);
    }

    // The run key includes tenant, scope (also forked rerun scopes), generation and workflow version.
    internal static Guid EmissionId(WorkflowRunDocument run, string end)
    {
        var identity = FormattableString.Invariant($"bifrost:end:v1:{run.Id:N}:{run.Run.ActivationId}:{run.Revision}:{end}");
        return new Guid(SHA256.HashData(Encoding.UTF8.GetBytes(identity)).AsSpan(0, 16));
    }

    internal static Task<ProbePatchAuthorized> RecoverPatchAsync(WorkflowTransactions transactions, WorkflowRunIdentity run,
        Guid cursor, Guid decisionId, CancellationToken ct) =>
        transactions.ExecuteAsync(ExecutionTransaction.Resume, cursor, null, async (context, token) =>
        {
            await PostgresAllocator.LockGenerationAsync(context.Transaction, run.Tenant, run.Scope, token);
            var patch = await ReadPatchAsync(context, run, cursor, token);
            return patch.Decision == decisionId ? patch : throw new InvalidDataException("A different approval won.");
        }, ct);

    internal static async Task<ProbePatchAuthorized> ReadPatchAsync(WorkflowTransactionContext context, WorkflowRunIdentity run,
        Guid cursor, CancellationToken token)
    {
        var finished = await context.Documents.LoadAsync<WorkflowRunDocument>(WorkflowRunDocument.Key(run), token);
        var decision = await context.Documents.LoadAsync<WorkflowApprovalDocument>(cursor, token);
        if (finished?.Run != run || finished.NextNode is not null || decision?.Run != run ||
            decision.Node != PatchGate || decision.Outcome != DurableApprovalOutcome.Approved || decision.DecisionId is null || decision.Actor is null)
        {
            throw new InvalidDataException("The winning approval and terminal run are required.");
        }

        var id = EmissionId(finished, PatchEnd);
        var receipt = await context.Documents.LoadAsync<ProbeEmissionReceipt>(id, token);
        if (receipt is null || receipt.Schema != PatchSchema || receipt.PayloadDigest != Digest(receipt.Payload))
        {
            throw new InvalidDataException("Missing or inconsistent committed emission receipt.");
        }

        var patch = JsonSerializer.Deserialize<ProbePatchAuthorized>(receipt.Payload, JsonSerializerOptions.Web);
        if (patch is null || patch.EmissionId != id || patch.Run != run || patch.Revision != finished.Revision ||
            patch.End != PatchEnd || patch.Cursor != cursor || patch.Decision != decision.DecisionId || patch.Actor != decision.Actor ||
            patch.Grant != Grant || patch.Candidate != finished.State.GetString())
        {
            throw new InvalidDataException("The committed receipt does not identify the approved candidate.");
        }

        return patch;
    }

    internal static string Digest(string text) => Convert.ToHexStringLower(SHA256.HashData(Encoding.UTF8.GetBytes(text)));
}

public static class TerminalProbeCaseHandler
{
    public static Task Handle(ProbePatchAuthorized message, Envelope envelope, WorkflowTransactions transactions, CancellationToken ct) =>
        ConsumeAsync(message, envelope, transactions, ct);

    internal static Task ConsumeAsync(ProbePatchAuthorized message, Envelope? envelope, WorkflowTransactions transactions, CancellationToken ct) =>
        transactions.ExecuteAsync(ExecutionTransaction.Resume, message.EmissionId, envelope, async (context, token) =>
        {
            var run = message.Run;
            var generation = await PostgresAllocator.LockGenerationAsync(context.Transaction, run.Tenant, run.Scope, token);
            var authorized = await TerminalEmissionProbe.ReadPatchAsync(context, run, message.Cursor, token);
            if (authorized != message || (envelope is not null &&
                !envelope.Body.Span.SequenceEqual(JsonSerializer.SerializeToUtf8Bytes(authorized, JsonSerializerOptions.Web))))
            {
                throw new InvalidDataException("The delivered payload conflicts with the original approval or pinned codec.");
            }

            if (generation != run.Generation)
            {
                return false;
            }

            var intent = new ProbePublicationIntent(message.EmissionId, run.Tenant, message.Candidate);
            if (await context.Documents.LoadAsync<ProbePublicationIntent>(intent.Id, token) is { } original)
            {
                return original == intent ? false : throw new InvalidDataException("Conflicting publication intent.");
            }

            context.Documents.Insert(intent);
            context.Documents.Insert(new ProbeCase(WorkflowRunDocument.Key(run), intent.Id));
            await context.Outbox.SendAsync(new ProbePublishPatch(intent.Id));
            return true;
        }, ct);
}

// The probe stops at the publisher boundary. Count each physical delivery by envelope ID.
public static class TerminalProbePublisherHandler
{
    public static Task Handle(ProbePublishPatch command, Envelope envelope, WorkflowTransactions transactions, CancellationToken ct) =>
        transactions.ExecuteAsync(ExecutionTransaction.Resume, command.EmissionId, envelope, (context, _) =>
        {
            context.Documents.Store(new ProbePublisherDelivery(envelope.Id, command.EmissionId));
            return Task.FromResult(true);
        }, ct);
}
