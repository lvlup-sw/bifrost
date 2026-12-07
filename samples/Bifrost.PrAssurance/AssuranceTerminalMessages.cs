using System.Text.Json.Serialization.Metadata;
using Bifrost.Contracts;
using Microsoft.Extensions.DependencyInjection;
using Strategos.Durable.Workflow;
using Strategos.Execution;
using Strategos.Services;
using Wolverine;
using Wolverine.Postgresql;

namespace Strategos.PrAssurance;

/// <summary>The review worker's verified evidence for this head.</summary>
public sealed record ReviewAssessed(Guid EmissionId, ReviewSnapshot Snapshot, ArtifactRefV1 Evidence) : IWorkflowTerminalMessage;

/// <summary>The winning gate closed the repair without publication.</summary>
public sealed record RepairClosed(Guid EmissionId, ReviewSnapshot Snapshot, TerminalApproval Decision) : IWorkflowTerminalMessage;

/// <summary>The apply authority approved the exact isolated worker candidate for this base and head.</summary>
public sealed record PatchAuthorized(Guid EmissionId, ReviewSnapshot Snapshot, ArtifactRefV1 Candidate, TerminalApproval Decision)
    : IWorkflowTerminalMessage;

/// <summary>The case service's record of a terminal message accepted for the current generation.</summary>
public sealed record AssuranceCaseUpdate(Guid Id, Guid RunId, string Schema, string PayloadDigest);

/// <summary>The private candidate and winning authority retained for the trusted patch publisher.</summary>
public sealed record PatchPublicationIntent(Guid Id, ReviewSnapshot Snapshot, ArtifactRefV1 Candidate, TerminalApproval Decision);

/// <summary>Accepts each committed terminal occurrence once for its current case.</summary>
public static class AssuranceCaseHandler
{
    internal const string Assessed = "assurance.review-assessed.v1";
    internal const string Closed = "assurance.repair-closed.v1";
    internal const string Authorized = "assurance.patch-authorized.v1";

    internal static void Register(WolverineOptions options)
    {
        Register<ReviewAssessed>(options, Assessed);
        Register<RepairClosed>(options, Closed);
        Register<PatchAuthorized>(options, Authorized);
        options.ListenToPostgresqlQueue("assurance_case").UseDurableInbox();
        options.Discovery.IncludeType(typeof(AssuranceCaseHandler));
    }

    /// <summary>Records the assessment and its evidence.</summary>
    public static Task Handle(ReviewAssessed message, Envelope envelope, WorkflowTransactions transactions, CancellationToken ct) =>
        RecordAsync(message, Assessed, envelope, transactions, ct);

    /// <summary>Records the gate that closed the repair.</summary>
    public static Task Handle(RepairClosed message, Envelope envelope, WorkflowTransactions transactions, CancellationToken ct) =>
        RecordAsync(message, Closed, envelope, transactions, ct);

    /// <summary>Records the exact candidate authorized for publication.</summary>
    public static Task Handle(PatchAuthorized message, Envelope envelope, WorkflowTransactions transactions, CancellationToken ct) =>
        RecordAsync(message, Authorized, envelope, transactions, ct);

    private static void Register<T>(WolverineOptions options, string schema) where T : class, IWorkflowTerminalMessage
    {
        options.Services.AddWorkflowTerminalMessage(schema, 1, AssuranceDefinition.ComponentDigest(schema),
            (JsonTypeInfo<T>)AssuranceJson.Options.GetTypeInfo(typeof(T)));
        options.PublishMessage<T>().ToPostgresqlQueue("assurance_case").UseDurableOutbox();
    }

    private static Task RecordAsync(IWorkflowTerminalMessage message, string schema, Envelope envelope, WorkflowTransactions transactions, CancellationToken ct) =>
        transactions.ExecuteAsync(ExecutionTransaction.Resume, message.EmissionId, envelope, async (context, token) =>
        {
            var receipt = await WorkflowEmissionReceipt.ReadCurrentAsync(context, message.EmissionId, envelope.Body, token);
            if (receipt is null)
            {
                return false;
            }

            if (receipt.Schema != schema || receipt.MessageVersion != 1)
            {
                throw new InvalidDataException("The terminal contract differs from the committed receipt.");
            }

            var update = new AssuranceCaseUpdate(receipt.Id, receipt.Completion.RunId, schema, receipt.PayloadDigest);
            if (await context.Documents.LoadAsync<AssuranceCaseUpdate>(receipt.Id, token) is { } existing)
            {
                return existing == update ? false : throw new InvalidDataException("Conflicting terminal message.");
            }

            if (message is PatchAuthorized patch)
            {
                if (patch.Snapshot.Tenant != receipt.Completion.Tenant || patch.Snapshot.Scope != receipt.Completion.Scope ||
                    patch.Snapshot.Generation != receipt.Completion.Generation || patch.Decision != receipt.Completion.Approval ||
                    patch.Decision is not { Node: "approve-patch", Grant: RepairFinding.ApplyGrant, Outcome: "Approved" })
                {
                    throw new InvalidDataException("The candidate and its approval must belong to this case.");
                }

                context.Documents.Insert(new PatchPublicationIntent(receipt.Id, patch.Snapshot, patch.Candidate, patch.Decision));
            }

            context.Documents.Insert(update);
            return true;
        }, ct);
}
