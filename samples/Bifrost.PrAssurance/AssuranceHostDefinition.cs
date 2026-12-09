using Bifrost.Durable.Hosting;
using Bifrost.Durable.Workflow;
using Bifrost.Services.Routes;
using Wolverine;

namespace Bifrost.PrAssurance;

internal static class AssuranceMessages
{
    internal static MessageContract<ReviewAssessed> Assessed { get; } = new(AssuranceCaseHandler.Assessed, 1);
    internal static MessageContract<RepairClosed> Closed { get; } = new(AssuranceCaseHandler.Closed, 1);
    internal static MessageContract<PatchAuthorized> Authorized { get; } = new(AssuranceCaseHandler.Authorized, 1);
}

internal static class AssuranceHostDefinition
{
    private static PostgresQueue Admissions { get; } = new(DurableWorkflowRegistration.AdmissionQueue);
    private static PostgresQueue Outcomes { get; } = new(DurableWorkflowRegistration.OutcomeQueue);
    private static PostgresQueue Cases { get; } = new("assurance_case");

    internal static MartenDefinition Documents { get; } = new("assurance_docs")
    {
        Include = [DurableWorkflowDocuments.Configure],
        Documents = [new Document<AssuranceCaseUpdate>(), new Document<PatchPublicationIntent>()],
    };

    internal static WolverineRole Shared { get; } = new()
    {
        Publish =
        [
            new Publish<DurableAdmissionMessage>(Admissions) { DurableOutbox = true },
            new Publish<DurableOutcomeMessage>(Outcomes) { DurableOutbox = true },
            new Publish<DurableApprovalTimeout>(Outcomes) { DurableOutbox = true },
        ],
    };

    internal static WolverineRole Coordinator { get; } = new()
    {
        Listen = [new(Outcomes) { DurableInbox = true }, new(Cases) { DurableInbox = true }],
        Handlers = [typeof(DurableOutcomeHandler), typeof(DurableApprovalTimeoutHandler), typeof(AssuranceCaseHandler)],
        TerminalMessages = new(Cases)
        {
            Contracts =
            [
                TerminalRoute.For(AssuranceMessages.Assessed),
                TerminalRoute.For(AssuranceMessages.Closed),
                TerminalRoute.For(AssuranceMessages.Authorized),
            ],
            ReaderDigest = AssuranceDefinition.ComponentDigest,
            Json = AssuranceJson.Options,
        },
    };

    internal static WolverineRole Dispatcher { get; } = new()
    {
        Listen = [new(Admissions) { DurableInbox = true }],
        Handlers = [typeof(AssuranceAdmissionHandler)],
    };

    internal static void Apply(WolverineOptions options, string database, AssuranceRole role)
    {
        options.UseBifrostWorkflowPostgresql(database, new DurableWorkflowSchemas { Documents = Documents.Schema, Messages = "assurance_messages", Queues = "assurance_queue" }, Documents.Apply);
        Shared.Apply(options);
        if (role.HasFlag(AssuranceRole.Coordinator))
        {
            Coordinator.Apply(options);
        }

        if (role.HasFlag(AssuranceRole.Dispatcher))
        {
            Dispatcher.Apply(options);
        }
    }
}
