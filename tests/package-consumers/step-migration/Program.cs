using System.Text.Json;
using Microsoft.Extensions.Logging.Abstractions;
using StepMigration;
using Strategos.Contracts;
using Strategos.Models;
using Strategos.Steps;
#if !FLUENT
using Strategos.Steps.Declarations;
#endif

#if !FLUENT
var declared = ClaimReviewWorkflowDefinition.Plan.Steps.OfType<StepReview<ClaimState, OfficerApprover>>().Single();
var example = new ClaimState { Amount = 17 };
Require(declared.PromptFrom!(example) == "Review 17", "Prompt did not evaluate against the supplied state.");
Require(declared.Metadata.Single(m => m.Key == "amount").ValueFrom!(example).Equals(17), "Metadata used the wrong state.");
var dynamicSteps = ClaimReviewWorkflowDefinition.Plan.Steps;
foreach (var fee in new[] { 2, 5 })
{
    dynamicSteps = dynamicSteps.Insert(1, new InlineStep<ClaimState>
    {
        Name = $"Fee{fee}",
        Run = (state, _, _) => Task.FromResult(StepResult<ClaimState>.FromState(state with { Amount = state.Amount + fee })),
    });
}
var dynamicDefinition = new StepPlan<ClaimState> { Steps = dynamicSteps }.Compile("runtime-claim");
var adjustment = example;
foreach (var occurrence in dynamicDefinition.Steps.Where(s => s.IsLambdaStep))
{
    var result = await ((StepDelegate<ClaimState>)occurrence.LambdaDelegate!)(adjustment,
        StepContext.Create(example.WorkflowId, occurrence.StepName, occurrence.StepName), CancellationToken.None);
    adjustment = result.UpdatedState;
}
Require(adjustment.Amount == 24, "Programmatic composition failed to preserve captured delegates.");
#endif
var review = ClaimReviewWorkflowDefinition.Definition;
var gate = review.ApprovalPoints.Single();
Require(gate.ApproverType == typeof(OfficerApprover), "Officer approval missing.");
Require(gate.Configuration.ContextFactoryExpression is not null, "Dynamic prompt missing.");
Require(gate.Configuration.Timeout == TimeSpan.FromHours(3), "Approval timeout changed.");
Require(gate.Configuration.Options.Select(o => o.OptionId).SequenceEqual(["pay", "deny"]), "Option order changed.");
Require(gate.Configuration.Options.Single(o => o.IsDefault).OptionId == "pay", "Default option changed.");
Require(gate.Configuration.StaticMetadata["region"].Equals("west"), "Static metadata changed.");
Require(gate.Configuration.DynamicMetadataExpressions.ContainsKey("amount"), "State metadata missing.");
Require(gate.RejectionHandler is { IsTerminal: true } && gate.RejectionHandler.Steps.Single().StepType == typeof(DenyClaim),
    "Rejection handler changed.");
Require(gate.EscalationHandler?.NestedApprovals.Single().ApproverType == typeof(SupervisorApprover), "Escalation changed.");

var routing = OrderRoutingWorkflowDefinition.Definition;
Require(routing.DiagnosticForks.Single().CompensationSeed == "AcceptOrder", "Diagnostic fork seed changed.");
Require(routing.Loops.Single(loop => loop.LoopName == "amend").MaxIterations == 4, "Loop limit changed.");
Require(routing.BranchPoints.Single().Paths.Count == 2, "Branch cases changed.");
Require(routing.ForkPoints.Single().Paths.Count == 2, "Parallel paths changed.");
Require(routing.FailureHandlers.Single().Steps.Single().StepType == typeof(CancelOrder), "Failure route changed.");
Require(routing.EntryStep?.Configuration?.Retry is { MaxAttempts: 3 } retry && retry.InitialDelay == TimeSpan.FromSeconds(2),
    "Entry retry policy changed.");

var id = Guid.NewGuid();
var addFees = (StepDelegate<ClaimState>)routing.Steps.Single(step => step.StepName == "AddFees").LambdaDelegate!;
var fees = await addFees(new ClaimState { Amount = 12 }, StepContext.Create(id, "AddFees", "AddFees"), CancellationToken.None);
Require(fees.UpdatedState.Amount == 14, "Inline step did not execute the authored delegate.");
var logger = NullLogger<ClaimReviewSaga>.Instance;
(ClaimReviewSaga Saga, RequestOfficerApprovalEvent Request) Parked()
{
    var (saga, first) = ClaimReviewSaga.Start(new StartClaimReviewCommand(id, new ClaimState { WorkflowId = id, Amount = 10 }));
    var work = saga.Handle(first, logger) ?? throw new InvalidOperationException("Entry failed to dispatch.");
    var completed = new OpenClaimCompleted(id, work.StepExecutionId, work.State, null, DateTimeOffset.UnixEpoch);
    var request = saga.Handle(completed, logger).OfType<RequestOfficerApprovalEvent>().Single();
    Require(request.WorkflowId == id && request.ApprovalRequestId == saga.PendingApprovalRequestId,
        "Request failed to bind the running saga.");
    return (saga, request);
}

var (accepting, acceptedRequest) = Parked();
var approved = accepting.Handle(new ResumeOfficerApprovalCommand(id, ApprovalDecision.Approved, "pay", null, acceptedRequest.ApprovalRequestId));
var pay = accepting.Handle((StartPayClaimCommand)approved!, logger) ?? throw new InvalidOperationException("Approval failed to dispatch payment.");
accepting.Handle(new PayClaimCompleted(id, pay.StepExecutionId, pay.State with { Amount = 20 }, null, DateTimeOffset.UnixEpoch), logger);
Require(accepting.Phase == ClaimReviewPhase.Completed && accepting.State.Amount == 20, "Payment did not commit its terminal state.");
var (declining, declinedRequest) = Parked();
var rejected = declining.Handle(new ResumeOfficerApprovalCommand(id, ApprovalDecision.Rejected, "deny", null, declinedRequest.ApprovalRequestId));
var deny = declining.Handle((StartDenyClaimCommand)rejected!, logger) ?? throw new InvalidOperationException("Rejection failed to dispatch denial.");
declining.Handle(new DenyClaimCompleted(id, deny.StepExecutionId, deny.State with { Amount = 0 }, null, DateTimeOffset.UnixEpoch), logger);
Require(declining.Phase == ClaimReviewPhase.Completed && declining.State.Amount == 0, "Denial did not commit its terminal state.");
var (waiting, expiringRequest) = Parked();
Require(waiting.Handle(new OfficerApprovalTimeoutCommand(id, "stale")) is null, "Stale timer advanced the saga.");
var escalation = waiting.Handle(new OfficerApprovalTimeoutCommand(id, expiringRequest.ApprovalRequestId));
Require(escalation is RequestSupervisorApprovalEvent,
    "Current timeout failed to request a supervisor decision.");

Console.WriteLine(JsonSerializer.Serialize(new
{
    Review = review.ToContract(), Routing = routing.ToContract(),
    acceptedRequest.Context, acceptedRequest.Timeout, acceptedRequest.Options,
    Runtime = new
    {
        FeeTotal = fees.UpdatedState.Amount,
        ClaimTransitions = ReadTransitions<ClaimReviewPhase>(ClaimReviewTransitions.IsValidTransition),
        RoutingTransitions = ReadTransitions<OrderRoutingPhase>(OrderRoutingTransitions.IsValidTransition),
        Accepted = new { accepting.Phase, accepting.State.Amount },
        Rejected = new { declining.Phase, declining.State.Amount },
        Timeout = escalation!.GetType().FullName,
    },
}));

static string[] ReadTransitions<TPhase>(Func<TPhase, TPhase, bool> allows) where TPhase : struct, Enum
{
    var phases = Enum.GetValues<TPhase>();
    return (from phase in phases
            from successor in phases
            where allows(phase, successor)
            select $"{phase}->{successor}").ToArray();
}

static void Require(bool ok, string message)
{
    if (!ok) throw new InvalidOperationException(message);
}
