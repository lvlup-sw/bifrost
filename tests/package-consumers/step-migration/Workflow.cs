using System;
using System.Threading;
using System.Threading.Tasks;

using Strategos.Abstractions;
using Strategos.Attributes;
using Strategos.Definitions;
using Strategos.Steps;
using ForkTrigger = Strategos.Contracts.Generated.ForkTrigger;
using Strategos.Steps.Declarations;

namespace StepMigration;

[WorkflowState]
public sealed record ClaimState : IWorkflowState
{
    public Guid WorkflowId { get; init; }
    public int Amount { get; init; }
}

public abstract class ClaimStep : IWorkflowStep<ClaimState>
{
    public Task<StepResult<ClaimState>> ExecuteAsync(ClaimState state, StepContext context, CancellationToken ct) =>
        Task.FromResult(StepResult<ClaimState>.FromState(state));
}

public sealed class OpenClaim : ClaimStep;
public sealed class DenyClaim : ClaimStep;
public sealed class PayClaim : ClaimStep;
public sealed class OfficerApprover;
public sealed class SupervisorApprover;

[Workflow("claim-review")]
public static partial class ClaimReviewWorkflowDefinition
{
    public static StepPlan<ClaimState> Plan { get; } = new()
    {
        Steps =
        [
            new RunStep<ClaimState, OpenClaim>(),
            new StepReview<ClaimState, OfficerApprover>
            {
                PromptFrom = state => $"Review {state.Amount}",
                Timeout = TimeSpan.FromHours(3),
                Options =
                [
                    new() { Id = "pay", Label = "Pay", Description = "Release the payment.", IsDefault = true },
                    new() { Id = "deny", Label = "Deny", Description = "Close the claim." },
                ],
                Metadata =
                [
                    new() { Key = "region", Value = "west" },
                    new() { Key = "amount", ValueFrom = state => state.Amount },
                ],
                OnRejection = [new RunStep<ClaimState, DenyClaim>(), new Complete<ClaimState>()],
                OnTimeout = [new StepReview<ClaimState, SupervisorApprover> { Prompt = "Second review" }],
            },
            new RunStep<ClaimState, PayClaim>(),
        ],
    };
}

public sealed class AcceptOrder : ClaimStep;
public sealed class AmendOrder : ClaimStep;
public sealed class VerifyAmendment : ClaimStep;
public sealed class SelectOrder : ClaimStep;
public sealed class RouteLarge : ClaimStep;
public sealed class RouteSmall : ClaimStep;
public sealed class RouteDone : ClaimStep;
public sealed class PackOrder : ClaimStep;
public sealed class RepackOrder : ClaimStep;
public sealed class InvoiceOrder : ClaimStep;
public sealed class ReleaseOrder : ClaimStep;
public sealed class CancelOrder : ClaimStep;
public sealed class CloseOrder : ClaimStep;
public sealed class UndoOrder : ClaimStep;

[Workflow("order-routing")]
public static partial class OrderRoutingWorkflowDefinition
{
    public static StepPlan<ClaimState> Plan { get; } = new()
    {
        Steps =
        [
            new RunStep<ClaimState, AcceptOrder>
            {
                Options = new()
                {
                    Retry = new() { MaxAttempts = 3, InitialDelay = TimeSpan.FromSeconds(2) },
                    Compensation = new StepCompensation<ClaimState, UndoOrder>(),
                },
            },
            new Repeat<ClaimState>
            {
                Name = "amend", Until = state => state.Amount > 0, MaxIterations = 4,
                Body =
                [
                    new RunStep<ClaimState, AmendOrder> { InstanceName = "FirstAmend" },
                    new Repeat<ClaimState>
                    {
                        Name = "verify", Until = state => state.Amount > 5, MaxIterations = 2,
                        Body = [new RunStep<ClaimState, VerifyAmendment>()],
                    },
                ],
            },
            new InlineStep<ClaimState>
            {
                Name = "AddFees",
                Run = (state, context, ct) => Task.FromResult(StepResult<ClaimState>.FromState(state with { Amount = state.Amount + 2 })),
            },
            new RunStep<ClaimState, SelectOrder>(),
            new Choose<ClaimState, int>
            {
                Select = state => state.Amount,
                Cases =
                [
                    new() { Value = 10, Steps = [new RunStep<ClaimState, RouteLarge>(), new Complete<ClaimState>()] },
                    new() { Steps = [new RunStep<ClaimState, RouteSmall>(), new Rejoin<ClaimState>()] },
                ],
            },
            new RunStep<ClaimState, RouteDone>(),
            new ParallelPaths<ClaimState, ReleaseOrder>
            {
                Paths =
                [
                    [new RunStep<ClaimState, PackOrder>(), new OnFailure<ClaimState> { Steps = [new RunStep<ClaimState, RepackOrder>(), new Complete<ClaimState>()] }],
                    [new RunStep<ClaimState, InvoiceOrder>()],
                ],
                Options = new() { Timeout = TimeSpan.FromSeconds(30) },
            },
            new OnFailure<ClaimState> { Steps = [new RunStep<ClaimState, CancelOrder>(), new Complete<ClaimState>()] },
            new DiagnosticFork<ClaimState>
            {
                Anchors = ["AcceptOrder"],
                Triggers = [new() { Trigger = ForkTrigger.RatificationFailure, Evidence = ["provisionalStampEventId"] }],
                CompensationSeed = "AcceptOrder", MaxForks = 1,
            },
            new RunStep<ClaimState, CloseOrder>(),
        ],
    };
}
