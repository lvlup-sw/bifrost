// =============================================================================
// <copyright file="CoderSession.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Security.Claims;
using System.Text.Json;

using AgenticCoder.State;

using Bifrost.Execution;
using Bifrost.Models;
using Bifrost.Services;
using Bifrost.Services.Routes;

namespace AgenticCoder;

/// <summary>Runs the compiled <see cref="CoderWorkflow"/> on the in-process workflow runner with a human review client.</summary>
internal static class CoderSession
{
    /// <summary>How long the run may keep admitting jobs, human review included.</summary>
    internal static readonly TimeSpan RunBudget = TimeSpan.FromDays(1);

    internal static async Task<CoderState> RunAsync(
        LocalDispatcher dispatcher,
        CoderState initialState,
        TimeProvider clock,
        ClaimsPrincipal reviewer,
        Func<ApprovalReviewContract, CoderState, CancellationToken, ValueTask<string>> choose,
        CancellationToken cancellationToken)
    {
        var runner = new LocalWorkflowRunner(
            CoderCatalog.CompiledService,
            new CoderCatalogContinuationBindings(CoderJson.Default.Options),
            dispatcher,
            CoderJobs.WorkflowJobs(),
            clock,
            (prompt, token) => ReviewAsync(prompt, reviewer, choose, token));

        var result = await runner.RunAsync(
            CoderCatalog.CompiledService.Transitions.Single().Key,
            new LocalWorkflowScope { Tenant = "coder-sample", Scope = initialState.WorkflowId.ToString("N") },
            new CoderRun(initialState, clock.GetUtcNow().Add(RunBudget)),
            CoderJson.Default.CoderRun,
            cancellationToken: cancellationToken);

        return result.Outcome == EdgeKind.Success
            ? result.State.State
            : throw new InvalidOperationException($"The coding workflow ended with {result.Outcome}.");
    }

    private static async ValueTask<LocalApprovalDecision> ReviewAsync(
        LocalApprovalPrompt prompt,
        ClaimsPrincipal reviewer,
        Func<ApprovalReviewContract, CoderState, CancellationToken, ValueTask<string>> choose,
        CancellationToken cancellationToken)
    {
        var review = CoderCatalog.ApprovalReviews.Single(description =>
            description.Workflow == prompt.Workflow && description.Node == prompt.Node);
        if (!reviewer.Identities.Any(identity => identity.IsAuthenticated && identity.HasClaim("grant", prompt.Grant)))
        {
            throw new UnauthorizedAccessException($"The reviewer requires {prompt.Grant}.");
        }

        var run = prompt.State.Deserialize(CoderJson.Default.CoderRun)
            ?? throw new InvalidOperationException("The approval prompt carried no workflow state.");
        var option = await choose(review, run.State, cancellationToken);
        return review.DecisionFor(option) == ApprovalDecision.Approved
            ? LocalApprovalDecision.Approved
            : LocalApprovalDecision.Rejected;
    }
}
