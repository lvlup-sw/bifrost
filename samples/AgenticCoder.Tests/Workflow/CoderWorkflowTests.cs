using System.Security.Claims;
using System.Text.Json;
using AgenticCoder.Services;
using AgenticCoder.State;
using AgenticCoder.Steps;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Bifrost.Execution;
using Bifrost.Models;
using Bifrost.Services;
using Bifrost.Services.Compilation;
using Bifrost.Services.Routes;

namespace AgenticCoder.Tests.Workflow;

[Property("Category", "Unit")]
public sealed class CoderWorkflowTests
{
    [Test]
    public async Task ReviewerReceivesTheOriginalTypedPromptAndBothOptionsInOrder()
    {
        var gate = new CoderWorkflow().HumanReview;
        var wire = JsonSerializer.Serialize(CoderCatalog.ApprovalReviews.Single());
        var review = JsonSerializer.Deserialize<ApprovalReviewContract>(wire)!;

        await Assert.That(gate.Review!.ApproverType).IsEqualTo(typeof(HumanDeveloper));
        await Assert.That(review.ServiceKey).IsEqualTo("agentic-coder");
        await Assert.That(review.Workflow).IsEqualTo(new VersionedKey("agentic-coder", 1));
        await Assert.That(review.Node).IsEqualTo("human-review");
        await Assert.That(review.ApproverId).IsEqualTo("human-developer");
        await Assert.That(review.RequiredGrant).IsEqualTo("coder.review");
        await Assert.That(review.Prompt).IsEqualTo("Please review the generated code before marking as complete.");
        await Assert.That(review.Options.ToArray()).IsEquivalentTo(new ApprovalReviewOption[]
        {
            new("approve", "Approve", "Accept the implementation", ApprovalDecision.Approved),
            new("reject", "Reject", "Request changes", ApprovalDecision.Rejected),
        }, TUnit.Assertions.Enums.CollectionOrdering.Matching);
    }

    [Test]
    [Arguments(1, "approve", 1, true, true)]
    [Arguments(2, "approve", 2, true, true)]
    [Arguments(3, "reject", 3, true, false)]
    [Arguments(4, "reject", 3, false, false)]
    public async Task CompiledWorkflowRefinesUntilTestsPassThenAsksForOneReview(
        int passOnAttempt, string decision, int attempts, bool passed, bool approved)
    {
        var reviews = new List<CoderState>();
        var state = await RunAsync(passOnAttempt, decision, "coder.review", reviews);

        await Assert.That(reviews.Count).IsEqualTo(1);
        await Assert.That(reviews[0].Attempts.Count).IsEqualTo(attempts);
        await Assert.That(state.HumanApproved).IsEqualTo(approved);
        await Assert.That(state.LatestTestResults!.Passed).IsEqualTo(passed);
        await Assert.That(state.Attempts.Count).IsEqualTo(attempts);
        await Assert.That(state.AttemptCount).IsEqualTo(attempts);
    }

    [Test]
    public async Task NewRejectionClearsACarriedApproval()
    {
        var state = await RunAsync(1, "reject", "coder.review", [], initiallyApproved: true);
        await Assert.That(state.HumanApproved).IsFalse();
    }

    [Test]
    public async Task UnprivilegedReviewerCannotComplete()
    {
        var reviews = new List<CoderState>();
        await Assert.ThrowsAsync<UnauthorizedAccessException>(() => RunAsync(1, "approve", "coder.read", reviews));
        await Assert.That(reviews).IsEmpty();
    }

    [Test]
    public async Task UnknownOptionCannotComplete()
    {
        var reviews = new List<CoderState>();
        await Assert.ThrowsAsync<ArgumentException>(() => RunAsync(1, "unknown", "coder.review", reviews));
        await Assert.That(reviews.Count).IsEqualTo(1);
    }

    private static async Task<CoderState> RunAsync(int passOnAttempt, string decision, string grant, List<CoderState> reviews, bool initiallyApproved = false)
    {
        var clock = new ReviewClock();
        var builder = Host.CreateApplicationBuilder();
        builder.Logging.SetMinimumLevel(LogLevel.Warning);
        builder.Services.AddSingleton<TimeProvider>(clock);
        builder.Services.AddBifrostHostProfile(HostProfile.Development);
        CoderJobs.Register(builder.Services, new MockTaskAnalyzer(), new MockPlanner(),
            new MockCodeGenerator { AttemptsBeforeSuccess = passOnAttempt }, new MockTestRunner());

        using var host = builder.Build();
        await host.StartAsync();
        try
        {
            var reviewer = new ClaimsPrincipal(new ClaimsIdentity([new Claim("grant", grant)], "sample"));
            return await CoderSession.RunAsync(host.Services.GetRequiredService<LocalDispatcher>(),
                new() { WorkflowId = Guid.NewGuid(), TaskDescription = "Implement FizzBuzz", HumanApproved = initiallyApproved },
                clock, reviewer, (_, reviewed, _) =>
                {
                    reviews.Add(reviewed);
                    clock.FinishReview();
                    return ValueTask.FromResult(decision);
                }, CancellationToken.None);
        }
        finally
        {
            await host.StopAsync();
        }
    }

    private sealed class ReviewClock : TimeProvider
    {
        private DateTimeOffset now = DateTimeOffset.UtcNow;

        public override DateTimeOffset GetUtcNow() => now;

        public void FinishReview() => now = now.AddHours(2);
    }
}
