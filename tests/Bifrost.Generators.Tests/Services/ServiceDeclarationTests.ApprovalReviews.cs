using System.Collections.Immutable;
using System.Text.Json;
using System.Text.Json.Nodes;
using Bifrost.Models;
using Bifrost.Services;
using Bifrost.Services.Routes;
using Bifrost.Tests.Shared;

namespace Bifrost.Generators.Tests.Services;

public sealed partial class ServiceDeclarationTests
{
    private const string ReviewInitializer = """
        Review = new ApprovalReview<RepairFinding>("engineer")
        {
            Prompt = "Review the change.",
            Options = [
                new("ship", "Ship", "Publish it", Bifrost.Models.ApprovalDecision.Approved),
                new("hold", "Hold", "Request changes", Bifrost.Models.ApprovalDecision.Rejected),
            ],
        },
        """;

    private static string ReviewedGate(string initializer)
    {
        const string grant = "RequiredGrant = \"assurance.repair.apply\",";
        return Source("AssuranceRoutes").Replace(grant, grant + "\n" + initializer, StringComparison.Ordinal);
    }

    [Test]
    [Arguments("Coordinator")]
    [Arguments("Dispatcher")]
    [Arguments("Worker")]
    public async Task ApprovalReviewCompanionPreservesPortableArtifactsAndRoundTripsDecisions(string role)
    {
        var plain = RunForRole(role, Source("AssuranceRoutes"));
        var described = GenerateWithOutput(new RoleOptions(role), [("Review.cs", ReviewedGate(ReviewInitializer))], out var compilation);
        await Assert.That(described.Diagnostics.ExceptReviewReducers()).IsEmpty();
        await Assert.That(PortableJson(described)).IsEqualTo(PortableJson(plain));
        await Assert.That(RoleArtifact(described)).IsEqualTo(RoleArtifact(plain));

        using var binary = new MemoryStream();
        var emitted = compilation.Emit(binary);
        await Assert.That(emitted.Success).IsTrue().Because(string.Join("\n", emitted.Diagnostics));
        var assembly = System.Reflection.Assembly.Load(binary.ToArray());
        var catalog = assembly.GetType("Assurance", throwOnError: true) ?? throw new InvalidOperationException("Expected non-null value.");
        var reviews = (ImmutableArray<ApprovalReviewContract>)((catalog.GetProperty("ApprovalReviews") ?? throw new InvalidOperationException("Expected non-null value.")).GetValue(null) ?? throw new InvalidOperationException("Expected non-null value."));
        var json = JsonSerializer.Serialize(reviews.Single());
        var review = JsonSerializer.Deserialize<ApprovalReviewContract>(json) ?? throw new InvalidOperationException("Expected non-null value.");
        await Assert.That(review.ServiceKey).IsEqualTo("pr-assurance");
        await Assert.That(review.Workflow).IsEqualTo(new VersionedKey("repair-finding", 1));
        await Assert.That(review.Node).IsEqualTo("approve-patch");
        await Assert.That(review.RequiredGrant).IsEqualTo("assurance.repair.apply");
        await Assert.That(review.ApproverId).IsEqualTo("engineer");
        await Assert.That(review.Prompt).IsEqualTo("Review the change.");
        await Assert.That(review.Options.SequenceEqual([
            new("ship", "Ship", "Publish it", ApprovalDecision.Approved),
            new("hold", "Hold", "Request changes", ApprovalDecision.Rejected),
        ])).IsTrue();
        await Assert.That(review.DecisionFor("ship")).IsEqualTo(ApprovalDecision.Approved);
        await Assert.That(review.DecisionFor("hold")).IsEqualTo(ApprovalDecision.Rejected);
        await Assert.ThrowsAsync<ArgumentException>(() => Task.FromResult(review.DecisionFor("Hold")));

        var workflowType = assembly.GetType("RepairFinding", throwOnError: true) ?? throw new InvalidOperationException("Expected non-null value.");
        var workflow = Activator.CreateInstance(workflowType);
        var gate = (Approval)((workflowType.GetProperty("ApprovePatch") ?? throw new InvalidOperationException("Expected non-null value.")).GetValue(workflow) ?? throw new InvalidOperationException("Expected non-null value."));
        await Assert.That(TestValue.Required(gate.Review).ApproverType).IsEqualTo(workflowType);
    }

    [Test]
    public async Task InstalledCatalogExposesTheReviewForItsCompiledGate()
    {
        var source = ReviewedGate(ReviewInitializer) + """

            internal static partial class Assurance
            {
                public static InstallRelativeSchedule<ReviewRequest> FirstReview { get; } = new("first-review", 1)
                {
                    Target = Review,
                    OnceAfterInstall = TimeSpan.FromHours(1),
                    Input = Project,
                };

                [Binding("first-review.input")]
                public static ReviewRequest Project(ScheduleOccurrence occurrence) => new("main");
            }
            """;
        var result = GenerateWithOutput(new RoleOptions("Coordinator"), [("InstalledReview.cs", source)], out var compilation);
        await Assert.That(result.Diagnostics.ExceptReviewReducers()).IsEmpty();
        using var binary = new MemoryStream();
        var emitted = compilation.Emit(binary);
        await Assert.That(emitted.Success).IsTrue().Because(string.Join("\n", emitted.Diagnostics));
        var catalog = System.Reflection.Assembly.Load(binary.ToArray()).GetType("Assurance") ?? throw new InvalidOperationException("Expected non-null value.");
        var anchor = DateTimeOffset.UnixEpoch;
        var graph = (Bifrost.Services.Compilation.CompiledService)((catalog.GetMethod("Compile") ?? throw new InvalidOperationException("Expected non-null value.")).Invoke(null, [anchor]) ?? throw new InvalidOperationException("Expected non-null value."));
        var review = ((ImmutableArray<ApprovalReviewContract>)((catalog.GetProperty("ApprovalReviews") ?? throw new InvalidOperationException("Expected non-null value.")).GetValue(null) ?? throw new InvalidOperationException("Expected non-null value."))).Single();

        var gate = graph.Transitions.Single(table => table.Key == review.Workflow).Nodes[review.Node];
        await Assert.That(gate.ApprovalGrant).IsEqualTo(review.RequiredGrant);
        await Assert.That(graph.Dispatcher.Schedules.Single().Cadence.At).IsEqualTo(anchor.AddHours(1));
    }

    [Test]
    [Arguments(null)]
    [Arguments("Deferred")]
    [Arguments("unrecognized")]
    public async Task ApprovalReviewWireRequiresAnExplicitSupportedDecision(string? decision)
    {
        var review = new ApprovalReviewContract("s", new("w", 1), "n", "grant", "human", "Review", [
            new("approve", "Approve", "Accept", ApprovalDecision.Approved),
            new("reject", "Reject", "Decline", ApprovalDecision.Rejected),
        ]);
        var json = JsonSerializer.SerializeToNode(review)!.AsObject();
        var option = json["Options"]![0]!.AsObject();
        if (decision is null)
        {
            option.Remove("Decision");
        }
        else
        {
            option["Decision"] = decision;
        }

        if (decision == "Deferred")
        {
            await Assert.ThrowsAsync<ArgumentException>(() => Task.FromResult(json.Deserialize<ApprovalReviewContract>()));
        }
        else
        {
            await Assert.ThrowsAsync<JsonException>(() => Task.FromResult(json.Deserialize<ApprovalReviewContract>()));
        }
    }

    [Test]
    [Arguments("Prompt = \"Review the change.\",", "")]
    [Arguments("\"hold\"", "\"ship\"")]
    [Arguments("\"engineer\"", "\"invalid role\"")]
    [Arguments("\"Review the change.\"", "\"\"")]
    [Arguments("\"Ship\"", "\"\"")]
    [Arguments("\"Publish it\"", "\"\"")]
    [Arguments(".Rejected", ".Approved")]
    [Arguments(".Rejected", ".Deferred")]
    public async Task InvalidApprovalReviewStopsCatalogGeneration(string original, string replacement)
    {
        var source = ReviewedGate(ReviewInitializer.Replace(original, replacement, StringComparison.Ordinal));
        var result = Run(source);
        await Assert.That(result.Diagnostics.ExceptReviewReducers().Single().Id).IsEqualTo("BF002");
        await Assert.That(result.GeneratedTrees).IsEmpty();
    }
}
