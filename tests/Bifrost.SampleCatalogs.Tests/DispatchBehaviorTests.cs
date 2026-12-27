using System.Diagnostics;
using AgenticCoder.State;
using ContentPipeline.State;
using MultiModelRouter.State;

namespace Bifrost.SampleCatalogs.Tests;

public sealed class DispatchBehaviorTests
{
    [Test]
    public async Task CoderConsoleHonorsAnExplicitRejectionAfterPassingTests()
    {
        var output = await RunSampleAsync(typeof(CoderState), "--decision", "reject");
        await Assert.That(output).Contains("Tests Passed: True");
        await Assert.That(output).Contains("Human Approved: False");
        await Assert.That(output).Contains("Total Attempts: 3");
    }

    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task ContentPipelineDispatchesPublishAfterTheReview(bool reject)
    {
        var output = await RunSampleAsync(typeof(ContentState), reject ? ["--reject"] : []);
        var decision = reject ? "REJECTED" : "APPROVED";
        var feedback = reject ? "Content needs revision." : "Great article! Ready for publication.";
        await Assert.That(output).Contains("Reviewer: editor-jane");
        await Assert.That(output).Contains($"Decision: {decision}");
        await Assert.That(output).Contains($"Feedback: {feedback}");
        await Assert.That(output).Contains("--- Step 4: Publish Content ---");
        string[] expectedActions = reject
            ? ["Draft Generated", "AI Review Completed", "Human Approval Received"]
            : ["Draft Generated", "AI Review Completed", "Human Approval Received", "Content Published"];
        var actions = output.Split('\n', StringSplitOptions.TrimEntries)
            .Where(line => line.StartsWith('[') && line.Contains("] ", StringComparison.Ordinal))
            .Select(line => line[(line.IndexOf("] ", StringComparison.Ordinal) + 2)..])
            .ToArray();
        await Assert.That(actions).IsEquivalentTo(expectedActions, TUnit.Assertions.Enums.CollectionOrdering.Matching);

        if (reject)
        {
            await Assert.That(output).Contains("Publication skipped after rejection.");
            await Assert.That(output).DoesNotContain("Content Published");
            await Assert.That(output).DoesNotContain("Content Unpublished");
        }
        else
        {
            await Assert.That(output).Contains("Content Published");
            await Assert.That(output).Contains("Content unpublished: True");
            await Assert.That(output).Contains("Content Unpublished (Compensation)");
        }
    }

    [Test]
    public async Task RouterReturnsEachAnswerBeforeApplyingItsFeedback()
    {
        var output = await RunSampleAsync(typeof(RouterState));
        var queries = output.Split("--- Query ", StringSplitOptions.None).Skip(1).ToArray();
        await Assert.That(queries.Length).IsGreaterThan(1);
        foreach (var query in queries)
        {
            int answer = query.IndexOf("Response: ", StringComparison.Ordinal);
            int rating = query.IndexOf("User Rating: ", StringComparison.Ordinal);
            int update = query.IndexOf("Belief updated: ", StringComparison.Ordinal);
            await Assert.That(answer >= 0 && rating > answer && update > rating).IsTrue();
            await Assert.That(query.LastIndexOf("Belief updated: ", StringComparison.Ordinal)).IsEqualTo(update);
        }
    }

    private static async Task<string> RunSampleAsync(Type sampleType, params string[] arguments)
    {
        var start = new ProcessStartInfo("dotnet") { RedirectStandardOutput = true, RedirectStandardError = true };
        start.ArgumentList.Add(sampleType.Assembly.Location);
        foreach (var argument in arguments)
        {
            start.ArgumentList.Add(argument);
        }

        using var process = Bifrost.Tests.Shared.AsyncResourceStack.StartTrackedProcess(start) ?? throw new InvalidOperationException($"Could not run {sampleType.Assembly.GetName().Name}.");
        using var timeout = new CancellationTokenSource(TimeSpan.FromMinutes(1));
        var output = process.StandardOutput.ReadToEndAsync(timeout.Token);
        var errors = process.StandardError.ReadToEndAsync(timeout.Token);
        try
        {
            await process.WaitForExitAsync(timeout.Token);
        }
        finally
        {
            if (!process.HasExited)
            {
                process.Kill(entireProcessTree: true);
            }
        }

        await Assert.That(process.ExitCode).IsEqualTo(0).Because(await errors);
        return await output;
    }
}
