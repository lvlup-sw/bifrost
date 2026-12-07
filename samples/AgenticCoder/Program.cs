using System.Security.Claims;
using AgenticCoder;
using AgenticCoder.Services;
using AgenticCoder.State;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Strategos.Execution;
using Strategos.Services.Compilation;
using Strategos.Services.Routes;

if (args is not ([] or ["--interactive"] or ["--decision", "approve" or "reject"]))
{
    Console.Error.WriteLine("Usage: AgenticCoder [--interactive | --decision approve|reject]");
    return 2;
}

var builder = Host.CreateApplicationBuilder();
builder.Logging.SetMinimumLevel(LogLevel.Warning);
builder.Services.AddStrategosHostProfile(HostProfile.Development);
CoderJobs.Register(builder.Services, new MockTaskAnalyzer(), new MockPlanner(),
    new MockCodeGenerator { AttemptsBeforeSuccess = 3 }, new MockTestRunner());

var host = builder.Build();
await using var hostOwner = (IAsyncDisposable)host;
await host.StartAsync();
try
{
    var state = new CoderState
    {
        WorkflowId = Guid.NewGuid(),
        TaskDescription = "Implement a FizzBuzz function that returns 'Fizz' for multiples of 3, 'Buzz' for multiples of 5, 'FizzBuzz' for multiples of both, and the number as a string otherwise.",
    };
    var reviewer = new ClaimsPrincipal(new ClaimsIdentity(
        [new Claim(ClaimTypes.Name, "sample-developer"), new Claim("grant", "coder.review")], "sample"));

    Console.WriteLine("AgenticCoder — iterative code generation with human review");
    Console.WriteLine($"Workflow ID: {state.WorkflowId}");
    Console.WriteLine($"Task: {state.TaskDescription}");
    var result = await CoderSession.RunAsync(host.Services.GetRequiredService<LocalDispatcher>(),
        state, TimeProvider.System, reviewer, ChooseAsync,
        node => Console.WriteLine($"Visit: {node}"), host.Services.GetRequiredService<IHostApplicationLifetime>().ApplicationStopping);

    Console.WriteLine("Audit trail:");
    foreach (var attempt in result.Attempts)
    {
        Console.WriteLine($"{attempt.Timestamp:O} {attempt.Reasoning}");
    }

    Console.WriteLine($"Total Attempts: {result.AttemptCount}");
    Console.WriteLine($"Tests Passed: {result.LatestTestResults?.Passed}");
    Console.WriteLine($"Human Approved: {result.HumanApproved}");
    return 0;
}
finally
{
    await host.StopAsync();
}

async ValueTask<string> ChooseAsync(ApprovalReviewContract review, CoderState state, CancellationToken token)
{
    Console.WriteLine(state.Attempts[^1].Code);
    Console.WriteLine($"Reviewer: {review.ApproverId}");
    Console.WriteLine(review.Prompt);
    foreach (var option in review.Options)
    {
        Console.WriteLine($"  {option.OptionId} — {option.Label}: {option.Description}");
    }

    if (args is ["--interactive"])
    {
        return await Console.In.ReadLineAsync(token) ?? throw new EndOfStreamException("A human decision is required.");
    }

    var choice = args is ["--decision", var selected] ? selected : state.LatestTestResults?.Passed == true ? "approve" : "reject";
    Console.WriteLine($"Sample reviewer selected: {choice}");
    return choice;
}
