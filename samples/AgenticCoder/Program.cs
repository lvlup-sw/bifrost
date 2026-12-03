// =============================================================================
// <copyright file="Program.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using AgenticCoder;
using AgenticCoder.Services;
using AgenticCoder.State;

using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;

using Strategos.Execution;
using Strategos.Services;
using Strategos.Services.Compilation;

Console.WriteLine("=".PadRight(70, '='));
Console.WriteLine(" AgenticCoder Sample - Iterative Code Generation Workflow");
Console.WriteLine("=".PadRight(70, '='));
Console.WriteLine();

var builder = Host.CreateApplicationBuilder(args);
builder.Logging.SetMinimumLevel(LogLevel.Warning);
builder.Services.AddStrategosHostProfile(HostProfile.Development);
var jobs = CoderJobs.Register(builder.Services, new MockTaskAnalyzer(), new MockPlanner(),
    new MockCodeGenerator { AttemptsBeforeSuccess = 3 }, new MockTestRunner());

var host = builder.Build();
await using var hostOwner = (IAsyncDisposable)host;
await host.StartAsync();
var dispatcher = host.Services.GetRequiredService<LocalDispatcher>();
var stopping = host.Services.GetRequiredService<IHostApplicationLifetime>().ApplicationStopping;

try
{
    await RunDemoAsync();
}
finally
{
    await host.StopAsync();
}

async Task RunDemoAsync()
{
    // Create initial state with a FizzBuzz task
    var state = new CoderState
    {
        WorkflowId = Guid.NewGuid(),
        TaskDescription = "Implement a FizzBuzz function that returns 'Fizz' for multiples of 3, 'Buzz' for multiples of 5, 'FizzBuzz' for multiples of both, and the number as a string otherwise.",
    };

    Console.WriteLine($"Workflow ID: {state.WorkflowId}");
    Console.WriteLine($"Task: {state.TaskDescription}");
    Console.WriteLine();

    Console.WriteLine("Service: agentic-coder (typed local execution)");
    Console.WriteLine($"Refinement limit: {CoderWorkflow.MaxRefinementAttempts} attempts");
    Console.WriteLine();

    Console.WriteLine("-".PadRight(70, '-'));
    Console.WriteLine(" Step 1: Analyze Task");
    Console.WriteLine("-".PadRight(70, '-'));
    state = await DispatchAsync(jobs.Analyze, state);
    Console.WriteLine("Task analyzed successfully.");
    Console.WriteLine();

    Console.WriteLine("-".PadRight(70, '-'));
    Console.WriteLine(" Step 2: Plan Implementation");
    Console.WriteLine("-".PadRight(70, '-'));
    state = await DispatchAsync(jobs.Plan, state);
    Console.WriteLine("Plan created:");
    Console.WriteLine(state.Plan);
    Console.WriteLine();

    // Refinement proceeds from the latest dispatched test result.
    const int maxIterations = CoderWorkflow.MaxRefinementAttempts;
    for (var iteration = 1; iteration <= maxIterations; iteration++)
    {
        Console.WriteLine("-".PadRight(70, '-'));
        Console.WriteLine($" Refinement Loop - Iteration {iteration}/{maxIterations}");
        Console.WriteLine("-".PadRight(70, '-'));

        // Generate Code
        Console.WriteLine();
        Console.WriteLine("[GenerateCode]");
        state = await DispatchAsync(jobs.Generate, state);
        Console.WriteLine($"Attempt #{state.AttemptCount}:");
        Console.WriteLine($"Reasoning: {state.Attempts[^1].Reasoning}");
        Console.WriteLine("Code:");
        Console.WriteLine(state.Attempts[^1].Code);
        Console.WriteLine();

        // Run Tests
        Console.WriteLine("[RunTests]");
        state = await DispatchAsync(jobs.Test, state);

        var testsPassed = state.LatestTestResults!.Passed;
        if (testsPassed)
        {
            Console.WriteLine("All tests passed!");
        }
        else
        {
            Console.WriteLine("Tests failed:");
            foreach (var failure in state.LatestTestResults.Failures)
            {
                Console.WriteLine($"  - {failure}");
            }
        }

        Console.WriteLine();

        // Review Results (always run, even on success)
        Console.WriteLine("[ReviewResults]");
        state = await DispatchAsync(jobs.Review, state);

        if (testsPassed)
        {
            break;
        }

        if (iteration < maxIterations)
        {
            Console.WriteLine("Loop condition not met. Continuing refinement...");
        }
        else
        {
            Console.WriteLine();
            Console.WriteLine("!!! MAX ITERATIONS REACHED !!!");
            Console.WriteLine("Escalating to human developer for review...");
        }

        Console.WriteLine();
    }

    // Human approval checkpoint
    Console.WriteLine("-".PadRight(70, '-'));
    Console.WriteLine(" Human Checkpoint: AwaitApproval<HumanDeveloper>");
    Console.WriteLine("-".PadRight(70, '-'));
    if (state.LatestTestResults?.Passed == true)
    {
        Console.WriteLine("Code ready for human review.");
        Console.WriteLine($"Total attempts: {state.AttemptCount}");
        Console.WriteLine();
        Console.WriteLine("Final Code:");
        Console.WriteLine(state.Attempts[^1].Code);
        Console.WriteLine();
        Console.WriteLine("Simulating approval...");
        state = state with { HumanApproved = true };
        Console.WriteLine("Human developer approved the implementation.");
    }
    else
    {
        Console.WriteLine("Code requires human intervention due to failed tests.");
        Console.WriteLine($"Total attempts: {state.AttemptCount}");
        Console.WriteLine();
        Console.WriteLine("Last attempt:");
        Console.WriteLine(state.Attempts[^1].Code);
        Console.WriteLine();
        Console.WriteLine("Failures that need human attention:");
        foreach (var failure in state.LatestTestResults?.Failures ?? [])
        {
            Console.WriteLine($"  - {failure}");
        }
    }

    Console.WriteLine();

    // Complete
    Console.WriteLine("-".PadRight(70, '-'));
    Console.WriteLine(" Step: Complete");
    Console.WriteLine("-".PadRight(70, '-'));
    state = await DispatchAsync(jobs.Complete, state);
    Console.WriteLine("Workflow completed.");
    Console.WriteLine();

    // Audit trail
    Console.WriteLine("=".PadRight(70, '='));
    Console.WriteLine(" Audit Trail - All Attempts");
    Console.WriteLine("=".PadRight(70, '='));
    for (var i = 0; i < state.Attempts.Count; i++)
    {
        var attempt = state.Attempts[i];
        Console.WriteLine();
        Console.WriteLine($"Attempt {i + 1}: {attempt.Timestamp:O}");
        Console.WriteLine($"Reasoning: {attempt.Reasoning}");
        Console.WriteLine("Code preview: " + attempt.Code.Split('\n')[0]);
    }

    Console.WriteLine();
    Console.WriteLine("=".PadRight(70, '='));
    Console.WriteLine(" Final Summary");
    Console.WriteLine("=".PadRight(70, '='));
    Console.WriteLine($"Workflow ID: {state.WorkflowId}");
    Console.WriteLine($"Total Attempts: {state.AttemptCount}");
    Console.WriteLine($"Tests Passed: {state.LatestTestResults?.Passed}");
    Console.WriteLine($"Human Approved: {state.HumanApproved}");
    Console.WriteLine();
}

async Task<CoderState> DispatchAsync(TypedJob<CoderState, CoderState> job, CoderState input)
{
    var invocation = Guid.NewGuid();
    var request = new LocalDispatchRequest<CoderState>("coder-sample", invocation,
        new OperationKey(invocation.ToString("N")), DateTimeOffset.UtcNow.AddMinutes(1), input);
    var admission = dispatcher.TryDispatch(job, request, stopping);
    var ticket = admission.Ticket
        ?? throw new InvalidOperationException($"The local dispatcher rejected {job.Key}: {admission.Outcome}.");
    return await ticket.Completion.WaitAsync(stopping);
}
