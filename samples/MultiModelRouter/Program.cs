// =============================================================================
// <copyright file="Program.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;

using Bifrost.Abstractions;
using Bifrost.Contracts;

using MultiModelRouter;
using MultiModelRouter.Services;
using MultiModelRouter.State;
using MultiModelRouter.Steps;

using Bifrost.Execution;
using Bifrost.Selection;
using Bifrost.Services;
using Bifrost.Services.Compilation;

// Create services with fixed seed for reproducibility
//
// Subscribe to belief updates for visualization
//
// Print final statistics
//
// Subtract prior

// Sample queries representing different categories
// The next query uses the beliefs recorded for this answer.
Console.WriteLine("==============================================");
Console.WriteLine("  Multi-Model Router Sample");
Console.WriteLine("  Thompson Sampling for Model Selection");
Console.WriteLine("==============================================");
Console.WriteLine();

var agentSelector = new MockAgentSelector(priorAlpha: 2, priorBeta: 2, seed: 42);
var modelProvider = new MockModelProvider(seed: 42);

agentSelector.BeliefUpdated += (agentId, category, success, alpha, beta) =>
{
    var rate = (double)alpha / (alpha + beta) * 100;
    var outcome = success ? "SUCCESS" : "FAILURE";
    Console.WriteLine($"  -> Belief updated: {agentId}:{category} [{outcome}] Alpha={alpha} Beta={beta} Rate={rate:F1}%");
};

var compiled = RouterCatalog.CompiledService;
var answer = RouterCatalog.Answer.ToTypedJob();
var feedback = RouterCatalog.Feedback.ToTypedJob();

var builder = Host.CreateApplicationBuilder(args);
builder.Logging.SetMinimumLevel(LogLevel.Warning);
builder.Services.AddBifrostHostProfile(HostProfile.Development);
builder.Services.AddSingleton<IAgentSelector>(agentSelector);
builder.Services.AddSingleton<IModelProvider>(modelProvider);
builder.Services.AddSingleton<IJobStartPolicy, InProcessStartsOnly>();
builder.Services.AddScoped<AnswerQuery>();
builder.Services.AddScoped<RecordFeedback>();

var jobs = builder.Services.AddBifrost(compiled, RouterJson.Default.Options)
    .UseLocalExecution(options => options.ConfigurePool(RouterCatalog.Routing,
        limits => limits with { Pending = 16, PendingPerTenant = 16, Concurrency = 1, TerminalHistoryCapacity = 64 }));
jobs.For(RouterCatalog.Jobs.AnswerV1).Use<AnswerQuery>();
jobs.For(RouterCatalog.Jobs.FeedbackV1).Use<RecordFeedback>();

var host = builder.Build();
await using var hostOwner = (IAsyncDisposable)host;
await host.StartAsync();
var dispatcher = host.Services.GetRequiredService<LocalDispatcher>();
var stopping = host.Services.GetRequiredService<IHostApplicationLifetime>().ApplicationStopping;

var queries = new[]
{
    ("What is the capital of France?", QueryCategory.Factual, 5),
    ("Write a poem about the ocean", QueryCategory.Creative, 4),
    ("Explain how to implement a binary search algorithm", QueryCategory.Technical, 5),
    ("How are you doing today?", QueryCategory.Conversational, 4),
    ("What is the population of Tokyo?", QueryCategory.Factual, 3),
    ("Create a short story about a robot", QueryCategory.Creative, 5),
    ("What is machine learning?", QueryCategory.Factual, 4),
    ("Debug this code issue", QueryCategory.Technical, 2),
    ("What year did World War II end?", QueryCategory.Factual, 5),
    ("Write a haiku about spring", QueryCategory.Creative, 4),
    ("Implement a sorting algorithm", QueryCategory.Technical, 5),
    ("Hello, nice to meet you!", QueryCategory.Conversational, 5),
    ("What is the speed of light?", QueryCategory.Factual, 4),
    ("Compose a limerick", QueryCategory.Creative, 3),
    ("How does quicksort work?", QueryCategory.Technical, 5),
};

Console.WriteLine("Running workflow for sample queries...");
Console.WriteLine("(Each query simulates user feedback to update Thompson Sampling beliefs)");
Console.WriteLine();

var modelStats = new Dictionary<string, int>();

try
{
    for (int i = 0; i < queries.Length; i++)
    {
        var (query, _, rating) = queries[i];
        Console.WriteLine($"--- Query {i + 1}/{queries.Length} ---");
        Console.WriteLine($"Query: \"{query}\"");

        var workflowId = Guid.NewGuid();
        var result = await DispatchAsync(answer, workflowId, new($"answer-{workflowId:N}"), query);
        var state = result.State;
        Console.WriteLine($"Category: {state.Category}");
        Console.WriteLine($"Selected Model: {state.SelectedModel} (Confidence: {result.SelectionConfidence:P0})");
        modelStats[state.SelectedModel] = modelStats.GetValueOrDefault(state.SelectedModel) + 1;
        Console.WriteLine($"Response: {state.Response[..Math.Min(60, state.Response.Length)]}...");

        var userFeedback = new UserFeedback(rating, rating >= 4 ? "Good!" : "Could be better", DateTimeOffset.UtcNow);
        Console.WriteLine($"User Rating: {rating}/5");

        await DispatchAsync(feedback, Guid.NewGuid(), new($"feedback-{workflowId:N}"), state with { Feedback = userFeedback });
        Console.WriteLine();
    }
}
finally
{
    await host.StopAsync();
}

Console.WriteLine("==============================================");
Console.WriteLine("  Final Statistics");
Console.WriteLine("==============================================");
Console.WriteLine();

Console.WriteLine("Model Selection Distribution:");
foreach (var (model, count) in modelStats.OrderByDescending(kvp => kvp.Value))
{
    var pct = (double)count / queries.Length * 100;
    Console.WriteLine($"  {model}: {count} times ({pct:F1}%)");
}

Console.WriteLine();
Console.WriteLine("Final Belief States (Success Rates):");
var beliefs = agentSelector.GetBeliefs();
var models = new[] { "gpt-4", "claude-3", "local-model" };
var categories = Enum.GetNames<TaskCategory>();

foreach (var model in models)
{
    Console.WriteLine($"\n  {model}:");
    foreach (var category in categories)
    {
        var key = $"{model}:{category}";
        if (!beliefs.TryGetValue(key, out var belief))
        {
            continue;
        }

        var rate = (double)belief.Alpha / (belief.Alpha + belief.Beta) * 100;
        var observations = belief.Alpha + belief.Beta - 4;
        Console.WriteLine($"    {category}: {rate:F1}% ({observations} observations)");
    }
}

Console.WriteLine();
Console.WriteLine("Thompson Sampling learns over time which models perform best for each category.");
Console.WriteLine("Run multiple times to see how initial randomness affects exploration/exploitation.");

async Task<TResult> DispatchAsync<TRequest, TResult>(TypedJob<TRequest, TResult> job, Guid invocationId,
    OperationKey operation, TRequest input)
{
    var request = new LocalDispatchRequest<TRequest>("router-sample", invocationId, operation,
        DateTimeOffset.UtcNow.AddMinutes(1), input, PoolWorkClass.Interactive);
    var admission = dispatcher.TryDispatch(job, request, stopping);
    var ticket = admission.Ticket
        ?? throw new InvalidOperationException($"The local dispatcher rejected {job.Key}: {admission.Outcome}.");
    return await ticket.Completion.WaitAsync(stopping);
}

/// <summary>This console starts every job in-process, so it conceals all remote starts.</summary>
internal sealed class InProcessStartsOnly : IJobStartPolicy
{
    public ValueTask<JobStartAccess> AuthorizeAsync(RemoteJobPrincipal principal, JobKeyV1 job, JobStartOperation operation,
        CancellationToken cancellationToken) => ValueTask.FromResult(JobStartAccess.Concealed);
}
