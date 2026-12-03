// =============================================================================
// <copyright file="Program.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using ContentPipeline.Services;
using ContentPipeline.State;
using ContentPipeline.Steps;

using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;

using Strategos.Abstractions;
using Strategos.Builders;
using Strategos.Execution;
using Strategos.Services;
using Strategos.Services.Compilation;
using Strategos.Steps;

Console.WriteLine("===========================================");
Console.WriteLine("  Content Pipeline Sample Application");
Console.WriteLine("===========================================");
Console.WriteLine();

var service = Service.Create("content-pipeline");
var pool = service.Pool("editorial").PerTenantConcurrency(1);
var stateSchema = new Schema<ContentState>("content-pipeline.state");
var draftJob = DeclareJob("generate-draft");
var reviewJob = DeclareJob("ai-review");
var approvalJob = DeclareJob("await-approval");
var publishJob = DeclareJob("publish");
var unpublishJob = DeclareJob("unpublish");
var definition = service.Build();
var compiled = ServiceCompiler.Compile(definition).Service
    ?? throw new InvalidOperationException("The content pipeline service definition did not compile.");

Console.WriteLine($"Workflow: {definition.ServiceKey}");
Console.WriteLine($"Steps: {nameof(GenerateDraft)} -> {nameof(AiReviewContent)} -> {nameof(AwaitHumanApproval)} -> {nameof(PublishContent)}");
Console.WriteLine();

// Create initial state
var workflowId = Guid.NewGuid();
var initialState = new ContentState
{
    WorkflowId = workflowId,
    Title = "Introduction to AI-Powered Content Generation",
};

Console.WriteLine($"Starting workflow: {workflowId}");
Console.WriteLine($"Content title: {initialState.Title}");
Console.WriteLine();

// Create services
var timeProvider = TimeProvider.System;
var llmService = new MockLlmService();
var reject = args.Contains("--reject", StringComparer.Ordinal);
var approvalService = new MockApprovalService(
    shouldApprove: !reject,
    reviewerId: "editor-jane",
    feedback: reject ? "Content needs revision." : "Great article! Ready for publication.");
var publishingService = new MockPublishingService();
var bindings = new WorkerBindings(compiled.Worker, compiled.Digest);
Bind(draftJob, new GenerateDraft(llmService, timeProvider));
Bind(reviewJob, new AiReviewContent(llmService, timeProvider));
Bind(approvalJob, new AwaitHumanApproval(approvalService, timeProvider));
Bind(publishJob, new PublishContent(publishingService, timeProvider));
Bind(unpublishJob, new UnpublishContent(publishingService, timeProvider));

var builder = Host.CreateApplicationBuilder();
builder.Logging.SetMinimumLevel(LogLevel.Warning);
builder.Services.AddStrategosHostProfile(HostProfile.Development);
builder.Services.AddStrategosLocalExecution(compiled, bindings.Build(), new Dictionary<string, LocalPoolLimits>
{
    [pool.Key] = new(16, 16, 1, TimeSpan.Zero),
});

var host = builder.Build();
await using var hostOwner = (IAsyncDisposable)host;
await host.StartAsync();
var dispatcher = host.Services.GetRequiredService<LocalDispatcher>();
var stopping = host.Services.GetRequiredService<IHostApplicationLifetime>().ApplicationStopping;

try
{
    // Step 1: Generate Draft
    Console.WriteLine("--- Step 1: Generate Draft ---");
    var currentState = await RunAsync(draftJob, initialState);
    Console.WriteLine($"Draft generated: {currentState.Draft.Length} characters");
    Console.WriteLine($"Preview: {currentState.Draft[..Math.Min(200, currentState.Draft.Length)]}...");
    Console.WriteLine();

    // Step 2: AI Review Content
    Console.WriteLine("--- Step 2: AI Review Content ---");
    currentState = await RunAsync(reviewJob, currentState);
    Console.WriteLine($"AI Quality Score: {currentState.AiQualityScore:P0}");
    Console.WriteLine($"AI Feedback: {currentState.AiReviewFeedback}");
    Console.WriteLine();

    // Step 3: Await Human Approval
    Console.WriteLine("--- Step 3: Await Human Approval ---");
    currentState = await RunAsync(approvalJob, currentState);
    Console.WriteLine($"Reviewer: {currentState.HumanDecision?.ReviewerId}");
    Console.WriteLine($"Decision: {(currentState.HumanDecision?.Approved == true ? "APPROVED" : "REJECTED")}");
    Console.WriteLine($"Feedback: {currentState.HumanDecision?.Feedback}");
    Console.WriteLine();

    // Step 4: Publish Content
    Console.WriteLine("--- Step 4: Publish Content ---");
    currentState = await RunAsync(publishJob, currentState);
    Console.WriteLine($"Published URL: {currentState.PublishedUrl}");
    Console.WriteLine($"Published At: {currentState.PublishedAt}");
    Console.WriteLine();

    // Display Audit Trail
    Console.WriteLine("===========================================");
    Console.WriteLine("             AUDIT TRAIL");
    Console.WriteLine("===========================================");
    foreach (var entry in currentState.AuditEntries)
    {
        Console.WriteLine($"[{entry.Timestamp:yyyy-MM-dd HH:mm:ss}] {entry.Action}");
        Console.WriteLine($"  Actor: {entry.Actor}");
        if (entry.Details != null)
        {
            Console.WriteLine($"  Details: {entry.Details}");
        }

        Console.WriteLine();
    }

    if (reject)
    {
        if (currentState.HumanDecision?.Approved != false || currentState.PublishedUrl is not null ||
            currentState.PublishedAt is not null || currentState.AuditEntries.Any(entry => entry.Action == "Content Published"))
        {
            throw new InvalidOperationException("Rejected content passed the publication gate.");
        }

        Console.WriteLine("Publication skipped after rejection.");
        return;
    }

    // Demonstrate compensation (unpublish)
    Console.WriteLine("===========================================");
    Console.WriteLine("     DEMONSTRATING COMPENSATION");
    Console.WriteLine("===========================================");
    Console.WriteLine("Simulating post-publication issue...");
    Console.WriteLine();

    var publishedUrl = currentState.PublishedUrl;
    if (publishedUrl is null || !publishingService.IsPublished(publishedUrl))
    {
        throw new InvalidOperationException("Approved content was not published.");
    }

    var compensatedState = await RunAsync(unpublishJob, currentState);
    if (compensatedState.PublishedUrl is not null || publishingService.IsPublished(publishedUrl))
    {
        throw new InvalidOperationException("The compensation did not remove the publication.");
    }

    Console.WriteLine($"Content unpublished: {compensatedState.PublishedUrl is null}");
    Console.WriteLine();

    // Final audit entry from compensation
    var lastAuditEntry = compensatedState.AuditEntries.Last();
    Console.WriteLine($"Compensation audit entry:");
    Console.WriteLine($"  Action: {lastAuditEntry.Action}");
    Console.WriteLine($"  Actor: {lastAuditEntry.Actor}");
    Console.WriteLine($"  Details: {lastAuditEntry.Details}");
    Console.WriteLine();

    Console.WriteLine("===========================================");
    Console.WriteLine("        WORKFLOW COMPLETED");
    Console.WriteLine("===========================================");
}
finally
{
    await host.StopAsync();
}

TypedJob<ContentState, ContentState> DeclareJob(string name) =>
    TypedJob<ContentState, ContentState>.From(service.Job(name, 1, stateSchema, stateSchema).In(pool).Handler(name));

void Bind(TypedJob<ContentState, ContentState> job, IWorkflowStep<ContentState> step)
{
    var stepName = step.GetType().Name;
    bindings.Bind(job, job.Key.Name, async (_, state, cancellationToken) =>
    {
        var context = StepContext.Create(state.WorkflowId, stepName, stepName);
        return (await step.ExecuteAsync(state, context, cancellationToken)).UpdatedState;
    });
}

async Task<ContentState> RunAsync(TypedJob<ContentState, ContentState> job, ContentState state)
{
    var request = new LocalDispatchRequest<ContentState>("editorial-sample", Guid.NewGuid(),
        new($"{state.WorkflowId:N}-{job.Key.Name}"), timeProvider.GetUtcNow().AddMinutes(1), state);
    var admission = dispatcher.TryDispatch(job, request, stopping);
    var ticket = admission.Ticket
        ?? throw new InvalidOperationException($"The local dispatcher rejected {job.Key}: {admission.Outcome}.");
    return await ticket.Completion.WaitAsync(stopping);
}
