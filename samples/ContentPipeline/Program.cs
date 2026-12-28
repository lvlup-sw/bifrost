// =============================================================================
// <copyright file="Program.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using Bifrost.Contracts;
using Bifrost.Execution;
using Bifrost.Services;
using Bifrost.Services.Compilation;
using Bifrost.Services.Routes;

using ContentPipeline;
using ContentPipeline.Services;
using ContentPipeline.State;
using ContentPipeline.Steps;

using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;

Console.WriteLine("===========================================");
Console.WriteLine("  Content Pipeline Sample Application");
Console.WriteLine("===========================================");
Console.WriteLine();

var compiled = ContentCatalog.CompiledService;

Console.WriteLine($"Workflow: {compiled.Graph.ServiceKey}");
Console.WriteLine($"Steps: {nameof(GenerateDraft)} -> {nameof(AiReviewContent)} -> {nameof(AwaitHumanApproval)} -> {nameof(PublishContent)}");
Console.WriteLine();

var workflowId = Guid.NewGuid();
var initialState = new ContentState
{
    WorkflowId = workflowId,
    Title = "Introduction to AI-Powered Content Generation",
};

Console.WriteLine($"Starting workflow: {workflowId}");
Console.WriteLine($"Content title: {initialState.Title}");
Console.WriteLine();

var timeProvider = TimeProvider.System;
var llmService = new MockLlmService();
var reject = args.Contains("--reject", StringComparer.Ordinal);
var approvalService = new MockApprovalService(
    shouldApprove: !reject,
    reviewerId: "editor-jane",
    feedback: reject ? "Content needs revision." : "Great article! Ready for publication.");
var publishingService = new MockPublishingService();

var builder = Host.CreateApplicationBuilder();
builder.Logging.SetMinimumLevel(LogLevel.Warning);
builder.Services.AddBifrostHostProfile(HostProfile.Development);
builder.Services.AddSingleton(timeProvider);
builder.Services.AddSingleton<ILlmService>(llmService);
builder.Services.AddSingleton<IApprovalService>(approvalService);
builder.Services.AddSingleton<IPublishingService>(publishingService);
builder.Services.AddSingleton<IJobStartPolicy, InProcessStartsOnly>();
builder.Services.AddScoped<GenerateDraft>();
builder.Services.AddScoped<AiReviewContent>();
builder.Services.AddScoped<AwaitHumanApproval>();
builder.Services.AddScoped<PublishContent>();
builder.Services.AddScoped<UnpublishContent>();

var jobs = builder.Services.AddBifrost(compiled, ContentJson.Default.Options)
    .UseLocalExecution(options => options.ConfigurePool(ContentCatalog.Editorial,
        limits => limits with { Pending = 16, PendingPerTenant = 16, Concurrency = 1, TerminalHistoryCapacity = 64 }));
jobs.For(ContentCatalog.Jobs.GenerateDraftV1).Use<GenerateDraft>();
jobs.For(ContentCatalog.Jobs.AiReviewV1).Use<AiReviewContent>();
jobs.For(ContentCatalog.Jobs.AwaitApprovalV1).Use<AwaitHumanApproval>();
jobs.For(ContentCatalog.Jobs.PublishV1).Use<PublishContent>();
jobs.For(ContentCatalog.Jobs.UnpublishV1).Use<UnpublishContent>();

var draftJob = ContentCatalog.GenerateDraft.ToTypedJob();
var reviewJob = ContentCatalog.AiReview.ToTypedJob();
var approvalJob = ContentCatalog.AwaitApproval.ToTypedJob();
var publishJob = ContentCatalog.Publish.ToTypedJob();
var unpublishJob = ContentCatalog.Unpublish.ToTypedJob();

var host = builder.Build();
await using var hostOwner = (IAsyncDisposable)host;
await host.StartAsync();
var dispatcher = host.Services.GetRequiredService<LocalDispatcher>();
var stopping = host.Services.GetRequiredService<IHostApplicationLifetime>().ApplicationStopping;

try
{
    Console.WriteLine("--- Step 1: Generate Draft ---");
    var currentState = await RunAsync(draftJob, initialState);
    Console.WriteLine($"Draft generated: {currentState.Draft.Length} characters");
    Console.WriteLine($"Preview: {currentState.Draft[..Math.Min(200, currentState.Draft.Length)]}...");
    Console.WriteLine();

    Console.WriteLine("--- Step 2: AI Review Content ---");
    currentState = await RunAsync(reviewJob, currentState);
    Console.WriteLine($"AI Quality Score: {currentState.AiQualityScore:P0}");
    Console.WriteLine($"AI Feedback: {currentState.AiReviewFeedback}");
    Console.WriteLine();

    Console.WriteLine("--- Step 3: Await Human Approval ---");
    currentState = await RunAsync(approvalJob, currentState);
    Console.WriteLine($"Reviewer: {currentState.HumanDecision?.ReviewerId}");
    Console.WriteLine($"Decision: {(currentState.HumanDecision?.Approved == true ? "APPROVED" : "REJECTED")}");
    Console.WriteLine($"Feedback: {currentState.HumanDecision?.Feedback}");
    Console.WriteLine();

    Console.WriteLine("--- Step 4: Publish Content ---");
    currentState = await RunAsync(publishJob, currentState);
    Console.WriteLine($"Published URL: {currentState.PublishedUrl}");
    Console.WriteLine($"Published At: {currentState.PublishedAt}");
    Console.WriteLine();

    PrintAuditTrail(currentState);

    if (reject)
    {
        VerifyRejection(currentState);
        return;
    }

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

static void PrintAuditTrail(ContentState currentState)
{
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
}

static void VerifyRejection(ContentState currentState)
{
    if (currentState.HumanDecision?.Approved != false || currentState.PublishedUrl is not null ||
        currentState.PublishedAt is not null || currentState.AuditEntries.Any(entry => entry.Action == "Content Published"))
    {
        throw new InvalidOperationException("Rejected content passed the publication gate.");
    }

    Console.WriteLine("Publication skipped after rejection.");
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

/// <summary>This console starts every job in-process, so it conceals all remote starts.</summary>
internal sealed class InProcessStartsOnly : IJobStartPolicy
{
    public ValueTask<JobStartAccess> AuthorizeAsync(RemoteJobPrincipal principal, JobKeyV1 job, JobStartOperation operation,
        CancellationToken cancellationToken) => ValueTask.FromResult(JobStartAccess.Concealed);
}
