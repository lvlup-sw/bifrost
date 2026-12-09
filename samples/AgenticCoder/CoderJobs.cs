// =============================================================================
// <copyright file="CoderJobs.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using AgenticCoder.Services;
using AgenticCoder.Steps;

using Bifrost.Contracts;
using Bifrost.Execution;
using Bifrost.Services.Compilation;

using Microsoft.Extensions.DependencyInjection;

namespace AgenticCoder;

/// <summary>Registers the coding pool and binds each generated job handle to its typed handler.</summary>
internal static class CoderJobs
{
    internal static void Register(IServiceCollection services, ITaskAnalyzer analyzer, IPlanner planner,
        ICodeGenerator generator, ITestRunner testRunner)
    {
        services.AddSingleton(analyzer);
        services.AddSingleton(planner);
        services.AddSingleton(generator);
        services.AddSingleton(testRunner);
        services.AddSingleton<IJobStartPolicy, InProcessStartsOnly>();
        services.AddScoped<AnalyzeTask>();
        services.AddScoped<PlanImplementation>();
        services.AddScoped<GenerateCode>();
        services.AddScoped<RunTests>();
        services.AddScoped<ReviewResults>();
        services.AddScoped<Complete>();

        var jobs = services.AddBifrost(CoderCatalog.CompiledService, CoderJson.Default.Options)
            .UseLocalExecution(options => options.ConfigurePool(CoderCatalog.Coding,
                limits => limits with { Pending = 16, PendingPerTenant = 16, Concurrency = 1, TerminalHistoryCapacity = 64 }));
        jobs.For(CoderCatalog.Jobs.AnalyzeV1).Use<AnalyzeTask>();
        jobs.For(CoderCatalog.Jobs.PlanV1).Use<PlanImplementation>();
        jobs.For(CoderCatalog.Jobs.GenerateV1).Use<GenerateCode>();
        jobs.For(CoderCatalog.Jobs.TestV1).Use<RunTests>();
        jobs.For(CoderCatalog.Jobs.ReviewV1).Use<ReviewResults>();
        jobs.For(CoderCatalog.Jobs.CompleteV1).Use<Complete>();
    }

    /// <summary>The workflow runner's view of every job: the typed key plus the serializers it reads and writes with.</summary>
    internal static LocalWorkflowJobs WorkflowJobs()
    {
        var jobs = new LocalWorkflowJobs();
        foreach (var job in new[] { CoderCatalog.Analyze, CoderCatalog.Plan, CoderCatalog.Generate, CoderCatalog.Test, CoderCatalog.Review, CoderCatalog.Complete })
        {
            jobs.Bind(job.ToTypedJob(), CoderJson.Default.CoderState, CoderJson.Default.CoderState);
        }

        return jobs;
    }

    /// <summary>This console starts every job from its own workflow, so it conceals all remote starts.</summary>
    private sealed class InProcessStartsOnly : IJobStartPolicy
    {
        public ValueTask<JobStartAccess> AuthorizeAsync(RemoteJobPrincipal principal, JobKeyV1 job, JobStartOperation operation,
            CancellationToken cancellationToken) => ValueTask.FromResult(JobStartAccess.Concealed);
    }
}
