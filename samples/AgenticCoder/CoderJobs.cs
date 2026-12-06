// =============================================================================
// <copyright file="CoderJobs.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using AgenticCoder.Services;
using AgenticCoder.State;
using AgenticCoder.Steps;

using Microsoft.Extensions.DependencyInjection;

using Strategos.Abstractions;
using Strategos.Execution;
using Strategos.Services;
using Strategos.Services.Routes;
using Strategos.Services.Compilation;
using Strategos.Steps;

namespace AgenticCoder;

internal sealed record CoderJobs(
    TypedJob<CoderState, CoderState> Analyze,
    TypedJob<CoderState, CoderState> Plan,
    TypedJob<CoderState, CoderState> Generate,
    TypedJob<CoderState, CoderState> Test,
    TypedJob<CoderState, CoderState> Review,
    TypedJob<CoderState, CoderState> Complete)
{
    internal static CoderJobs Register(IServiceCollection services, ITaskAnalyzer analyzer, IPlanner planner,
        ICodeGenerator generator, ITestRunner testRunner)
    {
        var compiled = CoderCatalog.CompiledService;
        var worker = new WorkerBindings(compiled.Worker, compiled.Digest);
        var jobs = new CoderJobs(
            Bind(CoderCatalog.Analyze, new AnalyzeTask(analyzer)),
            Bind(CoderCatalog.Plan, new PlanImplementation(planner, analyzer)),
            Bind(CoderCatalog.Generate, new GenerateCode(generator)),
            Bind(CoderCatalog.Test, new RunTests(testRunner)),
            Bind(CoderCatalog.Review, new ReviewResults()),
            Bind(CoderCatalog.Complete, new Complete()));

        services.AddStrategosLocalExecution(compiled, worker.Build(), new Dictionary<string, LocalPoolLimits>
        {
            [CoderCatalog.Coding.Key] = new(16, 16, 1, TimeSpan.Zero),
        });
        return jobs;

        TypedJob<CoderState, CoderState> Bind(Job<CoderState, CoderState> declaration, IWorkflowStep<CoderState> step)
        {
            var job = declaration.ToTypedJob();
            worker.Bind(job, declaration.HandlerKey, async (attempt, input, ct) =>
            {
                var context = new StepContext
                {
                    CorrelationId = attempt.InvocationId.ToString("N"),
                    ExecutionId = attempt.InvocationId,
                    WorkflowId = input.WorkflowId,
                    StepName = step.GetType().Name,
                    Timestamp = DateTimeOffset.UtcNow,
                    CurrentPhase = job.Key.Name,
                };
                return (await step.ExecuteAsync(input, context, ct)).UpdatedState;
            });
            return job;
        }
    }
}
