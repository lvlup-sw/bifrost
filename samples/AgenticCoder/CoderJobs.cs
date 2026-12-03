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
using Strategos.Builders;
using Strategos.Execution;
using Strategos.Services;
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
        var service = Service.Create("agentic-coder");
        var pool = service.Pool("coding").PerTenantConcurrency(1);
        var state = new Schema<CoderState>("coder.state");
        var jobs = new CoderJobs(Declare("analyze"), Declare("plan"), Declare("generate"), Declare("test"),
            Declare("review"), Declare("complete"));
        var compiled = ServiceCompiler.Compile(service.Build()).Service
            ?? throw new InvalidOperationException("The coding service definition did not compile.");
        var worker = new WorkerBindings(compiled.Worker, compiled.Digest);

        Bind(jobs.Analyze, new AnalyzeTask(analyzer));
        Bind(jobs.Plan, new PlanImplementation(planner, analyzer));
        Bind(jobs.Generate, new GenerateCode(generator));
        Bind(jobs.Test, new RunTests(testRunner));
        Bind(jobs.Review, new ReviewResults());
        Bind(jobs.Complete, new Complete());

        services.AddStrategosLocalExecution(compiled, worker.Build(), new Dictionary<string, LocalPoolLimits>
        {
            [pool.Key] = new(16, 16, 1, TimeSpan.Zero),
        });
        return jobs;

        TypedJob<CoderState, CoderState> Declare(string name) =>
            TypedJob<CoderState, CoderState>.From(service.Job(name, 1, state, state).In(pool).Handler(Handler(name)));

        void Bind<TStep>(TypedJob<CoderState, CoderState> job, TStep step) where TStep : IWorkflowStep<CoderState>
        {
            worker.Bind(job, Handler(job.Key.Name), async (attempt, input, ct) =>
            {
                var context = new StepContext
                {
                    CorrelationId = attempt.InvocationId.ToString("N"),
                    ExecutionId = attempt.InvocationId,
                    WorkflowId = input.WorkflowId,
                    StepName = typeof(TStep).Name,
                    Timestamp = DateTimeOffset.UtcNow,
                    CurrentPhase = job.Key.Name,
                };
                return (await step.ExecuteAsync(input, context, ct)).UpdatedState;
            });
        }
    }

    private static string Handler(string name) => $"coder.{name}";
}
