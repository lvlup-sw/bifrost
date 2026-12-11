// The getting-started scenarios for LevelUp.Bifrost.Agents and LevelUp.Bifrost.Agents.AgentFramework: an agent step
// with typed output, and an Agent Framework agent whose model turns replay on a retried job attempt.
using Bifrost.Abstractions;
using Bifrost.Agents;
using Bifrost.Agents.Abstractions;
using Bifrost.Agents.AgentFramework;
using Bifrost.Steps;
using Microsoft.Agents.AI;
using Microsoft.Extensions.AI;
using Microsoft.Extensions.DependencyInjection;

namespace Bifrost.Scenarios.GettingStarted;

public sealed record DocumentState(Guid WorkflowId, string DocumentText, DocumentAnalysis? Analysis = null) : IWorkflowState;

public sealed record DocumentAnalysis(string Summary);

internal static class Agents
{
    internal static IAgentStep<DocumentState, DocumentAnalysis> BuildStep(IChatClient chatClient)
    {
        #region agent-step
        var step = new AgentStepBuilder<DocumentState, DocumentAnalysis>()
            .WithSystemPrompt(_ => "You are a document analyst. Extract key insights.")
            .WithUserPrompt(state => state.DocumentText)
            .WithApplyResult((state, analysis, _) =>
                Task.FromResult(new StepResult<DocumentState>(state with { Analysis = analysis })))
            .Build(chatClient);
        #endregion
        return step;
    }

    internal static AIAgent BuildAgent(IChatClient chatClient)
    {
        #region durable-ai-agent
        var agent = chatClient.CreateDurableAIAgent(
            instructions: "Answer from the attached invoice only.",
            name: "invoice-assistant");
        #endregion
        return agent;
    }

    internal static IServiceCollection RegisterPostgresSessions(IServiceCollection services, string connectionString)
    {
        #region agent-session-postgres
        services.AddPostgresDurableAgentSessionStore(connectionString);
        #endregion
        return services;
    }
}
