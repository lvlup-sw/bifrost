# LevelUp.Bifrost.Agents

Standalone inference workers and typed evidence.

The package includes the agent framework integration, selection policies, budget controls, and vector-store adapters.

## Getting started

Build an agent step with typed output from the application's `IChatClient`. The step asks the model for a `DocumentAnalysis` and folds it into the next immutable state.

<!-- snippet: agent-step -->
```csharp
var step = new AgentStepBuilder<DocumentState, DocumentAnalysis>()
    .WithSystemPrompt(_ => "You are a document analyst. Extract key insights.")
    .WithUserPrompt(state => state.DocumentText)
    .WithApplyResult((state, analysis, _) =>
        Task.FromResult(new StepResult<DocumentState>(state with { Analysis = analysis })))
    .Build(chatClient);
```
