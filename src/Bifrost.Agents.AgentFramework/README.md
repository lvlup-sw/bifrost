# LevelUp.Bifrost.Agents.AgentFramework

Opt-in Microsoft Agent Framework (`Microsoft.Agents.AI`) adapter for Bifrost.

`LevelUp.Bifrost.Agents.AgentFramework` hosts any `AIAgent` inside canonical `Workflow<TState>` job dispatches or standalone `Pool` workers without hand-written session check-out or retry deduplication code:

- **Automatic sub-turn step memoization (`ChatClientBuilder.UseBifrostStepMemoization` / `CreateDurableAIAgent`)** — routes each `IChatClient` turn and each `AITool` invocation through `JobAttemptContext.RunAsync`, so retried job attempts replay completed model turns and tool calls without duplicate model billing or repeated side effects.
- **Session state continuity (`AgentTurnEnvelope` / `IDurableAgentSessionStore`)** — carries serialized `AgentSession` state either directly inside immutable workflow `TState` records across `AwaitSignal` turns or in a single-writer leased session store where timed-out turns leave prior session history unchanged.
- **Authorized tool bridging (`BifrostAgentToolBridge`)** — adapts Bifrost `AgentTool` instances with live `IAgentToolAuthorizer` grant verification, audit callbacks, and byte caps, alongside arbitrary `AIFunction` tools (including MCP and Ontology MCP tools) without coupling `Bifrost.Ontology` to `Microsoft.Agents.AI`.
- **Correlated OpenTelemetry (`Bifrost.Agents.AgentFramework`)** — emits nested turn, chat, and tool spans under the active Bifrost workflow and job activities.

## Getting started

Inside a job handler, create the agent from the application's `IChatClient`. Each model turn and tool call runs through the attempt's step memoization, so a retried attempt replays completed turns instead of calling the model again.

<!-- snippet: durable-ai-agent -->
```csharp
var agent = chatClient.CreateDurableAIAgent(
    instructions: "Answer from the attached invoice only.",
    name: "invoice-assistant");
```
