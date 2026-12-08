# Session-keyed Agent Framework turns and durable workflows

This sample runs real Microsoft Agent Framework (`Microsoft.Agents.AI`) sessions through `LevelUp.Bifrost.Agents.AgentFramework` using both keyed local pool dispatch and a canonical `Workflow<TState>` with external signal waits. A scripted `IChatClient` provides offline model responses.

```sh
dotnet run -c Release --project samples/Bifrost.AgentFramework
```

`IChatClient.CreateDurableAIAgent(...)` and `AddBifrostDurableAgent(...)` replace hand-rolled `AgentSession` check-out, deserialization, serialization, retry memoization, and timeout cleanup:

1. **Keyed per-session pool dispatch:** `CreateSessionFairnessBinding` runs at most one turn at a time per `(tenant, sessionId)` with an eight-turn pending queue bound per session while other sessions execute in parallel across workers. `InMemoryDurableAgentSessionStore` enforces single-writer session leases, and `DurableAgentRunner` ensures a timed-out turn leaves committed session history untouched.
2. **Multi-turn canonical `Workflow<TState>`:** `SupportEscalationWorkflow` dispatches an `AIAgent` turn, suspends on `AwaitSignal<string>` for a customer follow-up message without holding a worker thread, and resumes the second `AIAgent` turn using the serialized `AgentSession` carried in immutable workflow state.
