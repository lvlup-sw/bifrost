---
title: "Agent Framework integration"
---

| API | Use |
| --- | --- |
| `CreateDurableAIAgent` | Adapt an `IChatClient` for durable turns |
| `AddBifrostDurableAgent` | Register a durable agent in the host |
| `AgentSessionIdentity` | Pair the tenant with the session ID |
| `InMemoryDurableAgentSessionStore` | Exercise session leases within one process |
| `MemoizingAgentChatClient` and `MemoizingAIFunction` | Wrap model and tool calls for memoization |

A session identifies the conversation. A delivery key identifies one request within it. Use separate keys for successive turns. See [the implementation](https://github.com/lvlup-sw/bifrost/tree/main/src/Bifrost.Agents.AgentFramework) and [offline session test](/bifrost/learn/maf-deep-dive/).

## Persist sessions

Register `services.AddPostgresDurableAgentSessionStore(connectionString)` from `LevelUp.Bifrost.Agents.AgentFramework.Npgsql`. Provision the effects schema before the first turn. A commit checks both the session revision and the active lease token. If a lease expires, reload the committed session before attempting another turn.
