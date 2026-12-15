# LevelUp.Bifrost.Agents.AgentFramework.Npgsql

PostgreSQL persistence for Microsoft Agent Framework (`Microsoft.Agents.AI`) conversation sessions hosted by `DurableAgentRunner`.

## Getting started

<!-- snippet: agent-session-postgres -->
```csharp
services.AddPostgresDurableAgentSessionStore(connectionString);
```

## Overview

`PostgresDurableAgentSessionStore` implements `IDurableAgentSessionStore` over `bifrost_effects.agent_session`, part of the versioned `effects` schema managed by `bifrost-schema`:

- Sessions survive worker and server host restarts.
- Concurrent writers are serialized per `(Tenant, SessionId)` with expiring turn leases.
- Commits enforce optimistic compare-and-swap on both the expected session `revision` and active `lease_token`, rejecting stale writers cleanly.
