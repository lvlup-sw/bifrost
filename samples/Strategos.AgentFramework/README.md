# Session-keyed Agent Framework turns

This sample runs real Agent Framework sessions through the Strategos local dispatcher. A scripted `IChatClient` provides all model responses.

```sh
dotnet run -c Release --project samples/Strategos.AgentFramework
```

The app saves a request before it queues the turn ID. The keyed dispatcher runs one turn at a time per tenant and session. A session can hold eight pending turns while other sessions use free workers. The admitted tenant and saved turn must match before the handler loads the session.

Each attempt opens an asynchronous DI scope. The scoped handler creates or deserializes the agent session, awaits inference, and saves the serialized state and reply together in the app store. Scope disposal releases the session before its next turn can start.

The dispatcher applies a cooperative 30-second attempt timeout when the handler starts. The handler passes that token to Agent Framework and uses no automatic retries. The offline test advances its clock after the scripted client starts. It verifies that the timeout leaves the session history unchanged and that a new turn can run in the same session.

The run checks ordered histories, overflow, parallel sessions, and distinct handler scopes. The queue and sample store are process-local. Use a persistent application store to recover saved requests after a restart.
