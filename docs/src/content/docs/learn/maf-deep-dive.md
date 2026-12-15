---
title: "Run Agent Framework sessions"
---

Microsoft Agent Framework runs the agent turn. Bifrost controls admission, session ownership and the wait between turns. The [support sample](https://github.com/lvlup-sw/bifrost/tree/main/samples/Bifrost.AgentFramework) supplies a scripted `IChatClient` so the experiment needs no model key.

```sh
dotnet run -c Release --project samples/Bifrost.AgentFramework
```

## Read the output

- **Concurrent sessions** can overlap. The sample serializes turns for a given tenant and session. The observed peak depends on scheduling.
- **Timeout** leaves the last committed history intact. Check that the successor starts at turn one.
- **Workflow replies** show the damaged order at turn one and the credit request at turn two. A signal resumes the wait between them.

The local store loses its data on process exit. Test the storage and restart behavior of your deployed host separately. See [agent integration](/bifrost/reference/api/agents/).
