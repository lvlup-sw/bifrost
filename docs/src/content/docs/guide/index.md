---
title: "Getting Started"
---

# Getting Started

Declare a workflow as a `[Service]` catalog. Its pools, jobs and schedules are static properties, and each workflow is a class whose node properties are connected in one `Define` method. The source generator compiles the catalog into a versioned service graph. The same graph runs in process on `LocalWorkflowRunner` or durably on PostgreSQL through `Bifrost.Durable`.

| Guide | What it covers |
| --- | --- |
| [Installation](./installation) | Packages for local, durable and HTTP hosts |
| [Workflow routes](./workflow-routes/) | Declare a catalog, its jobs and its workflow routes, with a complete example |
| [Change a deployed workflow](./change-a-workflow/) | Know when the graph changes, keep the old activation running and drain it with the run census |
| [Dispatch policy](./dispatch-policy/) | Pools, work classes and admission |
| [Caching](./caching/) | Memoized steps and the cache backplane |
| [Agent selection](./agents) | Thompson sampling for agent routing |

:::caution[Pages awaiting the 4.0 rewrite]
The first-workflow, branching, parallel, loop and approval tutorials still show the typed step plans and generated Wolverine sagas, which have been removed. Use the node table in [workflow routes](/bifrost/reference/workflow-routes/) for `Branch`, `Fork`, `Join`, `Loop` and `Approval` until they are rewritten.
:::

For conceptual background, see [Core Concepts](/learn/core-concepts). For API details, consult the [Reference](/reference/).
