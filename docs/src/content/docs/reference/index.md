---
title: "Reference"
---

| Question | Reference |
| --- | --- |
| Which package belongs in this process? | [Package list](./packages/) |
| How do I declare a job, schedule or route? | [Route syntax](./workflow-routes/) and [workflow vocabulary](/bifrost/guide/workflow-vocabulary/) |
| What does the compiler produce? | [Generated artifacts](./api/generators/) and [diagnostics](./diagnostics/) |
| Which result tells me the run finished? | [Workflow API](./api/workflow/) |
| How do I inspect a committed decision? | [Durable history](./workflow-history/) |
| Which workflows use the shared kernel? | [Configuration](./configuration/) |
| How do I integrate a model? | [Agent sessions](./api/agents/) and [selection](./api/infrastructure/) |
| How do I query or change a domain object? | [Ontology API](./ontology/), [action calculus](./action-calculus/) and [retrieval](./api/rag/) |

## Upgrade an existing application

Use the [portable builder migration](./portable-fluent-inventory/) for `Service.Create`. For applications with generated sagas, start with [typed step migration](/bifrost/guide/typed-step-plans/). Before replacing a deployment, [check active runs](/bifrost/guide/change-a-workflow/).

## Research and historical records

These records preserve earlier designs and terminology. They are separate from the current API reference.

- [Ontological semantics](./ontological-semantics/) and [ontology-to-tools compilation](./ontology-to-tools-compilation/)
- [Coordination architecture](./2026-04-18-exarchos-basileus-coordination/) and [query relevance](./2026-04-19-data-shape-query-performance-relevance/)
- [Source ingestion](./2026-04-19-ingest-ontology-from-source/) and [MCP retrieval design](./2026-04-19-retrieval-composition-for-ontology-mcp/)
