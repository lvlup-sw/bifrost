---
title: "Choose and run an agent"
---

Separate selection from execution. A selector chooses a candidate for a task category. A worker calls the model and records the result. A later evaluation supplies feedback.

## Select a candidate

1. Limit candidates to models the tenant can use for this request.
2. Pass the task and candidates to `IAgentSelector.SelectAgentAsync`. Keep the chosen model and category with the request.
3. Record feedback through `RecordOutcomeAsync` once the outcome is known. Deduplicate repeated feedback before updating beliefs.

Use the [model router](/bifrost/examples/thompson-sampling/) to see how uncertain estimates affect selection.

For multiple hosts, provision the effects store after the allocator and register `AddPostgresBeliefStore(dataSource)`. Each observation adds to the stored counts atomically. A lost reply can still lead to duplicate feedback, so track the evaluation ID in the application.

## Run a turn

For a conversation, include the tenant and session in the scheduling key. Serialize turns that update the same history. Keep a stable operation identity across a retry and distinguish another attempt from a new user message.

For a long pause, persist the state needed by the next turn and wait for a typed signal. [Run the support sample](/bifrost/learn/maf-deep-dive/) to check the timeout and follow-up paths. For retrieval, [query typed objects](/bifrost/guide/ontology/similarity-search/) before building the prompt.
