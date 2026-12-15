---
title: "When to use a workflow"
---

Start with a job when one handler owns the result. A pool limits concurrent calls and bounds the pending queue. Choose what callers do when capacity runs out before adding retries.

Use a workflow when the next action depends on a recorded outcome. An invoice can wait days for payment without keeping a handler busy. The declaration describes which result advances the invoice. The host decides where to run the work and how to persist it.

## Three questions before implementation

- **Can the process lose this work?** Local receipts last for the process lifetime. Choose PostgreSQL when a restart must preserve a wait.
- **Can the handler repeat its effect?** A retry after a lost reply can repeat an external call. Use an operation key the destination recognizes or reconcile the effect.
- **Who can resume the run?** Store the run ID and check the current caller’s grants on each operation.

[Compare execution modes](./comparison/) or [follow a run from admission to completion](./core-concepts/).
