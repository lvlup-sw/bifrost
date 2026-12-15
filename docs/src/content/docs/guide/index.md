---
title: "Build and operate a workflow"
---

1. [Run three invoices](./first-workflow/). Inspect the timer, the repeated payment and the retry.
2. [Install the packages](./installation/) for the processes you own.
3. [Declare the catalog and plan](./workflow-routes/). Give work a pool, a contract and a recovery policy.
4. [Start a run](./workflow-consumption/). Keep the receipt, reopen by ID and follow committed updates.
5. [Roll out a change](./change-a-workflow/). Keep the earlier deployment available for active runs.

## Model an export

The [order export](../examples/order-processing/) combines four routing decisions. [Load metadata concurrently](./parallel/), [page through orders](./loops/), [choose whether to preview](./branching/) and [wait for a reviewer](./approvals/).

## Operate the host

Choose a [dispatch policy](./dispatch-policy/), configure [durable storage](../reference/configuration/) or connect [HTTP/2 workers](./server/). Use [traces](./tracing-and-sampling/) to investigate timing and [history](../reference/workflow-history/) to establish which decisions committed.
