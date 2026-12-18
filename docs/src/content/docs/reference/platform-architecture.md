---
title: "How a workflow reaches a worker"
---

## Build

The source generator reads a catalog, compiles the workflow and emits role artifacts. The graph records the choices available to the coordinator. The deployment pins the actual readers, executables and settings. [Inspect generated artifacts](../api/generators/).

## Execute

1. A scoped caller requests admission. The host checks the principal and policy. An accepted delivery returns a receipt.
2. The coordinator evaluates a route. For a dispatch, a pool controls admission and chooses eligible work.
3. A worker invokes the handler. With [Bifrost.Server](/bifrost/guide/server/), the worker receives a leased HTTP/2 request. In an embedded deployment the application binds the handler.
4. The coordinator applies the outcome. An approval or signal wait can park the run until a later transaction. A terminal outcome closes it.

## Recover

The durable runtime persists workflow runs, checkpoints, allocator intents, supervisor records, and internal message queues directly in PostgreSQL schemas managed by `LevelUp.Bifrost.Schema`. The [embedded kernel](../configuration/) and `Bifrost.Server` share the compact `bifrost_server` kernel tables, and `LevelUp.Bifrost.Durable.Wolverine` adds an opt-in PostgreSQL Wolverine transactional outbox for external terminal messages. All durable paths require careful handling of effects outside the database transaction: use a destination operation key and reconcile ambiguous results.

For the historical Basileus design, see [the 3.0 architecture record](https://github.com/lvlup-sw/bifrost/blob/c57c7055/docs/src/content/docs/reference/platform-architecture.md).
