---
title: "From declaration to completion"
---

## Compile a contract

A `[Service]` catalog declares pools, jobs and schedules. A job pairs a versioned request and result with a pool. A workflow composes these jobs with decisions and waits. The generator compiles the declaration into a portable graph and emits typed handles.

The graph digest identifies the declaration. The activation also pins executable code, readers and settings. A handler change can require a new activation even when the graph stays identical.

## Admit one request

A stable delivery key lets the caller recover a receipt after losing the reply. Admission can reject work before a handler runs. An accepted receipt records the start, even if the first action is a delay. Save the run ID to distinguish that generation from its successors.

## Execute and observe

A dispatch asks a worker to do work. A reducer turns its recorded outcome into the next state. Keep time, randomness, model calls and external writes outside inline projections. Replaying a recorded model answer differs from asking the model again.

A snapshot answers “where is the run now?” Optional [history](/bifrost/reference/workflow-history/) answers “which transitions committed?” A terminal completion distinguishes success, failure, cancellation and supersession. Stopping a watch only stops that observer.

[Try the invoice lifecycle](/bifrost/guide/first-workflow/).
