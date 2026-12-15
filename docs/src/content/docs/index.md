---
title: "Durable jobs and workflows for .NET"
---

A report request takes one job. An invoice that waits for payment, sends a reminder and escalates after a deadline needs a workflow. Bifrost lets both share a bounded pool of workers.

[Run the invoice example](/bifrost/guide/first-workflow/) with a virtual clock and no database. Then [choose a host](/bifrost/learn/comparison/) for the guarantees your application needs.

## What are you building?

| Goal | Start here |
| --- | --- |
| Keep a batch from crowding out interactive requests | [Pool capacity and dispatch policy](/bifrost/guide/dispatch-policy/) |
| Describe work in C# | [Plans and named routes](/bifrost/guide/workflow-routes/) |
| Resume after a restart or deliver a signal twice | [Typed workflow runs](/bifrost/guide/workflow-consumption/) |
| Run handlers in another process | [Server and handler SDK](/bifrost/guide/server/) |
| Upgrade while earlier runs are waiting | [Retain a deployment](/bifrost/guide/change-a-workflow/) |
| Call a model or query a domain | [Agents](/bifrost/guide/agents/) and [ontology](/bifrost/guide/ontology/) |

## Coming from an earlier version?

The C# compiler now checks inline workflow expressions. The host checks the deployed readers and routes. See [compiler diagnostics](/bifrost/reference/diagnostics/agwf-agsr/) and [outcome compatibility on .NET 10 and 11](/bifrost/guide/workflow-routes/#read-outcomes-on-both-targets).
