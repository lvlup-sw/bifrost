---
title: "Choose an execution mode"
---

| Choose | When | Boundary to test |
| --- | --- | --- |
| `WorkflowHarness<TState>` | A test controls time and handler outcomes | Replay and duplicate deliveries inside the harness |
| Local execution | The application owns handlers and can lose pending work on exit | Capacity, caller grants and graceful shutdown |
| Embedded PostgreSQL | The application owns the durable coordinator | Schema migration, recovery and retained deployments |
| Bifrost.Server | A service owns PostgreSQL and calls stateless HTTP/2 handlers | Handler discovery, endpoint reachability and lease expiry |

## Match the client to the host

Use `IJobClient` for individual jobs. The [typed workflow client](/bifrost/guide/workflow-consumption/) opens runs in supported local and embedded hosts. The [server protocol](/bifrost/guide/server/) has its own operations. Installing a handler SDK does not give a worker the coordinator’s authority.

## Compare performance

Measure your mix of jobs, waits and payloads. A closed-loop drain measures how fast a backlog clears. An open-loop test measures latency while new requests keep arriving. Check saturation before comparing percentiles. The [qualification report](https://github.com/lvlup-sw/bifrost/blob/main/docs/architecture/benchmarks/2026-12-14-t2-kernel-certification.md) separates single-job rates from three-step workflow completions.
