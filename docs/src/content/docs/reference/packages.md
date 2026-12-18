---
title: "Package Ecosystem"
---

Start with `LevelUp.Bifrost` in a single process, or `LevelUp.Bifrost.Client` in an HTTP caller.

## Jobs and workflows

| NuGet package | License | What it does | Use it when… |
| --- | --- | --- | --- |
| `LevelUp.Bifrost` | BSL 1.1 | Generates typed job handles and workflows, validates workflows at build time, and runs bounded pools in memory. | You define jobs or workflows and run them in your .NET 10 app. |
| `LevelUp.Bifrost.Durable` | BSL 1.1 | Persists work, receipts, leases, and workflow state in PostgreSQL with no Marten or Wolverine runtime dependencies. | Accepted work or paused workflows must survive restarts. |
| `LevelUp.Bifrost.Durable.Wolverine` | BSL 1.1 | Adds opt-in Wolverine PostgreSQL transactional outbox (`End.Emit`) and durable inbox deduplication for durable hosts. | Workflows emit external Wolverine messages or consume Wolverine queues. |
| `LevelUp.Bifrost.Durable.Redis` | BSL 1.1 | Adds an opt-in Redis pub/sub wake backplane for durable workers. PostgreSQL stays the system of record. | A large durable worker cluster needs faster wakes than PostgreSQL notifications give. |
| `LevelUp.Bifrost.Quartz` | BSL 1.1 | Wakes cron, interval, and one-shot schedules and delivers due occurrences. | Your service runs scheduled work alongside on-demand pools. |
| `LevelUp.Bifrost.Testing` | BSL 1.1 | Controls virtual time, transaction boundaries, and redelivery deterministically. | You test retries, lease expiry, or schedule recovery. |

## HTTP and hosting

| Package / Module | License | What it does | Use it when… |
| --- | --- | --- | --- |
| `LevelUp.Bifrost.Server` | BSL 1.1 | Hosts the durable HTTP/2 service. | The server owns PostgreSQL and leases work to remote handlers. |
| `LevelUp.Bifrost.Server.Sdk` | Apache-2.0 | Maps discovery, step and binding endpoints. | You deploy a [stateless handler](/bifrost/guide/server/). |
| `LevelUp.Bifrost.WorkerRunner.Hosting` | BSL 1.1 | Hosts isolated worker execution. | Your deployment launches external workers. |
| `LevelUp.Bifrost.WorkerRunner.Docker` | BSL 1.1 | Provides the Docker backend. | Workers run in containers. |
| `LevelUp.Bifrost.WorkerRunner.Testing` | BSL 1.1 | Tests runner conformance. | You implement a worker backend. |
| `LevelUp.Bifrost.AspNetCore` | BSL 1.1 | Maps authenticated HTTP endpoints for job submission, status, lineage, and operator actions. | You host a Bifrost job or workflow service over HTTP. |
| `LevelUp.Bifrost.Client` | **Apache-2.0** | Submits jobs, recovers receipts, and reads status and results over HTTP. | Your .NET app calls a Bifrost service in another process. |
| `LevelUp.Bifrost.Templates` | Apache-2.0 | Installs .NET project templates. | You want a starter application. |
| `LevelUp.Bifrost.Aspire` | **Apache-2.0** | Wires Bifrost hosts, OTLP meters/traces, and HTTP operator commands into `.NET Aspire` ([starter template](https://github.com/lvlup-sw/bifrost/blob/main/templates/Bifrost.Templates/content/bifrost-aspire/README.md)). | You orchestrate Bifrost services locally with `.NET Aspire`. |
| `LevelUp.Bifrost.Caching.Fusion` | BSL 1.1 | Registers FusionCache as the `HybridCache`, with optional Redis L2, backplane invalidation and a distributed locker. | Several replicas share cached results, beliefs or embeddings. |
| `LevelUp.Bifrost.Inspector` | BSL 1.1 | Renders an Aspire-matched Fluent v5 workflow SVG state graph, keyed pool matrix, and approval console ([`src/Bifrost.Inspector`](https://github.com/lvlup-sw/bifrost/blob/main/src/Bifrost.Inspector/README.md)). | You inspect queues, leases, and approvals locally or in production. |

## Agents and knowledge

| NuGet package | License | What it does | Use it when… |
| --- | --- | --- | --- |
| `LevelUp.Bifrost.Agents` | BSL 1.1 | Runs inference workers with confidence routing, budgets, Thompson Sampling selection, and decision events. | Workflows call LLMs and require reproducible audit trails. |
| `LevelUp.Bifrost.Agents.AgentFramework` | BSL 1.1 | Runs Microsoft Agent Framework `AIAgent` turns as durable workflow steps, memoizing each turn and tool call. | You build agents with Microsoft Agent Framework and need them to survive restarts. |
| `LevelUp.Bifrost.Agents.AgentFramework.Npgsql` | BSL 1.1 | Persists agent sessions in PostgreSQL. | A session must outlive its host. |
| `LevelUp.Bifrost.Knowledge` | BSL 1.1 | Provides scoped domain queries, action preconditions, and compile-time ontology analyzers (`AONT*`). | Agents or workflows query and mutate a typed domain model. |
| `LevelUp.Bifrost.Knowledge.Npgsql` | BSL 1.1 | Stores ontology objects and vector indexes in PostgreSQL with `pgvector`. | Domain queries need persistent storage and hybrid vector search. |
| `LevelUp.Bifrost.Knowledge.Embeddings` | BSL 1.1 | Generates vectors through an OpenAI-compatible embeddings endpoint. | Domain or RAG queries compute embeddings from that provider. |
| `LevelUp.Bifrost.Mcp` | BSL 1.1 | Exposes and calls typed tools over the Model Context Protocol (`2026-07-28`). | Your app serves MCP tools or workers call external MCP servers. |

## Contracts and operations

| Package | License | What it provides | Use it when… |
| --- | --- | --- | --- |
| `LevelUp.Bifrost.Contracts` (NuGet) | **Apache-2.0** | Portable C# records and JSON Schemas for jobs, workflows, SDLC events, and domain models. | Your .NET integration exchanges or validates Bifrost wire documents. |
| `@lvlup-sw/bifrost-contracts` (npm) | **Apache-2.0** | TypeScript types, Ajv/Zod validators, and JSON Schemas (`/` and `/platform`). | Your JavaScript or TypeScript app exchanges Bifrost wire documents. |
| `LevelUp.Bifrost.Schema` | BSL 1.1 | Versioned PostgreSQL migrations for Bifrost runtime stores. | Your .NET migration host manages database upgrades in code. |
| `LevelUp.Bifrost.Schema.Tool` | BSL 1.1 | CLI tool (`dotnet tool`) to inspect, plan, and apply Bifrost PostgreSQL migrations. | You apply schema migrations from CI/CD or a terminal. |
| `LevelUp.Bifrost.Recovery.Tool` | BSL 1.1 | CLI tool to archive and restore PostgreSQL write-ahead logs (WAL). | You operate backups or rehearse point-in-time recovery. |
