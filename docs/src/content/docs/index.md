---
title: Bifrost
description: Deterministic AI agent workflows for .NET — property-based C# declarations for typed and portable workflows
---

# Bifrost

Declare a portable job workflow as a C# property catalog. The source generator compiles it into a versioned service graph that runs in process or durably on PostgreSQL. Start with [workflow routes](/bifrost/guide/workflow-routes/).

[Get Started](/bifrost/guide/) · [Why Agentic?](/bifrost/learn/)

## What you get

- **Deterministic execution** — every workflow run produces identical results given the same inputs. No hidden state, no surprises.
- **Full auditability** — complete execution traces with step-by-step logs, timing data, and decision points for compliance and debugging.
- **Compile-time safety** — source generators validate workflow structure at build time. Catch errors before they reach production.
- **Agent-native design** — built from the ground up for AI agents with first-class support for LLMs, RAG, and tool orchestration.

## See it in action

Real-world sample applications demonstrating core capabilities:

- **Content Pipeline** — Draft, Review, Approve, Publish. Human-in-loop + compensation.
- **Multi-Model Router** — Intelligent LLM selection that learns. Thompson sampling.
- **Agentic Coder** — Plan, Code, Test, Iterate. Loops + checkpoints.

[View all samples](/bifrost/examples/)
