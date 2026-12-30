# Bifrost system index

Start with the [application guides](../src/content/docs/guide/index.md) to build a service. Use this index to trace a change into the implementation, its tests and the operational procedure. The [earlier component inventory](https://github.com/lvlup-sw/bifrost/blob/c57c7055/docs/adrs/system-index.md) describes 3.0.

## Trace a run

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="../images/execution-ownership-dark.svg">
  <img src="../images/execution-ownership.svg" alt="Embedded Bifrost admits on-demand and scheduled jobs to a bounded pool. A leased handler commits state and outbox messages together. The workflow can wait for approval or dispatch another job." width="960">
</picture>

| Question | Implementation | Guide or contract |
| --- | --- | --- |
| Which declarations compile? | [Catalog compiler](../../src/Bifrost.Generators/Services/) and [public declarations](../../src/Bifrost/Services/) | [Plans and routes](../src/content/docs/guide/workflow-routes.md) |
| Which operation admits work? | [Runtime](../../src/Bifrost/) | [Client and receipt semantics](../src/content/docs/guide/workflow-consumption.md) |
| How does durable work advance? | [Coordinator](../../src/Bifrost.Durable/Workflow/Coordinator/) and [embedded kernel](../../src/Bifrost.Durable/Workflow/Kernel/EmbeddedWorkflowKernelService.cs) | [Storage and configuration](../src/content/docs/reference/configuration.md), [kernel eligibility design](../designs/2026-12-15-expand-workflow-kernel-eligibility.md), and [pure-SQL qualification](../architecture/benchmarks/2026-12-16-v42-pure-sql-kernel-benchmark.md) |
| What crosses the process boundary? | [Server](../../src/Bifrost.Server/) and [handler SDK](../../src/Bifrost.Server.Sdk/) | [HTTP/2 deployment](../src/content/docs/guide/server.md) |
| What survives a restart? | [Schema](../../src/Bifrost.Schema/) | [Run history](../src/content/docs/reference/workflow-history.md) and [recovery](../operations/postgresql-recovery.md) |
| How do agents access domain data? | [Agents](../../src/Bifrost.Agents/) and [ontology](../../src/Bifrost.Ontology/) | [Selection](../src/content/docs/guide/agents.md) and [object queries](../src/content/docs/reference/ontology/index.md) |

## Verify a change

- Check the [architecture invariants](../architecture/invariants/README.md) and [architecture tests](../../tests/Bifrost.Architecture.Tests/).
- Review [wire contracts](../../src/Bifrost.Platform.Contracts/), [generated diagnostics](../diagnostics/agwf.md) and the [API checklist](../architecture/api-review-checklist.md).
- Run [local CI](../operations/local-ci.md). Use the [benchmark report](https://bifrost.lvlup.software/) for comparisons with Restate and DBOS and the [benchmark runbook](../operations/benchmarks-ci.md) for publication.
- Check the [release roster](../../eng/release/roster.json) and [release procedure](../operations/service-release.md). For package selection, use the [package reference](../src/content/docs/reference/packages.md).
