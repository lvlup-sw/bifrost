# Bifrost samples

The [quick start](../README.md#examples) runs from this directory. Run the commands in the individual guides from the repository root.

## Workflows and background jobs

| Sample | What to try |
| --- | --- |
| [Invoice reminders](Bifrost.SleepAndSignals/README.md) | Retry a ledger write without sending a second reminder. Test early, duplicate, and missing payments. |
| [Order export](OrderExport/README.md) | Read order data in parallel, group orders, and approve a preview before writing a CSV. |
| [Scheduling](Bifrost.RuntimeParity/README.md) | Trigger the same scheduled job in memory or with PostgreSQL. |
| [Dispatch policies](Bifrost.RelaxedDispatch/README.md) | Fill one tenant’s queue and check that another tenant can still run jobs. |
| [EF Core indexing](Bifrost.EntityFrameworkCore/README.md) | Index documents in SQLite and skip work that already finished. |

## Agents and approvals

| Sample | What to try |
| --- | --- |
| [Agent Framework](Bifrost.AgentFramework/README.md) | Pause a support conversation and resume it when the customer replies. |
| [Code generation](AgenticCoder/README.md) | Use test failures to refine generated code before human review. |
| [Content publishing](ContentPipeline/README.md) | Approve or reject a draft and undo publication after a failure. |
| [Model selection](MultiModelRouter/README.md) | Track how simulated feedback changes model scores for each task. |
| [Pull request review](Bifrost.PrAssurance/README.md) | Review a pull request and approve or reject a proposed fix. |

## Recovery and operations

| Sample | What to try |
| --- | --- |
| [Document processing](Bifrost.ManagedWork/README.md) | Resume work after a crash with Durable Task or Wolverine. |
| [Wolverine outbox](Bifrost.Wolverine/README.md) | Retry delivery of a queued job after a restart. |
| [Ordered batches](provider-recovery/README.md) | Recover a lost response without repeating a provider write. |
| [Pool capacity](operations-capacity/README.md) | Check available capacity for a pool or a single group. |
| [Incident inspection](Bifrost.IncidentMcp/README.md) | Trace a run and investigate a failed launch through MCP. |

For a PostgreSQL walkthrough, [record a payment after restarting the workflow host](../docs/src/content/docs/examples/invoice-payment.md).
