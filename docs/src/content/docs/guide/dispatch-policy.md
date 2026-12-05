---
title: Dispatch policies
---

Choose a policy for each pool based on who should get the next free worker. FIFO serves ready jobs in arrival order. If a busy tenant could monopolize the pool, use keyed dispatch and cap how many of its jobs can run at once. Other tenants can then use a free slot while that tenant waits. Add priority when an interactive request should move ahead of batch work within the same key.

A policy chooses among jobs that can start now. A delayed job becomes eligible when its delay expires. A job waiting on a dependency becomes eligible when that dependency is available. Cancelling a queued job takes it out of contention.

Admission happens before dispatch. When the pending queue fills, an immediate submission gets a full-pool response. In-process callers can use `LocalDispatcher.DispatchAsync` to wait for space until their deadline or cancellation. That wait is bounded, and pools with explicit priority admission return immediately. For a scheduled occurrence, you can choose whether delivery retries until its deadline or records a rejection. [Dispatch sample](../../../../../samples/Bifrost.RelaxedDispatch/README.md) · [Scheduled admission sample](../../../../../samples/Bifrost.RuntimeParity/README.md)

| Dispatch | How it chooses the next job |
| --- | --- |
| **FIFO** | Start the oldest eligible job in the pool. |
| **Keyed** | Rotate among ready keys. Within the selected key, start the oldest eligible job. Set per-key concurrency limits. |
| **Exact Priority** | Rank across the pool by acceptance time adjusted for work class. Break ties by admission order. |
| **Relaxed Priority** | Approximate class priority by sampling queue heads. Use automatic stripe sizing or set the count explicitly. |
| **Keyed Priority** | Rotate among ready keys, then apply exact priority within the selected key. Interactive work can jump ahead within its key while other keys still get a turn. |

**Keyed Priority uses exact priority within the selected key.** A higher-ranked job in another key waits for that key’s turn. Relaxed priority samples stripe heads and runs as a separate pool policy.
