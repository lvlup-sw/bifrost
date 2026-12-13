# Can a maintainer change the workflow safely?

This protocol has no participants or results yet. Use the same revision, editor, SDK, CPU limits and PostgreSQL fixture for everyone. Start each exercise from a clean copy. Give both reviewers the same five-minute introduction to keys, recovery and the two authoring forms. Keep their results separate. Record prior Bifrost and C# experience. Do not show the other author's edits.

## Exercises

1. Start with the invoice. After the first seven-day timeout send a second reminder and wait two more days. Give the second dispatch and wait distinct keys, keep the existing job and signal contracts, and use the latest receipt on final timeout. A payment must stop further reminders. Preserve v1 for a waiting run. Explain what happens if a worker retries. Record where the compiler stops supporting this edit. A correctly diagnosed boundary is useful evidence but does not count as a completed workflow.
2. Start with an order where review goes directly to manual handling. Supply the same three-way payment contract and bindings to both reviewers. Replace that arm with a billing approval, a one-day deadline, and distinct accepted and rejected terminal decisions. Leave charge failure and operator intervention alone. Explain the permission check and timeout behavior on each backend. Hide the reference implementation until scoring.

Use Controls/Invoice.cs and Controls/Order.cs for the collection plans. Use Invoice/Reminder.cs and Order/Payment.cs for the methods. The facilitator should remove the approval subtree in both starting copies for exercise 2, ending the review route at the same temporary finish key. Compile both starting copies before the session. Run the generator and durable cases listed in the [comparison](../../../docs/research/2026-12-12-imperative-comparison.md). Add assertions for the new keys, latest receipt and both deadline winners. Preserve diagnostic output for unsupported edits. Do not change the compiler, remove guards or relax assertions.

## Order and scoring

| Reviewer | First pair | Second pair |
| --- | --- | --- |
| A | Invoice plan, then method | Order method, then plan |
| B | Order plan, then method | Invoice method, then plan |

Allow 30 minutes per edit. Start at first view and stop at passing checks, explicit refusal or time limit. Log build wait separately. Record a row even for an abandoned or unsupported edit.

| Reviewer, exercise, form, position | Elapsed and build seconds | First error and location | Wrong turns and recovery seconds | Checks passed or reason blocked | Explanation score | Readability and reason |
| --- | --- | --- | --- | --- | --- | --- |

Give one point each for predicting the exact durable key, state on resume, effect count on retry and result of the timeout or authorization check. Ask for a readability rating from 1 (hard to follow) to 5 (clear) before showing the other implementation. Report individual paired observations, including failed attempts and order effects. Two people can reveal specific barriers. They cannot establish a population-wide preference. Never substitute line counts, automated edits or compile times for human measurements.
