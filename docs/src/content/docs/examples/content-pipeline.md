---
title: "Share an editorial pool"
---

The [content catalog](https://github.com/lvlup-sw/bifrost/blob/main/samples/ContentPipeline/ContentCatalog.cs) declares `GenerateDraft`, `AiReview`, `AwaitApproval` and `Publish` as jobs. Each accepts and returns `ContentState`.

Follow the `Pool` property to `Editorial`. Its `PerTenantConcurrency` is one. Two drafts from the same tenant contend for that slot even if they use different handlers. A second tenant can make progress when the pool has capacity.

A job called `AwaitApproval` runs application code. For a decision that must remain pending across a restart, use a [durable approval node](/bifrost/guide/approvals/) and inspect its receipt before publishing.
