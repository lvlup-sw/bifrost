---
title: "Require approval before writing"
---

A private preview lets a reviewer check the export before the CSV becomes public. The `PreviewApproval` node requires `orders.export.approve` and sets a 24-hour timeout.

Inside `PrepareExport.Define`, connect the declared properties with these routes.

```csharp
flow.From(Preview).Then(PreviewApproval);
flow.From(PreviewApproval).IfRejectedOrTimedOut(Closed).Then(Write);
flow.From(Write).FinishWith(Closed);
```

Route rejection and expiry to `Closed`. Both skip the write. The [decision receipt](/bifrost/reference/workflow-history/) distinguishes rejection from timeout. Verify the caller’s grant against the current visit and inspect the recorded decision after a race. A delayed approval must never authorize a different visit.

[Read the node declarations](https://github.com/lvlup-sw/bifrost/blob/main/samples/OrderExport/ExportWorkflows.cs) or [verify the export paths](/bifrost/examples/order-processing/).
