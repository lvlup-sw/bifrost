---
title: "Page through a bounded input"
---

Use a loop when each pass advances a cursor. A retry repeats one operation after failure. Keep the cursor in state so the next visit can read it.

Inside `PrepareExport.Define`, connect the declared properties with these routes.

```csharp
flow.From(PageOrders).Iterate(ConsumePage).ExitTo(PreviewPolicy);
flow.From(ConsumePage).Then(PageOrders);
```

The `PageOrders` node uses `While = ExportPreparation.HasMorePages` and `MaxIterations = 5`. `ConsumePage` advances the state and returns to the guard. Test empty input, a final partial page and more pages than the bound permits. Never interpret an exhausted bound as proof that every row was processed.

[Read the node declarations](https://github.com/lvlup-sw/bifrost/blob/main/samples/OrderExport/ExportWorkflows.cs) or [verify the export paths](/bifrost/examples/order-processing/).
