---
title: "Join parallel reads"
---

The export needs a date window and a column list. Both reads can use the same initial state. Declare a `Fork` and give each arm a route into the same `Join<PrepareExportState>`.

Inside `PrepareExport.Define`, connect the declared properties with these routes.

```csharp
flow.StartWith(LoadMetadata).ForkTo(LoadWindow, LoadColumns);
flow.From(LoadWindow).Then(MetadataReady);
flow.From(LoadColumns).Then(MetadataReady);
flow.From(MetadataReady).WaitFor(LoadWindow, LoadColumns).Then(Group);
```

Set `Merge = ExportPreparation.MergeMetadata` on the join. Merge the original state and ordered arm results once. Complete the reads in opposite orders in a test and compare the merged row count and quantity total. Neither branch should start grouping on its own.

[Read the node declarations](https://github.com/lvlup-sw/bifrost/blob/main/samples/OrderExport/ExportWorkflows.cs) or [verify the export paths](/bifrost/examples/order-processing/).
