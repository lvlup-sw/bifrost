---
title: "Choose a route from state"
---

The export can go straight to the writer or produce a preview. Declare `PreviewPolicy` as a `Branch`. Give each guard a stable label and a named predicate.

Inside `PrepareExport.Define`, connect the declared properties with these routes.

```csharp
flow.From(PreviewPolicy).When("preview", ExportPreparation.NeedsPreview, Preview).Otherwise(Write);
```

The first true guard wins. `Otherwise` handles the remaining inputs. Test with preview enabled and disabled. A direct export must never create a preview or open an approval. Reordering guards changes the graph and can change the result when two predicates match.

[Read the node declarations](https://github.com/lvlup-sw/bifrost/blob/main/samples/OrderExport/ExportWorkflows.cs) or [verify the export paths](/bifrost/examples/order-processing/).
