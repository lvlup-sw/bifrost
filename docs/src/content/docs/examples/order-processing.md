---
title: "Verify an order export"
---

Run the definition check without a database. The first command checks the catalog against the checked-in definition. The second prints the definition for inspection.

```sh
dotnet run --project samples/OrderExport -- --check-definition
dotnet run --project samples/OrderExport -- --print-definition
```

Find the coordinator, dispatcher and worker roles. In [the routes](https://github.com/lvlup-sw/bifrost/blob/main/samples/OrderExport/ExportWorkflows.cs), trace the metadata [join](/bifrost/guide/parallel/) into `GroupOrders`. The child counts distinct order IDs. The parent [checks pages](/bifrost/guide/loops/) before choosing the preview path.

## Exercise the durable paths

Point `BIFROST_SAMPLE_POSTGRES` at a disposable database. Run the verification command from the same shell.

```sh
dotnet run --project samples/OrderExport -- --verify
```

| Request | Preview launches | CSV launches | Published files |
| --- | ---: | ---: | ---: |
| Preview approved | 1 | 1 | 1 |
| Preview rejected | 1 | 0 | 0 |
| Direct write | 0 | 1 | 1 |

A closed workflow alone cannot prove publication. The [verification code](https://github.com/lvlup-sw/bifrost/blob/main/samples/OrderExport/ExportVerification.Preparation.cs) checks child results, decisions and file contents.
