---
title: "Run your first workflow"
---

Use the [invoice sample](https://github.com/lvlup-sw/bifrost/tree/main/samples/Bifrost.SleepAndSignals) from a checkout of Bifrost. Install the SDK selected by `global.json` and run this command from the repository root.

```sh
dotnet run --project samples/Bifrost.SleepAndSignals
```

The test harness advances a virtual clock. It needs neither a mail account nor PostgreSQL. Look for three invoice IDs followed by `PASS`.

| Invoice | What happens | What to check |
| --- | --- | --- |
| INV-1001 | A reminder goes out on day three. The ledger write fails once. | Two ledger attempts produce one email. The handler reuses its recorded sub-step receipt. |
| INV-1002 | Payment arrives twice before the wait. | The first delivery returns `Buffered` and the second returns `Duplicate`. |
| INV-1003 | No payment arrives. | Three grace days, seven payment days and one cooldown day add up to eleven days. |

## Trace one payment

Open [the declaration](https://github.com/lvlup-sw/bifrost/blob/main/samples/Bifrost.SleepAndSignals/InvoiceReminderWorkflow.cs). Find `ReminderCatalog.PaymentReceived` in `AwaitSignal`. The sender uses that same signal contract in [the driver](https://github.com/lvlup-sw/bifrost/blob/main/samples/Bifrost.SleepAndSignals/Program.cs).

```csharp
var payment = new PaymentReceived(250m, "payment-7781");
var delivery = await run.SignalAsync(ReminderCatalog.PaymentReceived, payment, deliveryKey: payment.Reference);
```

Keep the reference stable when retrying the same payment. A new reference identifies another delivery. Reusing a reference with different data can produce a conflict.

## Take it into an application

The harness replays recorded outcomes in memory. To verify process recovery, [configure PostgreSQL](/bifrost/reference/configuration/), stop the host during a wait and [reopen the saved run](/bifrost/guide/workflow-consumption/#admit-and-reconnect) from a fresh scope. Check that the payment changes state once.
