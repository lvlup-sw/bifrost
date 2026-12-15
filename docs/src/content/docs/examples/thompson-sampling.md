---
title: "Follow feedback through the model router"
---

Run the [router](https://github.com/lvlup-sw/bifrost/blob/main/samples/MultiModelRouter/Program.cs) from the checkout.

```sh
dotnet run --project samples/MultiModelRouter
```

The program uses `MockAgentSelector` with seed 42 and a Beta(2, 2) prior. Pick one model and category. Follow its `BeliefUpdated` lines and compare them with the final table.

For example, one success and two failures move the prior to Beta(3, 4). The mean is 3/7. Subtract four prior counts from the sum of the parameters to recover three observations. Selection samples from the distribution, so the highest mean need not win every query.

These observations come from simulated feedback. For application integration see [agent selection](/bifrost/guide/agents/).
