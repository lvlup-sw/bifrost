---
title: Tracing and sampling
---

Bifrost writes OpenTelemetry traces and metrics. This page tells a host which names to register, which spans a durable host writes on every poll, and how to sample them when the exporter has a limited budget.

## Register the names

`Bifrost.Diagnostics.BifrostTelemetry` lists every meter and activity source that Bifrost creates. Pass the lists to OpenTelemetry. Do not copy the names by hand.

```csharp
using Bifrost.Diagnostics;

builder.Services.AddOpenTelemetry()
    .WithTracing(tracing => tracing.AddSource([.. BifrostTelemetry.ActivitySourceNames]))
    .WithMetrics(metrics => metrics.AddMeter([.. BifrostTelemetry.MeterNames]));
```

An Aspire AppHost that calls `WithBifrostTelemetry` sets the same lists on the service (see the [Aspire integration](https://github.com/lvlup-sw/bifrost/blob/main/src/Bifrost.Aspire/README.md)). Span tags carry identifiers only. They never carry tenant, scope or payload text.

## Spans that a durable host writes on every poll

The durable runtime writes its spans on the `Bifrost.Durable` activity source. Most of them follow work: a start, a resume, an admission or an effect. The workflow supervisor is different, because it polls:

- The supervisor polls once per `SupervisorPollingPolicy.Interval`. On each poll it advances every claim that it holds, and each advance writes a `bifrost.durable.advance` span. Each advance span is the root of a new trace.
- In an advance, a lookup of the worker writes a `bifrost.durable.recheck` child span. A start writes `bifrost.durable.launch`, and a stop writes `bifrost.durable.stop`.
- A step that runs in process (`AddBifrostInProcessWorker`) writes `bifrost.durable.in_process.execute` as a child of its launch. So the logs that the step handler writes are in the trace of an advance span.
- Each coordinator transaction writes a `bifrost.durable.transaction` span.

A host that holds 20 claims with a 1 second interval therefore starts about 20 traces each second while the steps run, even when no step changes state.

## Sample with a limited budget

Some exporters keep only a fixed number of traces each second, or sample by trace. The poll traces then use most of that budget. Some exporters also drop a log record that was written inside a span that was not sampled. An example is the Azure Monitor exporter with trace-based log sampling on (`EnableTraceBasedLogsSampler`). Step handler logs and hosted-service logs are written inside the poll traces, so these logs are dropped together with the traces.

Do one of these:

1. **Keep log sampling apart from trace sampling.** Turn off trace-based log sampling in the exporter. Logs are then kept or dropped by their own level and filters, and the traces can be sampled at any rate.
2. **Sample whole traces at a fixed ratio.** Use a parent-based ratio sampler, so a trace is kept or dropped as one unit. A kept advance trace then keeps its launch, its in-process step and the logs in them.

   ```csharp
   tracing.SetSampler(new ParentBasedSampler(new TraceIdRatioBasedSampler(0.05)));
   ```

3. **Leave out the durable spans.** Remove `Bifrost.Durable` from the sources that you register. The meters still report admission, grants, outcomes, schedules and worker scaling, because metrics are not sampled. Logs from a step are then not in a Bifrost span, so trace-based log sampling does not drop them. You lose the durable traces.

Do not write a sampler that drops `bifrost.durable.advance` spans and keeps the others. The launch and in-process step spans are children of the advance span, so a parent-based sampler drops them too, with their logs.
