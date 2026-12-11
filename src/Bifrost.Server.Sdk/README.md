# LevelUp.Bifrost.Server.Sdk

Apache-2.0 .NET Handler SDK for `LevelUp.Bifrost.Server`. Hosts stateless HTTP/2 worker endpoints (`/bifrost/v1/discovery`, `/bifrost/v1/steps:execute`, and `/bifrost/v1/bindings:evaluate`) with inline zero-read retry memo snapshots, lease-token-fenced memo writes, pre-authorized non-idempotent external effect permits, and `IWorkflowStateUpcaster` chains.

## Getting started

<!-- snippet: server-handler-sdk -->
```csharp
builder.Services.AddBifrostHandlerSdk(
    options => options.ServerBaseUri = new Uri("https://bifrost-server:8443"),
    handlers => handlers.AddJobHandler<ChargeOrderInput, ChargeOrderReceipt>(
        "charge-order",
        1,
        (ctx, input, ct) => ctx.RunAsync(
            "capture-charge",
            _ => ValueTask.FromResult(new ChargeOrderReceipt(input.OrderId, Captured: true)),
            cancellationToken: ct)));
var app = builder.Build();
app.MapBifrostHandlerSdk();
```
