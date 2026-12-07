# LevelUp.Bifrost.Inspector

Zero-external-dependency, CSP-clean (`default-src 'self'`), `.NET Aspire` Fluent v5-matched workflow visualizer, pool fairness matrix, and interactive approval console for Bifrost hosts.

## Usage

```csharp
using Bifrost.Inspector;

builder.Services.AddBifrostInspector(OrderCatalog.CompiledService);

var app = builder.Build();
app.MapBifrostInspector("/bifrost");
```

## Security Posture

- Automatically active when `IHostEnvironment.IsDevelopment()` is `true` for zero-configuration local `.NET Aspire` loops.
- Fails closed (`403 Forbidden`) in non-Development environments unless `BifrostInspectorOptions.AllowProductionHosting = true` is explicitly opted into.
- Supports host authorization policies via `BifrostInspectorOptions.AuthorizationPolicy`.
