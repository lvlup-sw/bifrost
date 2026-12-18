---
title: "Source Generators"
---

# Source Generators

`Bifrost.Generators` compiles each `[Service]` catalog in the project at build time. It reads the catalog's properties and the workflows’ `Flow` properties or `Define` methods through Roslyn symbols and runs the same graph validator as `ServiceCompiler.Compile`. A portable `.service.json` file passed as an `AdditionalFiles` item takes the same path and yields the same digest for the same definition.

## What the generator emits

| Output | Purpose |
|--------|---------|
| Service graph and digest | The canonical `ServiceDefinition` that local and durable hosts activate, identified by its graph digest. |
| Role manifest | The coordinator, dispatcher or worker manifest selected by `BifrostServiceRole`, with its requirements and job catalog. Read it with `Bifrost.Generated.ServiceCatalog.For("service-key")`. |
| Typed handles | Job and workflow handles that bind handlers and start runs without restating keys and versions. |
| `{Catalog}ContinuationBindings` | Calls the workflows' `[Binding]` methods for `LocalWorkflowRunner` and, through `Activate`, for `DurableCoordinator`. `[BindingsFrom(typeof(T))]` adds static bindings declared in another assembly. |

The generator emits no Wolverine saga, phase enum, commands or events. Durable execution belongs to `Bifrost.Durable`, which runs the compiled graph directly on PostgreSQL (`LevelUp.Bifrost.Schema`), with optional external Wolverine outbox delivery in `Bifrost.Durable.Wolverine`.

## Selecting the role

```xml
<PropertyGroup>
  <BifrostServiceRole>Coordinator</BifrostServiceRole>
</PropertyGroup>
```

Omit the role to emit only the graph digest. A coordinator whose workflows emit terminal messages sets `BifrostServiceSchemaVersion` to 2.

## Diagnostics

An invalid catalog fails the build with `BF` diagnostics, and the binding proof reports `AGWF` diagnostics. See the [workflow diagnostics reference](/bifrost/reference/diagnostics/agwf-agsr/) and [workflow routes](../../workflow-routes/) for the declaration rules.
