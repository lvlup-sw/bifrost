# Bifrost.Generators

Roslyn source generators for Bifrost. They compile a `[Service]` catalog into a validated service graph, its digest and the role manifests at build time.

The generator runs in the compiler.

## What the generators emit

From a `[Service]` catalog and the workflows it declares, the generators emit:

- the canonical `ServiceDefinition` graph and its digest,
- the manifest, requirements and job catalog of the host's `BifrostServiceRole`,
- typed handles for the catalog's jobs and workflows,
- `{Catalog}ContinuationBindings`, which calls the workflows' `[Binding]` methods.

The graph runs on `LocalWorkflowRunner` in process, or durably on `Bifrost.Durable`'s `DurableCoordinator`. The generators emit no Wolverine saga.

## Service declarations

Mark a static partial catalog class with `[Service("service-key")]`. You can also include a portable `.service.json` file. Both inputs produce the same graph digest for the same definition.

Set `BifrostServiceRole` to `Coordinator`, `Dispatcher`, or `Worker` in the host project. The generator emits that role's manifest, requirements, and job catalog. If you omit the role, the generator emits the graph digest.

```xml
<PropertyGroup>
  <BifrostServiceRole>Worker</BifrostServiceRole>
</PropertyGroup>
<ItemGroup>
  <AdditionalFiles Include="exports.service.json" />
</ItemGroup>
```

Read the emitted artifacts with `Bifrost.Generated.ServiceCatalog.For("service-key")` in the host assembly. Include imported service modules as `AdditionalFiles` with a `BifrostServiceModuleVersion` value. Declare their versions and digests in the service definition.

Run service builds with the .NET 10 SDK. Named IANA time zones use the time-zone data available to the compiler host.

## Installation

The `LevelUp.Bifrost` package includes the generator as a build-time analyzer. A durable host also references `LevelUp.Bifrost.Durable`. [Installation](../../docs/src/content/docs/guide/installation.md)

## Compile-time validation

An invalid workflow fails the build. It does not fail at run time. A missing or unsupported typed plan reports `BIFPLAN001`. The workflow analyzer also reports `AGWF` diagnostics for validation and binding failures.

Service catalogs report `BF` diagnostics. All are errors except two warnings. `BF111` says that the generator emitted no `{Catalog}ContinuationBindings` because it cannot call a binding. The message names each binding and the reason. Declare the class as partial to have the generator complete it.

`BF113` says that a dispatch suspends its run for review with no `onReviewRequired` reducer. The run then waits in review, but its state does not show it. Add a reducer of the form `(TState, DispatchReviewRequired) -> TState`, or route review to an approval with `ifReviewRequired` or `IfReviewRequired`. The catalog is still emitted. With warnings as errors, the warning fails the build. A catalog that accepts the silent review can suppress `BF113` with `<NoWarn>` or `#pragma warning disable BF113`.

A catalog whose bindings live in another assembly names their types with `[BindingsFrom(typeof(SharedRules))]`. The generator then accepts that assembly's static `[Binding]` methods instead of reporting `BF002`, and calls them from the generated adapter. A binding the catalog declares itself wins over one with the same id.

The catalog holds 43 codes. Some identifiers are gaps, and the gaps stay gaps: an identifier is never reused for a different meaning.

Some codes cannot be suppressed. `<NoWarn>`, `.editorconfig` severities and `#pragma warning disable` do not silence them. A proof that a workflow refuses is not a style preference.

Read [the AGWF reference](https://lvlup-sw.github.io/bifrost/reference/diagnostics/agwf-agsr/) for each code, its cause and its remedy.

## Related packages

- `LevelUp.Bifrost` — the workflow declarations and generator.
- `LevelUp.Bifrost.Knowledge` — the ontology declarations and optional analyzers.
