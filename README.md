# Strategos

[![NuGet](https://img.shields.io/nuget/v/LevelUp.Strategos.svg)](https://www.nuget.org/packages/LevelUp.Strategos)
[![Contracts on npm](https://img.shields.io/npm/v/%40lvlup-sw%2Fstrategos-contracts)](https://www.npmjs.com/package/@lvlup-sw/strategos-contracts)
[![Build Status](https://img.shields.io/github/actions/workflow/status/lvlup-sw/strategos/ci.yml?branch=main)](https://github.com/lvlup-sw/strategos/actions)
[![License: Apache-2.0](https://img.shields.io/badge/License-Apache%202.0-blue.svg)](LICENSE)

Strategos compiles and runs durable agentic workflows on .NET. Its shared
workflow and ontology contracts let TypeScript tools validate the same
documents that .NET applications consume.

## Run a Bifrost job

Use `LevelUp.Bifrost` to declare a versioned service, bind a scoped handler and submit typed jobs locally. A caller can recover the original receipt with its delivery key. For PostgreSQL execution, add `LevelUp.Bifrost.Durable`. An HTTP-only producer installs `LevelUp.Bifrost.Client`.

The [one-job application](tests/bifrost-one-job-smoke/Program.cs) starts from an empty tenant. Its [durable counterpart](tests/installed-durable-worker/SharedEcho.cs) runs the same declaration and handler. The [client guide](src/Bifrost.Client/README.md) covers authenticated job submission, inspection and operator decisions.

## Strategos workflows

- **Define workflows in C#.** Declare typed steps, branches, parallel lanes,
  approval gates, and compensation. The Roslyn generator checks the workflow
  and emits saga handlers, commands, events, and state reducers.
- **Run workflows durably.** Wolverine runs the generated sagas, and Marten
  stores workflow events in PostgreSQL. Hosts can resume persisted workflows
  and inspect recorded decisions and approvals.
- **Share definitions across runtimes.** TypeSpec is the source for C# records,
  JSON Schema, and TypeScript types with Zod validators. TypeScript tools
  can validate workflow definitions with the public npm package.

## Build a .NET workflow

Add the DSL and source generator to a .NET 10 project.

```bash
dotnet add package LevelUp.Strategos --version 3.0.0
dotnet add package LevelUp.Strategos.Generators --version 3.0.0
```

The [content publishing sample](samples/ContentPipeline/ContentWorkflow.cs)
defines a workflow with typed steps.

```csharp
var workflow = Workflow<ContentState>
    .Create("content-pipeline")
    .StartWith<GenerateDraft>()
    .Then<AiReviewContent>()
    .Then<AwaitHumanApproval>()
    .Finally<PublishContent>();
```

Run the sample from a checkout with the .NET 10 SDK. It uses mock services and
runs without a model API key or a database.

```bash
dotnet run --project samples/ContentPipeline
```

The other samples cover [adaptive model routing](samples/MultiModelRouter/)
and [bounded coding loops](samples/AgenticCoder/). A durable host uses
PostgreSQL for Marten persistence. See the
[workflow guide](https://lvlup-sw.github.io/strategos/guide/first-workflow/)
for state, step implementations, and host setup.

## Consume the shared contracts

Contracts are released independently of the .NET runtime. Use the same Contracts
version across producers and consumers when they exchange workflow documents.

| Consumer | Package | Provides |
| --- | --- | --- |
| .NET | [`LevelUp.Strategos.Contracts` 0.17.0](https://www.nuget.org/packages/LevelUp.Strategos.Contracts/0.17.0) | C# records, JSON Schema, and fixtures |
| TypeScript or JavaScript | [`@lvlup-sw/strategos-contracts` 0.17.0](https://www.npmjs.com/package/@lvlup-sw/strategos-contracts/v/0.17.0) | TypeScript types and Zod validators |

For .NET consumers:

```bash
dotnet add package LevelUp.Strategos.Contracts --version 0.17.0
```

For TypeScript or JavaScript consumers:

```bash
npm install --save-exact @lvlup-sw/strategos-contracts@0.17.0
```

The npm package is public and installs without a GitHub Packages token. If
your project maps the `@lvlup-sw` scope to GitHub Packages, update its registry
configuration to resolve this package from public npm.

```ts
import { WorkflowDefinitionV1Schema } from "@lvlup-sw/strategos-contracts";

export function validateWorkflow(document: unknown) {
    return WorkflowDefinitionV1Schema.safeParse(document);
}
```

The schema validates the workflow document. The .NET generator checks
workflow and action bindings during compilation. See the
[Contracts reference](src/Bifrost.Platform.Contracts/README.md) for schema coverage,
compatibility rules, and release details.

## Release highlights

- **[Strategos 3.0.0](https://github.com/lvlup-sw/strategos/releases/tag/v3.0.0)**
  adds cross-assembly checks for workflow-bound ontology actions and defines
  the shared workflow kernel, including authority and content-hash fields.
  Existing .NET consumers should read the
  [3.0 migration guide](docs/src/content/docs/guide/ontology/migration-v3.md).
- **[Contracts 0.17.0](https://github.com/lvlup-sw/strategos/releases/tag/contracts-v0.17.0)**
  publishes the TypeScript package to public npm with provenance and includes
  `AGWF050` in the shared diagnostic catalog. The generator that reports
  `AGWF050` for conflicting fork lanes landed on `main` after 3.0.0.

## Packages and documentation

| Use case | NuGet packages |
| --- | --- |
| Workflow authoring and compilation | `LevelUp.Strategos`, `LevelUp.Strategos.Generators` |
| Agent steps, tools, and runtime services | `LevelUp.Strategos.Agents`, `LevelUp.Strategos.Agents.Mcp`, `LevelUp.Strategos.Infrastructure`, `LevelUp.Strategos.Identity.Abstractions` |
| Domain objects, links, actions, and analyzers | `LevelUp.Strategos.Ontology`, `LevelUp.Strategos.Ontology.Generators` |
| Ontology storage, embeddings, and MCP hosting | `LevelUp.Strategos.Ontology.Npgsql`, `LevelUp.Strategos.Ontology.Embeddings`, `LevelUp.Strategos.Ontology.MCP`, `LevelUp.Strategos.Ontology.MCP.Hosting` |

`LevelUp.Strategos.Rag` is deprecated. Use `LevelUp.Strategos.Ontology` for new
retrieval integrations.

[Documentation](https://lvlup-sw.github.io/strategos/) ·
[Ontology guide](https://lvlup-sw.github.io/strategos/guide/ontology/) ·
[Changelog](CHANGELOG.md)

## License

Apache-2.0. See [LICENSE](LICENSE).
