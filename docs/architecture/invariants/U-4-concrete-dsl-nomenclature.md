# U-4: Fluent workflow DSL uses concrete domain nomenclature

The authoring surface uses verbs such as `Dispatch`, `Delay` and `AwaitSignal`. Each declaration describes work synchronously. The [shared vocabulary](../../../eng/api/workflow-vocabulary.yml) lists plan and route helpers, generated handles and the published route exceptions. Review a new verb against the [rendered guide](../../src/content/docs/guide/workflow-vocabulary.md) and document a reason and migration decision for each exception.

This applies to protected helpers on `Workflow<TState>`, workflow extensions, `Bifrost.Services.Routes` and generated catalog members. The ontology DSL has its own domain vocabulary, including `Edge`. Runtime calls follow [U-9](U-9-idiomatic-dotnet-public-api.md).

## Acceptance questions

- Does the proposal introduce a public type, method, or member on the workflow authoring surface whose name contains `Node`, `Edge`, `Vertex`, or `Graph`?
- If the proposed name describes a structural concept (compiler-internal), is there a domain-aligned alternative — something a workflow author would naturally reach for?
- Is the name borrowed from how the SG happens to model the workflow internally, rather than from what the author is doing?
- Does a diagnostic, exception message, or trace name expose graph-theory terms to consumers?

## Repo-grounded checks

- [WorkflowVocabularyTests](../../../tests/Bifrost.Architecture.Tests/WorkflowVocabularyTests.cs) inspects the public and protected authoring symbols recorded by PublicApiAnalyzers for both target frameworks.
- [UnifiedFlowParityTests](../../../tests/Bifrost.Generators.Tests/Services/UnifiedFlowParityTests.cs) compiles consumer examples and inspects protected methods, extensions and generated handles with Roslyn. The fixtures include a deliberately misnamed catalog entry.
- [Check 4.1](deterministic-checks.md) also scans the builder, abstraction and definition directories.

## Cross-cutting overlap

**axiom_overlap:** `DIM-3` (primary, Contracts — public API names are a contract surface) · `DIM-8` (Prose — naming shapes how authors think)

## External grounding

- API design guidance favors domain names over structural names — public surfaces should read like the problem, not the implementation.
- The internal SG can model the workflow as a graph if it wants; that's an implementation detail and must not leak through the public surface.

## Severity guide

- **HIGH:** A `public` member named `AddNode`, `Vertex`, `Graph`, or `Edge` lands in the workflow DSL — once shipped, it's stuck for compatibility.
- **MEDIUM:** An `internal` workflow type leaks a graph term into a public-facing diagnostic, exception message, trace name, or generated code visible to consumers.
- **LOW:** A code comment or doc page describes a workflow as "a graph of steps." Reword.

## Worked example

**Violation:**

```csharp
public interface IWorkflowBuilder<TState>
{
    IWorkflowBuilder<TState> AddNode(string name, Func<TState, Task<TState>> action);
    IWorkflowBuilder<TState> AddEdge(string fromNode, string toNode);
    IWorkflowBuilder<TState> AddVertex<T>(T payload);
}
```

This forces authors to think in graphs, not workflows. They have to translate "step 1 runs, then step 2" into "add node 1, add node 2, add edge 1→2." The DSL stops being domain-aligned.

**Fix:**

```csharp
public interface IWorkflowBuilder<TState>
{
    IWorkflowBuilder<TState> Then(string name, Func<TState, Task<TState>> step);
    IWorkflowBuilder<TState> Branch(
        Func<TState, bool> predicate,
        Action<IWorkflowBuilder<TState>> ifTrue,
        Action<IWorkflowBuilder<TState>> ifFalse);
}
```

The author writes the workflow in workflow words. The internal SG remains free to model the result as a graph for emission purposes.
