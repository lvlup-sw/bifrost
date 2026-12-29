# Package contents of 4.2.0: consumer-upgrade notice

**Date:** 2026-12-27
**Status:** Shipped in 4.2.0-rc.1 and in `LevelUp.Bifrost.Contracts` 0.32.0.
**For:** basileus, valkyrie and dynatoi. exarchos uses only the schemas, and they do not change.

**Update both packages in one change.** `LevelUp.Bifrost.Contracts` 0.32.0 needs `LevelUp.Bifrost` 4.2.0 or later. NuGet also accepts it with 4.1.0 and the build succeeds, but the local pool of 4.1.0 then fails at run time with `TypeLoadException`, because it looks for the queue in the contracts assembly. Contracts 0.32.0 is published first, so wait for 4.2.0.

Two parts of the public API leave the package that shipped them. This notice corrects one sentence of the [portable workflows notice](2026-12-19-portable-workflows-consumer-upgrade.md), which says that 4.2.0 removes no public member.

A code search of basileus, valkyrie, dynatoi and exarchos on 27 December 2026 found no code that uses these types.

| Change | What to do |
|---|---|
| `ConcurrentPriorityQueue<TElement, TPriority>` and the other `Bifrost.Concurrency` types ship in `LevelUp.Bifrost`, not in `LevelUp.Bifrost.Contracts`. There is no type forwarder. | Install `LevelUp.Bifrost` 4.2.0 or later and compile again. The namespace and the members do not change. |
| The license of the queue code is the Business Source License 1.1 of the runtime. It was Apache-2.0 in the contracts package. | Check that this license permits your use. |
| `LevelUp.Bifrost.Agents` does not ship `Bifrost.Rag.dll`. `IVectorSearchAdapter`, `VectorSearchResult`, `IRagCollection`, `AddRagCollection` and the in-memory adapters are removed. | Implement `IObjectSetProvider.ExecuteSimilarityAsync` and return `ScoredObjectSetResult<T>`. See the [migration page](../src/content/docs/reference/api/rag.md). |
| Six public methods of `LevelUp.Bifrost.Contracts`, such as `RemoteJobInput.Accepts`, throw `ArgumentNullException` for a null argument. They threw `NullReferenceException`. | Change a handler that catches `NullReferenceException`. |

The wire format and the JSON Schema files do not change.
