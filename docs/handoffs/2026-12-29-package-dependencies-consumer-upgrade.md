# Package dependencies of 4.2.0: consumer-upgrade notice

**Date:** 2026-12-29
**Status:** Shipped in 4.2.0-rc.1.
**For:** basileus, valkyrie and dynatoi. exarchos uses only the schemas, and they do not change.

Two package dependencies leave product packages, and five ledger types of `LevelUp.Bifrost` lose their MemoryPack serializer. No code search of the consumer repositories was done for this notice, so check each row.

| Change | What to do |
|---|---|
| `LevelUp.Bifrost` does not depend on `MemoryPack`. | If your project uses `MemoryPack` and got it only through `LevelUp.Bifrost`, add your own `PackageReference`. `LevelUp.Bifrost.Agents` still depends on it. |
| `TaskEntry`, `ProgressEntry`, `ExecutorSignal`, `ExecutorSuccessData` and `ExecutorFailureData` are not `[MemoryPackable]` and not `partial`. They do not implement `IMemoryPackable<T>`. | Do not pass one of them to `MemoryPackSerializer`, to `IStepExecutionLedger.CacheResultAsync` or to `IStepExecutionLedger.ComputeInputHash` of `InMemoryStepExecutionLedger`: the call throws `MemoryPackSerializationException`. Serialize them as JSON, or map them to your own `[MemoryPackable]` type. The members and the JSON form of the five records do not change. |
| `LevelUp.Bifrost.Durable` and `LevelUp.Bifrost.Agents` do not depend on `CommunityToolkit.HighPerformance`. | If your project uses the toolkit and got it only through one of these packages, add your own `PackageReference`. |

The five records keep their members, and no other public member of the packages changes. The wire format and the JSON Schema files do not change. The content hash of a `TaskLedger` and the stored form of a cached step result do not change.
