# Imperative declaration experiment

These projects are opt-in research fixtures. Keep them out of release feeds. The experiment uses the same service compiler sources and a separate analyzer assembly built with `IMPERATIVE_PROBE`. Referencing both generators would duplicate the service outputs. The disposable consumer removes the analyzer assets of the core package and verifies the exact generator count before compilation. Only `PackImperativeProbe=true` enables the two local packages.

## Reproduce

Run from the repository root with SDKs 10 and 11, their bundled dotnet-format Roslyn assemblies, Bash and unzip. The first pack uses the repository's NuGet configuration. The consumer uses a fresh package cache, local candidate feed and the existing dependency cache. Set `BIFROST_NUGET_SOURCE` to an alternate dependency feed if needed.

```bash
bash scripts/verify-imperative-probe.sh
for major in 10 11; do
    dotnet run --project tests/Bifrost.Generators.Tests -c Release \
        -p:BifrostMultiTarget=true -f net$major.0 -- --treenode-filter '/*/*/ImperativeGuardTests/*'
done
```

The script builds four clean external consumers. Two compile with the experimental generator and verify a real job catalog. Two omit the generator and disable optional analyzer diagnostics. Each compares installed product archives to local candidates byte for byte. The guard body contains an intentional side effect for this negative experiment and is outside the catalog. The script tests declaration safety independently of the invoice and order compiler tests.

## Declaration choice

Use a private static async method with `[DurableBody]` and the fixed `WorkflowTask<TState>` builder for this prototype. A Roslyn generator can add sources and cannot replace the original method. C# emits the state machine normally, but the compiler-generated call to `DeclarationBuilder<TState>.Start` throws synchronously before `MoveNext`. The return type has no awaiter. Its value never represents a live run. No generated state machine is submitted for persistence or replay.

On SDKs 10.0.303 and 11.0.100, each Release probe blocked all three calls from the declaring type, a captured delegate and reflection. The body sentinel remained zero with or without the generator. Reflection wrapped the expected exception. Arguments were evaluated three times and the static constructor ran once. Keep initialization and call arguments free of effects. This guard protects against ordinary accidental calls to a valid declaration. It cannot sandbox hostile code, reflection against a synthesized machine, a modified builder or a replacement method. Reject instance methods, overload ambiguity and a method-level async builder override when binding. A method that bypasses the supported signature outside the compiler has no such guarantee.

| Observation | SDK 10 | SDK 11 |
| --- | ---: | ---: |
| Method entry IL, bytes | 63 | 63 |
| Generated MoveNext IL, bytes | 200 | 200 |
| Throwing Start IL, bytes | 6 | 6 |
| Experimental authoring assembly, bytes | 10,240 | 10,240 |
| Standalone guard consumer without generator, bytes | 9,216 | 9,216 |

The matched Release Roslyn test compiled the same support types and delay entry twice. Including the private declaration produced an 8,192-byte PE containing `MoveNext`. Supplying the body as an additional file produced a 7,168-byte PE with no declaration or state machine. The difference includes PE alignment. These figures measure this tiny fixture only. The design-only generator binds one delay, emits a callable delay projection, caches an unchanged input and changes the generated result from three to four days after editing. It makes no claim of general workflow support.

The isolated design file offers the strongest exclusion of method IL. In an actual Roslyn workspace the C# document supported navigation from the final use of `state` to its parameter and a rename of both occurrences. The same text in an additional document stayed unchanged and had no C# document model. The guarded form preserves these tools and passed every direct invocation probe. IDE usability by human reviewers remains a separate measurement.

The existing declaration vocabulary stays synchronous (`Delay`, `Dispatch`, `AwaitSignal`, `Finish`). Only the experimental context has awaitable `DelayAsync`, `DispatchAsync`, `WaitForSignalAsync` and `ApproveAsync`. A signal advances the durable workflow. Cancelling a client's `WaitForCompletionAsync` stops observation. `RequestCancellationAsync` requests a change to the run itself.
