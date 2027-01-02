# Bifrost worker isolation conformance kit

`LevelUp.Bifrost.WorkerRunner.Testing` states the `IWorkerIsolationBackend` contract as executable cases. Run them against any backend, such as Docker or a cloud sandbox, from any test framework.

For a managed backend, override `public override RecoveryEpoch? Epoch => new("fixture", 7);` with the epoch of an isolated test installation. The kit reads the value once per case. Every launch, refused stop, normal stop and cleanup carries it. Every backend instance must advertise enforcement. Any observation other than Missing or Unknown must return that epoch. Leave the default null for a backend without recovery. Exercise missing and stale authority and takeover races separately in deployment tests.

1. Subclass `WorkerIsolationConformanceTarget`, as `MyBackendTarget` does below. `CreateBackend()` returns a new backend instance over the same durable storage on each call: a case that calls it twice checks state across a restart. `Deployment(behavior, request)` returns the pinned deployment whose worker shows the behavior.
2. Enumerate `WorkerIsolationConformance.Cases` as test data and call `RunAsync` on each case. A breach throws `WorkerIsolationConformanceException` with the case name.

<!-- snippet: worker-runner-conformance -->
```csharp
public static IEnumerable<string> CaseNames() => WorkerIsolationConformance.Cases.Select(entry => entry.Name);

[Test]
[MethodDataSource(nameof(CaseNames))]
public async Task Case_Passes(string name) =>
    await WorkerIsolationConformance.Find(name).RunAsync(new MyBackendTarget());
```

## The conformance worker

The kit writes the behavior into the request input: `{"conformance":"succeed","nonce":"<hex>"}`. One image can serve every behavior:

| Behavior | The worker must |
| --- | --- |
| `succeed` | write `{"echo":"<nonce>"}` to `/bifrost/out/result.json` and exit 0 |
| `fail` | exit with a nonzero code |
| `wait` | run until it is stopped |

`tests/Bifrost.WorkerRunner.Docker.Tests/ConformanceWorker` in the Bifrost repository holds a 6 MB busybox image that does this.

## Cases

| Case | Rule |
| --- | --- |
| `lookup-unknown-launch-is-missing` | A lookup of a launch that never started reports `Missing`. |
| `duplicate-start-accepts-once` | A second start, also from a new instance, asks for acceptance no more and runs nothing new. |
| `refused-acceptance-runs-nothing` | A start whose acceptance check fails runs nothing. |
| `success-reports-result-and-provenance` | A success reports the result, an artifact, the activation ID, the executable digest and spend within the limit. |
| `failure-reports-failed` | A failing worker reports `Failed`. |
| `stop-running-launch-tombstones` | A stop reports `Stopped` with its spend, and lookups keep reporting it. |
| `stop-before-start-fences-start` | A stop of a launch that never started fences every later start. |
| `tombstone-survives-restart` | After a stop, a new instance runs nothing for that launch. |
| `repeated-stop-returns-tombstone` | A repeated stop returns the first tombstone. |
| `refused-stop-leaves-launch` | A stop whose acceptance check fails leaves the launch running. |
| `expired-deadline-runs-nothing` | A start at or after the execution deadline runs nothing. |
