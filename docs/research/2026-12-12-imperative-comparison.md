# Should Bifrost accept imperative durable C#?

[Initiative C](https://github.com/lvlup-sw/bifrost/issues/547) tested whether an ordinary-looking async method could describe a portable workflow. **Decline adoption.** The method can express two useful examples. It makes the lifetime of a receipt and the nesting of an approval visible. It also needs extra declarations, rejects a second signal wait and leaves a timeout discrepancy between backends. Nobody has measured whether people edit it more successfully.

This is a test-only experiment on the combined A+B revision `5b7534dc75b8160a0f349324a97317e62df0975f`. The pre-review compiler and fixtures used for measurements are at `94426c8d34112773e53dea634aff1f88da43c96e`. Use the revision containing this report for the tightened reader guards, diagnostic checks and runner. The [decision](../adrs/2026-12-12-imperative-durable-csharp.md) keeps collection plans as the supported authoring model.

## What a developer writes

Compare [the invoice plan](../../tests/bifrost-imperative-probe/Controls/Invoice.cs) with [the method](../../tests/bifrost-imperative-probe/Invoice/Reminder.cs) and [the order plan](../../tests/bifrost-imperative-probe/Controls/Order.cs) with [the method](../../tests/bifrost-imperative-probe/Order/Payment.cs). Both use named bindings, explicit operation keys and immutable state. On .NET 11 the payment is a C# 15 union. On .NET 10 a record struct wraps the same alternatives. Both use the same versioned JSON tags, strict reader and invalid payload corpus.

| Handwritten source | Invoice lines | Invoice bytes | Order lines | Order bytes |
| --- | ---: | ---: | ---: | ---: |
| Shared contracts, readers, catalog and bindings | 52 | 2,753 | 99 | 4,230 |
| Plan class | 16 | 797 | 24 | 1,250 |
| Method class | 20 | 1,217 | 38 | 1,901 |
| Plan including shared code | 68 | 3,550 | 123 | 5,480 |
| Method including shared code and its file header | 77 | 4,104 | 141 | 6,234 |

Count nonblank lines and all UTF-8 bytes with LF endings. Split each control before the `#if !IMPERATIVE_BODY` line and omit that line and its closing directive. Count both target branches in shared code. The method class starts at `internal sealed`. The order keeps the same 18 string literals including labels, keys and permission. The invoice goes from seven to nine by repeating the producer and result schema. Each method names five reducers through `nameof` and supplies their owner type. Neither saves durable keys. The nine extra compiler files alone occupy 1,311 lines, apart from the authoring types, diagnostics tests, benchmarks and fixtures. Maintaining this means tracking both Roslyn operations and changes to the existing declaration grammar.

### Why the method cannot run

The [guard experiment](../../tests/bifrost-imperative-probe/README.md) compares an isolated design file with a private static attributed method. The normal C# document supports symbol navigation and rename. The custom builder throws at Start before the first MoveNext. A direct call, delegate and reflection all failed before the body in external applications on SDKs 10.0.303 and 11.0.100, with and without generator diagnostics. Argument evaluation and static initialization still ran. The CLR emits method IL. This is protection from accidental calls, with no security boundary. The final authoring assembly measured 10,752 bytes per target after adding the branch vocabulary. The smaller earlier guard measurement used fewer types.

### How the compiler and runtime divide the work

1. Only the opt-in [experimental generator](../../tests/bifrost-imperative-probe/Packaging/ExperimentalGenerator.csproj) compiles the [lowering code](../../src/Bifrost.Generators/Services/Imperative). It binds the declaration, receiver, context operations, state and catalog by symbol. A private Roslyn compilation rebinds a plan in place of the method for the existing service pipeline. The application keeps its original type. No second generator pass or runtime method invocation is required.
2. Operations and control flow identify suspension points, including adjacent awaits. Backward analysis combines successor needs at joins. The subset admits immutable projections, checked binding shapes, pattern captures, nested two-way decisions, closed labeled switches and terminal returns. A received/timeout switch becomes the two signal edges. A review becomes Approve. Reducers update the current state. An old alias cannot silently read a new value. Durable storage supports one specifically validated result slot. The compiler cannot serialize arbitrary live C# locals.
3. The [invoice trace](2026-12-12-imperative-invoice.md) follows the exact source spans and storage boundaries. The versioned receipt belongs to `send`. The success reducer validates it before the write. Payment and timeout clear it. Run cancellation retains the last committed state. The fixture checks 512 UTF-8 bytes for the receipt and 2,048 for the checkpoint separately. These limits belong to the experiment.
4. The ordinary compiler emits proofs, typed handles, transition tables, bindings and role manifests. Source origins map back to user expressions and named reducers. Debug with the key, original location, persisted state and event history. Set breakpoints in workers and bindings. Stepping through the async body cannot show durable execution.
5. Bifrost owns graph interpretation, admission, authorizations, retry and deadline decisions, activation matching and resumption. The existing durable coordinator persists the transition and its outgoing work through Marten/PostgreSQL and the Wolverine transactional outbox. There is no new saga, replay service, registration, store or persisted CLR continuation. Cancelling client observation leaves the run alone. Requesting cancellation changes the run.

### What the compiler refuses

| Input | Observed response |
| --- | --- |
| Invalid declaration, builder override or ambiguous entry | BF120 |
| Unsupported operation or second signal wait, even with a distinct key | BF121. The plan accepts separate deposit and payment waits. |
| Unresolvable named reducer | BF122 |
| Unsafe state shape, ownership or reader | BF123 |
| Old or unassigned value, missing cases or overlapping branch | BF124. Overlapping plan cases use BF118. |
| Ambient clock, random, I/O, arbitrary Task, user conversion, mutable capture or unsafe getter | BF125 |
| Loops, disposal and exception flow | BF126 |
| Ambiguous repeated job | BF115 in both forms. Distinct keys work. |
| Duplicate terminal key | BF116 in both forms |

Negative tests check fresh and reused drivers, error severity, offending expression, related declaration where available, corrective advice and removal of invalidated output. The diagnostic can point at the exact operation even when a whole flow was synthesized. Review caught two gaps. Explicit duplicate keys now use BF116. Receipt readers reject exception initializers, type initialization and positional deconstruction before emitting code. Prefer a recorded input for a fact and a job for an effect.

Keep bounded repetition in explicit keyed steps or a plan loop. Parallel work needs modeled fork/join and cancellation policies. A thrown exception would need an explicit failure or typed business outcome. Compensation needs durable undo steps and a child call needs a versioned child start and completion edge. These constructs require separate semantics and tests before the method can admit them. Arbitrary calls, try/finally and Task.WhenAll are rejected.

## Acceptance evidence

Each row covers both targets unless marked otherwise. The [fixture](../../tests/bifrost-imperative-probe/Fixtures/ExecutionFixtures.cs) fixes the local clock at 2090-01-01 UTC, the admission deadline four days later, invoice balance 50, receipt message-42, order 42, payment key payment-1 and grant billing.review. PostgreSQL uses its own clock. Tests inspect the scheduled durations before making work due.

| Case | Result and scope |
| --- | --- |
| Baseline | Six generator and nine local/database controls passed per target, including the two- and three-dispatch workflows. A control test that reproduces a known defect provides no parity credit. |
| Generated artifacts | Invoice and order matched within each role (combined, Coordinator, Dispatcher and Worker). Graph, transitions and bindings matched. Source locations differ by construction and consumer assemblies differ. |
| Invoice process loss | Six forced process deaths per target across the two forms at grace, pending dispatch and waiting for payment. The database stayed up. Recovery used the existing run, identity and stored receipt. |
| Delivery arbitration | Active and early payments, payment winning the deadline, timeout winning and cancellation produced matching traces. Duplicate, conflicting and late notices behaved as expected. Both lock orders were exercised deliberately. |
| Failure and access | A failed transaction left the committed effect recoverable. Two launches shared one effect identity on retry. Tenant isolation and revoked grants denied lookup or observation, signal and cancellation without moving state. |
| State boundaries | Both result and continuation transactions exercised. Nine scenarios and thirteen rejected attempts per form and target. All 52 refusals preserved revisions. See [boundary evidence](2026-12-12-imperative-invoice.md). |
| Branches and invalidation | Consecutive awaits, a single-arm live value, two waits, pattern captures, joins, terminal paths and negative edits exercised. Fresh and incremental compilation must both reject invalid input. |
| Order | Seven compiler and 20 runtime cases per target. Authorized, retained, declined, approved and rejected outcomes checked across forms. Eighteen invalid payloads refused per form before mutation. Rebuilt hosts at charge, recorded outcome and open approval. These were clean host restarts. |
| Approval timeout | **Parity failed in both forms.** PostgreSQL reaches the rejection path. Locally, the runner asks for a missing Failure edge on review. The tests identify that failure. Fix the runner separately and rerun both forms. |
| Operator actions | Exhausting three attempts produced no successful charge. Cancellation, supersession and operator review exercised the public planner with the pinned manifest. They are separate from a customer's business review. No end-to-end operator UI claim. |
| Evolution | Thirteen generator and two database cases per target. Moving a file, formatting and renaming a local preserved identity. Reordering signal arms preserved the graph. Reordering disjoint enum cases preserved routing but changed the digest. |
| Retained deployments | The waiting v1 resumed with its original receipt and seven-day policy after a five-day v2 became available. Missing activation or wrong graph, reader or executable was refused. The database used a modeled v2 callback. Separate compiled PE tests verified executable substitution. No storage migration was performed. |
| Human editing | Unmeasured by agreement. The [protocol](../../tests/bifrost-imperative-probe/Measurements/EditProtocol.md) specifies order, scoring, failure recording and time limits. No timing, error recovery, comprehension or readability result is inferred. |

A helper edit changed executable bytes while leaving role artifacts identical. Pin graph, executable and reader together. Keep the old deployment until its live runs finish. Use new activation identity for changed executable behavior and explicit versions for incompatible topology, policy or schema. Reordered branch declarations still require a digest check. Never derive durable identity from a span, generated field, ordinal or local name.

For a trace check, concatenate raw invoice scenario files without separators in active, early, deadline-payment, deadline-timeout, cancel order. SHA-256 was `b076ef672e033052a2dc62bff097735561d1604c7809dd6159630d4f72c59bde`. For orders use authorized, retained, declined, approved, rejected, timed-out. The 2,829-byte aggregate had SHA-256 `c10331d620df3dc7344c232041e4e3e1cc5ea66565755883635615a2ccf0b996`. Matching order captures across authoring styles include the same local exception. They do not establish backend agreement.

## Paired measurements

[Raw observations](../../tests/bifrost-imperative-probe/Measurements/Results.csv) contain 64 rows. Each cell below gives **plan / method** medians across eight rounds, alternating first position after two warmup rounds. SDK 11.0.100, Release, logical CPUs 8–11, four processors, tiered compilation off, shared Linux host. Runtime 10.0.11 used Roslyn 4.14 and 11.0.0 used Roslyn 5.12. Clean measures parsing, fresh generator and PE emission with metadata already loaded. Edit replaces one tree and reruns the same driver and emission after changing a duration to two days. These times exclude restore, MSBuild and IDE startup.

| Target and case | Clean ms | Edit ms | Local p50 µs | Local p95 µs | Runs/s | Allocated bytes/run |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 10 invoice | 30.53 / 39.45 | 30.27 / 35.69 | 48.38 / 40.60 | 80.95 / 70.30 | 18,874 / 21,767 | 22,283 / 22,283 |
| 10 order | 29.73 / 41.98 | 31.91 / 40.48 | 69.50 / 76.82 | 111.30 / 114.05 | 13,963 / 12,426 | 35,804 / 35,804 |
| 11 invoice | 44.19 / 57.53 | 35.57 / 46.68 | 37.33 / 40.20 | 65.35 / 65.85 | 24,049 / 24,122 | 21,755 / 21,742 |
| 11 order | 46.20 / 58.50 | 39.68 / 52.34 | 64.70 / 55.88 | 85.25 / 80.25 | 16,259 / 17,089 | 35,275 / 35,275 |

Plan sample coefficients of variation ranged from 4–12% clean, 4–9% edited, 8–17% throughput and 14–23% median latency. The method cost **27–41% more clean compilation time and 18–32% more after the edit**. The runtime differences changed direction. These short runs provide no consistent evidence of a runtime speed advantage.

Each sample executes 128 sequential local runs including dispatcher and runner setup, disposal, virtual time and a paid invoice or approved review. Allocation is process-wide GC bytes divided by 128. Before timing, graph and serialized states must match. Both forms generated 19,516 UTF-8 bytes for invoice and 20,091 for order. State bytes at start, suspension and finish were 106 / 142 / 103 and 182 / 190 / 192 respectively. These are payload sizes. They exclude indexes, history, WAL and table overhead.

### Separate optimized checkout

The runtime was pinned at `22bf2033f6e0fa47014feff935abadf42d340c6d` in a clean detached checkout. The three-dispatch Direct fixture and method came from `8eb974a1`. The runner creates external consumers without editing the optimizer, forcing a path or changing benchmark inputs. Both generated the same coordinator files and digest `6a618f0522df57dce9047d1255969364afe9ae37f8c2e5baa2ec8a5d8a71beb4`. Every cell started a new PostgreSQL 16.16 instance, then 64 warm and 64 measured runs with 16 producers, 128 slots, starting value zero and deadline 2090-01-05 UTC. All 1,024 runs finished at three with one successful carrier each and no open work. An excluded pilot still had 14 active carriers when documents reached terminal state. The recorded runs waited for both with 5 ms polling.

**The optimized embedded kernel was ineligible.** Both forms wrote 128 Marten run documents per cell. The server workflow_run table was absent. The repeated B (plan) and C (method) ranges overlap. Median throughput was 399.5 / 444.0 runs/s. Document size averages use PostgreSQL octet_length(data::text) across all 128 runs. Allocation covers the measured phase.

```csv
order,form,drain_ms,runs_per_s,allocated_bytes_per_measured_run,run_document_json_utf8_bytes_per_all_run,server_run_table_count
1,B,233.808,273.7,95584.4,836.5,0
2,C,246.248,259.9,94750.8,836.6,0
3,C,139.365,459.2,91158.9,836.6,0
4,B,138.789,461.1,91061.6,836.6,0
5,B,189.385,337.9,92172.8,836.5,0
6,C,144.142,444.0,96683.5,836.6,0
7,C,144.166,443.9,96672.2,836.6,0
8,B,122.965,520.5,90643.4,836.5,0
```

A second execution of the checked-in script completed another 1,024 runs with the same digest, carrier counts and path. In the same order the eight rates were 353.5, 359.2, 535.5, 670.3, 220.7, 251.9, 260.1 and 231.6 runs/s. This spread reinforces the need for longer, isolated samples.

For context, the unchanged embedded BifrostWorkflowBench at depth 64 recorded 563.4, 489.7 and 851.1 runs/s. BifrostServerBench workflow recorded 622.8, 539.8 and 372.3, and workflow-inproc recorded 981.6, 907.6 and 980.1. Run the Release net10.0 DLLs under verification/benchmarks/postgres-dispatch with a fresh connection and depth 64, adding the mode between connection and depth for the server. Both server variants execute three Step transitions, with zero dispatch carriers. They cannot serve as the dispatch comparison. No optimizer gain or regression can be inferred.

## Reproduction and checks

Install the two SDKs and runtimes above, Bash, Python 3.11+, unzip, taskset, Node and npm. Use four available logical CPUs for local timings. For PostgreSQL, use fresh workload and recovery witness instances with database creation rights as described by [durable validation](../../scripts/ci/durable-validation.sh). Supply the allocation, behavioral, runtime parity, password and recovery control connections. The optional detached run uses Podman with postgres:16 and pins CPUs 24–27 for the process and 28–31 for PostgreSQL. It prints the retained scratch directory.

```bash
set -euo pipefail
export DOTNET_PROCESSOR_COUNT=4 UseSharedCompilation=false
for dir in contracts src/Bifrost.Platform.Contracts benchmarks docs; do npm ci --prefix "$dir"; done
BASE_SHA=5b7534dc75b8160a0f349324a97317e62df0975f bash scripts/ci/fast-gates.sh
dotnet build bifrost.slnx
dotnet test --solution bifrost.slnx
failed=0
for tfm in net10.0 net11.0; do
  export BIFROST_PROBE_EVIDENCE="$PWD/artifacts/comparison/$tfm"
  for suite in Architecture.Tests Generators.Tests Imperative.Tests Services.Tests Tests Durable.Tests; do
    dotnet run --project "tests/Bifrost.$suite" -c Release -p:BifrostMultiTarget=true -f "$tfm" || failed=1
  done
done
bash scripts/verify-imperative-probe.sh
bash scripts/ci/package-consumers.sh
npm run build --prefix docs
BIFROST_CPU_SET=8-11 bash scripts/measure-imperative-probe.sh /tmp/comparison.csv
# Optional. Supply a separate clean detached checkout at the pinned optimizer commit.
if [[ -n ${OPTIMIZER_CHECKOUT:-} ]]; then
  bash scripts/measure-imperative-probe.sh --optimized-direct "$OPTIMIZER_CHECKOUT"
fi
exit "$failed"
```

The solution includes a separate Bifrost.Imperative.Tests project. Durable validation runs that suite explicitly on .NET 10 and, with SDK 11, on .NET 11. This keeps the second copy of the generator out of the shipping test process. The product coverage inventory and 80% threshold stay unchanged.

The experimental analyzer is compiled only by the separate probe project. Shipping selection still calls BuildOutput. The isolation tests scan registrations, public API baselines, package inputs and opt-in conditions. The packed consumer matrix passed, including the isolated Basileus application, PR template, role consumers and analyzer cases. The guard script installed clean consumers outside the repository. Comparing the same-version core package before and after adding the lowering code yielded identical type names, method signatures and IL bytes for the generator and both core targets (5,696 / 9,372 / 9,552 type and method entries). This comparison does not assert identical ZIP timestamps or debug metadata. The docs build produced 92 pages.

### Release regression runs

| Suite | .NET 10 passed / failed / skipped | .NET 11 passed / failed / skipped |
| --- | ---: | ---: |
| Architecture | 97 / 0 / 0 | 97 / 0 / 0 |
| Shipping generator | 400 / 0 / 0 | 399 / 1 / 0 |
| Experimental compiler | 111 / 0 / 0 | 111 / 0 / 0 |
| Services | 223 / 0 / 0 | 223 / 1 / 0 |
| Core | 415 / 0 / 0 | 415 / 0 / 0 |
| Durable | 713 / 0 / 11 | 715 / 0 / 11 |

Both .NET 11 failures reproduced in a separate clean checkout of A+B at `5b7534dc`. The default .NET 10 generator host runs the consumer against both targets successfully. Forcing the generator test host itself to .NET 11 makes `UnionPaymentConsumerPreservesCasesAcrossTargets` pass its 11.0 Bifrost assembly to the nested 10.0 build, causing CS1705. The service test `PublicSurface_NeverExposesCSharp15UnionOrClosedTypes` rejects existing public closed outcomes on .NET 11. Neither test was changed. The command above preserves a failing exit status while running both targets.

The eleven skips per durable suite require dedicated fixtures for database crashes, terminal emission, imported or protected data, restricted privileges, EF upgrades or benchmarks. No imperative test was skipped. The process-loss experiment killed application hosts and did not simulate a PostgreSQL crash.
