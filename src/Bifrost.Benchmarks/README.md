# Bifrost benchmarks

Use the SDK pinned by [global.json](../../global.json). Run from the repository root in Release mode. List the available BenchmarkDotNet cases, then select the class or method you want to measure.

```sh
dotnet run -c Release --project src/Bifrost.Benchmarks -- --list flat
```

Running without arguments opens the interactive picker. Use the same runtime, machine and configuration for both sides of a comparison. Save the BenchmarkDotNet environment header with the results.

## Choose the evidence

- [Multi-engine measurements](../../docs/architecture/benchmarks/postgres-dispatch-2026-12-14-t2-summary.csv) include Bifrost, Restate and DBOS. Use completed workflows per second for three-step runs and jobs per second for individual jobs.
- [PostgreSQL dispatch comparison](../../docs/architecture/benchmarks/postgres-dispatch-comparison.md) documents the multi-engine method. A separate session has its own rates, even on the same host.
- [Dashboard operations](../../docs/operations/benchmarks-ci.md) explains normalization, build checks and deployment.
- [Runner source](Program.cs) lists the supported probes and historical rendering commands.

## In-process subsystem cases

These cases use no store and no other engine. The [PostgreSQL dispatch harness](../../verification/benchmarks/postgres-dispatch/README.md) measures the subsystems that need a store: agent streams and vector search.

| Cases | Sizes | Filter |
| --- | --- | --- |
| Append, integrity check and recent entries of the task and progress ledgers | 10 to 10,000 entries | `*.Ledgers.*` |
| Selection of an agent from its beliefs, with and without task features | 100 to 10,000 candidates | `*CandidateSelectionBenchmarks*` |
| Intent validation against the ontology (the guardrail of the MCP tools), traversal and graph build | One graph | `*OntologyMcpAndTraversalBenchmarks*` |

```sh
dotnet run -c Release --project src/Bifrost.Benchmarks -- --filter '*.Ledgers.*' '*CandidateSelectionBenchmarks*' '*OntologyMcpAndTraversalBenchmarks*'
```

## Summarize a paired queue benchmark

Run the summary against a finished run directory containing `host.txt`, `order.csv` and each process's measurement CSV. The command writes one summary row per configuration and variant. Each process contributes its median, so processes with more repetitions receive the same weight as other processes.

```sh
dotnet run -c Release --project src/Bifrost.Benchmarks -- --summarize-cpq-paired /tmp/cpq-paired
```

The queue invariant controls run on a temporary copy of the committed source. The verifier checks six passing baselines, applies one reviewed source mutation at a time, and requires the matching named test to fail. It saves logs and TRX results for each case.

```sh
dotnet run -c Release --project eng/Bifrost.QueueMutationProof -- artifacts/invariants/mutations
```

### Reproduce the October 2026 queue investigations

The latency, profile, residual, targeted and unbuffered investigations tested specific historical queue source revisions and rejected implementation variants. Their data directories retain the raw measurements, source fingerprints, reconstruction instructions and scratch scripts together. To reproduce an October result, check out commit `cc49c8e57360d96a9371b426d17afd7077c0c426` from the original Bifrost repository (GitHub repository ID `1148478806`) and follow that investigation's README. The unified product does not install the one-off variant builders or screening scripts. [Historical benchmark data at the immutable revision](https://api.github.com/repositories/1148478806/contents/docs/benchmarks/data?ref=cc49c8e57360d96a9371b426d17afd7077c0c426)

For the historical latency, profile and unbuffered confirmation measurements, use the text-log summary. It reads the process files from the selected directory, prints each case and variant, and writes `summary.json` there.

```sh
dotnet run -c Release --project src/Bifrost.Benchmarks -- --summarize-queue-confirmation /tmp/queue-confirmation
```

The targeted and residual queue reports read the original per-process text format and write
the mean, median, range, observations and relative throughput to the corresponding report.

```sh
dotnet run -c Release --project src/Bifrost.Benchmarks -- --summarize-queue-targeted /tmp/queue-targeted
dotnet run -c Release --project src/Bifrost.Benchmarks -- --summarize-queue-residual /tmp/queue-residual
```

To repeat an isolated variant comparison, build each original `Validation.dll` with the
source fingerprints in its historical README. Use a fresh directory laid out as that
README specifies. The runner overwrites measurements with matching names, runs each
variant in a separate process and records stdout and stderr together. Select `latency`,
`profile`, `profile-final`, `targeted`, `residual` or `residual-exploratory`. The residual
campaign defaults to throughput and batch. Pass trailing mode names to select other blocks.

```sh
dotnet run -c Release --project src/Bifrost.Benchmarks -- --run-queue-campaign residual /tmp/queue-residual batch-sparse buffered-single
```

For recorded macOS `sample` call graphs and matching .NET address maps, run
`--summarize-native-queue DIRECTORY [PROFILE ...]` with the same benchmark project. The
command attributes samples to managed methods inside the queue batch or throughput
target and writes `native-summary.json`. Omitting profile names processes every address map.

For the independent stripe diagnostic, build the historical stripe harness into
`stripe-current/` and `stripe-final/` beneath a fresh benchmark directory, then run
`--run-queue-stripe DIRECTORY`. It compares value and reference payloads in alternating
processes with tiering disabled. Use `--summarize-queue-stripe DIRECTORY` to regenerate
the report from previously captured `stripe-diagnostic/*.txt` files.

To reconstruct historical diagnostic binaries, pass the original source checkout and a
fresh benchmark directory to `--build-queue-jit REPOSITORY DIRECTORY`. Put the earlier
source in `before/`, the two validation binaries in `current/` and `final/`, and the
recorded stripe harness in `stripe-harness/`. The command builds both profile and stripe
harnesses, then records full-optimization JIT disassembly outside timed runs.
`--build-unbuffered-queue REPOSITORY DIRECTORY` rebuilds the original five unbuffered
variants from `before/` and the archived experiment patches, verifying each source fingerprint.

On macOS, use `--capture-native-queue DIRECTORY profile VERSION:SCENARIO ...` to sample
the selected managed profile processes. The fixed four latency captures use
`--capture-native-queue DIRECTORY latency [TOOLS_DIRECTORY]`. These commands use macOS
`sample`, the historical `Profile.dll`, and the pinned `tools/dotnet-trace` and managed
address-map reader in the original profile investigation's README. Use a fresh
benchmark directory for each capture.

### Historical concurrency figures

To regenerate the three SVGs used by the Bifrost concurrency background report, pass an existing output directory to the benchmark executable.

```sh
dotnet run --project src/Bifrost.Benchmarks -c Release -- --render-concurrency-background /path/to/diagrams
```

The figures use the original June 2026 queue port throughput, interactive soak p95 and DR-7 measurements. Each chart cites its original benchmark report.

The June soak and Xeon figures can also be regenerated from their original campaign directories. Pass the directory containing `soak-classes.csv` and `soak-runs.csv` to `--render-queue-soak`, or the June D64s_v6 directory containing `throughput.csv` and the `ab` experiments to `--render-queue-xeon`. Each command writes its SVGs alongside the CSV inputs.

For the October D64s_v6 campaign, run `--analyze-queue-xeon CAMPAIGN_DIRECTORY OUTPUT_DIRECTORY` with the archived raw directory or a complete extracted campaign. The command checks the process footer and repeat counts, pairs each speedup with the baseline from the same run, and writes five CSV tables, a JSON summary, the Markdown report and seven accessible SVG charts. The native SVG renderer draws the measured means and ranges directly and includes their values on each point.

For the historical correctness campaign, use the `eng/Bifrost.QueueMutationProof` command `historical ACTION SOURCE OUTPUT`. `suites` selects all 27 named invariant classes and emits TRX plus the run summary. `lifecycle` injects and checks the three lifecycle faults. `worker` and `campaign` take a local testgen executable as their next argument. The campaign optionally takes individual control names. Mutation runs create and discard their own Git checkout of the supplied source. Use the historical source revision corresponding to the campaign’s fault patches.
