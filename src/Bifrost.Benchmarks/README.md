# Strategos.Benchmarks

Performance benchmarking suite for Strategos, built on [BenchmarkDotNet](https://benchmarkdotnet.org/).

## Running Benchmarks

### Prerequisites

- .NET 10.0 SDK (or .NET 8.0 for stable builds)
- Release configuration required for accurate measurements

### Run All Benchmarks

```bash
dotnet run -c Release --project src/Bifrost.Benchmarks
```

### Run with Interactive Picker

When run without arguments, BenchmarkSwitcher presents an interactive menu:

```bash
dotnet run -c Release --project src/Bifrost.Benchmarks
```

### Filter Specific Benchmarks

Use `--filter` to run specific benchmarks by name pattern:

```bash
# Run all ledger benchmarks
dotnet run -c Release --project src/Bifrost.Benchmarks -- --filter *Ledger*

# Run all selection/Thompson sampling benchmarks
dotnet run -c Release --project src/Bifrost.Benchmarks -- --filter *ThompsonSampling*

# Run specific benchmark class
dotnet run -c Release --project src/Bifrost.Benchmarks -- --filter *AgentSelectionBenchmarks*

# Measure typed action-composition proof and projection costs
dotnet run -c Release --project src/Bifrost.Benchmarks -- --filter *ActionCompositionProofBenchmarks*

# Run specific benchmark method
dotnet run -c Release --project src/Bifrost.Benchmarks -- --filter *AgentSelectionBenchmarks.SelectAgent*

# Multiple patterns (OR logic)
dotnet run -c Release --project src/Bifrost.Benchmarks -- --filter *Ledger* *Cache*
```

### Filter Syntax Reference

| Pattern | Matches |
|---------|---------|
| `*` | All benchmarks |
| `*Ledger*` | Any benchmark with "Ledger" in the name |
| `*Benchmarks.Method` | Specific method in any class ending with "Benchmarks" |
| `Namespace.*` | All benchmarks in a namespace |
| `*A* *B*` | Multiple patterns (OR) |

### Export Results

```bash
# Export to JSON (for CI/automation)
dotnet run -c Release --project src/Bifrost.Benchmarks -- --exporters json

# Export to Markdown (for documentation)
dotnet run -c Release --project src/Bifrost.Benchmarks -- --exporters markdown

# Export to both
dotnet run -c Release --project src/Bifrost.Benchmarks -- --exporters json markdown

# Custom artifacts directory
dotnet run -c Release --project src/Bifrost.Benchmarks -- --artifacts ./my-results
```

Results are written to `BenchmarkDotNet.Artifacts/` by default.

## Local scheduling overhead

Run the bounded probe separately from BenchmarkDotNet. It writes one JSON report with each measured repeat.

```bash
dotnet run -c Release --project src/Bifrost.Benchmarks -- --schedule-overhead > scheduling-overhead.json
```

- **Uncontended replay** measures a warmed, synchronous registration replay on the local journal. The report gives elapsed nanoseconds and managed bytes per replay on the measuring thread.
- **Concurrent replay** reports wall time per batch and nearest-rank p50 and p99 latency per registration replay. The hot case sends 64 actors to one schedule. The independent case uses 64 schedule names in the same tenant and service. Every actor submits ten exact replays. Each replay must return the existing registration.
- **Calendar catch-up** measures scoped cron and fixed-interval coalescing over backlogs of 1, 100, 1,000 and 1,000,000 minute occurrences. The probe invokes the same host-registered local delivery method as the polling service, with a fixed clock and explicit polling to exclude timer delays. The measured span includes wake passes, journal cursor reads, admission and the in-process worker callback. Each case verifies one delivery receipt and checks that the worker used the latest nominal occurrence identity.

The old Bifrost TickEngine harness compared 64 stripe locks with per-job mutation gates under simulated persistence and timed its reverse Cronos lookup in isolation. This probe measures the compiled in-memory journal and scheduler. Its results have no storage latency, production throughput, or legacy crossover threshold attached to them.

## Interpreting Results

### Key Metrics

| Metric | Description | Target |
|--------|-------------|--------|
| **Mean** | Average execution time | Primary comparison metric |
| **P95** | 95th percentile latency | Tail latency indicator |
| **Gen0** | Gen0 garbage collections | Lower is better (0 ideal) |
| **Allocated** | Memory allocated per operation | Lower is better (0 B ideal) |

### Example Output

```text
| Method          | CandidateCount |     Mean |     Error |   StdDev |      P95 | Rank |   Gen0 | Allocated |
|---------------- |--------------- |---------:|----------:|---------:|---------:|-----:|-------:|----------:|
| SelectAgent     |              5 | 1.234 us | 0.0123 us | 0.011 us | 1.256 us |    1 | 0.0153 |     128 B |
| SelectAgent     |             25 | 2.456 us | 0.0234 us | 0.021 us | 2.501 us |    2 | 0.0305 |     256 B |
| SelectAgent     |            100 | 5.678 us | 0.0567 us | 0.050 us | 5.789 us |    3 | 0.0610 |     512 B |
```

### Understanding Allocations

- **0 B Allocated**: Zero-allocation hot path (optimal)
- **Gen0 > 0**: Short-lived allocations (minor GC pressure)
- **Gen1/Gen2 > 0**: Long-lived allocations (investigate)

### Regression Detection

CI uses a 20% threshold for regression detection:

- **< 20% slower**: No alert
- **>= 20% slower**: Marked as regression
- Comparison requires baseline from `main` branch

## Adding New Benchmarks

### 1. Create Benchmark Class

```csharp
using BenchmarkDotNet.Attributes;

namespace Strategos.Benchmarks.Subsystems.YourSubsystem;

[MemoryDiagnoser]
[Config(typeof(BenchmarkConfig))]
public class YourBenchmarks
{
    // Parameterized input
    [Params(10, 100, 1000)]
    public int InputSize { get; set; }

    private YourService _service = null!;

    [GlobalSetup]
    public void Setup()
    {
        _service = new YourService();
        // Initialize with InputSize
    }

    [Benchmark(Baseline = true)]
    public async Task<Result> CurrentImplementation()
    {
        return await _service.DoWorkAsync();
    }

    [Benchmark]
    public async Task<Result> OptimizedImplementation()
    {
        return await _service.DoWorkOptimizedAsync();
    }
}
```

### 2. Benchmark Patterns

#### Pattern A: Latency at Scale

Test how performance scales with input size:

```csharp
[Params(5, 25, 100)]
public int CandidateCount { get; set; }
```

#### Pattern B: Zero-Allocation Validation

Verify hot paths allocate no memory:

```csharp
[MemoryDiagnoser]
// Expected: Gen0 = 0, Allocated = 0 B
```

#### Pattern C: Comparative Analysis

Compare implementations side-by-side:

```csharp
[Benchmark(Baseline = true)]
public Result CurrentApproach() { }

[Benchmark]
public Result NewApproach() { }
```

### 3. Directory Structure

Place benchmarks in the appropriate subsystem directory:

```text
src/Bifrost.Benchmarks/
├── Subsystems/
│   ├── ThompsonSampling/     # Agent selection benchmarks
│   ├── LoopDetection/        # Loop detection benchmarks
│   ├── Ledgers/              # Ledger operation benchmarks
│   ├── Budget/               # Workflow budget benchmarks
│   ├── Ontology/             # Exact action-contract proof benchmarks
│   ├── VectorSearch/         # RAG/search benchmarks
│   └── StepExecution/        # Cache and execution benchmarks
├── Comparative/              # Package comparison benchmarks
├── Integration/              # End-to-end workflow benchmarks
└── Fixtures/                 # Shared test data and utilities
```

### 4. Best Practices

1. **Use `[GlobalSetup]`** for initialization, not in benchmarks
2. **Return results** to prevent dead code elimination
3. **Use `[Params]`** to test at multiple scales
4. **Mark baseline** with `[Benchmark(Baseline = true)]`
5. **Avoid I/O** in benchmark methods when testing pure computation
6. **Warmup** is handled automatically by BenchmarkDotNet

The ontology proof benchmarks are non-gating measurements. They deliberately
contain no wall-clock assertions or pass/fail latency budgets; the exhaustive
oracle and contract tests gate correctness, while benchmark results show how
proof cost and allocation scale as predicates introduce more finite-domain
cells.

## Common Commands

```bash
# Quick run with less iterations (for development)
dotnet run -c Release --project src/Bifrost.Benchmarks -- --job short

# Dry run (validate setup without running)
dotnet run -c Release --project src/Bifrost.Benchmarks -- --job dry

# List all available benchmarks
dotnet run -c Release --project src/Bifrost.Benchmarks -- --list flat

# Memory profiling only
dotnet run -c Release --project src/Bifrost.Benchmarks -- --memory

# Run with detailed statistics
dotnet run -c Release --project src/Bifrost.Benchmarks -- --statisticalTest 5%
```

## CI Integration

### Regression Workflow

The `benchmark-regression.yml` workflow:

1. Triggers on PRs modifying performance-critical paths
2. Detects which subsystems changed
3. Runs targeted benchmarks with `--filter`
4. Compares against baseline (20% threshold)
5. Comments results on PR

### Full Suite Workflow

The `benchmark-full.yml` workflow:

1. Manually triggered via `workflow_dispatch`
2. Runs complete benchmark suite
3. Exports JSON and Markdown artifacts
4. Optionally compares against a reference commit

## Troubleshooting

### "Benchmark failed: Assembly not found"

Ensure you're using Release configuration:

```bash
dotnet run -c Release ...  # Not Debug
```

### "Results vary significantly between runs"

1. Close other applications
2. Disable CPU throttling
3. Run on consistent hardware
4. Increase iteration count

### "GlobalSetup not called"

Ensure benchmark class has `[Config(typeof(BenchmarkConfig))]` or uses default config.

## Resources

- [BenchmarkDotNet Documentation](https://benchmarkdotnet.org/articles/overview.html)
- [Performance Targets](../../docs/architecture/benchmarks/PERFORMANCE.md)
- [Design Document](../../docs/designs/2026-01-17-performance-benchmarks-and-optimizations.md)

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
