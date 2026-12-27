# U-20: Benchmark parity and durability barrier enforcement

Cross-engine and internal workflow benchmarks compare equivalent durability semantics, transport and runtime configurations, and publication gates. Every workflow arm must prove a durable per-step checkpoint barrier before reporting throughput, suppress per-invocation diagnostic logging and match HTTP/2 concurrency limits symmetrically across languages, and pass a recorded preflight parity verdict before publication.

Source: [Issue #655 addendum](https://github.com/lvlup-sw/bifrost/issues/655#issuecomment-8045588269) and PR `#656`. Enforcement family: `test_compare.py`, `BarrierProbe`, `validate_parity_preflight`.

## Owner

The benchmark harness owner (`verification/benchmarks/**`, `scripts/benchmarks/**`, and `benchmarks/site/**`) for every workflow arm and publication pipeline.

## Three answers

- **Construction** — Every workflow engine harness implements a black-box `BarrierProbe` proving durable per-step completion before returning (forbidding zero-barrier pipelining such as flushing a step without awaiting completion), disables per-invocation diagnostic logging symmetrically across .NET, Go, and Node harnesses, configures matching HTTP/2 concurrency ceilings (`MaxConcurrentStreams` / `MaxStreamsPerConnection`), and records its preflight verdict in `host.json`.
- **Compilation** — `scripts/ci/fast-gates.sh` executes `python3 -m unittest discover -s verification/benchmarks/postgres-dispatch -p 'test_*.py'`, statically asserting `BarrierProbe` presence, zero-log configuration, HTTP/2 stream parity, and suite schema validation across every enrolled benchmark arm.
- **Conformance** — `qualify.check_session` and `scripts/benchmarks/postgres-dispatch-site-data.py` (`validate_parity_preflight`) fail closed on any missing or failing `parity_preflight` verdict, any workflow arm lacking `step_barrier_verified: true`, or any row with `barrier_verified != 'true'` or `census_verified != 'true'`, verified by broken-control unit tests in `verification/benchmarks/postgres-dispatch/test_compare.py`.

## Enforcement scope

- **v4.2.0 (workflow and cross-engine benchmarks)** — Active across `verification/benchmarks/postgres-dispatch/**`, `scripts/benchmarks/postgres-dispatch-site-data.py`, `benchmarks/site/**`, and `scripts/ci/fast-gates.sh` (Suites A–D and cross-engine comparisons against Restate Go, Restate .NET, DBOS, and Inngest).
- **Second stack (future benchmark suites)** — Any new benchmark harness or engine arm added under `verification/benchmarks/**`, `scripts/benchmarks/**`, or `benchmarks/site/**` must enroll in the same static parity, `BarrierProbe`, and publication-gate checks before landing.

## Acceptance questions

- Does every workflow engine arm enforce a durable checkpoint barrier per step, proven by a black-box `BarrierProbe` rather than assumed from SDK documentation?
- Are per-invocation stdout/stderr logging, HTTP/2 `MaxConcurrentStreams` / `MaxStreamsPerConnection`, and PostgreSQL WAL/statement tracking settings symmetric across all compared harnesses?
- Does `scripts/ci/fast-gates.sh` execute the harness's static parity unit tests and broken-control publication checks?
- Does the site publication script refuse to emit results when `parity_preflight.passed` is missing or false, or when any workflow arm lacks `step_barrier_verified: true`?

## Repo-grounded checks

- `verification/benchmarks/postgres-dispatch/test_compare.py`: static parity checks (`MaxConcurrentStreams`, `BarrierProbe` across Restate Go, Restate .NET, Bifrost Workflow, Bifrost Server, DBOS, and Suites A–D) and broken-control publication gate tests
- `scripts/benchmarks/postgres-dispatch-site-data.py`: `validate_parity_preflight` fail-closed publication gate
- `scripts/ci/fast-gates.sh`: executes `verification/benchmarks/postgres-dispatch/test_*.py` on every push
- [`deterministic-checks.md`](deterministic-checks.md): Checks 20.1 to 20.3

## Severity guide

- **HIGH:** A workflow benchmark arm pipelines steps without a durable checkpoint barrier or bypasses `validate_parity_preflight` during publication.
- **MEDIUM:** Asymmetric per-invocation logging or HTTP/2 stream limits skew cross-language throughput comparisons.
- **LOW:** A new benchmark test file is omitted from `scripts/ci/fast-gates.sh` discovery.
