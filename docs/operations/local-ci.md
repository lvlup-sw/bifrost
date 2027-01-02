# Running the PR checks locally

`scripts/ci/local.sh` runs the Buildkite PR steps on your machine. It reads the same
`.buildkite/pipeline.yml` that PR admission reads, so a new step runs locally as soon as
it is written. There is no second list of steps to keep in sync.

```bash
scripts/ci/local.sh --list              # the steps if_changed selects for this branch
scripts/ci/local.sh                     # run them in order, like the PR build
scripts/ci/local.sh --step coverage     # one step by key, whatever changed
scripts/ci/local.sh --all               # every step
scripts/ci/local.sh --trunk             # the base's pipeline: the gate CI applies today
scripts/ci/local.sh --worktree          # include uncommitted changes to tracked files
```

Run `scripts/ci/local.sh --help` for every option.

## Before every push

`local.sh` runs only when you call it. `scripts/ci/fast-gates.sh` runs the two PR steps that
need no container or database, `conventions` and `quality`, in a few minutes. If the branch changes
the cross-engine benchmark harness, it also runs the Python tests of the `dispatch-benchmarks` step,
which take about a minute. It compares `HEAD` with its merge base on `origin/main`, or with
`BASE_SHA` when that is set.
Three places call it, so a branch fails before the push and not in the Buildkite build:

| Caller | When it runs | Setup |
| --- | --- | --- |
| `.claude/settings.json` | A `PreToolUse` hook runs `scripts/ci/agent-push-gate.sh` before a Claude Code Bash command that runs `git push`, `gh pr create`, `gh stack push` or `gh stack submit`. A failure blocks the command and shows the findings to the agent | None. Local and cloud sessions read the committed file |
| `.githooks/pre-push` | Every `git push` from the clone | Once per clone: `git config core.hooksPath .githooks` |
| `.remit.yml` | `remit settle`, after `dotnet build` | None |

The gates check `HEAD`, not the ref that the push names. `git push --no-verify` skips the
pre-push hook. The Buildkite build is still the gate that counts.

## PostgreSQL-backed tests

The Durable, Quartz, Ontology.Npgsql, Caching.Fusion and other suites read their servers from
connection variables such as `BIFROST_ALLOCATION_TEST_CONN`, and skip when the variables are not set.
`scripts/ci/test-services.sh` starts the same pinned containers as the `coverage` step and prints
the variables. It replaces the services of the checkout on each run, so no state stays between runs.

```bash
eval "$(scripts/ci/test-services.sh)"   # start the services and export their variables
dotnet run --project tests/Bifrost.Durable.Tests/Bifrost.Durable.Tests.csproj
scripts/ci/test-services.sh down        # remove the services of this checkout
```

Remit runs the same script as `verification.setup` and passes the variables to every test leg.
A RESP image that cannot be pulled is left out with a warning, and its tests skip.

Use a quiet, dedicated PostgreSQL instance for `BIFROST_DURABLE_WAL_TEST_CONN`.
The embedded three-step test warms up 64 runs, then measures 2,048 runs after a checkpoint.
The 4,750-byte limit counts the full change in the instance's WAL position per measured run.
On its private database only, the test takes `SHARE UPDATE EXCLUSIVE` on the six tables
that the batch writes. Readers and writers continue. This keeps an automatic vacuum or
analyze on these tables from landing partway through a short sample.

The test releases the locks, runs `VACUUM ANALYZE` on the same tables and prints both
`workload_wal` and `including_maintenance_wal` in bytes for the whole batch. The second
total includes the first. Use both when investigating a budget change. Production
capacity planning also needs sustained measurements with concurrent maintenance.

## What it reproduces

| PR build | Local run |
| --- | --- |
| Runs on `refs/pull/N/merge`, the PR merged onto `main` | Merges `HEAD` onto `origin/main` with `--no-ff` in a scratch worktree, so `HEAD^1` is the base as `scripts/ci/lib.sh` expects |
| Admission parses the pipeline with `buildkite-agent pipeline upload --dry-run --changed-files-path` | With `buildkite-agent` 3.115 or later, the local parser uses an isolated environment, an inert token value and a loopback endpoint. It needs no agent account. Otherwise, `scripts/ci/local_pipeline.py`, which follows the [glob rules](https://buildkite.com/docs/pipelines/configure/glob-pattern-syntax) and needs PyYAML |
| Admission checks the pipeline against `ci/policy.json` in `lvlup-sw/.github` | The same check when the image carries the policy module at `/opt/pilot/ci`, or when `BIFROST_CONTROL_CHECKOUT` names a `.github` checkout. Otherwise it says the check was skipped |
| The mandatory secret scan runs first | The same `trufflehog` command in `ci-worker-validation:stable`. Skip it with `--no-secret-scan` |
| Each step runs in its `image`, with no secrets, on `pr-small` (2 vCPU, 4 GB) or `pr-large` (4 vCPU, 16 GB) | Each step runs in its own `image`, digest kept, as root, with `CI=true`, `BUILDKITE=true` and the step's `env` only, capped to its queue's CPU and memory |
| Artifacts upload from `artifact_paths` | Copied to `ci-out/local/<key>/` |

Every step counts as a hard failure locally, including one CI would run as a preview.
The results table names the image digest each step ran on.

## Requirements and limits

- Docker, or Podman with its Docker-compatible socket (`LOCAL_CI_ENGINE=podman`), plus `git`, `jq` and `python3`.
- Steps that start PostgreSQL call `docker` inside the step and reach it on `127.0.0.1`. The runner mounts the host socket and uses host networking. If the image has no `docker` client, it mounts the host's when that is a Linux binary; on macOS pass `--docker-cli` with a Linux client.
- A nested container cannot see paths that exist only inside the step container, such as a `mktemp -d` directory. A step that bind-mounts such a path works on neither a local host socket nor a hosted agent.
- Steps on `:stable` pull the image that is current now. A build from yesterday may have used another digest.
- The merge is against `origin/main` as fetched now. The PR build merges against `main` when `/bk` runs.

## Adding or changing a step

A step added or changed in `.buildkite/pipeline.yml` does not gate its own PR. Admission
reads the pipeline from `main`, and runs the PR's new or changed steps as a `soft_fail`
group keyed `lvlup-preview-*` that the required status ignores. Merge such a PR only when
its preview jobs pass: after the merge the step gates every PR. A change to a script under
`scripts/ci/`, a test, or a test project gates in the same PR, because steps run their
scripts on the tested merge.
