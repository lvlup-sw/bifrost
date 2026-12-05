# LevelUp TypeScript conventions • v1 candidate

The shared CI maintainers own this snapshot. Repository owners enroll individual compiler projects and own their required typecheck, tests, package contracts and exceptions. This candidate qualifies Linux x86-64 with npm first. Bun, Windows, framework-generated projects and offline consumer images each need a consumer qualification run before adoption.

## Install or update

Choose a full commit from the shared repository. From its checkout run `python3 scripts/typescript/snapshot.py export COMMIT /absolute/path/to/new/snapshot`. Place the exported directory at `tools/conventions/typescript` in the consumer. Record COMMIT in `tools/conventions/enrollment.json` and use `verify` with the same arguments to compare every tracked byte and executable bit. To upgrade, export to a fresh directory, review the diff, then replace the snapshot and update its pin and lockfile in the same PR. Required checks and publication stay under consumer ownership.

Install the exact devDependencies listed in `pins.json` in the consumer's existing package manager. Keep its TypeScript compiler and project configuration. The check resolves the installed tools from the enrolled package. The shared formatter configuration disables import sorting. Syntax checks report breakpoints and unsafe control flow in finally blocks. Typed lint reports floating promises and awaiting non-thenables. Review promise handling in context, including the owner of rejection handling.

## Consumer contract

Store project records in the `projects` list in `tools/conventions/enrollment.json`. Each project needs a unique `id`, maintainer `owner`, package `root`, `tsconfig`, `requiredChecks`, and the locked installation command as an `install` argument array. Paths in the record are repository-relative, case-sensitive file or directory names. List first-party reporting roots in `sources`, compiler-covered roots in `typedSources`, permissible fix targets in `writable`, and exact-byte, generated and third-party paths in `excluded`. Include shared types, generator inputs, lockfiles and project-specific config in `triggers`, including inputs owned by a different package. Set `capabilities` to the enrolled subset of `format`, `syntax`, and `typed`. Record a reason under `deferred` for each deferred capability. Keep overrides outside the snapshot in project-owned `formatConfig`, `syntaxConfig` or `typedConfig`. For lint overrides, extend the corresponding shared configuration.

Expose package scripts named `conventions:check` and `conventions:fix` that invoke `node <path-to-snapshot>/run.mjs check --project ID` and its `fix` equivalent. A check with no paths reports on the installed project. A fix with no paths selects changed tracked files and leaves edits in the working tree. Explicit developer paths are relative to the current directory. Code 0 means clean, 1 means findings and 2 means execution was incomplete. Preserve the repo's formatter for files needing template plugins. Scope editor settings to the same writable files and verify the formatter's bytes against the CLI.

## Advisory CI and rollback

Append a step to the consumer's existing Buildkite pipeline:

```yaml
- label: TypeScript conventions
  key: ts-conventions
  command: bash tools/conventions/typescript/ci.sh
  agents: { queue: pr-small }
  timeout_in_minutes: 15
  soft_fail: true
  artifact_paths:
    - .lvlup/ts-conventions/summary.json
    - .lvlup/ts-conventions/fixes.patch
```

Use the enrolled validation image with Git, Python 3, Node, and the locked package manager. Shared admission supplies the tested merge and its PR refspec. The step determines scope from both sides of the diff, installs in an isolated checkout, and publishes the summary and any verified patch as ordinary job artifacts. A GitHub Actions PR consumer needs the tested merge checkout with full history and persisted checkout credentials disabled, the ordinary pull_request event, an advisory job, and an always-run artifact upload including hidden paths. Download artifacts for the exact job. Match the recorded head to the developer checkout and run `git apply --check fixes.patch` before applying the patch.

The first consumer is Health Redaction. Record actual runner results, editor and CLI parity, costs and rollback in its enrollment PR. Verify a trunk-defined run after enrollment merges. Then qualify Charter review SDK, Timedat MCP and Remit independently. Keep existing required policies until their owners approve replacement after equivalent results. To roll back, revert the consumer step, pin, snapshot, scripts, native dependencies and lockfile together. A consumer may also defer one advisory capability with a documented reason.

## Qualify a release

From the shared repository run `python3 standards/typescript/test_ci.py` for the Git and CI contracts, then `node standards/typescript/tests/native.mjs` for a clean fixture install from the qualification lock. Set `npm_config_offline=true` when that lock is already cached. Run both again from an exported snapshot when qualifying a new consumer. Test a real PR in the enrolled image and check the parent seal, artifact download, patch application and required verdict. Capture installation and feedback times separately. Pin a reachable release commit and retain the prior pin for rollback.

## Comment placement in TypeScript and C#

Use `comments/no-function-body`, semantics version 1. Put explanations on the containing declaration. A comment within a callable signature, block, accessor or expression body produces a finding. Documentation on a local function inside an outer function is still inside that outer function. Literal text that resembles a comment is ordinary program data. Keep compiler and bundler directives in their required positions. Repositories with existing exceptions or historical debt own the disposition of those findings.

`comment-placement.json` is the versioned, language-neutral contract. Each case pairs TypeScript and C# source with the expected number of findings. The rule identifier and version are those already emitted by Hierophant's RepositoryPolicy tool. JSON lets the shipped Node and .NET checks consume the same corpus without a schema compiler. The parsers determine where comments occur. Add a paired case and run both implementations when changing a shared expectation. Language-specific grammar cases stay in the parser owners' suites.

For a repository that already runs `lvlup-policy`, retain its source selection, admission rules and baseline. Run `python3 <snapshot>/tests/comment-placement-dotnet.py <installed lvlup-policy command>` to qualify both parsers against the pinned contract. For other consumers, call the adapter from their existing CI job:

```sh
node tools/conventions/typescript/check-comments.mjs --root . \
  --enrollment tools/conventions/enrollment.json --project PROJECT
```

The adapter selects tracked JS and TS files under the project's sources, honors its exclusions and checks the contract examples on each invocation. An isolated job without Git can pass a NUL-delimited list with `--files-from0 PATH`. Use `--typescript` for a separately locked compiler API module when the project uses the native TypeScript CLI. Keep native compiler executables under the project's lock. The adapter returns 0 for a clean scan, 1 for findings and 2 when it cannot complete. Promote advisory placement to required once the consumer has dispositioned existing findings and verified both clean and violating inputs in CI. Remit retains its required documentation, prose, placement and exception checks.

The TypeScript adapter embeds the analyzer from Hierophant's `tools/repository-policy-typescript/scanner.mjs` at `31b23151d74b69399976b018d41a6d0e9484edb1`. Run `python3 scripts/typescript/import-comment-scanner.py PATH_TO_HIEROPHANT` to refresh it from a reviewed revision. The import exposes the analyzer with an injected compiler API for package-manager isolation. Qualify the new parser against the same corpus before updating consumer pins.
