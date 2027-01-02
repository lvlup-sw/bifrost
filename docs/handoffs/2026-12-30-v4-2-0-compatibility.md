# 4.2.0 RC.2 consumer compatibility

Use one archive set for the whole cutover. Match its source commit and checksums with the [qualification record](https://github.com/lvlup-sw/bifrost/issues/335) before relying on a result. The table defines the combinations under test. Only a passing result for the exact artifact set establishes support. This is a local rehearsal. Keep admissions and external actions off.

| Component | Pin | What to verify |
| --- | --- | --- |
| `LevelUp.Bifrost`, `.Durable` and extensions | `4.2.0-rc.2` | .NET 10 steward and portfolio hosts admit, restart, replay and drain with one protected outcome. |
| `LevelUp.Bifrost.Server`, `.Server.Sdk` and `.Client` | `4.2.0-rc.2` | C# and TypeScript workers use the same server. Compare payload bytes, command identity, errors, cancellation and lost replies. |
| `@lvlup-sw/bifrost` | `4.2.0-rc.2` | Check every installed copy, including nested workspaces, against the local SDK archive. Run the isolated status worker and cold-host test. |
| `LevelUp.Bifrost.Contracts` and `@lvlup-sw/bifrost-contracts` | `0.33.0` | Use the verified published archives. Reject other resolved versions before startup, including a source-tree development build. |
| `LevelUp.Bifrost.Schema.Tool` | `4.2.0-rc.2` | Install the tool in an empty directory. Review each store's target, preflight and status on the database to be upgraded. |

The .NET 10 and 11 SDKs are needed to build the whole package roster. Consumer checks target .NET 10. A successful dual-SDK pack does not establish application behavior on .NET 11.

The earlier RC.2 evidence used Contracts 0.32.0. It does not qualify this tree. Keep startup blocked until signed 0.33.0 archives are available, the verifier pins are reviewed and both isolated consumers have new locks.

## Install from the qualification bundle

Use a disposable checkout with exact package references. Use a clean directory for each consumer. Set `RC` to the absolute bundle path and `SOURCE` to the matching source tree. The flat `feed` includes the product packages and the signed .NET Contracts package. Only unrelated dependencies may come from the public NuGet feed. Use the retained lockfiles for the final restore.

```sh
set -eu
umask 077
test "$(git -C "$SOURCE" rev-parse HEAD)" = "$(cat "$RC/sha")"
(cd "$RC" && sha256sum --check inputs.sha256)
version=4.2.0-rc.2
test "$(cat "$RC/version")" = "$version"
scratch=$(mktemp -d)
export DOTNET_CLI_HOME="$scratch/home" NUGET_PACKAGES="$scratch/packages"
export NUGET_HTTP_CACHE_PATH="$scratch/http" npm_config_cache="$scratch/npm"
config="$scratch/NuGet.Config"
cat > "$config" <<EOF
<configuration>
  <packageSources>
    <clear />
    <add key="candidate" value="$RC/feed" />
    <add key="public" value="https://api.nuget.org/v3/index.json" />
  </packageSources>
  <packageSourceMapping>
    <packageSource key="candidate"><package pattern="LevelUp.Bifrost*" /></packageSource>
    <packageSource key="public"><package pattern="*" /></packageSource>
  </packageSourceMapping>
</configuration>
EOF
dotnet tool install LevelUp.Bifrost.Schema.Tool --tool-path "$scratch/bin" \
  --version "$version" --configfile "$config" --no-http-cache
export PATH="$scratch/bin:$PATH"
dotnet restore "$PROJECT" --locked-mode --no-http-cache --configfile "$config" \
  -p:Configuration=Release
dotnet build "$PROJECT" --no-restore -c Release
python3 "$SOURCE/scripts/ci/check_candidate.py" \
  --deps "$HOST_DEPS" --feed "$RC/feed" --packages "$NUGET_PACKAGES" --version "$version"
```

Set `PROJECT` to the solution or test project and `HOST_DEPS` to the host's Release `.deps.json`. Both isolated hosts pin the candidate directly in their project files. Confirm the product pins are `[4.2.0-rc.2]` and the Contracts pin is `[0.33.0]` before restore. When updating a pin, generate and review the new lock with `--use-lock-file` before repeating the locked restore from an empty cache. Repeat the byte check for the test host. A failed check must stop startup.

NuGet signs the published Contracts package. Its content hash in the lock and `.deps.json` differs from the file hash of the signed archive. The check requires reviewed pins for both values, compares each restored archive with the feed and verifies the actual application assemblies. Review the archive hash and the output of `dotnet nuget verify --all` together before accepting a new pin.

For the delivery steward, work in a disposable copy of `infra/delivery/workers`. Use absolute paths for `HOST_DEPS`, `SOURCE` and `RC`. Staging changes the disposable workspace lock to the supplied tarballs. Compare its integrity fields with both archives before running any driver.

```sh
set -- "$RC"/archives-sdk/*.tgz
test "$#" = 1
sdk=$1
set -- "$RC"/npm-contracts/*.tgz
test "$#" = 1
contracts=$1
node stage-qualification.mjs "$sdk" "$contracts" "$version"
npm ci --no-audit --no-fund
python3 "$SOURCE/scripts/ci/check_candidate.py" --version "$version" \
  --deps "$HOST_DEPS" --feed "$RC/feed" --packages "$NUGET_PACKAGES" --workers . --sdk "$sdk" --contracts "$contracts"
npm run typecheck
npm test
npm run verify:staged
node status/test/workerd.mjs
```

## Transaction and recovery behavior

- Use PostgreSQL `READ COMMITTED` for caller-owned starts. Keep the transaction short. Independent fresh starts can stage together. A finite pool reserves space for each open start, so a batch admission on the same pool can wait for those callers. Roll back the savepoint on failure. A replacement still serializes the release of its old allocation.
- Retry a delivery with its original key. Issue the post-commit wake only after commit. A lost wake must recover from the persisted queue. If a provider cannot prove whether a business action succeeded, hold the run for reconciliation.
- The server stores a portable `End.Emit` receipt in the same transaction as the final checkpoint. The receipt identifies one logical emission. A relay can deliver more than once. Deduplicate at the receiver by the emission ID and compare the payload digest.
- The [Wolverine adapter](../../src/Bifrost.Durable.Wolverine/README.md#admission-polling) polls new admissions every 100 ms while idle. Delayed retries and expiry cleanup can follow a slower supervisor, up to 500 ms between polls.
- A peer borrowing capacity must keep its transfer ID on retry. A timeout gives no permission to refund a committed debit. Check the transfer outbox on the lending cell and the credit on the receiving cell before intervening.

## Upgrade boundaries

- Contracts 0.33.0 supports `Sleep.until` and `PortableInputV1.now`. Upgrade every compiler, worker, server and replay reader together before emitting either form.
- Upgrade runtime and Contracts together and recompile. With `LevelUp.Bifrost` 4.1.0 and Contracts 0.32.0, restore and compilation can succeed before a local pool throws `TypeLoadException`. The pre-start check must report `Blocked before host startup. Unsupported LevelUp.Bifrost/4.1.0`. Fix the pins and regenerate the lock before retrying.
- `Bifrost.Concurrency` moved to the runtime with no type forwarder. Review the Business Source License 1.1. Replace the removed `Bifrost.Rag` adapters with `IObjectSetProvider.ExecuteSimilarityAsync` and `ScoredObjectSetResult<T>`. Check null argument handlers. See [package contents](2026-12-27-package-contents-consumer-upgrade.md).
- Declare direct dependencies on MemoryPack and CommunityToolkit.HighPerformance where needed. Serialize `TaskEntry`, `ProgressEntry`, `ExecutorSignal`, `ExecutorSuccessData` and `ExecutorFailureData` as JSON or map them to your own serializable records. See [dependency changes](2026-12-29-package-dependencies-consumer-upgrade.md).
- Replace Marten document-store constructor arguments with `VisitAndResultStore`. Move application document setup out of the Bifrost setup callback. Check the [breaking changes](../../CHANGELOG.md) for removed APIs. Recheck the server's default and named pool per-tenant limits when registering workers.
- Use the [fenced cutover](../operations/service-release.md#cut-over-from-410-to-420) and [preflight exit codes](../../src/Bifrost.Schema/README.md#workflow-preflight). Resolve unfinished document runs on 4.1.0. Preserve kernel revisions, deployments, payload readers, worker bindings and deadlines. Stop on missing evidence. A scan cannot authorize mixed host versions or automatically convert documents.
- The embedded host reads both 4.1.0 UUID text and compact base64 IDs in its private cursor and origin fields. A terminal dispatch can omit an empty cursor. Delivery IDs and staged invocation IDs used by SQL retain their UUID text. Keep old hosts off the upgraded store. Roll back by restoring the verified 4.1.0 backup.
- Grant the inspection role read access to the new open-run view and its underlying tables. The view checks the caller's permissions. A first grant can supply the open key until the slot is released. Use the supported inspection API for the complete list.
- Keep the fence during restore verification. Retain owners and privileges on logical restore. After admitting new writes, returning to the old physical backup would lose those writes. Stop and reconcile before deciding how to recover.

A local test cannot establish production recovery times, stable registry provenance, or live automation readiness. No other version pair inherits these results.
