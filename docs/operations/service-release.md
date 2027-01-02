# Bifrost release archives

The product packages carry their runtime assemblies and build tools. The core package includes the workflow generator. Knowledge includes the optional ontology analyzer. The HTTP client restores only the shared contracts package.

`eng/release/roster.json` lists the product packages built for a `v` tag and the shared NuGet/npm contract pair built for a `bifrost-contracts-v` tag. Release the contract pair before a product that depends on its new version. Both archives must carry identical job and platform schemas. The contract build also compares the platform schemas with the last published baseline and checks the exported fixture corpus.

`eng/release/pack.sh` verifies the checked-out tag, runs the selected checks, and records the source commit, profile, archive identity, size and SHA-256. The independently trusted controller must verify that record, the tag object, the build and its completed certification before receiving any registry permission. The post-publish check compares independently downloaded archives with the certified bytes.

GitHub repository ID `1128754495` owns the unified releases. Its canonical name is `lvlup-sw/bifrost`. The original 0.7.x repository is `lvlup-sw/bifrost-legacy`. Its publishing authority is retired. Existing .NET assembly names and namespaces are preserved.

The controller admits release tags on the first-parent history of main. It certifies the selected profile on the protected `bifrost-release` pipeline and dispatches the matching publisher at the same tag. Each publisher waits for a passed build, checks the enrolled pipeline UUID, repository identity, tag object, final handoff and pack jobs, and independently verifies the roster and all archive hashes. A second job retrieves the immutable Actions artifact by ID and exchanges OIDC credentials through the `bifrost-unified-publish` environment. The product profile publishes the full product roster, which includes the npm archive of the TypeScript SDK `@lvlup-sw/bifrost`. The contracts publisher owns the NuGet, symbols, and npm archives. A package counts as published when `dotnet nuget push` or `npm publish` succeeds. If a push fails, the package passes only when the registry already serves the certified bytes. The publish job does not wait for nuget.org to list a package: nuget.org validates and indexes a package for 20 minutes or more after it accepts it. `eng/release/release.sh` waits for the listing on the operator's machine. The GitHub release is completed after every push succeeds.

A retry resumes matching registry objects and draft release assets. Conflicting objects, a changed tag or missing provenance stop the release. The former GitHub Packages transition release at `contracts-v0.17.0` remains on its original tag. New contract releases use the existing Bifrost npm identity.

The repository cutover controller dispatches `operation=probe` on protected main for each publisher. That job exchanges credentials and returns without publishing. Real releases require a certified tag and repository variable `BIFROST_UNIFIED_PUBLISH_ENABLED=true`. The controller supplies the pinned pipeline ID in `BIFROST_RELEASE_PIPELINE_ID` and a read-only Buildkite credential in `BUILDKITE_RELEASE_READ_TOKEN`. Registry enrollment and post-merge qualification are tracked in [Bifrost legacy #218](https://github.com/lvlup-sw/bifrost-legacy/issues/218).


### TypeScript SDK packaging

The SDK stays private until the release controller accepts `@lvlup-sw/bifrost` and npm trusts the product workflow. The product handoff contains only NuGet packages and symbols. The separate `bifrost-contracts` profile still publishes its NuGet and npm pair.

For every product tag, `eng/release/pack.sh` builds the contracts and SDK, runs the SDK tests and packs the SDK into a temporary directory. The `verify-sdk` command checks the archive against the product tag and the exact contracts version in `contracts/package.json`. The license check covers the staged SDK too. The product pack copies only the files named by `eng/release/roster.json` into the handoff and discards the staged SDK.

Before enabling SDK publication, update the Bifrost release controller in `lvlup-sw/.github` and its pinned rehearsal image to admit the SDK. Configure the npm trusted publisher for `@lvlup-sw/bifrost` with repository `lvlup-sw/bifrost`, workflow `publish.yml` and environment `bifrost-unified-publish`. Then enroll the SDK in the product roster and verify the release rehearsal and publisher probe. The probe requests an npm token for each npm package in the selected roster. Publish the contracts pair before the product because the SDK depends on that exact version.

### Release with one command

`eng/release/release.sh TAG` runs a whole release from a clean checkout of main. TAG is a product tag such as `v4.1.0-rc.7` or a contracts tag such as `bifrost-contracts-v0.21.4`. The command:

1. Selects the profile from the tag prefixes in `eng/release/contract.json`. For a contracts tag, it checks that `contracts/package.json` pins the same version.
2. Asks nuget.org and npm about each roster id of the profile. It stops if the version is already published, and it lists the ids that are new.
3. Opens a PR that sets `eng/release/candidate.json` to the tag and the new ids. For a product tag, the same commit rolls every `PublicAPI.Unshipped.txt` into `PublicAPI.Shipped.txt` with `scripts/ship-public-api.py --all`. The PR check and `eng/release/pack.sh` refuse a product tag whose baselines are not rolled.
4. Posts `/bk` and `/approve`, waits for `buildkite/bifrost-pr` and an approval on the PR head, then squash-merges the PR.
5. Waits for `bifrost-release` to prove and pack main and to create the tag.
6. Waits for the publish workflow and asks once before it approves the `bifrost-unified-publish` deployment.
7. Waits for the publish run, for each package on the registries and for a published GitHub release with its assets.

The command does not edit `CHANGELOG.md`. For a product tag, do these steps by hand:

- Before step 1, on main, move the `[Unreleased]` entries under a heading `## [X.Y.Z] - YYYY-MM-DD` for the tag, and add its link at the end of the file. A release candidate gets its own heading, such as `## [4.1.0-rc.7]`.
- If an upgrade notice in `docs/handoffs/` is in the release, set its status to "Shipped in" the tag.

The tag-push job writes the changelog section of the tag as the GitHub release notes. A tag with no section gets the git-cliff commit list.

Each step reads the live state first, so run the same command again to resume. `--plan` does only steps 1 and 2 and changes nothing. `--yes` approves the deployment without the prompt, and `--timeout MINUTES` sets the wait limit (default 90). The command needs `git`, `gh`, `jq` and `curl`, and a `gh` login that can push a branch, comment and merge. Only an enrolled maintainer can start a build with `/bk`, and only a repository admin can approve with `/approve`.

### Consumer events

When the `release` job of `publish-bifrost-contracts.yml` makes the GitHub release public, its `notify-consumers` job sends one `repository_dispatch` event to the consumer:

| Workflow | Event | Payload | Consumers |
|---|---|---|---|
| `publish-bifrost-contracts.yml` | `bifrost-contracts-released` | `{"version": "x.y.z"}` | `lvlup-sw/remit` |

`version` is the tag without its prefix. The consumer turns the event into one pin-bump PR.

`publish.yml` sends no event. After a product release, start the bump in `lvlup-sw/basileus`, `lvlup-sw/valkyrie` and `lvlup-sw/dynatoi` by hand when that repository is ready to move.

The job runs only on the tag ref, and only when `publish` and `release` pass. A rerun after the release is already public sends nothing, because `finish` reports `released=false`. A failed dispatch fails the job. To send an event again, run the consumer's own bump workflow by hand with `workflow_dispatch`.

The job mints an installation token for the `lvlup-sw-pr-autoupdate` GitHub App with `contents: write` on the consumer only. It reads the app's client ID and private key from the repository secrets `PR_AUTOUPDATE_CLIENT_ID` and `PR_AUTOUPDATE_APP_KEY`.

### Release rules

These rules keep a release to one command and one tag (#434).

- **Scope freezes at the tagged commit.** The tag goes on the first main commit that declares it in `eng/release/candidate.json` and passes `release-tag`. When the declaring commit passes, the release holds exactly that commit, and a PR that merges after it goes into the next release, also when it fixes something for this one. To ship that fix, declare the next `rc.N`.
- **Merge the release scope first.** Run `eng/release/release.sh` only when every PR planned for the tag is merged. The candidate PR is the last merge for that version.
- **Never move or delete a tag.** If the build of the declaring commit fails before `release-tag`, no tag or version is spent. This is the one exception to the scope rule: merge the fix to main and run the same command again. Every main build reads `eng/release/candidate.json` at its own commit, and while the tag does not exist it proves, packs and tags that commit. So the tag goes on the first later main commit whose build passes `release-tag`, with every PR merged before it. A failed release step cannot be retried in Buildkite, so only a new main commit tries again. If a tag build fails after the tag exists, declare the next version.
- **Every merge to main has a passing `buildkite/bifrost-pr`.** The `main` ruleset requires it, and the source proof needs the tested merge of the PR that made the commit.
- **One `/bk` for each review round.** Validate locally first with `scripts/ci/fast-gates.sh` and `scripts/ci/local.sh`. Post `/bk` only when the PR is ready for review. Make all fixes from one review round, push once, then post `/bk` once. A new head needs a new `/bk`. On agent PRs the delivery steward posts `/bk` and `/approve`. `release.sh` posts them for its own candidate PR.

### Recheck a revision-two candidate

For the original component-based release layout, use a separate clean checkout of that
revision and an offline NuGet dependency directory. Restore the component projects before
inspecting their public role graph. The pack command builds the historical solution and its
wire contract tests, creates the 21 local archives, and writes the matching controller index.
Use a new index path outside the empty feed.

```sh
dotnet run --project eng/Bifrost.PackageConsumers -- revision2-roles "$ORIGINAL_CHECKOUT"
dotnet run --project eng/Bifrost.PackageConsumers -- revision2-pack "$ORIGINAL_CHECKOUT" "$EMPTY_FEED" "$RUNTIME_VERSION" "$DEPENDENCIES" "$HANDOFF_INDEX"
dotnet run --project eng/Bifrost.PackageConsumers -- revision2-verify "$ORIGINAL_CHECKOUT" "$EMPTY_FEED" "$NEW_WORK_DIRECTORY" "$DEPENDENCIES" --aot-rid linux-x64
```

The verifier isolates NuGet and npm installations, checks their bytes, and runs both
sample definitions. Add `--sample-runtime` with `BIFROST_TEST_POSTGRES` set to a disposable
PostgreSQL fixture to exercise PR Assurance and Order Export. The optional `--aot-rid`
must match the current machine to execute the resulting scheduling binary.

To verify a historical NativeAOT release locally, run `dotnet run --project eng/Bifrost.PackageConsumers -c Release -- historical-aot RESTORED_SOURCE LOCAL_ARCHIVES VERSION HOST_RID DEPENDENCY_SOURCE`. The stable train requires its fourteen versioned NuGet archives. The revision-two train uses its candidate manifest and project-owner catalog. Both run the original three sample binaries after restoring the candidate packages into an empty cache.

For local diagnosis of the original Bifrost release authority, run
`dotnet run --project eng/Bifrost.PackageConsumers -c Release -- historical-handoff verify CAPTURE EMPTY_OUTPUT`.
The capture contains the original validated dispatch fields in `dispatch.json`, the final Buildkite response in
`build.json`, the artifact lists keyed by job UUID in `artifacts.json`, and response bytes in
`bytes/JOB_UUID/ARTIFACT_UUID`. Keep these inputs independent of the candidate output. The dispatch's
`contracts_version` and enrolled `control_revision` select the revision-two contract. The older
14-package train uses its original fixed roster and manifest schema.

Use `roster` to recheck a local output directory, or `summary` to generate the original Markdown summary.
For a captured public registry response, `nuget-replay` reads `nuget/LOWERCASE_PACKAGE_ID/index.json`
and `published.nupkg` in that directory. `npm-replay` compares `published.tgz` in the capture with the
verified Contracts archive and prints `present` or `missing`. `confirm-replay CAPTURE ARCHIVE_NAME` reads ordered
responses in the package's `conflict/` directory. A `.missing` file represents a poll before the package
became visible. A `.nupkg` response must carry the certified repository, identity and commit.

The historical verifier also supports the original release environment and read-only provider requests.
Use `historical-release v1|v2 TAGGED_SOURCE verify` for a full verification, `roster` for the local
package directory, `confirm-replay ARCHIVE_NAME` for a NuGet conflict, and `npm-replay-state` for the
revision-two Contracts tarball. Use the original workflow's `RELEASE_*` dispatch values, Buildkite
organization, pipeline and pipeline ID, package directory, and optional GitHub step summary. Full
verification reads the Buildkite token from `BUILDKITE_RELEASE_READ_TOKEN`. Revision two also reads
the controller enrollment from `BIFROST_RELEASE_CONTROL_SHA` and the Contracts version from the tagged
source. The verifier uses GET requests for Buildkite and the registries. It forwards authorization only
to the Buildkite API, requests a fresh redirect on a storage retry, and stages verified bytes before installing
the complete directory. For an inspectable capture of the Buildkite responses alone, use
`historical-handoff acquire CAPTURE EMPTY_OUTPUT` with just the dispatched `dispatch.json` in the capture directory.
## Migrating a portable calendar

The legacy portable definition coalesces missed occurrences by default. Set
`.OnMissed(MissedOccurrencePolicy.Coalesce)` on its replacement. A new
declaration defaults to `Skip`. For the old replay behavior select
`.OnMissed(MissedOccurrencePolicy.Replay, replayLimit: 100)`. A sweep can span
multiple bounded wake transactions. The limit counts late positions and the
currently due position is still eligible.

Use the recorded UTC registration anchor for repeating intervals. The first
nominal fire is one interval after that anchor. Translate a relative one-shot
delay to its originally resolved absolute instant. Preserve the recorded
admission window and late threshold. The former portable defaults were five
minutes and sixty seconds respectively. Keep the original deployment's
minimum cadence when accepting replacement declarations. The former default
was fifteen seconds. Use a reviewed portable handover for existing jittered
intervals and zoned cron schedules. It preserves the old seed and clock
transition policy. A newly declared New York calendar skips a nonexistent
spring time; an adopted portable calendar can fire at the DST transition.

For local scheduler push, register a host-owned `LocalScheduleEventLog` with
bounded capacity and follow `Observe(scope, after, cancellationToken)`. Keep
the returned cursor for each subscriber. A slow reader sees `LostHistory`
after eviction. Read occurrence history through `IWorkflowScheduleHistory` to
recover retained delivery statuses. Read the active schedule for its next due
time. Registration, replacement, pause, resume, removal, manual triggers,
missed counts and occurrence statuses are separate notices. A delivered
occurrence means admission succeeded. Its subsequent handler result belongs
to the work receipt. Service-wide scheduler faults use `ObserveFaults` and
carry the exception type. The event log lives in the local host process.

## Cut over workflow admission and signal readers

1. Inventory deliveries by tenant, workflow and activation. Count missing
   admission versions, receipts and retained reader artifacts. Match each
   active wait to its original executable, reader digests and settings.
   Preserve the stored graph, activation ID and run ID. Keep old deployments
   available for unresolved waits.
2. Rehearse the upgrade on a copy of retained data. Reopen runs by ID and
   compare their state and terminal history before enabling traffic. Inspect
   first-invocation nulls separately. Progress cannot establish an admission
   fact. For an unprovable legacy receipt, expect a conflict and reconcile
   from the business record. Drain these retries before cutover.
3. Deploy compatible readers with writes paused. Remove older hosts from
   both admission and replay traffic. Verify routing and drain in-flight
   starts before enabling the new writers. An older reader can return a
   later invocation for a versioned delivery that originally had none.
   A rolling deployment with both versions serving retries is unsafe.
4. Require the package owner's disposition of the .NET 11 subclass break.
   Verify a matching, unused Contracts pair version and publish that pair
   before dependent packages. Keep a fallback for results from legacy
   plugins. Verify both consumer targets against the exact archives.
5. Stop admissions on affected activations if receipts, history, effects,
   graph or reader identity disagree, or a required target is missing.
   Preserve committed data and compatible readers. Restore traffic only
   to a build proven to read every written format. An old producer that
   reconstructs receipts from progress is unsafe for rollback.

## Cut over from 4.1.0 to 4.2.0

For an offline rehearsal, follow the [clean candidate install](../handoffs/2026-12-30-v4-2-0-compatibility.md#install-from-the-qualification-bundle). Check the bundle against its independent evidence index. Use isolated databases and receiver journals. Keep every live worker, webhook, provider and release job disabled. A rehearsal does not publish a version or authorize reopening admissions.

A 4.2.0 host and a 4.1.0 host cannot share one database. There is no down migration. Read [the consumer notice](../handoffs/2026-12-19-portable-workflows-consumer-upgrade.md) first, and finish or cancel every run that lives in the Marten document tables on 4.1.0. Those runs do not continue on 4.2.0. Runs in the kernel tables of 4.1.0 continue.

Plan for extra space in the workflow store. New pages of `bifrost_server.workflow_run` use a fill factor of 28 so that step updates can stay on the same page while a reader holds a snapshot. The migration changes the setting without repacking existing rows. Check free space on the workload and backup volumes before the rehearsal.

Generate the [target manifest and inventory](../../src/Bifrost.Schema/README.md#workflow-preflight) with the installed candidate. Resolve every blocker on 4.1.0. Fence both admissions and execution.

1. Stop every 4.1.0 host. Repeat the full scan under the fence. Save the report and both digests. A running old host can settle an overdue run or commit a step while the schema changes. Close all inspection sessions before applying. Block reconnects throughout the change. Use the exclusive check below. An old host can have an unrelated application name and no recent store activity.
2. Take a verified backup. Use a physical backup under the fence. Check its manifest, boot the backup in isolation and check the original histories, run IDs, bindings and deadlines. Keep it until cutover and reconciliation are complete. Test a separate logical restore with ownership and privileges intact.
3. Run the migration for each store in order. Start with `bifrost-schema plan STORE`. Review `.Plan.Target` and the entire pending chain. Apply the exact reviewed ID with `bifrost-schema apply STORE MIGRATION --exclusive`. If another session is present, stop, close it and repeat the fenced scan. Monitor locks from a separate database. Use `allocator`, `effects`, `workflow`, then `scheduler` where enabled. Run `bifrost-schema status STORE` and require `.Plan.State` to equal `current` and `.Plan.Target` to equal the reviewed ID before continuing. Resume after interruption by checking each store again. The workflow chain includes the transactionally built delivery index, the cross-host slot release trigger and the host fault limit function. Earlier targets omit required behavior. The server cannot upgrade a populated older store during startup. Migrate control, catalog and runner stores separately with their own identities.
4. Start the 4.2.0 hosts. Keep external admissions fenced during startup. At its first start the server adopts each waiting run of 4.1.0: it gives the run a visit or a timer that counts from the time of the run, so an approval timeout does not restart. A run that it cannot adopt goes to `ReviewRequired` with a reason. Check the log event 5410 for the counts and verify the alert rules in [portable-alerts.json](portable-alerts.json) before lifting the admission and execution fence.

If a step fails before the fence is lifted, stop every 4.2.0 host and restore the backup. If any work or external effects ran after the backup (for example adopted timers, recovered leases or unfenced requests), stop all hosts and reconcile every post-backup workflow transition and external effect from audit/effect records before restoring the backup so committed side effects are neither silently dropped nor re-executed. Do not start a 4.1.0 host on a migrated database.
