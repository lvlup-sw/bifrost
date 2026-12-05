# Strategos service release archives

The source build packs the service roles from the Strategos solution. The `LevelUp.Bifrost`, `.Agents`, `.Knowledge`, and `.Mcp` packages select existing assemblies through dependencies. They carry no independent runtime or analyzer binaries. The authoring package activates the existing Strategos analyzer and the Client restores only the wire package.

`eng/release/roster.json` is the reviewed archive list. The `product` profile uses a `v` tag. The `strategos-contracts` and `bifrost-contracts` profiles use `contracts-v` and `bifrost-contracts-v` tags. Each wire profile binds the NuGet, symbols and npm archives to the same version. The Bifrost schema files must match byte for byte across both language archives. The Strategos wire release still checks compatibility against the published schema baseline and requires the fixture corpus.

`eng/release/pack.sh` verifies the checked-out tag, runs the selected checks, and records the source commit, profile, archive identity, size and SHA-256. The independently trusted controller must verify that record, the tag object, the build and its completed certification before receiving any registry permission. The post-publish check compares independently downloaded archives with the certified bytes.

GitHub repository ID `1128754495` owns the unified releases. Its canonical name is `lvlup-sw/bifrost`. The original 0.7.x repository is `lvlup-sw/bifrost-legacy`. Its publishing authority is retired. Package identities and namespaces retain their existing names.

The controller admits release tags on the first-parent history of main. It certifies the selected profile on the protected `strategos-release` pipeline and dispatches the matching publisher at the same tag. Each publisher waits for a passed build, checks the enrolled pipeline UUID, repository identity, tag object, final handoff and pack jobs, and independently verifies the roster and all archive hashes. A second job retrieves the immutable Actions artifact by ID and exchanges OIDC credentials through the `bifrost-unified-publish` environment. The product profile publishes the full product roster. The independent wire publishers own the matching NuGet, symbols and npm identities. The GitHub release is completed after registry verification.

A retry resumes matching registry objects and draft release assets. Conflicting objects, a changed tag or missing provenance stop the release. The former GitHub Packages transition release at `contracts-v0.17.0` remains on its original tag. The public npm wire packages continue independently.

The repository cutover controller dispatches `operation=probe` on protected main for each publisher. That job exchanges credentials and returns without publishing. Real releases require a certified tag and repository variable `BIFROST_UNIFIED_PUBLISH_ENABLED=true`. The controller supplies the pinned pipeline ID in `BIFROST_RELEASE_PIPELINE_ID` and a read-only Buildkite credential in `BUILDKITE_RELEASE_READ_TOKEN`. Registry enrollment and post-merge qualification are tracked in [Bifrost legacy #218](https://github.com/lvlup-sw/bifrost-legacy/issues/218).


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
