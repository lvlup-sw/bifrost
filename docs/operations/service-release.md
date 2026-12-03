# Strategos service release archives

The source build packs the service roles from the Strategos solution. The `LevelUp.Bifrost`, `.Agents`, `.Knowledge`, and `.Mcp` packages select existing assemblies through dependencies. They carry no independent runtime or analyzer binaries. The authoring package activates the existing Strategos analyzer and the Client restores only the wire package.

`eng/release/roster.json` is the reviewed archive list. The `product` profile uses a `v` tag. The `strategos-contracts` and `bifrost-contracts` profiles use `contracts-v` and `bifrost-contracts-v` tags. Each wire profile binds the NuGet, symbols and npm archives to the same version. The Bifrost schema files must match byte for byte across both language archives. The Strategos wire release still checks compatibility against the published schema baseline and requires the fixture corpus.

`eng/release/pack.sh` verifies the checked-out tag, runs the selected checks, and records the source commit, profile, archive identity, size and SHA-256. The independently trusted controller must verify that record, the tag object, the build and its completed certification before receiving any registry permission. The post-publish check compares independently downloaded archives with the certified bytes.

The existing tag publishers still serve Strategos packages. The new Bifrost role archives are excluded from that path. The unified controller handoff requires a Strategos-bound Buildkite pipeline, pinned image and required proofs, plus the registry workflow bindings. The disabled controller source is reviewed separately. Enroll the controller, move the publication credentials, qualify the merged archives and perform cutover under [Bifrost #218](https://github.com/lvlup-sw/bifrost/issues/218).
