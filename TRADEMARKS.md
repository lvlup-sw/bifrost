# Levelup Software Trademark Policy

Copyright (c) 2025-2026 Levelup Software. All rights reserved.

This policy governs the use of trademarks, service marks, package namespaces, and visual branding owned by **Levelup Software** ("Licensor") in connection with the Bifrost project.

## 1. Reserved Marks and Package Namespaces

Levelup Software reserves all rights in the following word marks, package identifiers, and visual assets (collectively, the "Marks"):

- **Word Marks:** `Bifrost` (in the context of .NET durable execution, workload pacing, workflow orchestration, and AI agent software), `LevelUp`, `Levelup Software`, and `LevelUp.Bifrost`
- **Package Namespaces:** `LevelUp.*` and `LevelUp.Bifrost.*` on NuGet, `@lvlup-sw/*` on npm, and `lvlup-sw/*` container and GitHub namespaces
- **Logos and Lockups:** The Bifrost wordmark, bridge/prism lockups (`docs/brand/bifrost-lockup-*.svg`), icons, and trade dress

## 2. Relationship to Source and Open-Source Licenses

None of the software licenses in this repository grant permission to use the Marks:

- **Business Source License 1.1 ([LICENSE](LICENSE)):** Expressly excludes any right in any trademark or logo of Licensor or its affiliates, except as strictly required to reproduce copyright and license notices.
- **Apache License, Version 2.0 ([LICENSE-APACHE](LICENSE-APACHE)):** Section 6 (*Trademarks*) expressly excludes permission to use the trade names, trademarks, service marks, or product names of the Licensor. **This exclusion remains in full effect even after a version of the core runtime reaches its four-year BSL 1.1 Change Date and converts to Apache-2.0.**

## 3. Permitted Nominative Fair Use

You may use the word marks `Bifrost` and `LevelUp.Bifrost` truthfully and non-misleadingly without prior written permission solely to:

1. **State compatibility or dependency:** Describe that your application, adapter, or integration uses or targets `LevelUp.Bifrost` or `LevelUp.Bifrost.Contracts` (for example, *"Built with LevelUp.Bifrost"* or *"Compatible with LevelUp.Bifrost.Contracts 0.20"*).
2. **Attribute unmodified source files:** Retain required copyright, license, and attribution notices in copies of the software as mandated by the applicable license.
3. **Discuss or benchmark the project:** Refer to Bifrost in technical articles, talks, benchmarks, or documentation in a factual manner that does not imply endorsement or official affiliation.

## 4. Prohibited Uses Without Written Permission

Unless you have a separate written trademark license from Levelup Software, you may **not**:

1. **Publish forks or modified packages under the Marks:** Distribute modified binaries, forks, NuGet packages, npm packages, or container images using `Bifrost`, `LevelUp`, `LevelUp.Bifrost`, or confusingly similar prefixes as the primary product or package name. Even after a version converts to Apache-2.0 on its Change Date, any redistributed fork must remove the Bifrost logos and adopt a distinct name and package namespace.
2. **Brand commercial or hosted services:** Market, sell, or operate a hosted service, managed cloud offering, SaaS platform, support subscription, or consulting practice under the `Bifrost` or `LevelUp` name or logos.
3. **Imply official endorsement:** Use the Bifrost logos on product websites, marketing collateral, or third-party packages in a way that suggests official sponsorship or certification by Levelup Software.

## 5. Nominative Disambiguation of Unaffiliated Software

To avoid confusion in technical documentation, benchmarks, and ecosystem integrations, note that **LevelUp Bifrost** (`LevelUp.Bifrost.*` on NuGet, `@lvlup-sw/bifrost-contracts` on npm, and `lvlup-sw/bifrost` on GitHub) is unaffiliated with third-party software components that also use the word "Bifrost":

1. **Restate `restate-bifrost` crate:** Restate (`restatedev/restate`) includes an internal Rust replicated-log crate named `restate-bifrost`. LevelUp Bifrost and `LevelUp.Bifrost.Server` are an independent .NET and PostgreSQL durable execution runtime with no shared codebase, storage engine, or affiliation with Restate GmbH.
2. **Maxim AI Bifrost gateway:** Maxim AI (`maximhq/bifrost`) publishes an unrelated LLM proxy/gateway product under the name Bifrost. LevelUp Bifrost is a .NET durable workflow, job dispatch, knowledge ontology, and agent orchestration library and server over PostgreSQL, and is unaffiliated with Maxim AI.

## 6. Contact

To request written permission for partner badges, commercial redistribution, or trademark licensing, open an inquiry via the [lvlup-sw/bifrost](https://github.com/lvlup-sw/bifrost) repository or contact Levelup Software directly.
