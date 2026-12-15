# Maintain the Bifrost documentation

The [contribution terms](../CONTRIBUTING.md) apply to documentation. The site uses Astro and Starlight. Use Node 22.12 or later and npm.

## Preview a change

From the repository root, run the following commands and open the printed address under `/bifrost/`.

```sh
cd docs
npm ci
npm run dev
```

Run `npm run build` in the same directory to generate `dist/` and the Pagefind search index. Use `npm run preview` to test that output.

## Pick one home for each fact

| Material | Location |
| --- | --- |
| Decisions about when to use a feature | [Learn](src/content/docs/learn/) |
| A task, its prerequisites and an observable result | [Guide](src/content/docs/guide/) |
| API semantics, package selection and diagnostics | [Reference](src/content/docs/reference/) |
| A walkthrough of a checked-in program | [Examples](src/content/docs/examples/) and [sample source](../samples/) |
| Release, recovery and CI procedures | [Operations](operations/) |
| Design records, invariants and measurements | [System index](adrs/system-index.md) |

Link to the authoritative page when another guide needs the same procedure. Preserve historical decisions and measured data. Put superseded records in their category’s archive. Keep generated diagnostics and workflow vocabulary in sync through their generators.

## Verify the published route

- Give each page a frontmatter title. Starlight renders it as the page heading.
- Use the site base for absolute links, for example `/bifrost/guide/server/`. Link repository files through GitHub. A path relative to a Markdown source file can resolve differently in the built site.
- If a page moves, add a redirect in [Astro configuration](astro.config.mjs). Check the old URL and inbound heading links.
- Run examples from a clean checkout. Distinguish in-memory replay from PostgreSQL recovery. For benchmarks, identify the revision, host, workload, denominator and baseline.
- Check [package IDs](../eng/release/roster.json), run the affected tests and follow [local CI](operations/local-ci.md).
