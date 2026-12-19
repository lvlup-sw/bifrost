# @lvlup-sw/bifrost

The TypeScript SDK of Bifrost. This version has authoring and canonical bytes. The client, the publisher and the worker come later. The package is private until the npm publisher is ready.

- `defineService` and `defineWorkflow` write a format 4 service document. The step functions (`step`, `dispatch`, `branch`, `fork`, `join`, `loop`, `approval`, `subworkflow`, `end`, `sleep`, `signal`) use the domain words of the C# catalog.
- The expression functions (`state`, `read`, `equal`, `update`, and others) write portable expressions. The position of an expression sets its inputs and its result type.
- `canonicalProgram` gives the RFC 8785 bytes and the SHA-256 digest of a program. It refuses a repeated member name, a number that is not an integer within plus or minus 2^53 - 1, U+0000 and an unpaired surrogate.

All types and validators come from `@lvlup-sw/bifrost-contracts`. Node 22 and 24 are supported.

```bash
npm ci && npm test            # in contracts/sdk, after the contracts package is built
npm run golden:write          # after a change to the authoring output; review the diff
python3 test/fixtures/canonical/oracle.py   # rewrites the canonical-byte fixtures
```
