# Bifrost wire contracts

`main.tsp` defines the version 1 job key, request, result, receipt, job status, scoped and physical pool work search, artifact and role binding. Both packages use the same source and package version. From the Strategos repository root, run `npm --prefix contracts ci` to restore the pinned tools. Run `npm --prefix contracts run generate` to update the C# records, JSON Schema documents, and TypeScript types. Run `npm --prefix contracts test` and `dotnet run --project tests/Strategos.Bifrost.Contracts.Tests` to check the shared fixtures.

## Read and write contracts

In .NET, use `Bifrost.Contracts.WireJson` with the generated records to check envelopes on both reads and writes.

```csharp
using Bifrost.Contracts;

JobRequestV1 request = WireJson.Deserialize<JobRequestV1>(receivedBytes);
byte[] wireBytes = WireJson.Serialize(request);
```

In TypeScript, use the installed package to check a parsed JSON value and narrow its static type.

```ts
import { isWire } from "@lvlup-sw/bifrost-contracts";

const message: unknown = JSON.parse(receivedText);
if (!isWire("JobRequestV1", message)) {
  throw new Error("Invalid Bifrost job request.");
}
console.log(message.job.service, message.job.job, message.job.version);
```

Each packaged JSON Schema is self-contained. Configure your Draft 2020-12 validator to assert `date-time` formats, including valid calendar dates. Runtime roles use `InputSchema` or `ResultSchema` to select the application schema for opaque payloads.

## Wire rules

- Member names use camelCase and are case-sensitive. Unknown fields in envelopes are rejected.
- The schema revision is numeric. Use `1` for version 1 envelopes and `2` for `DispatchConflictV2`. Integral JSON spellings, including `1.0` and `1e0`, are equivalent. Generations and revisions must fit JavaScript's safe integer range.
- Identifiers are case-sensitive ASCII tokens. Keep them stable across delivery retries. The service, job and job contract version form the job key. Operation, invocation, work, attempt and effect IDs identify different lifecycle events.
- Timestamps use an uppercase `T` and `Z` with up to seven fractional digits. The .NET writer converts a `DateTimeOffset` to UTC before serializing. UTC offsets expressed as digits are invalid on the wire.
- Optional envelope fields are omitted when absent. `input` and `result` may contain explicit JSON null. A present result and its schema ID travel together. In C#, an omitted optional `JsonElement` has `ValueKind.Undefined`.
- `WireJson` rejects duplicate JSON member names while reading UTF-8. TypeScript receives parsed values. A caller that requires the same duplicate policy must reject duplicates during parsing, before invoking `isWire`.

## Supervisor launch history

A dispatcher host can register `AddStrategosDurableWorkerLaunchHistory()` before mapping the Bifrost job routes. `BifrostClient.FindWorkerLaunchHistoryByWorkIdAsync` reads separately numbered supervisor launches for an authorized retained work receipt. Use `NextAfter` as the exclusive launch number for the same work ID.

The state describes the durable supervisor record. A reserved launch can be running at the provider. A closed launch with a retry time records when the next launch becomes eligible. Older rows can omit the reservation and closure times. Allocator lease history remains available through the separate attempt endpoints.
