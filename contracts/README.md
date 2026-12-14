# Bifrost wire contracts

`main.tsp` defines the version 1 job key, request, result, receipt, job status, scoped and physical pool work search, artifact and role binding. Both packages use the same source and package version. From the repository root, run `npm --prefix src/Bifrost.Platform.Contracts ci` to install the platform generator. Then run `npm --prefix contracts ci` to restore the pinned tools. Run `npm --prefix contracts run generate` to update the C# records, JSON Schema documents, and TypeScript types. Run `npm --prefix contracts test` and `dotnet run --project tests/Bifrost.Contracts.Tests` to check the shared fixtures.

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

## Workflow contracts

Import workflow schemas, types, and the design-unit lifecycle from `@lvlup-sw/bifrost-contracts/workflow`. Both the workflow and platform entry points expose the bundled workflow contracts. Read the design-unit corpus at `@lvlup-sw/bifrost-contracts/design-units/index.json`. Each path in the index is relative to that directory.

## Wire rules

- Member names use camelCase and are case-sensitive. Unknown fields in envelopes are rejected.
- The schema revision is numeric. Use `1` for version 1 envelopes and `2` for `DispatchConflictV2`. Integral JSON spellings, including `1.0` and `1e0`, are equivalent. Generations and revisions must fit JavaScript's safe integer range.
- Identifiers are case-sensitive ASCII tokens. Keep them stable across delivery retries. The service, job and job contract version form the job key. Operation, invocation, work, attempt and effect IDs identify different lifecycle events.
- Timestamps use an uppercase `T` and `Z` with up to seven fractional digits. The .NET writer converts a `DateTimeOffset` to UTC before serializing. UTC offsets expressed as digits are invalid on the wire.
- Optional envelope fields are omitted when absent. `input` and `result` may contain explicit JSON null. A present result and its schema ID travel together. In C#, an omitted optional `JsonElement` has `ValueKind.Undefined`.
- `WireJson` rejects duplicate JSON member names while reading UTF-8. TypeScript receives parsed values. A caller that requires the same duplicate policy must reject duplicates during parsing, before invoking `isWire`.

## Supervisor launch history

A dispatcher host can register `AddBifrostDurableWorkerLaunchHistory()` before mapping the Bifrost job routes. `BifrostClient.FindWorkerLaunchHistoryByWorkIdAsync` reads separately numbered supervisor launches for an authorized retained work receipt. Use `NextAfter` as the exclusive launch number for the same work ID.

The state describes the durable supervisor record. A reserved launch can be running at the provider. A closed launch with a retry time records when the next launch becomes eligible. Older rows can omit the reservation and closure times. Allocator lease history remains available through the separate attempt endpoints.

## Replacement work

The opt-in lineage and effect-free rerun endpoints use `JobRerunLineageWireV1`, `JobEffectFreeRerunRequestWireV1`, and `JobEffectFreeRerunReceiptWireV1`. The typed .NET clients expose the existing `Bifrost.Execution` records and convert their GUIDs to hyphenated strings in these payloads. Route paths and ordinary admission receipts retain their existing identifier formats.

An effect-free rerun request must leave room for the committed revision within JavaScript's safe integer range. The maximum expected revision is 9,007,199,254,740,990. The operator's reason must also contain non-whitespace text, contain no NUL characters, and fit within 1,024 UTF-8 bytes.


## Standalone priority queue

The dependency-free .NET package also contains the public
`Bifrost.Concurrency.ConcurrentPriorityQueue<TElement, TPriority>`. It can be
used without registering a job or starting a host. Its relaxed dequeue samples
striped queues. Use the best-observed operations when inspecting or removing
the smallest observed priority under a caller-provided comparer. Enumeration
copies one stripe at a time. Bounded queues reject new entries when all slots
are reserved. The npm wire contracts have no queue dependency.
### Starting work

A standalone client starts work with a generated `JobHandle<TRequest, TResult>`, a typed input and a stable delivery key. Register `JobClient` with the authenticated transport and the application's JSON metadata. `JobStartV1` carries the versioned job, input schema, input and delivery key. The host derives the actor and tenant from its authenticated scope. The application supplies its grants and result schema.

| Operation | Interface or route | Result |
| --- | --- | --- |
| Start a standalone job | `IJobClient.StartJobAsync`, `POST /bifrost/v1/jobs/start` | 202 and a receipt on first admission, 200 and the original receipt on replay. |
| Recover a standalone receipt | `IJobClient.RecoverAsync`, `POST /bifrost/v1/jobs/start/receipt` | 200 and the retained receipt after a fresh authorization check. |
| Start a workflow | `IWorkflowClient.StartWorkflowAsync` | A workflow lineage receipt for normalized application state. The coordinator owns visit issuance. |
| Admit an issued visit | `IRemoteJobAdmission.SubmitAsync`, `POST /bifrost/v1/jobs` | Admission of an existing authorized visit. |
| Observe a job | `IJobClient.GetStatusAsync`, `IJobClient.GetResultAsync` | Scoped status and typed result for the receipt that admission returned, or for a job and work ID the caller did not start. |

A rejected standalone start returns 400 for invalid input, 409 for a conflicting delivery, or 429 for a full pool. Access failures use 401, 403 or a concealed 404. An installed operation can report 501 when the carrier lacks the capability. An accepted receipt includes a status location. Remote callers can recover the receipt after a disconnected response with the same job and delivery key. Cancellation stops the caller's wait. The carrier reports its receipt retention through `IJobCapabilities`. The HTTP client implements the same interface through authenticated `GET /bifrost/v1/jobs/start/{service}/{job}/{version}/capabilities`. Unknown jobs and hidden jobs return 404.

### Workflow admission and completion

`IWorkflowClient.StartWorkflowAsync` returns a `WorkflowStartResult`. An accepted start pins the tenant, scope, generation, service, workflow version, graph digest and activation. It may have no first invocation. An authorized duplicate returns the original receipt with `Replayed` set to `true`, even after the run finishes. A rejected start carries a `JobStartFailure` reason. An infrastructure exception does not establish rejection. Retry an uncertain delivery with the same key.

`WorkflowCompletion<TState>` describes a terminal observation of one generation. Each case carries its last committed state. A business decline handled by the workflow can end in `Succeeded`. An unhandled timeout can end in `Failed` with a cause code. A pending review, a cancellation request and a cancelled wait do not establish a terminal result. The [typed run client](https://github.com/lvlup-sw/bifrost/issues/545) owns observation and reconnect operations. The start receipt remains the admission record.

Once all producers return only the declared cases, a C# 15 consumer of the .NET 11 assembly can switch over both closed record families without a fallback.

```csharp
using Bifrost.Contracts;
using Result = Bifrost.Contracts.WorkflowCompletion<int>;

static string Start(WorkflowStartResult result) => result switch
{
    WorkflowStartResult.Accepted(var receipt, _) => receipt.Scope,
    WorkflowStartResult.Rejected(var reason) => reason.ToString(),
};

static int End(Result result) => result switch
{
    Result.Succeeded(var state) => state,
    Result.Failed(var state, _) => state,
    Result.Cancelled(var state) => state,
    Result.Superseded(var state) => state,
};
```

| Consumer | Compatibility |
| --- | --- |
| .NET 11 with C# 15 | Omitting a case produces CS8509. Treat warnings as errors to require coverage. Keep an explicit fallback if old plugins can still supply a custom subclass. |
| .NET 10 | The same cases derive from abstract records. Add `_ => throw new InvalidOperationException("Unknown outcome"),` to each switch. No SDK or target upgrade is required. |

#### Migrating plugins on .NET 11

Earlier releases allowed an external record to derive from `WorkflowStartResult` through its protected copy constructor. C# 15 rejects this declaration against the .NET 11 assembly with CS9382. Keep your metadata alongside the result and pass the original result to the switches above.

```csharp
public sealed record ApplicationResult(WorkflowStartResult Inner, string Origin);
```

A plugin compiled against Contracts 0.23.0 can still load and return a derived instance. Passing that instance to the two-arm `Start` switch above throws `SwitchExpressionException`. Deploy a fallback at the plugin boundary before updating the host. Handle unknown values separately and preserve the original delivery key for reconciliation. Never infer acceptance or rejection from an unknown value.

```csharp
static string ReadPlugin(WorkflowStartResult result) => result switch
{
    WorkflowStartResult.Accepted => "accepted",
    WorkflowStartResult.Rejected => "rejected",
    _ => "external",
};
```

Retain the fallback while any active or rollback version of a plugin can supply a subclass. Test old binaries alongside recompiled wrappers on both targets. The completion family is additive. Neither family changes a versioned job envelope, persisted state, JSON schema or TypeScript contract.

The stable choices are workflow acceptance or rejection and the four completion cases above. Keep rejection reasons and standalone job admission extensible across carriers. Approval decisions can acquire new operator policies, signal delivery can gain buffering and deduplication dispositions, cancellation requests can race a terminal write, and recovery depends on the available evidence. Their operation-specific result sets remain open. Adding a closed case requires a breaking-change review and migration guidance for exhaustive switches. Publish a newly versioned Contracts NuGet/npm pair together before releasing dependent product packages.

### Portable business decisions

A payment job can return an authorization, a decline or a request for review. All three are successful job results. Keep a transport error or failed attempt on the existing execution path. A payment review is an application decision. An execution review suspends a visit for reconciliation.

Use `WorkflowUnionConverter<TUnion>` from `Bifrost.Contracts` for the same decision in a job result and a saved workflow state. In the payment example the application owns `payment.decision.v1`. The existing job result envelope carries the following object in its opaque `result` field.

```json
{"version":1,"tag":"authorized","schema":"payment.authorized.v1","value":{"authorizationId":"auth-1"}}
```

| Tag | Case schema | Required member of `value` |
| --- | --- | --- |
| `authorized` | `payment.authorized.v1` | `authorizationId` |
| `declined` | `payment.declined.v1` | `reason` |
| `requires-review` | `payment.requires-review.v1` | `reviewId` |

The four envelope members are required. Version 1 accepts only registered tag and schema pairs and an object payload. The payment reader requires exactly the indicated string member with at least one non-whitespace character. Names and tags are case-sensitive. Unknown fields, schema drift, missing members and nulls fail with `JsonException`. The .NET reader also rejects duplicate JSON keys in the original input. Validate duplicates before handing an already parsed object to a JavaScript reader.

To declare your own cases, follow the [payment converter example](https://github.com/lvlup-sw/bifrost/blob/main/tests/Bifrost.Contracts.Tests/PaymentUnionTests.cs).

1. On .NET 11 declare `public union PaymentDecision(Authorized, Declined, RequiresReview);` with `[JsonConverter(typeof(PaymentConverter))]`. On .NET 10 apply the same attribute to a readonly record struct with typed constructors and a get-only `Value`.
2. Derive `PaymentConverter` from `WorkflowUnionConverter<PaymentDecision>`. Pass `static decision => decision.Value` and one `Define` registration per case to the base constructor. Each registration supplies a stable tag, versioned schema, generated JSON metadata, a typed constructor and a validation predicate.
3. Register both the decision and its payload records with your `JsonSerializerContext`. Use case-sensitive names, disallow unmapped fields and require non-optional constructor parameters. Include the decision in the resolver used for the job and state. Initialize it before writing state. A default decision has no active case and cannot be persisted.

Renaming a CLR type or reordering union cases leaves the wire identity unchanged. Preserve old readers for retained snapshots when adding a case or changing its schema. Deploy compatible readers before emitting a new payload. The [fixture corpus](https://github.com/lvlup-sw/bifrost/blob/main/contracts/tests/payment-union.json) includes a retained decision with reordered members and examples rejected by both readers.

### Share a generated producer contract

A public static partial service declaration generates a companion class named after the declaration with a `Contract` suffix. Its `Jobs` and `Workflows` properties use only the Contracts package and the application's request and result types. Build the declaration project with `EmitCompilerGeneratedFiles=true`. Include its emitted `BifrostProducerContract_*.g.cs` and the application's DTOs in a shared contract library. Remote clients and workers can reference that library independently of the declaration project. The one-job consumer exercises this layout against a fresh local feed.

A local host retains receipts for `LocalExecutionOptions.ReceiptLifetime`. While the host is running, an expired delivery key returns an expired result and cannot execute again. The host counts expired keys toward its configured capacity. Restarting the host clears this volatile history. A job that requires a longer retention period fails startup.


## Workflow and platform contracts

The NuGet package includes the workflow IR, SDLC events, diagnostics, and domain contracts alongside the job API. Existing C# namespaces and assembly names are preserved. In JavaScript or TypeScript, import the job validators from `@lvlup-sw/bifrost-contracts` and the workflow and platform validators from `@lvlup-sw/bifrost-contracts/platform`. The design-unit corpus is available under `@lvlup-sw/bifrost-contracts/design-units/`.

### TypeScript convention checks

Run `npm ci` in this directory, then `npm run conventions:check`. Use
`npm run conventions:fix -- typescript/index.ts` to fix a selected file.
The enrollment covers the two authored validator files, and treats generated
TypeScript, TypeSpec and schemas as read-only inputs. The existing contracts
tests remain responsible for generation and wire compatibility.

`npm test` includes `npm run conventions:comments` on those two validator files. Place explanations above the enclosing declaration. The required repository conventions job checks the pinned C# and TypeScript examples with its installed policy tool and retains the C# repository baseline.

The advisory Buildkite job publishes a summary and, for eligible PR head edits,
a verified patch. Review three representative PRs before expanding coverage.
The proposed budget is two additional agent-minutes per affected PR, feedback
within five minutes of child build creation, and at most one extra minute to
the required verdict. Revert the snapshot, enrollment, pipeline step, package
scripts and lock together to roll back.
