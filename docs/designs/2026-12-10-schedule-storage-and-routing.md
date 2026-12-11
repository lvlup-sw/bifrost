# Schedule storage, routing and rollback for durable hosts

Date: 2026-12-10. Status: built; plan below awaiting approval. Source: the 4.1.0-rc.7 consumer report from the Flightdeck host, register gaps S8, S9, S10, S11, S12 and the S13 residual (report section 3.4, Asks 9, 10 and 11). Each gap has a marked workaround in that host (report section 6.1).

## Problem

A durable host that runs schedules on rc.7 needs host code for six things that Bifrost can own:

- **S10.** `MigrateBifrostWorkflowStorageAsync` does not apply the schedule journal schema. The host must call `PostgresWorkflowScheduleJournal.InitializeAsync` itself. Quartz creates its tables, but not the PostgreSQL schema named in `TablePrefix`. A new database fails at start without host code.
- **S11.** `PostgresScheduleBindings` takes its own `DurableJobRoute` list. `ScheduledVisitIssuer` later compares it field by field with the registered `DurableDispatchRoutes`. Two route tables must stay equal.
- **S12.** `QuartzWakeOptions.ConnectionString` is required even with `DataSourceFactory`, which supplies every connection. The host passes a string that is never used to connect.
- **S9.** A changed `WakeInterval` stops the host with "The installed Quartz poll differs from this service's wake settings."
- **S8.** Discovery reads one exact service and tenant. Nothing lists the calendars of a service across tenants, so a host keeps its calendars in one fixed tenant.
- **S13 residual.** An older host leaves a higher stored generation alone (`Superseded`), and its delivery needs the newer graph. A rollback across a generation delivers nothing until roll-forward.

## Invariants that apply

- **U-1.** Durable delivery and storage stay in `Bifrost.Durable`. `Bifrost.Quartz` adds its own migration step through an internal hook, so `Bifrost.Durable` takes no Quartz dependency.
- **U-6, U-7.** New types are sealed records or sealed classes.
- **U-9.** Each new public member is in the PublicAPI baselines. `PostgresScheduleBindings` loses no constructor. No `[Obsolete]` shim.
- **Contracts.** One additive wire change (DR-5): `contracts/main.tsp`, regenerated outputs, version 0.26.0.

## Design & Rationale

### DR-1 The storage migration applies the schedule journal and the Quartz schema (S10)

When the host registers `AddBifrostPostgresSchedules`, `MigrateBifrostWorkflowStorageAsync` applies the `scheduler` schema in the same transaction as the allocation schema. It does this for every store that the host's registrations declare to the schema preflight (`scheduler`, and `effects` for workflow effects), so the preflight and the migration agree. When the host registers `AddBifrostQuartzWake` with `ProvisionQuartzSchema = true` and a schema-qualified `TablePrefix`, the migration creates that PostgreSQL schema on the Quartz connection (`CREATE SCHEMA IF NOT EXISTS`). Quartz still creates its tables at start. With `ProvisionQuartzSchema = false`, the migration does nothing for Quartz, because an operator owns that schema (this includes every recovery-fenced store). `PostgresWorkflowScheduleJournal.InitializeAsync` stays public and idempotent.

**Acceptance criteria:**
- Given an empty database and a host with schedules and a Quartz wake with prefix `sched.qrtz_` and provisioning on, when the host calls only `MigrateBifrostWorkflowStorageAsync` and starts, then the journal and the Quartz scheduler start without host migration code.
- Given a Quartz wake with provisioning off, when the migration runs, then it creates no Quartz schema.

### DR-2 Schedule delivery resolves routes from the registered DurableDispatchRoutes (S11)

`PostgresScheduleBindings` gains a constructor without routes: `(DispatcherManifest manifest, string graphDigest, IEnumerable<ScheduleProjection> projections)`. `AddBifrostPostgresScheduleDelivery` binds such bindings to the host's registered `DurableDispatchRoutes` when the provider resolves them, and validates each job schedule's route there. The route checks, the fairness projection and the error text are the same as for the explicit constructor. A host that registers no `DurableDispatchRoutes` fails at resolution with a message that names it. Bindings built with explicit routes keep their current behavior.

**Acceptance criteria:**
- Given bindings built without routes and a registered `DurableDispatchRoutes`, when an occurrence of a job schedule is due, then it is admitted on the registered route's pool and limits.
- Given bindings built without routes and no registered `DurableDispatchRoutes`, when the delivery host is resolved, then it fails and the message names `DurableDispatchRoutes`.

### DR-3 The Quartz connection string is optional with a data source factory (S12)

With `DataSourceFactory` set, `ConnectionString` may be empty. Quartz and the recovery fence open every connection from the factory's data source. `ConfigureDataSource` still requires `ConnectionString`, because Bifrost builds the data source from it. With neither callback, `ConnectionString` stays required.

**Acceptance criteria:**
- Given `DataSourceFactory` and no `ConnectionString`, when the host starts, then the Quartz wake runs and wakes the journal.
- Given no data source callback and no `ConnectionString`, when `AddBifrostQuartzWake` runs, then it throws `ArgumentException`.

### DR-4 A changed wake interval reschedules the poll trigger (S9)

When the installed `poll` trigger is a simple trigger for this service's wake job and only its interval differs, the host reschedules it with the configured interval and keeps starting. Any other difference (another job, another trigger type) still stops the host. During a rolling deployment, the last host to start sets the interval.

**Acceptance criteria:**
- Given a stored poll trigger with a 10 second interval, when a host with a 2 second `WakeInterval` starts, then it starts and the stored trigger has a 2 second interval.
- Given a stored `poll` trigger that is not a simple trigger for the wake job, when the host starts, then it still throws.

### DR-5 A trusted, in-process service-wide calendar listing (S8)

A new interface `IWorkflowScheduleServiceDiscovery` reads the live calendars of one service in all tenants, in ordinal (tenant, key) order, one bounded page after an exclusive `(tenant, key)` cursor. Each entry is a new sealed record `ScheduleListing(string Tenant, ScheduleDescriptorV1 Descriptor)`. The PostgreSQL and in-memory journals implement it, and `AddBifrostPostgresSchedules` registers it. The page limits are the same as for `IWorkflowScheduleDiscovery`.

The operator discovery route serves it too (D-1). `ScheduleDiscoveryQueryV1` gains `allTenants`, and `ScheduleDescriptorV1` gains `tenant`, which only an all-tenants page sets. `IScheduleOperatorAccess` gains `AllowsServiceListingAsync(actor, service)`, which refuses by default. Each returned calendar also needs its state-read grant, checked with that calendar's own tenant. The continuation is a protected (tenant, name) cursor under its own data protection purpose. The change is additive and moves `LevelUp.Bifrost.Contracts` to 0.26.0, after the 0.24.0 and 0.25.0 that two other changes in flight take.

**Acceptance criteria:**
- Given live calendars in three tenants of one service and one in another service, when the host pages the service with limit 2, then it reads each calendar of the service exactly once, in (tenant, key) order, and never the other service's calendar.
- Given a removed calendar, when the host pages the service, then the page leaves it out.
- Given an operator with the service-wide grant, when it posts `allTenants` to `/discover`, then it pages every readable calendar of the service with its tenant, and an actor without the grant gets a 404.

### DR-6 An older host rebinds a higher generation that it can deliver (S13)

`InstallCatalogSchedulesAsync` handles a stored generation that is higher than the compiled one. When the stored definition has the same target kind, target key and input contract (projection id, input schemas, output schema) as the compiled definition with the same schedule key, and the host can compute the stored cadence, the installer rebinds the stored calendar to the installing graph digest. It keeps the stored definition, generation, anchor and windows, and the answer is `Rebound`. Undelivered occurrences move to the installing graph, as for a same-generation rebind. Delivery (PostgreSQL bindings, the scheduled visit issuer and local delivery) accepts an occurrence whose generation is equal to or higher than the compiled schedule's generation when its graph digest, target and input contract match. Any other higher generation still answers `Superseded`. Roll-forward then rebinds the calendar back in place, because the generation is the same.

**Acceptance criteria:**
- Given a calendar stored at generation 2 by graph B, and an older host with graph A whose schedule has generation 1 and the same target and input contract, when the older host installs, then the answer is `Rebound`, the calendar keeps generation 2 and its cadence, and its next occurrence is delivered to graph A's target.
- Given the same calendar and an older host whose schedule targets another job version, when the older host installs, then the answer is `Superseded` and nothing changes.
- Given the rebound calendar, when graph B installs again, then the answer is `Rebound` and delivery uses graph B.

### DR-7 Release documentation

`CHANGELOG.md` gets one entry per gap under Unreleased, and `docs/handoffs/2026-12-10-schedule-storage-and-routing-consumer-upgrade.md` tells a consumer which workaround to delete for each gap (report section 6.1). `src/Bifrost.Quartz/README.md` states the optional connection string and the interval rule.

**Acceptance criteria:**
- Given the upgrade notice, when a consumer reads it, then each of S8 to S13 names the host workaround that the release retires.

## Technical design

- **Migration hook (DR-1).** An internal interface in `Bifrost.Durable`, `IDurableStorageMigration` with `ValueTask ApplyAsync(IServiceProvider, CancellationToken)`. `MigrateBifrostWorkflowStorageAsync` applies each store registered as a `DurableSchemaPreflight.RequiredStore` on the workflow data source, then runs each registered hook after the Wolverine migration. `Bifrost.Quartz` already has internals access and registers one hook that runs `CREATE SCHEMA IF NOT EXISTS` with a quoted identifier on its own connection (factory data source, built data source or connection string).
- **Late-bound routes (DR-2).** The route-free constructor stores the manifest, digest and projections and resolves nothing. `AddBifrostPostgresScheduleDelivery` registers the dictionary of bindings as a factory that replaces each route-free binding with a bound one built from `DurableDispatchRoutes` and the fairness bindings it already holds. `ScheduledVisitIssuer` then compares two routes from the same table, so its check stays and always agrees.
- **Quartz options (DR-3, DR-4).** Quartz's PostgreSQL store refuses an empty connection string, so with a factory and no connection string Bifrost gives it a fixed placeholder. The data source provider opens every connection, so the placeholder never connects. The interval case uses `IScheduler.RescheduleJob` with the expected trigger.
- **Listing (DR-5).** One SQL statement per page, the same projection as `DiscoverCoreAsync` with `(tenant, schedule_key) > ($2, $3)` in the `C` collation.
- **Rollback (DR-6).** The installer builds `stored.Schedule with { GraphDigest = installing }` and calls `CreateAsync`. The journal's existing digest-only rebind path accepts it, because the fingerprint differs only in the digest. The three `Resolve` methods replace generation equality with `occurrence.Generation >= compiled.Generation` and keep the target and input checks.

## Integration points

`Bifrost` core (installer, discovery interface, in-memory journal, local delivery), `Bifrost.Durable` (migration, bindings, journal listing), `Bifrost.Quartz` (options, poll registration, migration hook), `Bifrost.AspNetCore` and `Bifrost.Client` (all-tenants discovery), `contracts/` (wire), PublicAPI baselines, `CHANGELOG.md`, `docs/handoffs/`.

## Decomposition

```remit-plan-v1
{
  "version": 1,
  "requirements": ["DR-1", "DR-2", "DR-3", "DR-4", "DR-5", "DR-6", "DR-7"],
  "tasks": [
    {
      "id": "T-1",
      "title": "Migrate the schedule journal with workflow storage",
      "implements": ["DR-1"],
      "blockedBy": [],
      "files": ["src/Bifrost.Durable/Workflow/DurableWorkflowRegistration.cs", "src/Bifrost.Durable/Workflow/DurableStorageMigration.cs", "src/Bifrost.Durable/Workflow/Scheduling/PostgresScheduleDelivery.cs"],
      "testFiles": ["tests/Bifrost.Durable.Tests/ScheduleJournalTests.StorageMigration.cs"],
      "riskTier": "medium",
      "boundaryTouching": true,
      "testLayer": "integration",
      "acceptance": ["On an empty database, MigrateBifrostWorkflowStorageAsync alone makes the scheduler schema ready for a host with AddBifrostPostgresSchedules, and a second run changes nothing."],
      "instructions": "Run the new tests against PostgreSQL through BIFROST_ALLOCATION_TEST_CONN with the tree-node filter.",
      "parallelizable": false
    },
    {
      "id": "T-2",
      "title": "Quartz wake: optional connection string, interval reschedule, schema migration",
      "implements": ["DR-1", "DR-3", "DR-4"],
      "blockedBy": ["T-1"],
      "files": ["src/Bifrost.Quartz/QuartzWakeRegistration.cs", "src/Bifrost.Quartz/QuartzWakeDataSource.cs", "src/Bifrost.Quartz/QuartzStorageMigration.cs"],
      "testFiles": ["tests/Bifrost.Quartz.Tests/QuartzWakeTests.Registration.cs"],
      "riskTier": "medium",
      "boundaryTouching": true,
      "testLayer": "integration",
      "acceptance": ["A host with only DataSourceFactory starts and wakes the journal.", "No callback and no connection string throws ArgumentException.", "A stored 10 second poll is rescheduled to the configured interval; a foreign poll trigger still throws.", "The migration creates the prefix schema only when provisioning is on."],
      "instructions": "Run Bifrost.Quartz.Tests QuartzWakeTests against PostgreSQL with the tree-node filter.",
      "parallelizable": false
    },
    {
      "id": "T-3",
      "title": "Resolve schedule routes from DurableDispatchRoutes",
      "implements": ["DR-2"],
      "blockedBy": ["T-1"],
      "files": ["src/Bifrost.Durable/Workflow/Scheduling/PostgresScheduleDelivery.cs", "src/Bifrost.Durable/PublicAPI/net10.0/PublicAPI.Unshipped.txt", "src/Bifrost.Durable/PublicAPI/net11.0/PublicAPI.Unshipped.txt"],
      "testFiles": ["tests/Bifrost.Durable.Tests/WorkflowCoordinatorTests.ScheduleRoutes.cs"],
      "riskTier": "high",
      "boundaryTouching": true,
      "testLayer": "integration",
      "acceptance": ["Route-free bindings admit a due job occurrence on the registered route's pool and limits.", "Route-free bindings without a registered DurableDispatchRoutes fail at resolution with a message that names it.", "Bindings with explicit routes behave as before."],
      "instructions": "Run the new tests and the existing ScheduleJournalTests and WorkflowCoordinatorTests schedule classes against PostgreSQL.",
      "parallelizable": false
    },
    {
      "id": "T-4",
      "title": "List a service's calendars across tenants, in process and on the operator route",
      "implements": ["DR-5"],
      "blockedBy": ["T-3"],
      "files": ["src/Bifrost/Execution/Scheduling/ScheduleDiscovery.cs", "src/Bifrost/Execution/Scheduling/InMemoryWorkflowScheduleJournal.Discovery.cs", "src/Bifrost.Durable/Workflow/Scheduling/PostgresWorkflowScheduleJournal.Discovery.cs", "src/Bifrost.Durable/Workflow/Scheduling/PostgresScheduleDelivery.cs", "src/Bifrost/PublicAPI/net10.0/PublicAPI.Unshipped.txt", "src/Bifrost/PublicAPI/net11.0/PublicAPI.Unshipped.txt", "src/Bifrost.Durable/PublicAPI/net10.0/PublicAPI.Unshipped.txt", "src/Bifrost.Durable/PublicAPI/net11.0/PublicAPI.Unshipped.txt", "contracts/main.tsp", "contracts/ScheduleOperatorRules.cs", "contracts/Generated/WireContracts.g.cs", "contracts/Generated/WireValidators.g.cs", "contracts/schemas/ScheduleDescriptorV1.json", "contracts/schemas/ScheduleDiscoveryPageV1.json", "contracts/schemas/ScheduleDiscoveryQueryV1.json", "contracts/typescript/generated.ts", "contracts/Bifrost.Contracts.csproj", "contracts/package.json", "contracts/package-lock.json", "src/Bifrost.Platform.Contracts/CHANGELOG.md", "src/Bifrost.AspNetCore/ScheduleDiscoveryEndpoints.cs", "src/Bifrost.AspNetCore/ScheduleOperatorEndpoints.cs", "src/Bifrost.AspNetCore/PublicAPI/net10.0/PublicAPI.Unshipped.txt", "src/Bifrost.AspNetCore/PublicAPI/net11.0/PublicAPI.Unshipped.txt", "src/Bifrost.Client/BifrostClient.ScheduleOperator.cs"],
      "testFiles": ["tests/Bifrost.Durable.Tests/ScheduleJournalTests.ServiceDiscovery.cs", "tests/Bifrost.Durable.Tests/WorkflowCoordinatorTests.ScheduleServiceListing.cs"],
      "riskTier": "medium",
      "boundaryTouching": true,
      "testLayer": "integration",
      "acceptance": ["Paging a service with limit 2 reads each live calendar of the service once in (tenant, key) order, leaves out removed calendars and other services, for the in-memory and PostgreSQL journals.", "An operator with the service-wide grant pages every readable calendar of the service through /discover with allTenants, with each calendar tenant, and an actor without the grant gets nothing."],
      "instructions": "Run the new tests for both journals with the tree-node filter, the WorkflowCoordinatorTests discovery tests, and npm test in contracts/.",
      "parallelizable": false
    },
    {
      "id": "T-5",
      "title": "Rebind a higher generation on rollback when the older graph can deliver it",
      "implements": ["DR-6"],
      "blockedBy": ["T-4"],
      "files": ["src/Bifrost/Execution/Scheduling/ScheduleAdministration.cs", "src/Bifrost/Execution/Scheduling/LocalScheduleDelivery.cs", "src/Bifrost.Durable/Workflow/Scheduling/PostgresScheduleDelivery.cs", "tests/Bifrost.Durable.Tests/ScheduleJournalTests.Rebind.cs"],
      "testFiles": ["tests/Bifrost.Durable.Tests/ScheduleJournalTests.RollbackRebind.cs"],
      "riskTier": "high",
      "boundaryTouching": true,
      "testLayer": "integration",
      "acceptance": ["An older graph with the same target and input contract rebinds a higher stored generation, keeps its generation and cadence, and delivers the next occurrence to its own target.", "An older graph with another target answers Superseded and changes nothing.", "Roll-forward rebinds back to the newer graph."],
      "instructions": "Run the new tests and the existing ScheduleJournalTests.Rebind and WorkflowCoordinatorTests.ScheduleRebind classes for both journals.",
      "parallelizable": false
    },
    {
      "id": "T-6",
      "title": "Document the release for consumers",
      "implements": ["DR-7"],
      "blockedBy": ["T-2", "T-3", "T-4", "T-5"],
      "files": ["CHANGELOG.md", "docs/handoffs/2026-12-10-schedule-storage-and-routing-consumer-upgrade.md", "src/Bifrost.Quartz/README.md", "docs/designs/2026-12-10-schedule-storage-and-routing.md"],
      "testFiles": [],
      "riskTier": "low",
      "boundaryTouching": false,
      "testLayer": "acceptance",
      "acceptance": ["The upgrade notice names, for each of S8 to S13, the host workaround that the release retires."],
      "instructions": "Check that every relative link in the new notice resolves.",
      "parallelizable": false
    }
  ],
  "decisions": [
    { "id": "D-1", "question": "Service-wide listing (S8): an in-process API only, or also a service-wide action on the operator HTTP route?", "default": "In-process API only. No wire or contracts change.", "status": "answered", "answer": "Also on the operator HTTP route: /discover lists every tenant behind a new service-wide access grant, and the contracts version bumps.", "tier": "fork", "contrast": { "input": { "service": "flightdeck", "tenants": ["flightdeck-host", "ws-1"] }, "optionA": "Host code calls IWorkflowScheduleServiceDiscovery in process and reads both calendars; the HTTP route is unchanged.", "optionB": "The operator /discover route also lists both calendars when IScheduleOperatorAccess grants a new service-wide listing; contracts version bumps.", "frame": "Per-tenant discovery behaves as before." }, "appliesTo": ["DR-5"], "round": 1 },
    { "id": "D-2", "question": "Rollback across a generation (S13): rebind the higher stored generation to the older graph when that graph has the same target and input contract, or leave it Superseded and only hold its occurrences pending until roll-forward?", "default": "Rebind when the older graph can deliver the stored definition; otherwise Superseded.", "status": "answered", "answer": "Rebind when the older graph can deliver the stored definition; otherwise Superseded.", "tier": "fork", "contrast": { "input": { "stored": { "generation": 2, "graph": "B", "job": "dri-daily@1" }, "installing": { "generation": 1, "graph": "A", "job": "dri-daily@1" } }, "optionA": "Rebound: the calendar keeps generation 2 and its cadence and graph A delivers its occurrences.", "optionB": "Superseded: nothing is delivered, and due occurrences stay pending until graph B returns.", "frame": "A stored generation whose target graph A cannot deliver answers Superseded in both options." }, "appliesTo": ["DR-6"], "round": 1 },
    { "id": "D-3", "question": "Quartz migration (S10): create only the PostgreSQL schema of TablePrefix, or also the Quartz tables?", "default": "Only the schema, and only with ProvisionQuartzSchema on. Quartz creates its tables at start.", "status": "approved", "tier": "recommended", "appliesTo": ["DR-1", "T-2"], "round": 1 },
    { "id": "D-4", "question": "Wake interval change (S9): reschedule unconditionally (last host to start wins), or only when no other scheduler instance is checked in?", "default": "Reschedule unconditionally.", "status": "approved", "tier": "recommended", "appliesTo": ["DR-4"], "round": 1 },
    { "id": "D-5", "question": "Route-free bindings (S11): where the late binding happens (registration factory or a bind method) and the shape of internal helpers.", "default": "The builder decides.", "status": "delegated", "appliesTo": ["T-3"], "round": 1 }
  ]
}
```
