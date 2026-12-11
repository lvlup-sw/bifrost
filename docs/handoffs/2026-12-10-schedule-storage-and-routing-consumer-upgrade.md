# Schedule storage, routing and rollback: consumer-upgrade notice

**Date:** 2026-12-10
**Status:** Prepared for the next release candidate. Requires `LevelUp.Bifrost.Contracts` 0.26.0.
**Source:** register gaps S8 to S13 of the 4.1.0-rc.7 consumer host; design [2026-12-10-schedule-storage-and-routing](../designs/2026-12-10-schedule-storage-and-routing.md).

A durable schedule host needs less code. The changes are additive, except that a host which relied on a changed wake interval stopping the host now gets a rescheduled poll. No stored data changes.

## Workarounds this release retires

| Gap | Host workaround | Change |
|---|---|---|
| S10 | The host migration calls `PostgresWorkflowScheduleJournal.InitializeAsync` and creates the Quartz schema. | Delete both steps. `MigrateBifrostWorkflowStorageAsync` applies the journal schema, and with `ProvisionQuartzSchema` it creates the schema named in `TablePrefix`. Keep an operator step for a Quartz store with provisioning off, such as a recovery-fenced store. |
| S11 | The host builds `PostgresScheduleBindings` with its own copy of the runtime's job routes. | Build `new PostgresScheduleBindings(manifest, graphDigest, projections)` with no routes. Delivery takes the routes from the registered `DurableDispatchRoutes`. |
| S12 | The host passes a connection string to `AddBifrostQuartzWake` that is never used, beside `DataSourceFactory`. | Leave `ConnectionString` empty when `DataSourceFactory` is set. |
| S9 | The host keeps `WakeInterval` constant, because a changed interval stopped the host. | Change it when needed. The next host to start reschedules the poll trigger. During a rolling deployment the last host to start sets the interval. |
| S8 | The host keeps its calendars in one fixed tenant, because nothing lists them across tenants. | Use `IWorkflowScheduleServiceDiscovery.DiscoverServiceAsync` from host code, or post `allTenants: true` to `/bifrost/v1/schedules/discover`, to list the calendars of a service in all tenants. The route needs `IScheduleOperatorAccess.AllowsServiceListingAsync`, which refuses by default, and a state-read grant for each calendar in its own tenant. |
| S13 | The runbook requests the day's reports by hand after a rollback across a schedule generation. | `InstallCatalogSchedulesAsync` answers `Rebound` when the older graph has the same target and input contract, and the calendar keeps running. Keep the runbook step for an answer of `Superseded`: then the older graph cannot deliver the calendar. |

## Behavior to check

- After a rollback rebind the calendar keeps the newer release's generation, definition and cadence. The older graph delivers its occurrences to its own target. Roll-forward rebinds it back.
- Delivery accepts an occurrence whose generation is higher than the compiled schedule's generation only when the digest, target and input contract match. This is the state a rollback rebind leaves.
- An all-tenants discovery page sets `tenant` on each item; a one-tenant page never does. A client that checks a page's order must order an all-tenants page by (tenant, name).
- Before you grant `AllowsServiceListingAsync`, make sure `IScheduleOperatorAccess.AllowsAsync` checks `scope.Tenant`. On an all-tenants page the route calls it with the tenant of each calendar, not the tenant of the actor.
- One all-tenants request reads at most 1,024 calendars. When it stops there, the page can be short or empty and still carries a cursor. Follow the cursor until it is absent.
- Route-free `PostgresScheduleBindings` throw if `DeliverAsync` is called before `AddBifrostPostgresScheduleDelivery` binds them.
