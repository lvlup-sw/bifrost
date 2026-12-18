# Remote incident inspection

Build with `dotnet build samples/Bifrost.IncidentMcp -c Release -f net10.0`. Configure the MCP client to launch `dotnet` with the absolute path of the resulting Bifrost.IncidentMcp.dll. Supply BIFROST_OPERATIONS_URL (an HTTPS base URI ending in a slash) and BIFROST_OPERATIONS_TOKEN through a trusted secret provider. The credential selects the actor and tenant. Use one process per security context. Grant read and diagnostics only.

The stdio host exposes search_runs, run_trace and launch_failure. Pass an opaque cursor back with the same status. Use a run ID from the search to obtain invocation and launch IDs. Use a failed launch ID to read the bounded cause chain. A trace includes at most 200 visits and indicates truncation. Each structured result has a 256 KiB limit. HTTP redirects are disabled.

## Rehearse a provider incident

Use two dedicated non-production pools with separate credentials and synthetic inputs. Install the run index before traffic. Map Bifrost operations on the same authenticated host as the Inspector and enable production authorization. Set CurrentDeployment to the current activation manifest resolver. Register the [queue policies](../../docs/operations/p2-queues.md) on both replicas.

1. Pause the downstream endpoint and submit a canary in each tenant. Compare the affected subscription's demand, last delivery and generation against the healthy tenant.
2. Restore the endpoint. Find the failed run with search_runs. In the Inspector, open its trace and select the failed attempt. Compare the launch ID, code and role to launch_failure. Export a [protected bundle](../../docs/operations/p2-diagnostics.md) and verify it offline.
3. Preview Retry for the incident scope. Retain the exact command and confirmation token in the operator client. Revoke one item's grant and change another item's revision. Stop the client after a page commits and repeat the same confirmed request on the other replica.
4. Compare the batch member decisions, distinct successor IDs, downstream business keys and active queue count. Check that the other tenant's count did not change. Reconcile any unknown effects before authorizing further work.
