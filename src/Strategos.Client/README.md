# LevelUp.Bifrost.Client

Create `BifrostClient` with an authenticated `HttpClient`. Preserve the original request, operation key, and deadline when retrying. After an ambiguous response the client looks up the exact retained receipt once.

Use `FindStatusAsync(originalRequest)` to read state for a retained admission from a host that authorizes status. The response pairs the original receipt with the current state and outcome revision. Pending and running work have revision zero. The call does not admit work.

Use `FindStatusByWorkIdAsync(job, workId)` when an application retains the allocated ID and exact versioned job key. This sends a read-only authenticated request. The host uses the current caller's tenant and permission to inspect the original visit. Missing, pruned, and inaccessible work return null.
