# LevelUp.Bifrost.Client

Create `BifrostClient` with an authenticated `HttpClient`. Preserve the original request, operation key, and deadline when retrying. After an ambiguous response the client looks up the exact retained receipt once.

Use `FindStatusAsync(originalRequest)` to read state for a retained admission from a host that authorizes status. The response pairs the original receipt with the current state and outcome revision. Pending and running work have revision zero. The call does not admit work.
