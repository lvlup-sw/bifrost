# LevelUp.Bifrost.Client

Create `BifrostClient` with an authenticated `HttpClient`. Preserve the original request, operation key, and deadline when retrying. After an ambiguous response the client looks up the exact retained receipt once.
