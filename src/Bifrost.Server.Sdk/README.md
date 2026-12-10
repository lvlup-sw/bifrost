# LevelUp.Bifrost.Server.Sdk

Apache-2.0 .NET Handler SDK for `LevelUp.Bifrost.Server`. Hosts stateless HTTP/2 worker endpoints (`/bifrost/v1/discovery`, `/bifrost/v1/steps:execute`, and `/bifrost/v1/bindings:evaluate`) with inline zero-read retry memo snapshots, lease-token-fenced memo writes, pre-authorized non-idempotent external effect permits, and `IWorkflowStateUpcaster` chains.
