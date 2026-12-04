# Retrieval test fixtures

## Qdrant DBSF oracle

The .NET oracle uses a separate translation of the pinned Qdrant normalization function. It has no product assembly references. Its input includes the original scores and the independently observed Qdrant result for each list member. Regeneration recomputes every score, checks each captured value, combines the weighted lists, and applies the ordinal document ID tie-break. A singleton or a zero-variance list contributes 0.5 per document. [Upstream reference at v1.12.1](https://github.com/qdrant/qdrant-client/blob/v1.12.1/qdrant_client/hybrid/fusion.py) · [Captured inputs and upstream scores](../../../../eng/Bifrost.DbsfOracle/observations.json)

Run from the repository root.

```sh
dotnet run -c Release --project eng/Bifrost.DbsfOracle
dotnet run -c Release --project eng/Bifrost.DbsfOracle -- --check
```

The check compares every byte of the committed fixture with the regenerated output. The fixture retains the original generator identifier and Qdrant version to preserve its historical identity. The product test compares its own fused scores to this fixture within `1e-9`.

To evaluate new inputs, copy the observations document, add the new query's lists, weights and top-k limit, and omit `normalized` on new list members. The independent reference computes those values. A pinned upstream observation may be supplied for each list member to check that specific numeric result. Use the same input for both commands to generate and check a separate fixture.

```sh
dotnet run -c Release --project eng/Bifrost.DbsfOracle -- --input cases.json --output expected.json
dotnet run -c Release --project eng/Bifrost.DbsfOracle -- --input cases.json --output expected.json --check
```
