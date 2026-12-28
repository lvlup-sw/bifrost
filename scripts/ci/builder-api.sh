#!/usr/bin/env bash
# Gate the published builder API surface and the Unshipped baseline placement,
# which diffs against the last v* tag. A PR that declares a new product tag must
# also roll every baseline, so the tag it creates lists its whole API as shipped.
source "$(dirname "$0")/lib.sh"

full_history
bash scripts/check-public-api-rolled.sh --declared-since "$(base_sha)"
bash scripts/check-builder-api-stability.sh src/Bifrost/Bifrost.csproj \
  src/Bifrost.Ontology/Bifrost.Ontology.csproj \
  src/Bifrost.Durable/Bifrost.Durable.csproj \
  src/Bifrost.Durable.Redis/Bifrost.Durable.Redis.csproj \
  src/Bifrost.Durable.Wolverine/Bifrost.Durable.Wolverine.csproj \
  src/Bifrost.AspNetCore/Bifrost.AspNetCore.csproj \
  src/Bifrost.Client/Bifrost.Client.csproj \
  src/Bifrost.Contracts/Bifrost.Contracts.csproj \
  src/Bifrost.Aspire/Bifrost.Aspire.csproj \
  src/Bifrost.Agents/Bifrost.Agents.csproj \
  src/Bifrost.Agents.AgentFramework/Bifrost.Agents.AgentFramework.csproj \
  src/Bifrost.Agents.AgentFramework.Npgsql/Bifrost.Agents.AgentFramework.Npgsql.csproj \
  src/Bifrost.Quartz/Bifrost.Quartz.csproj \
  src/Bifrost.Schema/Bifrost.Schema.csproj \
  src/Bifrost.Server/Bifrost.Server.csproj \
  src/Bifrost.Server.Sdk/Bifrost.Server.Sdk.csproj \
  src/Bifrost.Testing/Bifrost.Testing.csproj \
  src/Bifrost.Caching.Fusion/Bifrost.Caching.Fusion.csproj
bash scripts/check-unshipped-against-tag.sh
