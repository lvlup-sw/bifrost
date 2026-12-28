#!/usr/bin/env bash
set -euo pipefail
control=59a77dda88ace8598725d3982db8a4a3fe16f641
out=$(realpath -m "${1:?Pass a new control directory}")
mkdir "$out"
git archive "$control" | tar -x -C "$out"
project=tests/Bifrost.Durable.Tests
cp "$project/WorkflowCoordinatorTests.BenchmarkArm.cs" "$out/$project/"
cp tests/Shared/{AsyncResourceStack,AsyncResourceStack.WebApp,DeterministicLatch}.cs "$out/$project/"
dotnet msbuild eng/packaging/StagePostgresConsumer.targets -nologo -p:ConsumerDirectory="$out/$project"
# Keep the staged retry helper distinct from the control's own friend-visible RetryTiming.
sed -i 's/Bifrost\.Transport;/Bifrost.BenchmarkTransport;/' "$out/$project"/{RetryTiming,PostgresTransientRetry}.cs
sed -i 's/private static async Task<OperationsStore> PopulateAsync/internal static async Task<OperationsStore> PopulateAsync/' "$out/$project/OperationsPerformanceTests.cs"
(cd "$out" && dotnet build "$project" -m:1 -c Release -p:MinVerSkip=true -v:q)
echo "$control" > "$out/revision.txt"
sha256sum "$project/WorkflowCoordinatorTests.BenchmarkArm.cs" |cut -d' ' -f1 > "$out/arm.txt"
