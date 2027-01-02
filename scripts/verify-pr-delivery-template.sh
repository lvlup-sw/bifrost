#!/usr/bin/env bash
# -----------------------------------------------------------------------
# verify-pr-delivery-template.sh
#
# Proves that the bifrost-pr-delivery template works from packages. It installs
# LevelUp.Bifrost.Templates from the feed into a private template hive, creates
# a solution with `dotnet new bifrost-pr-delivery`, restores it from the feed
# with an empty global-packages folder, builds it with warnings as errors and
# runs its tests. When Docker is available it first builds the worker image from
# the clean solution, with the feed copied into the build context.
#
# The feed holds the packed product packages, for example from
#   dotnet pack eng/release/pack.slnf -c Release -p:MinVerVersionOverride=<version> -o ./packages
# LevelUp.Bifrost.Contracts restores from the feed or from nuget.org.
#
# Usage:
#   scripts/verify-pr-delivery-template.sh <feed-dir>
# -----------------------------------------------------------------------
set -euo pipefail

if [[ $# -ne 1 ]]; then
  echo 'Usage: scripts/verify-pr-delivery-template.sh <feed-dir>' >&2
  exit 2
fi
if [[ ! -d "$1" ]]; then
  echo "ERROR: package feed not found at $1" >&2
  exit 1
fi

FEED_DIR_ABS="$(cd "$1" && pwd)"
shopt -s nullglob
templates=("$FEED_DIR_ABS"/LevelUp.Bifrost.Templates.*.nupkg)
shopt -u nullglob
if [[ ${#templates[@]} -ne 1 ]]; then
  echo "ERROR: expected exactly one LevelUp.Bifrost.Templates nupkg in $FEED_DIR_ABS; found ${#templates[@]}" >&2
  exit 1
fi
TEMPLATE_PACKAGE="${templates[0]}"
VERSION="$(basename "$TEMPLATE_PACKAGE" .nupkg)"
VERSION="${VERSION#LevelUp.Bifrost.Templates.}"
for id in LevelUp.Bifrost LevelUp.Bifrost.Durable LevelUp.Bifrost.Durable.Wolverine LevelUp.Bifrost.Aspire LevelUp.Bifrost.WorkerRunner.Hosting \
  LevelUp.Bifrost.WorkerRunner.Docker LevelUp.Bifrost.WorkerRunner.Testing; do
  if [[ ! -f "$FEED_DIR_ABS/$id.$VERSION.nupkg" ]]; then
    echo "ERROR: the feed lacks $id $VERSION, which the template references." >&2
    exit 1
  fi
done

WORK_DIR="$(mktemp -d -t bifrost-pr-delivery.XXXXXX)"
cleanup() {
  # WORK_DIR is an exact path returned by mktemp, never a caller input.
  if [[ -n "${WORK_DIR:-}" && -d "$WORK_DIR" ]]; then
    rm -rf -- "$WORK_DIR"
  fi
}
trap cleanup EXIT HUP INT TERM

export DOTNET_CLI_TELEMETRY_OPTOUT=1 DOTNET_NOLOGO=1
export NUGET_PACKAGES="$WORK_DIR/global-packages"
HIVE="$WORK_DIR/hive"
SOLUTION="$WORK_DIR/Acme.Delivery"
mkdir -p "$NUGET_PACKAGES" "$HIVE"

write_nuget_config() {
  cat > "$1" <<EOF
<?xml version="1.0" encoding="utf-8"?>
<configuration>
  <packageSources>
    <clear />
    <add key="bifrost-local" value="$2" />
    <add key="nuget.org" value="https://api.nuget.org/v3/index.json" protocolVersion="3" />
  </packageSources>
  <packageSourceMapping>
    <packageSource key="bifrost-local">
      <package pattern="LevelUp.Bifrost*" />
      <package pattern="LevelUp.Bifrost.Contracts" />
    </packageSource>
    <packageSource key="nuget.org">
      <package pattern="LevelUp.Bifrost.Contracts" />
      <package pattern="*" />
    </packageSource>
  </packageSourceMapping>
</configuration>
EOF
}

echo "--- Install LevelUp.Bifrost.Templates $VERSION"
dotnet new install "$TEMPLATE_PACKAGE" --debug:custom-hive "$HIVE"

echo "--- Create Acme.Delivery from bifrost-pr-delivery"
dotnet new bifrost-pr-delivery --debug:custom-hive "$HIVE" -n Acme.Delivery -o "$SOLUTION"
mkdir "$SOLUTION/.feed"
cp "$FEED_DIR_ABS"/LevelUp.Bifrost*.nupkg "$SOLUTION/.feed/"
write_nuget_config "$SOLUTION/NuGet.Config" .feed
if ! grep -q "Version=\"$VERSION\"" "$SOLUTION/Directory.Packages.props"; then
  echo "ERROR: the created solution does not pin LevelUp.Bifrost packages to $VERSION." >&2
  exit 1
fi
if grep -rq 'PrDelivery' "$SOLUTION" --include='*.cs' --include='*.csproj' --include='*.slnx'; then
  echo "ERROR: the created solution still names PrDelivery." >&2
  exit 1
fi

# --load puts the image in the daemon when the CI agent builds with a remote buildx driver.
if docker info >/dev/null 2>&1; then
  echo "--- Worker image"
  docker build -q --load -f "$SOLUTION/Acme.Delivery.Worker/Dockerfile" -t acme-delivery-worker:verify "$SOLUTION"
  docker image rm acme-delivery-worker:verify >/dev/null
else
  echo "--- Worker image: skipped, Docker is not available"
fi

echo "--- Build"
dotnet build "$SOLUTION/Acme.Delivery.slnx" -c Release -warnaserror

echo "--- Test"
dotnet run --project "$SOLUTION/Acme.Delivery.Tests" -c Release --no-build

echo "OK: bifrost-pr-delivery $VERSION creates, builds and passes its tests from packages."
