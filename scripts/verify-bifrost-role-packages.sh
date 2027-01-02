#!/usr/bin/env bash
set -euo pipefail

if [[ $# -lt 1 || $# -gt 2 || ( $# -eq 2 && $2 != --pilots ) ]]; then
  echo 'Usage: scripts/verify-bifrost-role-packages.sh ARCHIVE_DIRECTORY [--pilots]' >&2
  exit 2
fi

archives=$(realpath -- "$1")
repository=$(git -C "$(dirname "$0")/.." rev-parse --show-toplevel)
pilot_commit=
if [[ ${2:-} == --pilots ]]; then
  : "${BIFROST_PACKAGED_ORDER_EXPORT_CONN:?Set a disposable Order Export database}"
  : "${BIFROST_PACKAGED_PR_ASSURANCE_CONN:?Set a disposable PR Assurance database}"
  : "${BIFROST_ALLOCATION_TEST_CONN:?Set a disposable Quartz scheduler database}"
  pilot_commit=$(git -C "$repository" rev-parse HEAD)
fi
probe=$(mktemp -d)
native_pid=
cleanup() {
  if [[ -n "$native_pid" ]]; then
    kill "$native_pid" 2>/dev/null || true
    wait "$native_pid" 2>/dev/null || true
  fi
  rm -rf -- "$probe"
}
trap cleanup EXIT

if [[ -n $pilot_commit ]]; then
  git -C "$repository" archive "$pilot_commit" samples/OrderExport samples/Bifrost.PrAssurance \
    src/Shared/BifrostTransport/RetryTiming.cs src/Shared/Postgres src/Shared/Buffers \
    src/Bifrost.Durable/Concurrency/PoolReentrancyDetector.cs \
    eng/Bifrost.Analyzers/Markers/ConventionMarkers.cs | tar -x -C "$probe"
fi

dotnet build "$repository/eng/Bifrost.PackageConsumers" -c Release
verifier=(dotnet "$repository/eng/Bifrost.PackageConsumers/bin/Release/net10.0/Bifrost.PackageConsumers.dll")
"${verifier[@]}" prepare "$archives" "$probe" "$repository" "$pilot_commit"

native_packages="${BIFROST_PROBE_PACKAGES_DIR:+$BIFROST_PROBE_PACKAGES_DIR/role-packages-native}"
native_packages="${native_packages:-$probe/native-packages}"
role_packages="${BIFROST_PROBE_PACKAGES_DIR:+$BIFROST_PROBE_PACKAGES_DIR/role-packages}"
role_packages="${role_packages:-$probe/packages}"

if [[ -n ${BIFROST_NATIVE_RID:-} ]]; then
  cp -a "$probe/Bifrost" "$probe/native-project"
  project="$probe/native-project/Consumer.csproj"
  (
    dotnet restore "$project" --configfile "$probe/NuGet.Config" --packages "$native_packages" \
      --runtime "$BIFROST_NATIVE_RID" -p:PublishAot=true
    dotnet publish "$project" -c Release --runtime "$BIFROST_NATIVE_RID" --no-restore \
      -p:PublishAot=true -o "$probe/native"
    "$probe/native/Consumer"
  ) >"$probe/native.log" 2>&1 &
  native_pid=$!
fi

roles=(Bifrost Bifrost.Client Bifrost.Durable Bifrost.Agents Bifrost.Knowledge Bifrost.Mcp Bifrost.Testing Bifrost.AspNetCore Bifrost.Quartz)
roles_slnx="$probe/roles.slnx"
{
  echo '<Solution>'
  for role in "${roles[@]}"; do
    printf '  <Folder Name="/%s/">\n    <Project Path="%s/%s/Consumer.csproj" />\n  </Folder>\n' "$role" "$probe" "$role"
  done
  if [[ -n $pilot_commit ]]; then
    for pilot in OrderExport Bifrost.PrAssurance; do
      projects=("$probe/samples/$pilot/"*.csproj)
      [[ ${#projects[@]} == 1 ]]
      printf '  <Project Path="%s" />\n' "${projects[0]}"
    done
  fi
  echo '</Solution>'
} >"$roles_slnx"

dotnet restore "$roles_slnx" --configfile "$probe/NuGet.Config" --packages "$role_packages"
dotnet build "$roles_slnx" -c Release --no-restore

for role in "${roles[@]}"; do
  minimum=()
  case "$role" in
    Bifrost.Testing) minimum=(--minimum-expected-tests 8) ;;
    Bifrost.AspNetCore) minimum=(--minimum-expected-tests 1) ;;
    Bifrost.Quartz)
      if [[ -n ${BIFROST_ALLOCATION_TEST_CONN:-} ]]; then
        minimum=(--minimum-expected-tests 4)
      else
        minimum=(--minimum-expected-tests 2)
      fi ;;
  esac
  dotnet "$probe/$role/bin/Release/net10.0/Consumer.dll" "${minimum[@]}"
done

"${verifier[@]}" check "$archives" "$probe" "$repository" "$pilot_commit"

status=0
if [[ -n $pilot_commit ]]; then
  # The pilots use separate databases and project directories. Keep both failure statuses.
  BIFROST_SAMPLE_POSTGRES="$BIFROST_PACKAGED_ORDER_EXPORT_CONN" \
    dotnet run --project "$probe/samples/OrderExport/OrderExport.csproj" -c Release --no-build --no-restore -- --verify >"$probe/order-export.log" 2>&1 &
  export_pid=$!
  BIFROST_ALLOCATION_TEST_CONN="$BIFROST_PACKAGED_PR_ASSURANCE_CONN" \
    dotnet run --project "$probe/samples/Bifrost.PrAssurance/Bifrost.PrAssurance.csproj" -c Release --no-build --no-restore -- --verify >"$probe/pr-assurance.log" 2>&1 &
  assurance_pid=$!

  wait "$export_pid" || status=$?
  wait "$assurance_pid" || status=$?
  cat "$probe/order-export.log" "$probe/pr-assurance.log"
fi
if [[ -n "$native_pid" ]]; then
  wait "$native_pid" || status=$?
  native_pid=
  cat "$probe/native.log"
fi
exit "$status"
