#!/usr/bin/env bash
set -euo pipefail

repo=$(cd "$(dirname "$0")/.." && pwd)
export BIFROST_PRIMITIVE_FEED
BIFROST_PRIMITIVE_FEED=$(realpath -- "${1:?Pass the candidate archive directory}")
export BIFROST_PRIMITIVE_DEPENDENCIES=${BIFROST_NUGET_SOURCE:-https://api.nuget.org/v3/index.json}
shopt -s nullglob
product=("$BIFROST_PRIMITIVE_FEED"/LevelUp.Bifrost.[0-9]*.nupkg)
if ((${#product[@]} != 1)); then
    echo 'Expected one root package.' >&2
    exit 1
fi

name=${product[0]##*/}
version=${name#LevelUp.Bifrost.}
version=${version%.nupkg}
hosting=$(sed -n 's/.*Include="Microsoft.Extensions.Hosting" Version="\([^"]*\)".*/\1/p' "$repo/Directory.Packages.props")
probe=$(mktemp -d)
host_pid=
cleanup() {
    if [[ -n "$host_pid" ]]; then
        kill -TERM "$host_pid" 2>/dev/null || true
        wait "$host_pid" 2>/dev/null || true
    fi
    rm -rf -- "$probe"
}
trap cleanup EXIT

fixture="$repo/tests/bifrost-one-job-smoke"
props=(-p:BifrostPackageVersion="$version" -p:HostingPackageVersion="$hosting")
build_consumer() {
    local directory=$1
    local project=$2
    local subdir_name
    local packages_dir
    subdir_name=$(basename "$directory")
    packages_dir="${BIFROST_PROBE_PACKAGES_DIR:+$BIFROST_PROBE_PACKAGES_DIR/one-job-$subdir_name}"
    packages_dir="${packages_dir:-$directory/packages}"
    mkdir -p "$packages_dir"
    cp "$repo/tests/bifrost-primitive-roles/NuGet.Config" "$directory"
    (
        cd "$directory"
        dotnet restore "$project.csproj" --configfile NuGet.Config --packages "$packages_dir" "${props[@]}"
        for package in "$packages_dir"/levelup.*/*/*.nupkg; do
            archive=$(find "$BIFROST_PRIMITIVE_FEED" -maxdepth 1 -iname "${package##*/}" -print -quit)
            cmp -- "$archive" "$package"
        done
        dotnet build "$project.csproj" -p:EmitCompilerGeneratedFiles=true --no-restore -m:1 -c Release "${props[@]}"
    )
}

mkdir "$probe"/{root,host,client,shared,routes}
routes="$repo/tests/Bifrost.Generators.Tests/Services/RouteFixtures"
cp "$routes/AssuranceRoutes.cs.txt" "$probe/routes/Assurance.cs"
cp "$routes/AssuranceBindings.cs.txt" "$probe/routes/Bindings.cs"
cp "$fixture/Routes/Program.cs" "$probe/routes/"
cp "$fixture/Consumer.csproj.in" "$probe/routes/Consumer.csproj"
(
    props+=(-p:BifrostServiceRole=Coordinator)
    build_consumer "$probe/routes" Consumer
)
dotnet "$probe/routes/bin/Release/net10.0/Consumer.dll" "$repo/samples/Bifrost.PrAssurance/assurance-v1.bifrost.json"

cp "$fixture"/{Program,Echo,EchoRequest}.cs "$probe/root"
cp "$fixture/Consumer.csproj.in" "$probe/root/Consumer.csproj"
build_consumer "$probe/root" Consumer
dotnet "$probe/root/bin/Release/net10.0/Consumer.dll"

cp "$fixture"/{Echo,EchoRequest}.cs "$fixture/HttpHost/Program.cs" "$probe/host"
cp "$fixture/HttpHost/Host.csproj.in" "$probe/host/Host.csproj"
build_consumer "$probe/host" Host
contracts=("$probe"/root/obj/Release/net10.0/generated/*/*/BifrostProducerContract_*.g.cs)
[[ ${#contracts[@]} == 1 ]]
cp "${contracts[0]}" "$fixture/EchoRequest.cs" "$probe/shared"
contract_archives=("$BIFROST_PRIMITIVE_FEED"/LevelUp.Bifrost.Contracts.[0-9]*.nupkg)
[[ ${#contract_archives[@]} == 1 ]]
contract_version=${contract_archives[0]##*/LevelUp.Bifrost.Contracts.}
sed "s/@CONTRACT_VERSION@/${contract_version%.nupkg}/" "$fixture/Shared.csproj.in" > "$probe/shared/Shared.csproj"
cp "$fixture/HttpClient/Program.cs" "$probe/client"
cp "$fixture/HttpClient/Client.csproj.in" "$probe/client/Client.csproj"
build_consumer "$probe/client" Client
client_packages="${BIFROST_PROBE_PACKAGES_DIR:+$BIFROST_PROBE_PACKAGES_DIR/one-job-client}"
client_packages="${client_packages:-$probe/client/packages}"
client_roles=("$client_packages"/levelup.*)
if (( ${#client_roles[@]} != 2 )) || [[ ! -d "$client_packages/levelup.bifrost.client" || ! -d "$client_packages/levelup.bifrost.contracts" ]]; then
    echo "The HTTP-only client restored unexpected product roles." >&2
    exit 1
fi
dotnet "$probe/host/bin/Release/net10.0/Host.dll" "$probe/address" &
host_pid=$!
for attempt in {1..200}; do
    if [[ -s "$probe/address" ]]; then break; fi
    kill -0 "$host_pid" || exit 1
    sleep 0.1
done
if [[ ! -s "$probe/address" ]]; then
    echo "The installed HTTP host did not bind a loopback listener." >&2
    exit 1
fi
dotnet "$probe/client/bin/Release/net10.0/Client.dll" "$(<"$probe/address")"
kill -TERM "$host_pid"
wait "$host_pid"
host_pid=
