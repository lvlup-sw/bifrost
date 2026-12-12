#!/usr/bin/env bash
# Build from repository sources, then consume only packages outside its build tree.
set -euo pipefail
repo=$(cd "$(dirname "$0")/.." && pwd)
cd "$repo"
scratch=$(mktemp -d)
trap 'rm -rf -- "$scratch"' EXIT
fixture="$repo/tests/bifrost-imperative-probe"
export DOTNET_PROCESSOR_COUNT=${DOTNET_PROCESSOR_COUNT:-4} UseSharedCompilation=false
feed="$scratch/feed"
mkdir "$feed"
for project in contracts src/Bifrost "$fixture/Packaging" "$fixture/Authoring"; do
    dotnet pack "$project" -c Release -o "$feed" -p:PackImperativeProbe=true \
        -p:MinVerSkip=true -p:Version=0.0.0-probe -p:PackageVersion=0.0.0-probe
done
for package in "$feed"/LevelUp*.nupkg; do
    if unzip -Z1 "$package" | grep -E 'Experimental(Authoring|Generator)|ImperativeProbe'; then
        echo "Experimental assembly leaked into $package" >&2
        exit 1
    fi
done

# Prefer a populated local dependencies feed. Never resolve the probe packages from the network.
export PROBE_DEPENDENCIES=${BIFROST_NUGET_SOURCE:-${NUGET_PACKAGES:-$HOME/.nuget/packages}}
export PROBE_CANDIDATES="$feed"
cat > "$scratch/NuGet.Config" <<'XML'
<configuration>
  <packageSources>
    <clear />
    <add key="probe" value="%PROBE_CANDIDATES%" />
    <add key="dependencies" value="%PROBE_DEPENDENCIES%" />
  </packageSources>
  <packageSourceMapping>
    <packageSource key="probe">
      <package pattern="LevelUp.Bifrost*" />
      <package pattern="Bifrost.Probe.*" />
    </packageSource>
    <packageSource key="dependencies">
      <package pattern="*" />
    </packageSource>
  </packageSourceMapping>
</configuration>
XML
for major in 10 11; do
    sdk=$(dotnet --list-sdks | awk -v major="$major" -F '[. ]' '$1 == major {sdk=$0} END {split(sdk,a," "); print a[1]}')
    [[ -n $sdk ]] || { echo "Missing SDK $major" >&2; exit 1; }
    for enabled in false true; do
        (
            dir="$scratch/$major-$enabled"
            mkdir "$dir"
            cp "$fixture/Consumer/"{Consumer.csproj,Program.cs,GuardProbe.cs} "$dir/"
            cp "$fixture/Authoring/DesignInput.cs" "$dir/DesignInput.txt"
            cd "$dir"
            printf '{"sdk":{"version":"%s","rollForward":"disable"}}\n' "$sdk" > global.json
            printf 'SDK %s, generator %s\n' "$(dotnet --version)" "$enabled"
            props=(-p:ProbeSdk="$major" -p:WithGenerator="$enabled")
            if [[ $enabled == false ]]; then
                props+=(-p:RunAnalyzers=false)
            fi
            dotnet restore --packages "$dir/packages" --configfile "$scratch/NuGet.Config" "${props[@]}"
            for package in packages/{levelup.bifrost*,bifrost.probe.*}/*/*.nupkg; do
                candidate=$(find "$feed" -iname "${package##*/}" -print -quit)
                cmp -- "$candidate" "$package"
            done
            dotnet build --no-restore -c Release "${props[@]}"
            dotnet "bin/Release/net$major.0/Consumer.dll"
            wc -c "bin/Release/net$major.0/"{ExperimentalAuthoring,Consumer}.dll
        )
    done
done
