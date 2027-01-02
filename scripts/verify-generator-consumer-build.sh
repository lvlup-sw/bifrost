#!/usr/bin/env bash
# -----------------------------------------------------------------------
# verify-generator-consumer-build.sh
#
# Packed-artifact regression net for canonical [Service] + Workflow<TState>
# declarations, ontology action-calculus binding proofs, compensation proofs,
# NotConfigurable suppression gates, cross-assembly proof catalog export, and
# analyzer asset closure.
#
# Usage:
#   scripts/verify-generator-consumer-build.sh <path-to-packages-dir>
#
# Exit codes:
#   0  consumer build succeeded
#   1  invalid arguments / setup error
#   2  consumer build FAILED (regression detected)
#   3  consumer verification INDETERMINATE (restore/infrastructure failure)
# -----------------------------------------------------------------------
set -euo pipefail

if [[ $# -ne 1 ]]; then
  echo "usage: $0 <packages-dir>" >&2
  exit 1
fi

PACKAGES_DIR="$(realpath "$1")"
SCRIPT_DIR="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"

if [[ ! -d "$PACKAGES_DIR" ]]; then
  echo "packages dir does not exist: $PACKAGES_DIR" >&2
  exit 1
fi

package_metadata_value() {
  local package_path="$1"
  local element_name="$2"

  unzip -p "$package_path" '*.nuspec' \
    | tr -d '\r' \
    | sed -n "s:.*<$element_name>\([^<]*\)</$element_name>.*:\1:p" \
    | head -1
}

find_exact_package() {
  local expected_id="$1"
  local candidates=()
  local package_path
  local package_id

  while IFS= read -r package_path; do
    [[ "$package_path" == *.snupkg ]] && continue
    package_id="$(package_metadata_value "$package_path" id)"
    if [[ "$package_id" == "$expected_id" ]]; then
      candidates+=("$package_path")
    fi
  done < <(find "$PACKAGES_DIR" -maxdepth 1 -type f -name '*.nupkg' -print | sort)

  if [[ ${#candidates[@]} -ne 1 ]]; then
    echo "expected exactly one $expected_id nupkg in $PACKAGES_DIR; found ${#candidates[@]}" >&2
    return 1
  fi

  printf '%s\n' "${candidates[0]}"
}

CONTRACTS_NUPKG="$(find_exact_package 'LevelUp.Bifrost.Contracts')"
CORE_NUPKG="$(find_exact_package 'LevelUp.Bifrost')"
AGENTS_NUPKG="$(find_exact_package 'LevelUp.Bifrost.Agents')"
ONTOLOGY_NUPKG="$(find_exact_package 'LevelUp.Bifrost.Knowledge')"

VERSION="$(package_metadata_value "$CORE_NUPKG" version)"
for package_path in "$AGENTS_NUPKG" "$ONTOLOGY_NUPKG"; do
  package_version="$(package_metadata_value "$package_path" version)"
  if [[ "$package_version" != "$VERSION" ]]; then
    echo "packed Bifrost versions disagree: expected $VERSION, found $package_version in $package_path" >&2
    exit 1
  fi
done

if [[ -z "$VERSION" ]]; then
  echo "could not read packed Bifrost version from $CORE_NUPKG" >&2
  exit 1
fi
CONTRACTS_VERSION="$(package_metadata_value "$CONTRACTS_NUPKG" version)"
if [[ -z "$CONTRACTS_VERSION" ]]; then
  echo "could not read packed Contracts version" >&2
  exit 1
fi

echo "Consumer probe: Bifrost $VERSION from $PACKAGES_DIR"
echo "Packed artifact SHA-256:"
sha256sum "$CORE_NUPKG" "$AGENTS_NUPKG" "$CONTRACTS_NUPKG" "$ONTOLOGY_NUPKG"

PROBE_DIR="$(mktemp -d)"
trap 'rm -rf "$PROBE_DIR"' EXIT

cat > "$PROBE_DIR/NuGet.Config" <<EOF
<?xml version="1.0" encoding="utf-8"?>
<configuration>
  <packageSources>
    <clear />
    <add key="bifrost-local" value="$PACKAGES_DIR" />
    <add key="nuget.org" value="${BIFROST_EXTERNAL_PACKAGE_SOURCE:-https://api.nuget.org/v3/index.json}" />
  </packageSources>
  <packageSourceMapping>
    <packageSource key="bifrost-local">
      <package pattern="LevelUp.Bifrost*" />
      <package pattern="LevelUp.Bifrost.Contracts" />
    </packageSource>
    <packageSource key="nuget.org">
      <package pattern="*" />
    </packageSource>
  </packageSourceMapping>
</configuration>
EOF

cat > "$PROBE_DIR/ConsumerProbe.csproj" <<EOF
<Project Sdk="Microsoft.NET.Sdk">
  <PropertyGroup>
    <TargetFramework>net10.0</TargetFramework>
    <BifrostAnalyzeOntology>true</BifrostAnalyzeOntology>
    <ImplicitUsings>enable</ImplicitUsings>
    <Nullable>enable</Nullable>
    <WarningsAsErrors>nullable</WarningsAsErrors>
    <NoWarn>\$(ProbeNoWarn)</NoWarn>
  </PropertyGroup>
  <ItemGroup>
    <PackageReference Include="LevelUp.Bifrost" Version="$VERSION" />
    <PackageReference Include="LevelUp.Bifrost.Agents" Version="$VERSION" />
    <PackageReference Include="LevelUp.Bifrost.Knowledge" Version="$VERSION" />
  </ItemGroup>
</Project>
EOF

cat > "$PROBE_DIR/Probe.cs" <<'EOF'
using System;
using System.Collections.Immutable;
using Bifrost.Definitions;
using Bifrost.Ontology;
using Bifrost.Ontology.Builder;
using Bifrost.Ontology.Descriptors;
using Bifrost.Services;
using Bifrost.Services.Routes;

namespace ConsumerProbe;

public sealed class Order
{
    public string Id { get; set; } = "";
    public int Stage { get; set; }
}

public sealed class OrdersOntology : DomainOntology
{
    public override string DomainName => "orders";

    protected override void Define(IOntologyBuilder builder)
    {
        builder.Object<Order>(obj =>
        {
            obj.Key(order => order.Id);
            obj.Property(order => order.Stage);

            obj.Action("fulfill")
                .Requires(order => order.Stage == 0)
                .Ensures(order => order.Stage == 2)
                .Modifies(order => order.Stage)
#if UNRESOLVED_BINDING
                .BoundToWorkflow(new WorkflowBindingReference("consumer-probe-elsewhere"));
#else
                .BoundToWorkflow(new WorkflowBindingReference("consumer-probe"));
#endif

            obj.Action("receive")
                .Requires(order => order.Stage == 0)
                .Ensures(order => order.Stage == 1)
                .Modifies(order => order.Stage);

            obj.Action("undo-receive")
                .Requires(order => order.Stage == 1)
                .Ensures(order => order.Stage == 0)
                .Modifies(order => order.Stage);

#if ILLEGAL_CONTRACT
            obj.Action("complete")
                .Requires(order => order.Stage == 2)
#else
            obj.Action("complete")
                .Requires(order => order.Stage == 1)
#endif
                .Ensures(order => order.Stage == 2)
                .Modifies(order => order.Stage);

#if FORK_FRAME_PROBE || CONFLICTING_FORK
            obj.Action("audit").Touches(ActionResource.External("audit"));
#endif

            obj.Action("undo-complete")
                .Requires(order => order.Stage == 2)
#if ILLEGAL_CONTRACT
                .Ensures(order => order.Stage == 2)
#else
                .Ensures(order => order.Stage == 1)
#endif
                .Modifies(order => order.Stage);
        });
    }
}

public sealed record FlowState(Guid WorkflowId);

[Service("consumer-probe-service")]
[IncludesWorkflow<ConsumerProbeWorkflow>]
#if FORK_FRAME_PROBE || CONFLICTING_FORK
[IncludesWorkflow<ConsumerForkWorkflow>]
#endif
public static partial class ConsumerProbeCatalog
{
    public static Pool Main { get; } = new("main");
}

[Workflow("consumer-probe", 1, "probe.flow.v1")]
public sealed class ConsumerProbeWorkflow : Workflow<FlowState>
{
    public override WorkflowPlan<FlowState> Flow =>
    [
        Step(
            "ReceiveStep",
            ProbeBindings.Identity,
            policy: new VisitPolicy<FlowState>(
                Action: new WorkflowActionReference("orders", "Order", "receive"),
#if INVALID_COMPENSATION
                Compensation: Compensate(
                    "undo-receive",
                    ProbeBindings.Undo,
                    inverseAction: new WorkflowActionReference("orders", "Order", "undo-complete")))),
#else
                Compensation: Compensate(
                    "undo-receive",
                    ProbeBindings.Undo,
                    inverseAction: new WorkflowActionReference("orders", "Order", "undo-receive")))),
#endif
        Step(
            "CompleteStep",
            ProbeBindings.Identity,
            policy: new VisitPolicy<FlowState>(
                Action: new WorkflowActionReference("orders", "Order", "complete")
#if !MISSING_INVERSE
                ,
                Compensation: Compensate(
                    "undo-complete",
                    ProbeBindings.Undo,
                    inverseAction: new WorkflowActionReference("orders", "Order", "undo-complete"))
#endif
                )),
        Finish("done"),
    ];
}

internal static class ProbeBindings
{
    [Binding("probe.identity")]
    public static FlowState Identity(FlowState state) => state;

    [Binding("probe.undo")]
    public static FlowState Undo(FlowState state, CompensationContext _) => state;

    [Binding("probe.merge")]
    public static FlowState Merge(FlowState seed, ImmutableArray<JoinedWorkflowArm<FlowState>> _) => seed;
}

#if FORK_FRAME_PROBE || CONFLICTING_FORK
[Workflow("consumer-fork", 1, "probe.flow.v1")]
public sealed class ConsumerForkWorkflow : Workflow<FlowState>
{
    public override WorkflowPlan<FlowState> Flow =>
    [
        Step("ForkEntryStep", ProbeBindings.Identity),
        Parallel(
            "SplitFork",
            "JoinFork",
            [
                Arm("left", [
                    Step(
                        "ForkLeftStep",
                        ProbeBindings.Identity,
                        policy: new VisitPolicy<FlowState>(Action: new WorkflowActionReference("orders", "Order", "receive"))),
                ]),
                Arm("right", [
                    Step(
                        "ForkRightStep",
                        ProbeBindings.Identity,
#if CONFLICTING_FORK
                        policy: new VisitPolicy<FlowState>(Action: new WorkflowActionReference("orders", "Order", "complete"))),
#else
                        policy: new VisitPolicy<FlowState>(Action: new WorkflowActionReference("orders", "Order", "audit"))),
#endif
                ]),
            ],
            ProbeBindings.Merge),
        Step("ForkDoneStep", ProbeBindings.Identity),
        Finish("fork-done"),
    ];
}
#endif

#if INVALID_AUTHORED_INVERSE
public sealed class InvalidAuthoredInverseOntology : DomainOntology
{
    public override string DomainName => "aont216-probe";

    protected override void Define(IOntologyBuilder builder)
    {
        builder.Object<Order>(obj =>
        {
            obj.Key(order => order.Id);
            obj.Property(order => order.Stage);

            obj.Action("publish")
                .Requires(order => order.Stage == 0)
                .Ensures(order => order.Stage == 1)
                .Modifies(order => order.Stage)
                .CompensatedBy("unpublish");

            obj.Action("unpublish")
                .Requires(order => order.Stage == 2)
                .Ensures(order => order.Stage == 0)
                .Modifies(order => order.Stage);
        });
    }
}
#endif
EOF

PROBE_GLOBAL_PACKAGES="${BIFROST_PROBE_PACKAGES_DIR:+$BIFROST_PROBE_PACKAGES_DIR/generator-consumer}"
PROBE_GLOBAL_PACKAGES="${PROBE_GLOBAL_PACKAGES:-$PROBE_DIR/.nuget-packages}"
mkdir -p "$PROBE_GLOBAL_PACKAGES"

if ! dotnet restore "$PROBE_DIR/ConsumerProbe.csproj" \
       --nologo \
       -v:m \
       --no-cache \
       /p:RestorePackagesPath="$PROBE_GLOBAL_PACKAGES" \
       /p:NuGetPackageRoot="$PROBE_GLOBAL_PACKAGES"; then
  echo "INDETERMINATE: packed consumer dependencies could not be restored; no product verdict was reached." >&2
  exit 3
fi

if ! dotnet build "$PROBE_DIR/ConsumerProbe.csproj" \
       --nologo \
       -v:m \
       -warnaserror \
       --no-restore \
       /p:ProbeNoWarn=AONT004 \
       /p:RestorePackagesPath="$PROBE_GLOBAL_PACKAGES" \
       /p:NuGetPackageRoot="$PROBE_GLOBAL_PACKAGES"; then
  echo "FAIL: legal packed consumer build failed or emitted a warning." >&2
  exit 2
fi

verify_restored_artifact() {
  local package_id="$1"
  local package_version="$2"
  local source_package="$3"
  local lowercase_id
  local restored_package
  local metadata_file

  lowercase_id="$(printf '%s' "$package_id" | tr '[:upper:]' '[:lower:]')"
  restored_package="$PROBE_GLOBAL_PACKAGES/$lowercase_id/$package_version/$lowercase_id.$package_version.nupkg"
  metadata_file="$PROBE_GLOBAL_PACKAGES/$lowercase_id/$package_version/.nupkg.metadata"

  if [[ ! -f "$restored_package" ]] || ! cmp -s "$source_package" "$restored_package"; then
    echo "FAIL: restored $package_id bytes do not match $source_package." >&2
    exit 2
  fi

  if [[ ! -f "$metadata_file" ]] || ! grep -Fq "$PACKAGES_DIR" "$metadata_file"; then
    echo "FAIL: restored $package_id does not record the requested local feed as its source." >&2
    exit 2
  fi
}

verify_restored_artifact 'LevelUp.Bifrost.Contracts' "$(package_metadata_value "$CONTRACTS_NUPKG" version)" "$CONTRACTS_NUPKG"
verify_restored_artifact 'LevelUp.Bifrost' "$VERSION" "$CORE_NUPKG"
verify_restored_artifact 'LevelUp.Bifrost.Agents' "$VERSION" "$AGENTS_NUPKG"
verify_restored_artifact 'LevelUp.Bifrost.Knowledge' "$VERSION" "$ONTOLOGY_NUPKG"

echo "OK: legal packed binding and typed compensation compiled warning-free."

PROBE_EDITORCONFIG="$PROBE_DIR/.editorconfig"

write_severity_none_editorconfig() {
  cat > "$PROBE_EDITORCONFIG" <<EDITORCONFIG_EOF
root = true

[*.cs]
dotnet_diagnostic.$1.severity = none
EDITORCONFIG_EOF
}

run_probe_arm() {
  local log="$1" symbol="$2"
  shift 2

  set +e
  dotnet build "$PROBE_DIR/ConsumerProbe.csproj" \
    --nologo \
    -v:m \
    --no-restore \
    --no-incremental \
    "$@" \
    "/p:DefineConstants=$symbol" \
    /p:RestorePackagesPath="$PROBE_GLOBAL_PACKAGES" \
    /p:NuGetPackageRoot="$PROBE_GLOBAL_PACKAGES" >"$log" 2>&1
  probe_arm_status=$?
  set -e
}

probe_arm_error_codes() {
  sed -nE 's/.*[[:space:]]error[[:space:]]([[:alpha:]]+[[:digit:]]+):.*/\1/p' "$1" | sort -u
}

require_sole_error() {
  local log="$1" expected="$2" needle="$3" label="$4"
  local codes

  if [[ "$probe_arm_status" -eq 0 ]]; then
    echo "FAIL: $label compiled; $expected was silenced." >&2
    cat "$log" >&2
    exit 2
  fi

  mapfile -t codes < <(probe_arm_error_codes "$log")
  if [[ ${#codes[@]} -ne 1 || "${codes[0]}" != "$expected" ]]; then
    echo "FAIL: $label did not fail exclusively with $expected (saw: ${codes[*]:-none})." >&2
    cat "$log" >&2
    exit 2
  fi

  if ! grep -Fq "$needle" "$log"; then
    echo "FAIL: $label produced $expected but not for the deliberate defect." >&2
    cat "$log" >&2
    exit 2
  fi
}

# Arm 2: INVALID_AUTHORED_INVERSE -> AONT216
run_probe_arm "$PROBE_DIR/invalid-authored-inverse-build.log" INVALID_AUTHORED_INVERSE /p:ProbeNoWarn=AONT004
require_sole_error \
  "$PROBE_DIR/invalid-authored-inverse-build.log" \
  AONT216 \
  "Action 'publish' names compensation 'unpublish'" \
  "contradictory ontology-authored inverse"
echo "OK: contradictory ontology-authored inverse failed closed with AONT216."

# Arm 3: ILLEGAL_CONTRACT -> AGWF041
run_probe_arm "$PROBE_DIR/illegal-build.log" ILLEGAL_CONTRACT /p:ProbeNoWarn=AONT004
require_sole_error \
  "$PROBE_DIR/illegal-build.log" \
  AGWF041 \
  "internal seam 'ReceiveStep' -> 'CompleteStep' is not composable" \
  "illegal packed consumer seam"
echo "OK: illegal packed binding failed closed with AGWF041."

# Arm 4: INVALID_COMPENSATION -> AGWF044
run_probe_arm "$PROBE_DIR/invalid-compensation-build.log" INVALID_COMPENSATION /p:ProbeNoWarn=AONT004
require_sole_error \
  "$PROBE_DIR/invalid-compensation-build.log" \
  AGWF044 \
  "declares inverse action 'orders/Order/undo-complete' for forward action 'orders/Order/receive'" \
  "contradictory packed consumer inverse"
echo "OK: contradictory packed consumer inverse failed closed with AGWF044."

# Arm 5: MISSING_INVERSE -> AGWF045
run_probe_arm "$PROBE_DIR/missing-inverse-build.log" MISSING_INVERSE /p:ProbeNoWarn=AONT004
require_sole_error \
  "$PROBE_DIR/missing-inverse-build.log" \
  AGWF045 \
  "step 'CompleteStep' is not compensable (no compensation step or inverse action is declared)" \
  "non-derivable packed consumer rollback scope"
echo "OK: non-derivable packed consumer rollback scope failed closed with AGWF045."

# Arm 6: Suppression matrix (AONT216, AGWF044, AGWF045 under <NoWarn> and .editorconfig)
run_probe_arm "$PROBE_DIR/nowarn-AONT216.log" INVALID_AUTHORED_INVERSE /p:ProbeNoWarn=AONT216
require_sole_error \
  "$PROBE_DIR/nowarn-AONT216.log" \
  AONT216 \
  "Action 'publish' names compensation 'unpublish'" \
  "the contradictory ontology-authored inverse under <NoWarn>AONT216"
if ! grep -Fq 'warning AONT004' "$PROBE_DIR/nowarn-AONT216.log"; then
  echo "FAIL: NoWarn control is inert; redirecting NoWarn away from AONT004 did not surface it." >&2
  cat "$PROBE_DIR/nowarn-AONT216.log" >&2
  exit 2
fi
echo "OK: AONT216 survived <NoWarn>AONT216 (control AONT004 reappeared)."

cat > "$PROBE_EDITORCONFIG" <<'EDITORCONFIG_EOF'
root = true

[*.cs]
dotnet_diagnostic.AONT216.severity = none
dotnet_diagnostic.AONT004.severity = none
EDITORCONFIG_EOF
run_probe_arm "$PROBE_DIR/editorconfig-AONT216.log" INVALID_AUTHORED_INVERSE /p:ProbeNoWarn=
rm -f "$PROBE_EDITORCONFIG"
require_sole_error \
  "$PROBE_DIR/editorconfig-AONT216.log" \
  AONT216 \
  "Action 'publish' names compensation 'unpublish'" \
  "the contradictory ontology-authored inverse under .editorconfig severity=none"
if grep -Fq 'warning AONT004' "$PROBE_DIR/editorconfig-AONT216.log"; then
  echo "FAIL: .editorconfig control is inert; AONT004 survived severity=none with an empty NoWarn." >&2
  cat "$PROBE_DIR/editorconfig-AONT216.log" >&2
  exit 2
fi
echo "OK: AONT216 survived .editorconfig severity=none (control AONT004 was removed)."

GENERATOR_SUPPRESSION_CASES=(
  "INVALID_COMPENSATION:AGWF044:declares inverse action 'orders/Order/undo-complete' for forward action 'orders/Order/receive'"
  "MISSING_INVERSE:AGWF045:step 'CompleteStep' is not compensable (no compensation step or inverse action is declared)"
)

for suppression_case in "${GENERATOR_SUPPRESSION_CASES[@]}"; do
  suppression_symbol="${suppression_case%%:*}"
  suppression_rest="${suppression_case#*:}"
  suppression_id="${suppression_rest%%:*}"
  suppression_needle="${suppression_rest#*:}"

  run_probe_arm "$PROBE_DIR/nowarn-$suppression_id.log" "$suppression_symbol" \
    "/p:ProbeNoWarn=AONT004%3B$suppression_id"
  require_sole_error \
    "$PROBE_DIR/nowarn-$suppression_id.log" \
    "$suppression_id" \
    "$suppression_needle" \
    "the $suppression_symbol probe under <NoWarn>$suppression_id"
  echo "OK: $suppression_id survived <NoWarn>$suppression_id."

  write_severity_none_editorconfig "$suppression_id"
  run_probe_arm "$PROBE_DIR/editorconfig-$suppression_id.log" "$suppression_symbol" \
    /p:ProbeNoWarn=AONT004
  rm -f "$PROBE_EDITORCONFIG"
  require_sole_error \
    "$PROBE_DIR/editorconfig-$suppression_id.log" \
    "$suppression_id" \
    "$suppression_needle" \
    "the $suppression_symbol probe under .editorconfig severity=none"
  echo "OK: $suppression_id survived .editorconfig severity=none."
done

if [[ -e "$PROBE_EDITORCONFIG" ]]; then
  echo "FAIL: the suppression matrix left an .editorconfig behind in the probe directory." >&2
  exit 2
fi

echo "OK: AONT216, AGWF044 and AGWF045 all survived <NoWarn> and .editorconfig severity=none."

# Arm 7: Fork frames
DISJOINT_FORK_LOG="$PROBE_DIR/disjoint-fork.log"
run_probe_arm "$DISJOINT_FORK_LOG" FORK_FRAME_PROBE /p:ProbeNoWarn=AONT004 -warnaserror
if [[ "$probe_arm_status" -ne 0 ]]; then
  echo "FAIL: the packed consumer's disjoint fork should compile." >&2
  cat "$DISJOINT_FORK_LOG" >&2
  exit 2
fi

CONFLICTING_FORK_LOG="$PROBE_DIR/conflicting-fork.log"
run_probe_arm "$CONFLICTING_FORK_LOG" CONFLICTING_FORK /p:ProbeNoWarn=AGWF050
require_sole_error "$CONFLICTING_FORK_LOG" AGWF050 \
  'have conflicting action frames: write/write=property|Stage (orders/Order)' \
  'the packed conflicting fork under <NoWarn>'
echo "OK: the disjoint packed fork compiles and the conflicting fork fails with AGWF050."

# Arm 8: Cross-assembly proof catalog export (#204)
XASM_DIR="$PROBE_DIR/xasm"
mkdir -p "$XASM_DIR/producer" "$XASM_DIR/consumer"
cp "$PROBE_DIR/NuGet.Config" "$XASM_DIR/NuGet.Config"

write_producer_project() {
  local with_generator="$1"
  local remove_generator=""
  if [[ "$with_generator" != "with-generator" ]]; then
    remove_generator='<Target Name="RemoveWorkflowGeneratorFromProbe" BeforeTargets="CoreCompile"><ItemGroup><Analyzer Remove="@(Analyzer)" Condition="%(Analyzer.Filename) == &apos;Bifrost.Generators&apos;" /></ItemGroup></Target>'
  fi

  cat > "$XASM_DIR/producer/ProducerProbe.csproj" <<EOF
<Project Sdk="Microsoft.NET.Sdk">
  <PropertyGroup>
    <TargetFramework>net10.0</TargetFramework>
    <BifrostAnalyzeOntology>true</BifrostAnalyzeOntology>
    <ImplicitUsings>enable</ImplicitUsings>
    <Nullable>enable</Nullable>
    <AssemblyName>ProducerProbe</AssemblyName>
    <NoWarn>\$(ProbeNoWarn)</NoWarn>
  </PropertyGroup>
  <ItemGroup>
    <PackageReference Include="LevelUp.Bifrost" Version="$VERSION" />
    <PackageReference Include="LevelUp.Bifrost.Knowledge" Version="$VERSION" />
  </ItemGroup>
  $remove_generator
</Project>
EOF
}

write_producer_source() {
  local receive_requires="$1"

  cat > "$XASM_DIR/producer/Producer.cs" <<EOF
using Bifrost.Ontology;
using Bifrost.Ontology.Builder;

namespace ProducerProbe;

public sealed class Order
{
    public string Id { get; set; } = string.Empty;
    public int Stage { get; set; }
}

public sealed class OrdersOntology : DomainOntology
{
    public override string DomainName => "orders";

    protected override void Define(IOntologyBuilder builder)
    {
        builder.Object<Order>(obj =>
        {
            obj.Key(order => order.Id);
            obj.Property(order => order.Stage);

            obj.Action("fulfill")
                .Requires(order => order.Stage == 0)
                .Ensures(order => order.Stage == 2)
                .Modifies(order => order.Stage)
                .BoundToWorkflow("xasm-probe");

            obj.Action("receive")
                .Requires(order => order.Stage == $receive_requires)
                .Ensures(order => order.Stage == 1)
                .Modifies(order => order.Stage);

            obj.Action("complete")
                .Requires(order => order.Stage == 1)
                .Ensures(order => order.Stage == 2)
                .Modifies(order => order.Stage);
        });
    }
}
EOF
}

cat > "$XASM_DIR/consumer/XasmConsumer.csproj" <<EOF
<Project Sdk="Microsoft.NET.Sdk">
  <PropertyGroup>
    <TargetFramework>net10.0</TargetFramework>
    <BifrostAnalyzeOntology>true</BifrostAnalyzeOntology>
    <ImplicitUsings>enable</ImplicitUsings>
    <Nullable>enable</Nullable>
    <NoWarn>\$(ProbeNoWarn)</NoWarn>
  </PropertyGroup>
  <ItemGroup>
    <ProjectReference Include="../producer/ProducerProbe.csproj" />
    <PackageReference Include="LevelUp.Bifrost" Version="$VERSION" />
    <PackageReference Include="LevelUp.Bifrost.Agents" Version="$VERSION" />
    <PackageReference Include="LevelUp.Bifrost.Knowledge" Version="$VERSION" />
  </ItemGroup>
</Project>
EOF

cat > "$XASM_DIR/consumer/Consumer.cs" <<'EOF'
using System;
using Bifrost.Definitions;
using Bifrost.Services;
using Bifrost.Services.Routes;

namespace XasmConsumer;

public sealed record FlowState(Guid WorkflowId);

[Service("xasm-consumer-service")]
[IncludesWorkflow<XasmProbeWorkflow>]
public static partial class XasmConsumerCatalog
{
    public static Pool Main { get; } = new("main");
}

[Workflow("xasm-probe", 1, "xasm.flow.v1")]
public sealed class XasmProbeWorkflow : Workflow<FlowState>
{
    public override WorkflowPlan<FlowState> Flow =>
    [
        Step(
            "ReceiveStep",
            Identity,
            policy: new VisitPolicy<FlowState>(Action: new WorkflowActionReference("orders", "Order", "receive"))),
        Step(
            "CompleteStep",
            Identity,
            policy: new VisitPolicy<FlowState>(Action: new WorkflowActionReference("orders", "Order", "complete"))),
        Finish("done"),
    ];

    [Binding("xasm.identity")]
    private static FlowState Identity(FlowState state) => state;
}
EOF

build_xasm() {
  local log="$1"
  shift
  dotnet build "$XASM_DIR/consumer/XasmConsumer.csproj" \
    --nologo \
    -v:m \
    --no-incremental \
    /p:ProbeNoWarn=AONT004 \
    /p:RestorePackagesPath="$PROBE_GLOBAL_PACKAGES" \
    /p:NuGetPackageRoot="$PROBE_GLOBAL_PACKAGES" \
    "$@" > "$log" 2>&1 || true
}

write_producer_project with-generator
write_producer_source 0
if ! dotnet restore "$XASM_DIR/consumer/XasmConsumer.csproj" \
       --nologo -v:m --no-cache \
       /p:RestorePackagesPath="$PROBE_GLOBAL_PACKAGES" \
       /p:NuGetPackageRoot="$PROBE_GLOBAL_PACKAGES" > "$PROBE_DIR/xasm-restore.log" 2>&1; then
  echo "INDETERMINATE: the cross-assembly probe could not restore; no product verdict was reached." >&2
  cat "$PROBE_DIR/xasm-restore.log" >&2
  exit 3
fi

build_xasm "$PROBE_DIR/xasm-legal.log"
if grep -Eq "error (AGWF|AONT)[0-9]+" "$PROBE_DIR/xasm-legal.log"; then
  echo "FAIL: the legal cross-assembly binding did not build clean." >&2
  grep -E "error (AGWF|AONT)[0-9]+" "$PROBE_DIR/xasm-legal.log" >&2
  exit 2
fi
if ! grep -Fq "Build succeeded" "$PROBE_DIR/xasm-legal.log"; then
  echo "FAIL: the legal cross-assembly probe did not build at all." >&2
  cat "$PROBE_DIR/xasm-legal.log" >&2
  exit 2
fi
echo "OK: a workflow binding declared in a referenced assembly builds clean through the packed analyzers."

write_producer_source 9
build_xasm "$PROBE_DIR/xasm-illegal.log"
if ! grep -Fq "AGWF041" "$PROBE_DIR/xasm-illegal.log"; then
  echo "FAIL: an illegal cross-assembly seam was not refuted (expected AGWF041)." >&2
  cat "$PROBE_DIR/xasm-illegal.log" >&2
  exit 2
fi
echo "OK: an illegal seam across an assembly boundary is refuted with AGWF041."

write_producer_project without-generator
write_producer_source 0
if ! dotnet restore "$XASM_DIR/producer/ProducerProbe.csproj" \
       --nologo -v:m --no-cache \
       /p:RestorePackagesPath="$PROBE_GLOBAL_PACKAGES" \
       /p:NuGetPackageRoot="$PROBE_GLOBAL_PACKAGES" > "$PROBE_DIR/xasm-producer-restore.log" 2>&1; then
  echo "INDETERMINATE: the unexported-producer probe could not restore; no product verdict was reached." >&2
  cat "$PROBE_DIR/xasm-producer-restore.log" >&2
  exit 3
fi
dotnet build "$XASM_DIR/producer/ProducerProbe.csproj" \
  --nologo -v:m --no-incremental \
  /p:ProbeNoWarn=AONT004 \
  /p:RestorePackagesPath="$PROBE_GLOBAL_PACKAGES" \
  /p:NuGetPackageRoot="$PROBE_GLOBAL_PACKAGES" > "$PROBE_DIR/xasm-unexported.log" 2>&1 || true
if ! grep -Fq "AONT222" "$PROBE_DIR/xasm-unexported.log"; then
  echo "FAIL: a binding no assembly exports was not refused (expected AONT222)." >&2
  cat "$PROBE_DIR/xasm-unexported.log" >&2
  exit 2
fi
echo "OK: a binding declared by an assembly that exports no proof catalog is refused with AONT222."

# Arm 9: service declaration and analyzer closure
EXPECTED_ANALYZER_ASSETS=(
  analyzers/dotnet/cs/Cronos.dll
  analyzers/dotnet/cs/Microsoft.Bcl.AsyncInterfaces.dll
  analyzers/dotnet/cs/Bifrost.Generators.dll
  analyzers/dotnet/cs/System.Buffers.dll
  analyzers/dotnet/cs/System.Memory.dll
  analyzers/dotnet/cs/System.Runtime.CompilerServices.Unsafe.dll
  analyzers/dotnet/cs/System.Text.Encodings.Web.dll
  analyzers/dotnet/cs/System.Text.Json.dll
  analyzers/dotnet/cs/System.Threading.Tasks.Extensions.dll
)
if ! diff -u <(printf '%s\n' "${EXPECTED_ANALYZER_ASSETS[@]}" | LC_ALL=C sort) \
  <(unzip -Z1 "$CORE_NUPKG" | grep -E '^analyzers/[^/].*[^/]$' | LC_ALL=C sort); then
  echo "FAIL: the packed generator has missing analyzer assets or unexpected consumer assets." >&2
  exit 2
fi

SERVICE_DIR="$PROBE_DIR/service"
mkdir -p "$SERVICE_DIR"
cat > "$SERVICE_DIR/ServiceProbe.csproj" <<EOF
<Project Sdk="Microsoft.NET.Sdk">
  <PropertyGroup>
    <TargetFramework>net10.0</TargetFramework>
    <BifrostAnalyzeOntology>true</BifrostAnalyzeOntology>
    <OutputType>Exe</OutputType>
    <ImplicitUsings>enable</ImplicitUsings>
    <Nullable>enable</Nullable>
    <BifrostServiceSchemaVersion>1</BifrostServiceSchemaVersion>
  </PropertyGroup>
  <ItemGroup>
    <PackageReference Include="LevelUp.Bifrost" Version="$VERSION" />
  </ItemGroup>
</Project>
EOF

cat > "$SERVICE_DIR/Program.cs" <<'EOF'
using Bifrost.Generated;
using Bifrost.Services;
using Bifrost.Services.Compilation;

var role = Enum.Parse<ServiceRole>(args[0]);
var json = File.ReadAllText(args[1]);
var expected = ServiceCompiler.CompileJson(json).Service
    ?? throw new InvalidOperationException("The reference graph failed to compile.");
var authored = ExportCatalog.CompiledService;
var generated = ServiceCatalog.For("order-export");
var (manifest, requirements) = role switch
{
    ServiceRole.Coordinator => (RoleArtifacts.Write(expected.Coordinator), RoleArtifacts.Requirements(expected.Coordinator)),
    ServiceRole.Dispatcher => (RoleArtifacts.Write(expected.Dispatcher), RoleArtifacts.Requirements(expected.Dispatcher)),
    ServiceRole.Worker => (RoleArtifacts.Write(expected.Worker), RoleArtifacts.Requirements(expected.Worker)),
    _ => throw new ArgumentOutOfRangeException(nameof(role)),
};
if (authored.PortableJson != expected.PortableJson || authored.Digest != expected.Digest
    || generated.GraphDigest != expected.Digest || generated.Role != role.ToString()
    || generated.ManifestJson != manifest || generated.RequirementsJson != RoleArtifacts.Write(requirements)
    || generated.JobCatalogJson != RoleArtifacts.Write(expected.JobsFor(role)))
{
    throw new InvalidOperationException($"Order Export differs from its published graph or {role} contracts.");
}

if (role == ServiceRole.Worker && (!manifest.Contains("orders.export.write", StringComparison.Ordinal)
    || manifest.Contains("orders.export.scheduled-request", StringComparison.Ordinal)))
{
    throw new InvalidOperationException("The worker role must receive the write handler and exclude the schedule projection.");
}

if (File.Exists(Path.Combine(AppContext.BaseDirectory, "Bifrost.Generators.dll")))
{
    throw new InvalidOperationException("The analyzer flowed into the consumer runtime output.");
}
EOF

if ! dotnet restore "$SERVICE_DIR/ServiceProbe.csproj" --nologo -v:m --no-cache \
       /p:RestorePackagesPath="$PROBE_GLOBAL_PACKAGES" \
       /p:NuGetPackageRoot="$PROBE_GLOBAL_PACKAGES" > "$PROBE_DIR/service-restore.log" 2>&1; then
  echo "INDETERMINATE: the packed service consumer could not restore." >&2
  cat "$PROBE_DIR/service-restore.log" >&2
  exit 3
fi

fixtures="$SCRIPT_DIR/../tests/Bifrost.Generators.Tests/Services/RouteFixtures"
cp "$fixtures/OrderExportRoutes.cs.txt" "$SERVICE_DIR/Orders.cs"
echo 'global using ExportCatalog = OrderExport.Design.Orders;' > "$SERVICE_DIR/CatalogAlias.cs"
# The fixture keeps its pinned digest, so its dispatches have no review reducer. BF113 stays a warning here, as in the generator tests.
for role in Coordinator Dispatcher Worker; do
  if ! dotnet build "$SERVICE_DIR/ServiceProbe.csproj" --nologo -v:m -warnaserror -warnNotAsError:BF113 --no-restore --no-incremental \
       /p:BifrostServiceRole="$role" /p:RestorePackagesPath="$PROBE_GLOBAL_PACKAGES" \
       /p:NuGetPackageRoot="$PROBE_GLOBAL_PACKAGES" > "$PROBE_DIR/service-build.log" 2>&1; then
    echo "FAIL: the packed property consumer failed to compile for $role." >&2
    cat "$PROBE_DIR/service-build.log" >&2
    exit 2
  fi

  if ! dotnet run --project "$SERVICE_DIR/ServiceProbe.csproj" --no-build --no-restore -- "$role" "$fixtures/order-export.service.json"; then
    echo "FAIL: the packed property consumer produced different $role artifacts." >&2
    exit 2
  fi
  echo "OK: packed property Order Export matches its graph and $role contracts."
done
