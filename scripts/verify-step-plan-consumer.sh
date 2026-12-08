#!/usr/bin/env bash
# Verifies byte-for-byte portable graph, role manifest, and runtime transition parity
# between canonical Workflow<TState> and Routes.WorkflowDefinition<TState> in isolated
# external PackageReference consumers against packed LevelUp.Bifrost artifacts.
set -euo pipefail

repo=$(cd "$(dirname "$0")/.." && pwd)
packages=$(realpath "${1:?Usage: verify-step-plan-consumer.sh packed-feed [external-package-source]}")
external=${2:-https://api.nuget.org/v3/index.json}
probe=$(mktemp -d)
trap 'rm -rf "$probe"' EXIT

write_config() {
  python3 - "$1" "$2" "$external" <<'PY'
from pathlib import Path
import sys
import xml.etree.ElementTree as ET
from zipfile import ZipFile

feed, output, external = sys.argv[1:]
versions = []
for path in Path(feed).glob('*.nupkg'):
    with ZipFile(path) as package:
        manifest = next(name for name in package.namelist() if name.endswith('.nuspec'))
        root = ET.fromstring(package.read(manifest))
        if root.findtext('.//{*}id') == 'LevelUp.Bifrost':
            versions.append(root.findtext('.//{*}version'))
if len(versions) != 1:
    sys.exit(f'Expected one LevelUp.Bifrost package in {feed}, found {versions}')
config = ET.Element('configuration')
sources = ET.SubElement(config, 'packageSources')
ET.SubElement(sources, 'clear')
mapping = ET.SubElement(config, 'packageSourceMapping')
for key, source, pattern in [('product', feed, 'LevelUp.Bifrost*'), ('external', external, '*')]:
    ET.SubElement(sources, 'add', key=key, value=source)
    ET.SubElement(ET.SubElement(mapping, 'packageSource', key=key), 'package', pattern=pattern)
ET.ElementTree(config).write(output, encoding='utf-8', xml_declaration=True)
print(versions[0])
PY
}

cp "$repo/Directory.Packages.props" "$probe/"

# Consumer 1: Routes.WorkflowDefinition<TState> with explicit join merge
mkdir -p "$probe/routes"
cp -R "$repo/tests/package-consumers/portable-migration/." "$probe/routes/"
python3 - "$repo/tests/Bifrost.Generators.Tests/Services/RouteFixtures/OrderExportRoutes.cs.txt" "$probe/routes/Orders.cs" <<'PY'
from pathlib import Path
import sys

src = Path(sys.argv[1]).read_text()
src = src.replace(
    "public Join MetadataReady { get; } = new();",
    "public Join<ExportState> MetadataReady { get; } = new() { Merge = ExportFlow.MergeMetadata };",
)
src = src.replace(
    "internal static class ExportFlow\n{",
    'internal static class ExportFlow\n{\n    [Binding("orders.export.merge-metadata")]\n'
    '    public static ExportState MergeMetadata(ExportState state, System.Collections.Immutable.ImmutableArray<Bifrost.Services.JoinedWorkflowArm<ExportState>> arms) => state;\n',
)
Path(sys.argv[2]).write_text(src)
PY

# Consumer 2: Canonical promoted Workflow<TState>
mkdir -p "$probe/canonical"
cp -R "$repo/tests/package-consumers/portable-migration/." "$probe/canonical/"
cat > "$probe/canonical/Orders.cs" <<'EOF'
using System;
using System.Collections.Immutable;
using System.Globalization;
using Bifrost.Contracts;
using Bifrost.Services;
using Bifrost.Services.Routes;

namespace OrderExport.Design;

[Service("order-export")]
[IncludesWorkflow<PrepareExport>]
[IncludesWorkflow<GroupOrders>]
internal static partial class Orders
{
    public static Pool Exports { get; } = new("exports")
    {
        PerTenantConcurrency = 2,
        PendingCapacity = new(Default: 64, Minimum: 1, Maximum: 256),
    };

    public static Job<ExportOrders, ArtifactRefV1> Export { get; } =
        new("export-orders", 1, "orders.request.v1", "orders.file.v1")
        {
            Pool = Exports,
            HandlerKey = "orders.export.write",
            Recovery = JobRecovery.Idempotent,
        };

    public static Job<ExportOrders, ArtifactRefV1> Preview { get; } =
        new("preview-orders", 1, "orders.request.v1", "orders.preview.v1")
        {
            Pool = Exports,
            HandlerKey = "orders.export.preview",
        };

    public static Schedule<ExportOrders> Overnight { get; } = new("overnight", generation: 3)
    {
        Job = Export,
        Cadence = CadenceDefinition.CronExpression("30 2 * * *"),
        TimeZone = "America/Los_Angeles",
        Missed = MissedOccurrencePolicy.Replay,
        ReplayLimit = 2,
        Input = ExportFlow.FromOccurrence,
    };
}

[Workflow("prepare-export", 2, "orders.state.v1")]
internal sealed class PrepareExport : Workflow<ExportState>
{
    private WorkflowTerminalTarget<ExportState> Closed { get; } = Finish("closed");

    public override WorkflowPlan<ExportState> Flow =>
    [
        Parallel(
            "load-metadata",
            "metadata-ready",
            [
                [Step("load-window", ExportFlow.LoadWindow)],
                [Step("load-columns", ExportFlow.LoadColumns)],
            ],
            ExportFlow.MergeMetadata),
        Call<GroupingState, GroupOrders>("group-orders", ExportFlow.StartGrouping, ExportFlow.FinishGrouping),
        RepeatWhile("page-orders", 5, ExportFlow.HasMorePages, [
            Step("consume-page", ExportFlow.ConsumePage),
        ]),
        Switch(
            "preview-policy",
            [
                When("preview", ExportFlow.NeedsPreview, [
                    Dispatch(
                        "preview",
                        Orders.Preview,
                        ExportFlow.Request,
                        ExportFlow.PreviewOperation,
                        ExportFlow.Deadline,
                        ExportFlow.AttachPreview,
                        policy: new(Compensation: Compensate("release-preview", ExportFlow.ReleasePreview))),
                    Approve("preview-approval", "orders.export.approve", onRejectedOrTimedOut: Closed),
                ]),
            ]),
        Dispatch(
            "write",
            Orders.Export,
            ExportFlow.Request,
            ExportFlow.ExportOperation,
            ExportFlow.Deadline,
            ExportFlow.AttachFile),
        Closed,
    ];
}

[Workflow("group-orders", 1, "orders.grouping-state.v1")]
internal sealed class GroupOrders : Workflow<GroupingState>
{
    public override WorkflowPlan<GroupingState> Flow =>
    [
        Finish("grouping-done"),
    ];
}

internal sealed record ExportOrders(string Batch);
internal sealed record GroupingState(string Batch);
internal sealed record ExportState(
    ExportOrders Request,
    DateTimeOffset Deadline,
    int Pages,
    bool PreviewRequested,
    ArtifactRefV1? Preview = null,
    ArtifactRefV1? File = null);

internal static class ExportFlow
{
    [Binding("orders.export.merge-metadata")]
    public static ExportState MergeMetadata(ExportState state, ImmutableArray<JoinedWorkflowArm<ExportState>> arms) => state;

    [Binding("orders.export.load-window")]
    public static ExportState LoadWindow(ExportState state) => state;

    [Binding("orders.export.load-columns")]
    public static ExportState LoadColumns(ExportState state) => state;

    [Binding("orders.export.start-group")]
    public static GroupingState StartGrouping(ExportState state) => new(state.Request.Batch);

    [Binding("orders.export.finish-group")]
    public static ExportState FinishGrouping(ExportState state, GroupingState grouping) =>
        state with { Request = new ExportOrders(grouping.Batch) };

    [Binding("orders.export.more-pages")]
    public static bool HasMorePages(ExportState state) => state.Pages > 0;

    [Binding("orders.export.consume-page")]
    public static ExportState ConsumePage(ExportState state) => state with { Pages = state.Pages - 1 };

    [Binding("orders.export.preview-required")]
    public static bool NeedsPreview(ExportState state) => state.PreviewRequested;

    [Binding("orders.export.request")]
    public static ExportOrders Request(ExportState state) => state.Request;

    [Binding("orders.export.preview-operation")]
    public static OperationKey PreviewOperation(ExportState state) => new("preview:" + state.Request.Batch);

    [Binding("orders.export.write-operation")]
    public static OperationKey ExportOperation(ExportState state) => new("export:" + state.Request.Batch);

    [Binding("orders.export.deadline")]
    public static DateTimeOffset Deadline(ExportState state) => state.Deadline;

    [Binding("orders.export.attach-preview")]
    public static ExportState AttachPreview(ExportState state, ArtifactRefV1 artifact) =>
        state with { Preview = artifact };

    [Binding("orders.export.attach-file")]
    public static ExportState AttachFile(ExportState state, ArtifactRefV1 artifact) =>
        state with { File = artifact };

    [Binding("orders.export.release-preview")]
    public static ExportState ReleasePreview(ExportState state, CompensationContext context) =>
        state with { Preview = null };

    [Binding("orders.export.scheduled-request")]
    public static ExportOrders FromOccurrence(ScheduleOccurrence occurrence) =>
        new(occurrence.OccursAt.ToUniversalTime().ToString("yyyyMMddHHmm", CultureInfo.InvariantCulture));
}
EOF

for style in routes canonical; do
  export NUGET_PACKAGES="$probe/packages-$style"
  config="$probe/$style/NuGet.Config"
  version=$(write_config "$packages" "$config")
  dotnet restore "$probe/$style/Consumer.csproj" --configfile "$config" "-p:BifrostProbeVersion=$version"
  dotnet build "$probe/$style/Consumer.csproj" --no-restore -warnaserror -c Release "-p:BifrostProbeVersion=$version"
  dotnet "$probe/$style/bin/Release/net10.0/Consumer.dll" > "$probe/$style/contract.json"
done

python3 - "$probe" <<'PY'
import difflib
from pathlib import Path
import sys

probe = Path(sys.argv[1])
routes = (probe / 'routes' / 'contract.json').read_text()
canonical = (probe / 'canonical' / 'contract.json').read_text()
if routes != canonical:
    diff = difflib.unified_diff(routes.splitlines(), canonical.splitlines(), 'routes', 'canonical')
    sys.exit('Order Export graph, digest, role artifacts or runtime transitions differed:\n' + '\n'.join(diff))

print('Passed packed consumer parity check: canonical Workflow<TState> and Routes.WorkflowDefinition<TState> matched byte-for-byte across portable JSON, digest, role manifests, requirements, job catalogs, and runtime behavior.')
PY
