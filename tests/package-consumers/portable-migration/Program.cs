using System.Text.Json;
using Bifrost.Contracts;
using Strategos.Execution;
#if FLUENT
using ExportOrders = Strategos.Services.Tests.OrderExportDeclaration.ExportOrders;
#else
using ExportOrders = OrderExport.Design.ExportOrders;
#endif
using Strategos.Services;
using Strategos.Services.Compilation;

#if FLUENT
var builder = Strategos.Builders.Service.Create("order-export");
Strategos.Services.Tests.OrderExportDeclaration.Define(builder);
var service = ServiceCompiler.Compile(builder.Build()).Service ?? throw new InvalidOperationException("Invalid fluent catalog.");
var previewJob = new TypedJob<ExportOrders, ArtifactRefV1>(new("preview-orders", 1), new("orders.request.v1"), new("orders.preview.v1"));
var writeJob = new TypedJob<ExportOrders, ArtifactRefV1>(new("export-orders", 1), new("orders.request.v1"), new("orders.file.v1"));
#else
var service = OrderExport.Design.Orders.CompiledService;
var previewJob = OrderExport.Design.Orders.Preview.ToTypedJob();
var writeJob = OrderExport.Design.Orders.Export.ToTypedJob();
var core = typeof(ServiceDefinition).Assembly;
var leaks = core.GetExportedTypes().Where(type =>
    type.Namespace == "Strategos.Builders" ||
    (type.Namespace == "Strategos.Services" && type.Name.Split('`')[0].EndsWith("Builder", StringComparison.Ordinal)) ||
    type.FullName == "Strategos.Definitions.BranchCase`2").ToArray();
if (leaks.Length != 0)
{
    throw new InvalidOperationException("Legacy authoring exports: " + string.Join(", ", leaks.Select(t => t.FullName)));
}
#endif

var composed = service.Graph with
{
    Pools = [.. service.Graph.Pools.Select(pool => pool with { Capacity = pool.Capacity + 1 })],
};
var runtime = ServiceCompiler.Compile(composed).Service ?? throw new InvalidOperationException("Invalid runtime composition.");
if (runtime.Digest == service.Digest || runtime.Dispatcher.Pools.Single().Capacity != 65)
{
    throw new InvalidOperationException("A change to a runtime-composed pool did not reach its dispatcher.");
}

var prepare = service.Transitions.Single(flow => flow.Key.Name == "prepare-export");
var worker = new WorkerBindings(service.Worker, service.Digest)
    .Bind(previewJob, "orders.export.preview", (context, request, _) => Produce(context, request, "preview"))
    .Bind(writeJob, "orders.export.write", (context, request, _) => Produce(context, request, "write"))
    .Build();
var context = new JobAttemptContext("tenant", Guid.Empty, Guid.Empty, Guid.Empty, new("batch"));
var preview = await worker.InvokeAsync(previewJob, context, new ExportOrders("042"));
var written = await worker.InvokeAsync(writeJob, context, new ExportOrders("042"));
var visit = new CompensationContext("visit-1", "effect-1");
Console.WriteLine(JsonSerializer.Serialize(new
{
    service.PortableJson,
    service.Digest,
    Coordinator = RoleArtifacts.Write(service.Coordinator),
    Dispatcher = RoleArtifacts.Write(service.Dispatcher),
    Worker = RoleArtifacts.Write(service.Worker),
    Requirements = new[]
    {
        RoleArtifacts.Write(RoleArtifacts.Requirements(service.Coordinator)),
        RoleArtifacts.Write(RoleArtifacts.Requirements(service.Dispatcher)),
        RoleArtifacts.Write(RoleArtifacts.Requirements(service.Worker)),
    },
    JobCatalogs = Enum.GetValues<ServiceRole>().Select(role => RoleArtifacts.Write(service.JobsFor(role))),
    RuntimeComposedDigest = runtime.Digest,
    Runtime = new
    {
        PreviewArtifact = preview,
        WrittenArtifact = written,
        prepare.Entry,
        Child = service.Transitions.Single(flow => flow.Key.Name == "group-orders").Entry,
        PartialJoin = prepare.IsJoinReady("metadata-ready", new HashSet<string> { "load-window" }),
        CompleteJoin = prepare.IsJoinReady("metadata-ready", new HashSet<string> { "load-window", "load-columns" }),
        Iterate = prepare.SelectLoop("page-orders", 4, binding => binding.Id == "orders.export.more-pages").Target,
        Exit = prepare.SelectLoop("page-orders", 5, _ => throw new InvalidOperationException("Budget exhausted")).Target,
        WithPreview = prepare.SelectBranch("preview-policy", binding => binding.Id == "orders.export.preview-required").Target,
        WithoutPreview = prepare.SelectBranch("preview-policy", _ => false).Target,
        Approve = prepare.FindEdge("preview-approval", EdgeKind.Approved)?.Target,
        Reject = prepare.FindEdge("preview-approval", EdgeKind.Rejected)?.Target,
        Compensate = prepare.FindCompensation("preview", visit),
        NoCompensation = prepare.FindCompensation("write", visit),
    },
}));


static ValueTask<ArtifactRefV1> Produce(JobAttemptContext context, ExportOrders request, string kind)
{
    var content = System.Text.Encoding.UTF8.GetBytes(request.Batch);
    var digest = Convert.ToHexStringLower(System.Security.Cryptography.SHA256.HashData(content));
    return ValueTask.FromResult(new ArtifactRefV1(1, $"{context.Tenant}/{kind}/{request.Batch}", digest, "text/plain", content.Length));
}
