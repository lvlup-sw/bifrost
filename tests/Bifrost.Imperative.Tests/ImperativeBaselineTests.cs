extern alias probe;

using System.Text.Json;
using DeclarationInterpreter = probe::Bifrost.Generators.Services.DeclarationInterpreter;
using Bifrost.ImperativeProbe;
using Bifrost.Services;
using Bifrost.Services.Compilation;

namespace Bifrost.Imperative.Tests;

public sealed class ImperativeBaselineTests
{
    /// <remarks>
    /// The pinned Roslyn harness reads the compatibility representation. The SDK
    /// compiles the linked source above with the native union on .NET 11.
    /// </remarks>
    [Test]
    [Arguments("Invoice", "Billing", "3a92f0f80b38aad22219eb2887acd9c0e594df53a0e140cb135d6ffb7b0551e4")]
    [Arguments("Order", "OrderCatalog", "91b8cee3e5400fdb19b89321d88904317c2918931c8ed7c6759c81864f95d1e1")]
    [Arguments("Sequential", "SequentialCatalog", "6a618f0522df57dce9047d1255969364afe9ae37f8c2e5baa2ec8a5d8a71beb4")]
    public async Task ControlArtifactsRemainStable(string name, string catalog, string digest)
    {
        var generated = name switch
        {
            "Invoice" => Billing.CompiledService,
            "Order" => OrderCatalog.CompiledService,
            _ => SequentialCatalog.CompiledService,
        };
        var raw = TraceComparison.Artifacts(generated);
        var recompiled = ServiceCompiler.CompileJson(generated.PortableJson).Service!;
        TraceComparison.Save(name, raw, TraceComparison.Artifacts(recompiled));
        await Assert.That(TraceComparison.Artifacts(recompiled)).IsEqualTo(raw);
        var path = Path.Combine(AppContext.BaseDirectory, "Probe", "Controls", name + ".cs");
        var tree = CSharpSyntaxTree.ParseText(File.ReadAllText(path), CSharpParseOptions.Default, path);
        var files = ((string)AppContext.GetData("TRUSTED_PLATFORM_ASSEMBLIES")!).Split(Path.PathSeparator)
            .Where(file => file != typeof(ImperativeBaselineTests).Assembly.Location);
        var compilation = CSharpCompilation.Create("ControlProbe", [tree],
            files.Select(file => MetadataReference.CreateFromFile(file)),
            new CSharpCompilationOptions(OutputKind.DynamicallyLinkedLibrary));
        var symbol = compilation.GetTypeByMetadataName("Bifrost.ImperativeProbe." + catalog)!;
        var binder = new DeclarationInterpreter(compilation, null, CancellationToken.None);
        var routes = binder.CompileRoutes(symbol, [.. symbol.GetAttributes()
            .Where(a => a.AttributeClass!.Name == "IncludesWorkflowAttribute")],
            new Dictionary<probe::Bifrost.Generators.ServiceModel.VersionedKey, probe::Bifrost.Generators.ServiceModel.ServiceDefinition>());
        await Assert.That(routes.Service?.PortableJson).IsEqualTo(generated.PortableJson);
        var map = binder.WorkflowNodeLocations.SelectMany(workflow => workflow.Value.Select(node =>
        {
            var location = node.Value.ToLocation();
            var span = location.GetLineSpan();
            return new
            {
                Workflow = workflow.Key.Name,
                Node = node.Key,
                span.Path,
                span.StartLinePosition.Line,
                span.StartLinePosition.Character,
                location.SourceSpan.Length,
            };
        })).ToArray();
        var mapJson = JsonSerializer.Serialize(map);
        TraceComparison.Save(name + ".map", mapJson, TraceComparison.NormalizeMap(mapJson));
        foreach (var table in generated.Transitions)
        {
            await Assert.That(map.Where(row => row.Workflow == table.Key.Name && row.Length > 0)
                .Select(row => row.Node)).IsEquivalentTo(table.Nodes.Keys);
        }

        await Assert.That(generated.Digest).IsEqualTo(digest);
    }

    [Test]
    public async Task ReceiptRequiresExplicitVersionAndNonemptyMessageId()
    {
        foreach (var raw in new[]
        {
            """{"messageId":"old"}""",
            """{"messageId":"future","version":2}""",
            """{"messageId":"","version":1}""",
            """{"messageId":"other","version":1,"balance":50}""",
        })
        {
            await Assert.That(() => InvoiceBindings.Validate(JsonSerializer.Deserialize(raw, ExecutionFixtures.Metadata<Receipt>())))
                .Throws<JsonException>();
        }
    }

    [Test]
    public async Task ChargeFailureCannotSelectABusinessDecisionOrHumanApproval()
    {
        var table = OrderCatalog.CompiledService.Transitions.Single();
        await Assert.That(table.FindEdge("charge", EdgeKind.Success)!.Target).IsEqualTo("decision");
        foreach (var (kind, binding) in new[]
        {
            (EdgeKind.Failure, "order.failed"),
            (EdgeKind.Cancelled, "order.cancelled"),
            (EdgeKind.Superseded, "order.superseded"),
            (EdgeKind.ReviewRequired, "order.operator-review"),
        })
        {
            var edge = table.FindEdge("charge", kind)!;
            await Assert.That(edge.Function!.Id).IsEqualTo(binding);
            await Assert.That(edge.Target).IsNull();
        }

        await Assert.That(table.Nodes["review"].ApprovalGrant).IsEqualTo(ExecutionFixtures.Grant);
        await Assert.That(table.FindEdge("review", EdgeKind.Rejected)!.Target).IsEqualTo("reject");
        await Assert.That(table.FindEdge("review", EdgeKind.Failure)).IsNull();
    }

    [Test]
    public async Task DirectControlHasThreeIndependentDispatchIdentitiesAndSilentFinish()
    {
        var service = SequentialCatalog.CompiledService;
        foreach (var table in service.Transitions)
        {
            string[] chain = table.Key.Name == "twice" ? ["first", "second", "done"] : ["first", "second", "third", "done"];
            await Assert.That(table.Entry).IsEqualTo(chain[0]);
            foreach (var (node, next) in chain.Zip(chain.Skip(1)))
            {
                await Assert.That(table.Nodes[node].Kind).IsEqualTo(NodeKind.Dispatch);
                await Assert.That(table.FindEdge(node, EdgeKind.Success)!.Target).IsEqualTo(next);
            }

            await Assert.That(table.Nodes["done"].Kind).IsEqualTo(NodeKind.End);
            await Assert.That(table.Nodes["done"].Emit).IsNull();
        }
    }
}
