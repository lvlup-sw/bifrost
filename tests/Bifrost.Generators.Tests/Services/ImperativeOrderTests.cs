extern alias probe;

using System.Text.Json;
using Bifrost.ImperativeProbe;
using Bifrost.Services;
using Bifrost.Services.Compilation;
using Reader = probe::Bifrost.Generators.Services.DeclarationReader;

namespace Bifrost.Generators.Tests.Services;

/// <summary>Exercise each emitted role and run business values through the actual generated bindings.</summary>
public sealed class ImperativeOrderTests
{
    private const string Control = "Controls/Order.cs";
    private const string Body = "Order/Payment.cs";

    [Test]
    [Arguments(null)]
    [Arguments("Worker")]
    [Arguments("Dispatcher")]
    [Arguments("Coordinator")]
    public async Task PaymentRolesAndDecisionEdgesMatchTheFrozenPlan(string? role)
    {
        var source = ImperativeCompiler.Input(Control, Body);
        var control = ImperativeCompiler.Run(ImperativeCompiler.Input(Control), false, role);
        var method = ImperativeCompiler.Run(source, role: role);
        var expected = control.Activate("OrderCatalog");
        var actual = method.Activate("OrderCatalog");
        await Assert.That(actual.Service.Digest).IsEqualTo("91b8cee3e5400fdb19b89321d88904317c2918931c8ed7c6759c81864f95d1e1");
        await Assert.That(TraceComparison.Artifacts(actual.Service)).IsEqualTo(TraceComparison.Artifacts(expected.Service));
        await Assert.That(method.Sources.Keys).IsEquivalentTo(control.Sources.Keys);
        foreach (var item in control.Sources)
        {
            await Assert.That(method.Sources[item.Key]).IsEqualTo(item.Value);
        }

        var table = actual.Service.Transitions.Single();
        await Assert.That(table.FindEdge("charge", EdgeKind.Success)!.Target).IsEqualTo("decision");
        await Assert.That(table.FindEdge("charge", EdgeKind.ReviewRequired)!.Function!.Id).IsEqualTo("order.operator-review");
        await Assert.That(table.FindEdge("review", EdgeKind.Approved)!.Target).IsEqualTo("accept");
        await Assert.That(table.FindEdge("review", EdgeKind.Rejected)!.Target).IsEqualTo("reject");
        await Assert.That(table.FindEdge("review", EdgeKind.Failure)).IsNull();
        var tree = source.SyntaxTrees.Last();
        var map = Reader.Lower(source, CancellationToken.None).Nodes[tree];
        await Assert.That(map.Keys).IsEquivalentTo(table.Nodes.Keys);
        await Assert.That(tree.GetText().ToString(map["review"].SourceSpan)).Contains("ApproveAsync");
        await Assert.That(tree.GetText().ToString(map["decision"].SourceSpan)).Contains("OrderBindings.Choose");
        TraceComparison.Save("ImperativeOrder." + (role ?? "combined"), TraceComparison.Artifacts(actual.Service));
    }

    [Test]
    [Arguments("authorized", true, false)]
    [Arguments("declined", false, true)]
    [Arguments("requires-review", false, false)]
    public async Task BusinessDecisionUsesChargeResultAndLeavesTheOriginalOrderUnchanged(string tag, bool accept, bool decline)
    {
        var input = ExecutionFixtures.Json(ExecutionFixtures.Open);
        Payment payment = tag switch
        {
            "authorized" => new(new Authorization("auth-42")),
            "declined" => new(new Decline("declined")),
            _ => new(new Review("review-42")),
        };
        var value = ExecutionFixtures.Json(payment);
        var baseline = ImperativeCompiler.Run(ImperativeCompiler.Input(Control), false).Activate("OrderCatalog");
        var method = ImperativeCompiler.Run(ImperativeCompiler.Input(Control, Body)).Activate("OrderCatalog");
        var charged = method.Invoke("order.charged", input, value);
        await Assert.That(charged.GetRawText()).IsEqualTo(baseline.Invoke("order.charged", input, value).GetRawText());
        await Assert.That(charged.GetProperty("decision").GetProperty("tag").GetString()).IsEqualTo(tag);
        await Assert.That(input.Deserialize<Order>(JsonSerializerOptions.Web)).IsEqualTo(ExecutionFixtures.Open);
        foreach (var (guard, result) in new[] { ("authorized", accept), ("declined", decline) })
        {
            var id = "wf:3:pay:1:8:decision:guard:" + guard;
            await Assert.That(method.Invoke(id, charged).GetBoolean()).IsEqualTo(result);
            await Assert.That(baseline.Invoke(id, charged).GetBoolean()).IsEqualTo(result);
        }

        var invalid = JsonSerializer.SerializeToElement(new { version = 1, tag = "unknown", schema = "payment.unknown.v1", value = new { } });
        await Assert.That(() => method.Invoke("order.charged", input, invalid)).Throws<JsonException>();
        await Assert.That(input.Deserialize<Order>(JsonSerializerOptions.Web)).IsEqualTo(ExecutionFixtures.Open);
    }
}
