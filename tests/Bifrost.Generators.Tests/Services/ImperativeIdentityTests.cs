using System.Text.Json;
using Microsoft.CodeAnalysis.CSharp.Syntax;
using Bifrost.Execution.Continuation;
using Bifrost.ImperativeProbe;
using Bifrost.Services;
using Bifrost.Services.Compilation;
using Probe = Bifrost.ImperativeProbe.ExecutionFixtures;

namespace Bifrost.Generators.Tests.Services;

public sealed class ImperativeIdentityTests
{
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task MovingReformattingAndRenamingPreservePinnedRolesAndBehavior(bool method)
    {
        var input = Edits.Invoice(method);
        var first = ImperativeCompiler.Run(input, method);
        var moved = Edits.Move(input, method);
        var edited = ImperativeCompiler.Run(moved, method, driver: first.Driver);
        var prior = first.Activate("Billing");
        var after = edited.Activate("Billing");
        var fixture = ServiceCompiler.CompileJson(Edits.InvoiceGraph).Service!;
        await Assert.That(fixture.Digest).IsEqualTo("3a92f0f80b38aad22219eb2887acd9c0e594df53a0e140cb135d6ffb7b0551e4");
        await Assert.That(TraceComparison.Artifacts(prior.Service)).IsEqualTo(TraceComparison.Artifacts(fixture));
        await Assert.That(TraceComparison.Artifacts(after.Service)).IsEqualTo(TraceComparison.Artifacts(fixture));
        await Assert.That(Edits.Hash(RoleArtifacts.Write(after.Service.Coordinator))).IsEqualTo("284028b5173691d0b687934c81a4b03c111fd218d2ef9585c8cd5ba7ffca51f2");
        await Assert.That(Edits.Hash(RoleArtifacts.Write(after.Service.Dispatcher))).IsEqualTo("026e3050fcb5bbc3923fda35c20eda5daacdfeeda8a355c1985570e483d38943");
        await Assert.That(Edits.Hash(RoleArtifacts.Write(after.Service.Worker))).IsEqualTo("101fd36f73a2cda789e0cdc05143b793f9a588571908b966b21154b97ed13243");
        await Assert.That(Outcomes(after)).IsEqualTo(Outcomes(prior));
        var map = Edits.Map(moved, method);
        var original = Edits.Map(input, method);
        await Assert.That(map.Keys).IsEquivalentTo(fixture.Transitions.Single().Nodes.Keys);
        foreach (var (key, location) in map)
        {
            await Assert.That(location.GetLineSpan().Path).IsEqualTo("Moved/Billing.cs");
            await Assert.That(location.SourceSpan.Start).IsNotEqualTo(original[key].SourceSpan.Start);
            await Assert.That(moved.SyntaxTrees.Last().GetText().ToString(location.SourceSpan)).Contains(key);
        }
    }

    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task ExecutableEditNeedsANewActivationEvenWhenGraphAndBindingsMatch(bool method)
    {
        var input = Edits.Invoice(method);
        var first = ImperativeCompiler.Run(input, method);
        var old = first.Activate("Billing");
        var changed = Edits.Change(input, Edits.Plan, "Status = \"overdue\"", "Status = \"escalated\"");
        var edited = ImperativeCompiler.Run(changed, method, driver: first.Driver);
        var next = edited.Activate("Billing");
        await Assert.That(TraceComparison.Artifacts(next.Service)).IsEqualTo(TraceComparison.Artifacts(old.Service));
        await Assert.That(next.Activated.ArtifactDigest).IsNotEqualTo(old.Activated.ArtifactDigest);
        var retained = Edits.Deploy(old);
        var active = Edits.Deploy(next);
        await Assert.That(active.Manifest.Identity).IsNotEqualTo(retained.Manifest.Identity);
        await Assert.That(() => new WorkflowActivation(retained.Manifest, retained.Coordinator, next.Activated)).Throws<ArgumentException>();
        var catalog = new WorkflowActivationCatalog(active, [retained]);
        var original = catalog.Find(retained.Manifest.Identity)!;
        var inputs = WorkflowActivationInputs.Capture(Probe.Start, Probe.Json(Probe.Deadline));
        var binding = old.Service.Coordinator.Bindings.Single(b => b.Id == "invoice.overdue");
        var state = old.Invoke("invoice.sent", Probe.Json(Probe.Issued), Probe.Json(Probe.Sent));
        await Assert.That(original.Bind(inputs).Invoke(binding, [state]).GetProperty("status").GetString()).IsEqualTo("overdue");
        await Assert.That(active.Bind(inputs).Invoke(binding, [state]).GetProperty("status").GetString()).IsEqualTo("escalated");
        await Assert.That(Outcomes(next)).IsEqualTo(Outcomes(ImperativeCompiler.Run(changed, method).Activate("Billing")));
    }

    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task SchemaTopologyAndPolicyAreVersionedAndUnrelatedEditsLeaveTheGraphAlone(bool method)
    {
        var input = Edits.Invoice(method);
        var file = method ? Edits.Body : Edits.Plan;
        var initial = ImperativeCompiler.Run(input, method);
        var start = initial.Activate("Billing");
        var extra = input.AddSyntaxTrees(CSharpSyntaxTree.ParseText("internal class Unrelated { }",
            (CSharpParseOptions)input.SyntaxTrees.First().Options, "Unrelated.cs"));
        var untouched = ImperativeCompiler.Run(extra, method, driver: initial.Driver);
        await Assert.That(untouched.Sources.Keys).IsEquivalentTo(initial.Sources.Keys);
        foreach (var (name, text) in initial.Sources) await Assert.That(untouched.Sources[name]).IsEqualTo(text);
        await Assert.That(Outcomes(untouched.Activate("Billing"))).IsEqualTo(Outcomes(start));
        var schema = Edits.Change(input, file, "\"reminder\", 1, \"invoice.receipt.v1\"", "\"reminder\", 2, \"invoice.receipt.v2\"");
        var upgraded = ImperativeCompiler.Run(schema, method, driver: untouched.Driver);
        var second = upgraded.Activate("Billing");
        var table = second.Service.Transitions.Single();
        await Assert.That(table.Key.Version).IsEqualTo(2);
        await Assert.That(table.StateSchema).IsEqualTo("invoice.receipt.v2");
        await Assert.That(second.Service.Digest).IsNotEqualTo(start.Service.Digest);
        await Assert.That(second.Activated.Readers.Any(r => r.Name == table.StateSchema)).IsTrue();
        await Assert.That(second.Activated.Readers.Any(r => r.Name == "invoice.receipt.v1")).IsFalse();
        var policy = Edits.Change(schema, file, "\"reminder\", 2", "\"reminder\", 3");
        policy = Edits.Change(policy, file, "FromDays(7)", "FromDays(5)");
        var scheduled = ImperativeCompiler.Run(policy, method, driver: upgraded.Driver);
        var third = scheduled.Activate("Billing");
        await Assert.That(third.Service.Transitions.Single().Nodes["payment"].Timeout).IsEqualTo(TimeSpan.FromDays(5));
        await Assert.That(third.Service.Digest).IsNotEqualTo(second.Service.Digest);
        var topology = Edits.Change(policy, file, "\"reminder\", 3", "\"reminder\", 4");
        topology = Edits.Change(topology, file, "\"unpaid\"", "\"referred\"");
        var fourth = ImperativeCompiler.Run(topology, method, driver: scheduled.Driver).Activate("Billing");
        var latest = fourth.Service.Transitions.Single();
        await Assert.That(latest.Key.Version).IsEqualTo(4);
        await Assert.That(latest.FindEdge("payment", EdgeKind.TimedOut)!.Target).IsEqualTo("referred");
        await Assert.That(latest.Nodes.ContainsKey("unpaid")).IsFalse();
        await Assert.That(fourth.Service.Digest).IsNotEqualTo(third.Service.Digest);
        await Assert.That(TraceComparison.Artifacts(fourth.Service)).IsEqualTo(
            TraceComparison.Artifacts(ImperativeCompiler.Run(topology, method).Activate("Billing").Service));
        var map = Edits.Map(topology, method);
        await Assert.That(map.Keys).IsEquivalentTo(latest.Nodes.Keys);
        await Assert.That(topology.SyntaxTrees.Last().GetText().ToString(map["referred"].SourceSpan)).Contains("referred");
    }

    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task AddingASecondInvocationKeepsExplicitKeysAndInvalidatesInference(bool method)
    {
        var input = ImperativeCompiler.Input(Edits.Counter, method ? Edits.Body : null);
        var file = method ? Edits.Body : Edits.Counter;
        if (method) input = ImperativeCompiler.Replace(input, file, ImperativeFlowTests.CounterProgram("increment"));
        else input = Edits.Change(input, file, "\"first\"", "\"increment\"");
        var root = input.SyntaxTrees.Last().GetRoot();
        var later = root.DescendantNodes().OfType<InvocationExpressionSyntax>()
            .Where(call => call.ArgumentList.Arguments.FirstOrDefault()?.Expression is LiteralExpressionSyntax
                { Token.ValueText: "second" or "third" })
            .Select(call => method ? (SyntaxNode)call.Ancestors().OfType<ExpressionStatementSyntax>().First()
                : call.Ancestors().OfType<ExpressionElementSyntax>().First());
        var single = root.RemoveNodes(later, SyntaxRemoveOptions.KeepNoTrivia)!.ToFullString();
        var one = ImperativeCompiler.Replace(input, file, single);
        var inferred = Edits.Change(one, file, "\"increment\", SequentialCatalog", "SequentialCatalog");
        var first = ImperativeCompiler.Run(inferred, method);
        var old = first.Activate("SequentialCatalog");
        var doubleUse = Edits.Change(input, file, "\"increment\", SequentialCatalog", "SequentialCatalog");
        var ambiguous = ImperativeCompiler.Run(doubleUse, method, driver: first.Driver);
        await Assert.That(ambiguous.Diagnostics.Any(d => d.Id == "BF115" && d.Severity == DiagnosticSeverity.Error)).IsTrue();
        await Assert.That(ambiguous.Sources).IsEmpty();
        var versioned = Edits.Change(input, file, ", 1, \"counter.v1\"", ", 2, \"counter.v1\"");
        var fixedUse = ImperativeCompiler.Run(versioned, method, driver: ambiguous.Driver).Activate("SequentialCatalog");
        var prior = old.Service.Transitions.Single(t => t.Key.Name == "twice");
        var twice = fixedUse.Service.Transitions.Single(t => t.Key.Name == "twice");
        await Assert.That(prior.Entry).IsEqualTo("increment");
        await Assert.That(prior.FindEdge("increment", EdgeKind.Success)!.Target).IsEqualTo("done");
        await Assert.That(twice.Entry).IsEqualTo(prior.Entry);
        await Assert.That(twice.FindEdge("increment", EdgeKind.Success)!.Target).IsEqualTo("second");
        await Assert.That(twice.FindEdge("second", EdgeKind.Success)!.Target).IsEqualTo("done");
        await Assert.That(twice.Nodes["increment"].Dispatch!.Job).IsEqualTo(twice.Nodes["second"].Dispatch!.Job);
        await Assert.That(fixedUse.Service.Coordinator.Bindings.Select(b => b.Id)).IsEquivalentTo(old.Service.Coordinator.Bindings.Select(b => b.Id));
        await Assert.That(fixedUse.Service.Worker.Jobs.Single().Handler.Id).IsEqualTo(old.Service.Worker.Jobs.Single().Handler.Id);
        await Assert.That(fixedUse.Service.Digest).IsNotEqualTo(old.Service.Digest);
    }

    [Test]
    public async Task ReorderingDisjointSignalArmsPreservesBothTargetsButGuardPrecedenceIsRejected()
    {
        var input = Edits.Invoice(true);
        var first = ImperativeCompiler.Run(input);
        var plan = ImperativeCompiler.Run(Edits.Invoice(false), false).Activate("Billing");
        var lines = input.SyntaxTrees.Last().ToString().Split('\n');
        var yes = Array.FindIndex(lines, line => line.Contains("true =>", StringComparison.Ordinal));
        var no = Array.FindIndex(lines, line => line.Contains("false =>", StringComparison.Ordinal));
        (lines[yes], lines[no]) = (lines[no], lines[yes]);
        var swapped = ImperativeCompiler.Replace(input, Edits.Body, string.Join('\n', lines));
        var reordered = ImperativeCompiler.Run(swapped, driver: first.Driver);
        var after = reordered.Activate("Billing");
        await Assert.That(TraceComparison.Artifacts(after.Service)).IsEqualTo(TraceComparison.Artifacts(plan.Service));
        await Assert.That(Outcomes(after)).IsEqualTo(Outcomes(plan));
        var map = Edits.Map(swapped, true);
        await Assert.That(map["unpaid"].SourceSpan.Start).IsLessThan(map["settled"].SourceSpan.Start);
        var guarded = Edits.Change(swapped, Edits.Body, "false =>", "_ when !payment.Received =>");
        var invalid = ImperativeCompiler.Run(guarded, driver: reordered.Driver);
        await Assert.That(invalid.Diagnostics.Any(d => d.Id == "BF124" && d.Location.SourceTree == guarded.SyntaxTrees.Last())).IsTrue();
        await Assert.That(invalid.Sources).IsEmpty();
        var restored = ImperativeCompiler.Run(input, driver: invalid.Driver).Activate("Billing");
        await Assert.That(restored.Service.Digest).IsEqualTo(after.Service.Digest);
    }

    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task RepeatedKeysNeverSilentlyAcquireOrdinals(bool method)
    {
        var input = Edits.Invoice(method);
        var file = method ? Edits.Body : Edits.Plan;
        var first = ImperativeCompiler.Run(input, method);
        var duplicateTerminal = Edits.Change(input, file, "\"unpaid\"", "\"settled\"");
        var terminal = ImperativeCompiler.Run(duplicateTerminal, method, driver: first.Driver);
        await Assert.That(terminal.Sources).IsEmpty();
        await Assert.That(terminal.Diagnostics.Any(d => d.Id == (method ? "BF115" : "BF116") && d.Severity == DiagnosticSeverity.Error &&
            d.Location.GetLineSpan().Path == file)).IsTrue();
        var marker = method ? "var payment =" : "AwaitSignal(\"payment\"";
        var extra = method
            ? "var earlier = await workflow.WaitForSignalAsync(\"payment\", Billing.Payment, TimeSpan.FromDays(1));"
            : "AwaitSignal(\"payment\", Billing.Payment, InvoiceBindings.Paid),";
        var repeated = Edits.Change(input, file, marker, extra + "\n        " + marker);
        var signal = ImperativeCompiler.Run(repeated, method, driver: first.Driver);
        await Assert.That(signal.Sources).IsEmpty();
        await Assert.That(signal.Diagnostics.Any(d => d.Id == (method ? "BF121" : "BF116") && d.Severity == DiagnosticSeverity.Error && d.Location.GetLineSpan().Path == file)).IsTrue();
        var keyed = Edits.Change(input, file, marker,
            extra.Replace("\"payment\"", "\"deposit\"", StringComparison.Ordinal) + "\n        " + marker);
        var two = ImperativeCompiler.Run(keyed, method, driver: signal.Driver);
        if (method)
        {
            await Assert.That(two.Sources).IsEmpty();
            await Assert.That(two.Diagnostics.Any(d => d.Id == "BF121")).IsTrue();
        }
        else
        {
            var table = two.Activate("Billing").Service.Transitions.Single();
            await Assert.That(table.FindEdge("deposit", EdgeKind.Signaled)!.Target).IsEqualTo("payment");
            await Assert.That(table.FindEdge("payment", EdgeKind.Signaled)!.Target).IsEqualTo("settled");
        }
    }

    /// <remarks>Case edges preserve evaluation order in the portable graph. A permutation
    /// changes the digest even when each guard recognizes just one disjoint value.</remarks>
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task EnumCaseOrderAffectsTheDigestWithoutChangingGuardIdentities(bool method)
    {
        var input = Edits.Routes(method, false);
        var first = ImperativeCompiler.Run(input, method);
        var original = first.Activate("OrderCatalog");
        var reordered = Edits.Routes(method, true);
        var next = ImperativeCompiler.Run(reordered, method, driver: first.Driver).Activate("OrderCatalog");
        var paired = ImperativeCompiler.Run(Edits.Routes(!method, true), !method).Activate("OrderCatalog");
        await Assert.That(TraceComparison.Artifacts(next.Service)).IsEqualTo(TraceComparison.Artifacts(paired.Service));
        await Assert.That(next.Service.Digest).IsNotEqualTo(original.Service.Digest);
        var ambiguous = Edits.Change(reordered, reordered.SyntaxTrees.Last().FilePath,
            "OrderBindings.Destination.Decline", "OrderBindings.Destination.Accept");
        var refusal = ImperativeCompiler.Run(ambiguous, method, driver: first.Driver);
        await Assert.That(refusal.Sources).IsEmpty();
        await Assert.That(refusal.Diagnostics.Any(d => d.Id == (method ? "BF124" : "BF118"))).IsTrue();
        var originalCases = original.Service.Transitions.Single().Nodes["decision"].Edges;
        var changedCases = next.Service.Transitions.Single().Nodes["decision"].Edges;
        await Assert.That(changedCases.First().Label).IsEqualTo("declined");
        await Assert.That(originalCases.First().Label).IsEqualTo("authorized");
        foreach (var edge in originalCases)
        {
            var changed = changedCases.Single(e => e.Label == edge.Label);
            await Assert.That(changed.Function?.Id).IsEqualTo(edge.Function?.Id);
            await Assert.That(changed.Target).IsEqualTo(edge.Target);
        }

        foreach (var (payment, expected) in new (Payment, string)[]
        {
            (new Payment(new Authorization("accepted")), "paid"),
            (new Payment(new Decline("rejected")), "refused"),
            (new Payment(new Review("unknown")), "manual"),
        })
        {
            var state = Probe.Json(Probe.Open with { Decision = payment });
            foreach (var assembly in new[] { original, next, paired })
            {
                var edges = assembly.Service.Transitions.Single().Nodes["decision"].Edges;
                var chosen = edges.First(e => e.Kind == EdgeKind.Otherwise || assembly.Invoke(e.Function!.Id, state).GetBoolean());
                await Assert.That(chosen.Target).IsEqualTo(expected);
            }
        }
    }

    private static string Outcomes(ProbeActivation code)
    {
        var state = code.Invoke("invoice.sent", Probe.Json(Probe.Issued), Probe.Json(Probe.Sent));
        return JsonSerializer.Serialize(new
        {
            paid = code.Invoke("invoice.paid", state, Probe.Json(Probe.Amount)),
            late = code.Invoke("invoice.overdue", state),
        });
    }
}
