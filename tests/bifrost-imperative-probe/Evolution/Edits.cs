extern alias probe;

using System.Security.Cryptography;
using System.Text;
using System.Text.Json;
using Bifrost.Execution.Continuation;
using DeclarationInterpreter = probe::Bifrost.Generators.Services.DeclarationInterpreter;
using Bifrost.ImperativeProbe;
using Bifrost.Services.Compilation;
using Reader = probe::Bifrost.Generators.Services.DeclarationReader;

namespace Bifrost.Imperative.Tests;

internal static class Edits
{
    internal const string Plan = "Controls/Invoice.cs";
    internal const string Body = "Invoice/Reminder.cs";
    internal const string Counter = "Controls/Sequential.cs";

    internal static CSharpCompilation Invoice(bool method) => ImperativeCompiler.Input(Plan, method ? Body : null);

    internal static CSharpCompilation Change(CSharpCompilation input, string file, string from, string to)
    {
        var text = input.SyntaxTrees.Single(t => t.FilePath == file).ToString();
        if (!text.Contains(from, StringComparison.Ordinal)) throw new ArgumentException("No matching edit.", nameof(from));
        return ImperativeCompiler.Replace(input, file, text.Replace(from, to, StringComparison.Ordinal));
    }

    internal static CSharpCompilation Move(CSharpCompilation input, bool method)
    {
        var tree = input.SyntaxTrees.Last();
        var source = tree.ToString().Replace("TimeSpan.FromDays(3)", "\n            TimeSpan.FromDays( 3 )", StringComparison.Ordinal);
        if (method)
        {
            source = source.Replace("var receipt =", "var message =", StringComparison.Ordinal)
                .Replace("Receipt = receipt", "Receipt = message", StringComparison.Ordinal)
                .Replace("var payment =", "var outcome =", StringComparison.Ordinal)
                .Replace("payment.", "outcome.", StringComparison.Ordinal);
        }
        else
        {
            source = source.Replace("int payment)", "int amount)", StringComparison.Ordinal)
                .Replace(" - payment,", " - amount,", StringComparison.Ordinal);
        }

        return input.ReplaceSyntaxTree(tree, CSharpSyntaxTree.ParseText("// Relocated invoice\n\n" + source, (CSharpParseOptions)tree.Options, "Moved/Billing.cs"));
    }

    internal static IReadOnlyDictionary<string, Location> Map(CSharpCompilation input, bool method)
    {
        if (method) return Reader.Lower(input, CancellationToken.None).Nodes[input.SyntaxTrees.Last()];
        var type = input.GetTypeByMetadataName("Bifrost.ImperativeProbe.Billing")!;
        var interpreter = new DeclarationInterpreter(input, null, CancellationToken.None);
        _ = interpreter.CompileRoutes(type, [.. type.GetAttributes().Where(a => a.AttributeClass!.Name == "IncludesWorkflowAttribute")],
            new Dictionary<probe::Bifrost.Generators.ServiceModel.VersionedKey, probe::Bifrost.Generators.ServiceModel.ServiceDefinition>());
        return interpreter.WorkflowNodeLocations.Single().Value.ToDictionary(p => p.Key, p => p.Value.ToLocation());
    }

    internal static CSharpCompilation Routes(bool method, bool reverse)
    {
        const string orders = "Controls/Order.cs";
        string Route(string value, string label, string terminal) => method
            ? $"case OrderBindings.Destination.{value}: workflow.Label(\"{label}\"); return workflow.Finish(\"{terminal}\", state);"
            : $"When(OrderBindings.Destination.{value}, \"{label}\", [Finish(\"{terminal}\")]),";
        var accept = Route("Accept", "authorized", "paid");
        var decline = Route("Decline", "declined", "refused");
        var review = Route("Review", "requires-review", "manual");
        var cases = string.Join("\n", reverse ? decline : accept, reverse ? accept : decline, review);
        var input = ImperativeCompiler.Input(orders, method ? Body : null);
        if (method)
        {
            return ImperativeCompiler.Replace(input, Body, $$"""
                using System;
                using Bifrost.Services;
                using Bifrost.Experimental;
                namespace Bifrost.ImperativeProbe;
                internal sealed class Pay : IWorkflow<Order>
                {
                    [DurableBody("pay", 1, "order.v1")]
                    private static async WorkflowTask<Order> ExecuteAsync(WorkflowContext workflow, Order state)
                    {
                        await workflow.DelayAsync("start", TimeSpan.FromDays(1));
                        switch (workflow.Route("decision", OrderBindings.Choose(state)))
                        {
                            {{cases}}
                            default: return workflow.Unreachable<Order>();
                        }
                    }
                }
                """);
        }

        var control = input.SyntaxTrees.Single().ToString();
        return ImperativeCompiler.Replace(input, orders, control[..control.IndexOf("        Dispatch(", StringComparison.Ordinal)] + $$"""
                    Delay("start", TimeSpan.FromDays(1)),
                    Branch("decision", OrderBindings.Choose, [{{cases}}]),
                ];
            }
            #endif
            """);
    }

    internal static string Hash(string text) => Convert.ToHexStringLower(SHA256.HashData(Encoding.UTF8.GetBytes(text)));

    internal static WorkflowActivation Deploy(ProbeActivation assembly)
    {
        var graph = assembly.Service;
        var adapter = assembly.Activated;
        var job = graph.Worker.Jobs.Single();
        var manifest = ActivationManifest.Create(graph.Coordinator, graph.Worker, adapter.ArtifactDigest,
            adapter.Bindings, adapter.Readers,
            [new ActivatedJobExecutable(job.Key, job.Handler.Id, Hash("worker"), Hash("send"), Hash("input"), Hash("receipt"))],
            JsonSerializer.SerializeToElement(new { }));
        return new WorkflowActivation(manifest, graph.Coordinator, adapter);
    }

    // Authored directly in the interchange format. Neither declaration compiler builds this fixture.
    internal const string InvoiceGraph = """
        {
          "formatVersion": 1, "serviceKey": "billing",
          "pools": [{"key":"billing","ordering":"TenantRotation","capacity":64,"perTenantConcurrency":1,
                     "minimumCapacity":1,"maximumCapacity":64}],
          "jobs": [{"key":{"name":"send","version":1},"pool":"billing","recovery":"Idempotent",
                    "inputSchema":"durable.value","resultSchema":"reminder.receipt.v1",
                    "handler":{"id":"billing.send","inputSchemas":["durable.value"],"outputSchema":"reminder.receipt.v1"}}],
          "workflows": [{
            "key":{"name":"reminder","version":1}, "stateSchema":"invoice.receipt.v1","entry":"grace","nodes":[
              {"kind":"Sleep","key":"grace","timeout":"3.00:00:00","edges":[{"kind":"Next","label":"next","target":"send"}]},
              {"kind":"Dispatch","key":"send",
               "retry":{"maxAttempts":3,"delay":"00:00:00"},
               "dispatch":{"job":{"name":"send","version":1},
                           "request":{"id":"invoice.balance","inputSchemas":["invoice.receipt.v1"],"outputSchema":"durable.value"},
                           "deadline":{"id":"invoice.deadline","inputSchemas":["invoice.receipt.v1"],"outputSchema":"bifrost.instant.v1"}},
               "edges":[
                 {"kind":"Success","label":"success","target":"payment",
                  "function":{"id":"invoice.sent","inputSchemas":["invoice.receipt.v1","reminder.receipt.v1"],"outputSchema":"invoice.receipt.v1"}},
                 {"kind":"Failure","label":"failure",
                  "function":{"id":"invoice.failed","inputSchemas":["invoice.receipt.v1","bifrost.failure.v1"],"outputSchema":"invoice.receipt.v1"}},
                 {"kind":"Cancelled","label":"cancelled",
                  "function":{"id":"invoice.cancelled","inputSchemas":["invoice.receipt.v1","bifrost.cancellation.v1"],"outputSchema":"invoice.receipt.v1"}},
                 {"kind":"Superseded","label":"superseded",
                  "function":{"id":"invoice.superseded","inputSchemas":["invoice.receipt.v1","bifrost.supersession.v1"],"outputSchema":"invoice.receipt.v1"}},
                 {"kind":"ReviewRequired","label":"review-required",
                  "function":{"id":"invoice.review","inputSchemas":["invoice.receipt.v1","bifrost.review-required.v1"],"outputSchema":"invoice.receipt.v1"}}
               ]},
              {"kind":"Signal","key":"payment","timeout":"7.00:00:00","signal":{"signalName":"payment","payloadSchema":"durable.value"},
               "edges":[
                 {"kind":"Signaled","label":"signaled","target":"settled",
                  "function":{"id":"invoice.paid","inputSchemas":["invoice.receipt.v1","durable.value"],"outputSchema":"invoice.receipt.v1"}},
                 {"kind":"TimedOut","label":"timed-out","target":"unpaid",
                  "function":{"id":"invoice.overdue","inputSchemas":["invoice.receipt.v1"],"outputSchema":"invoice.receipt.v1"}}
               ]},
              {"kind":"End","key":"settled","edges":[]},
              {"kind":"End","key":"unpaid","edges":[]}
            ]
          }],
          "schedules":[],"imports":[],"requiredCapabilities":[],"roleContracts":[]
        }
        """;
}
