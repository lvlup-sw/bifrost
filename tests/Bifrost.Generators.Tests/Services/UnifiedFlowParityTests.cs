// =============================================================================
// <copyright file="UnifiedFlowParityTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Collections.Immutable;
using System.Security.Cryptography;
using System.Text;
using System.Text.Json;
using System.Text.Json.Nodes;
using System.Text.Json.Serialization.Metadata;
using Bifrost.Execution;
using Bifrost.Execution.Continuation;
using Bifrost.Models;
using Bifrost.Services;
using Bifrost.Services.Compilation;
using Bifrost.Services.Routes;
using Microsoft.CodeAnalysis.CSharp.Syntax;
using Microsoft.CodeAnalysis.Diagnostics;
using Microsoft.CodeAnalysis.Text;

namespace Bifrost.Generators.Tests.Services;

/// <summary>
/// Verifies byte-for-byte <see cref="CompiledService.PortableJson"/>, <see cref="CompiledService.Digest"/>,
/// role manifest, approval review parity, and live runtime AST fidelity for <see cref="Workflow{TState}"/>.
/// </summary>
public sealed class UnifiedFlowParityTests
{
    private const string ControlContracts = """
        using System;

        using Bifrost.Execution;
        using Bifrost.Services;
        using Bifrost.Services.Routes;

        namespace Bifrost.SleepAndSignals;

        internal sealed record InvoiceState(
            string InvoiceId,
            string Customer,
            decimal AmountDue,
            DateTimeOffset Deadline,
            string Status = "issued",
            string? ReminderMessageId = null,
            decimal AmountPaid = 0,
            string? PendingReview = null);

        internal sealed record ReminderRequest(string InvoiceId, string Customer, decimal AmountDue);

        internal sealed record ReminderReceipt(string MessageId, DateTimeOffset SentAt);

        internal sealed record PaymentReceived(decimal Amount, string Reference);

        internal static class InvoiceBindings
        {
            [Binding("invoice.build-reminder")]
            public static ReminderRequest BuildReminder(InvoiceState state) => new(state.InvoiceId, state.Customer, state.AmountDue);

            [Binding("invoice.deadline")]
            public static DateTimeOffset ReadDeadline(InvoiceState state) => state.Deadline;

            [Binding("invoice.apply-reminder")]
            public static InvoiceState ApplyReminder(InvoiceState state, ReminderReceipt receipt) =>
                state with { Status = "reminded", ReminderMessageId = receipt.MessageId, PendingReview = null };

            [Binding("invoice.await-review")]
            public static InvoiceState AwaitReview(InvoiceState state, DispatchReviewRequired review) =>
                state with { Status = "awaiting-review", PendingReview = review.Code };
        """;

    private const string ControlCatalog = """
        [Service("invoice-reminders")]
        [IncludesWorkflow<InvoiceReminderWorkflow>]
        internal static partial class ReminderCatalog
        {
            internal const string StateSchemaId = "invoice.state.v1";
            internal const string ReminderInSchemaId = "invoice.reminder.request.v1";
            internal const string ReminderOutSchemaId = "invoice.reminder.receipt.v1";
            internal const string PaymentSchemaId = "billing.payment-received.v1";
            internal const string PaymentSignal = "billing.payment-received";

            public static ServiceOptions Options { get; } = new() { NormalizationVersion = 2 };

            public static Pool Billing { get; } = new("billing") { PerTenantConcurrency = 4 };

            public static MessageContract<PaymentReceived> PaymentContract { get; } = new(PaymentSchemaId, 1);

            public static Job<ReminderRequest, ReminderReceipt> SendReminder { get; } =
                new("send-reminder", 1)
                {
                    InputSchema = ReminderInSchemaId,
                    ResultSchema = ReminderOutSchemaId,
                    Pool = Billing,
                    HandlerKey = "billing.send-reminder",
                    Recovery = JobRecovery.Idempotent,
                };
        }
        """;

    private const string InvoiceReducers = """
            [Binding("invoice.reminder-failed")]
            public static InvoiceState MarkReminderFailed(InvoiceState state, DispatchFailure failure) =>
                state with { Status = "reminder-failed", PendingReview = null };

            [Binding("invoice.reminder-cancelled")]
            public static InvoiceState MarkReminderCancelled(InvoiceState state, DispatchCancellation cancellation) =>
                state with { Status = "reminder-cancelled", PendingReview = null };

            [Binding("invoice.apply-payment")]
            public static InvoiceState ApplyPayment(InvoiceState state, PaymentReceived payment) =>
                state with { Status = "paid", AmountPaid = state.AmountPaid + payment.Amount };

            [Binding("invoice.mark-overdue")]
            public static InvoiceState MarkOverdue(InvoiceState state) => state with { Status = "overdue" };

            [Binding("invoice.select-cooldown")]
            public static TimeSpan SelectCooldown(InvoiceState state) => TimeSpan.FromDays(state.AmountDue >= 1_000m ? 1 : 2);
        }
        """;

    private const string InvoiceFlow = """
        [Workflow("invoice-reminder", 1, ReminderCatalog.StateSchemaId)]
        internal sealed class InvoiceReminderWorkflow : Workflow<InvoiceState>
        {
            internal const int GraceDays = 3;
            internal const int PaymentWindowDays = 7;

            public override WorkflowPlan<InvoiceState> Flow =>
            [
                Delay("grace-period", TimeSpan.FromDays(GraceDays)),
                Dispatch(
                    "send-reminder",
                    ReminderCatalog.SendReminder,
                    InvoiceBindings.BuildReminder,
                    InvoiceBindings.ReadDeadline,
                    InvoiceBindings.ApplyReminder,
                    onFailure: InvoiceBindings.MarkReminderFailed,
                    onCancelled: InvoiceBindings.MarkReminderCancelled,
                    onReviewRequired: InvoiceBindings.AwaitReview,
                    policy: new(Retry: new RetryPolicy(3, TimeSpan.Zero))),
                AwaitSignal<PaymentReceived>(
                    "await-payment",
                    ReminderCatalog.PaymentSignal,
                    ReminderCatalog.PaymentContract,
                    InvoiceBindings.ApplyPayment,
                    timeout: TimeSpan.FromDays(PaymentWindowDays),
                    onTimedOut: InvoiceBindings.MarkOverdue,
                    ifTimedOut:
                    [
                        Delay("collections-cooldown", InvoiceBindings.SelectCooldown),
                        Finish("sent-to-collections"),
                    ]),
                Finish("paid"),
            ];
        }
        """;

    private const string DispatchFlow = """
        [Workflow("dispatch-control", 1, ReminderCatalog.StateSchemaId)]
        internal sealed class InvoiceReminderWorkflow : Workflow<InvoiceState>
        {
            internal const int GraceDays = 3;
            internal const int PaymentWindowDays = 7;

            public override WorkflowPlan<InvoiceState> Flow =>
            [
                Dispatch("first", ReminderCatalog.SendReminder, InvoiceBindings.BuildReminder,
                    InvoiceBindings.ReadDeadline, InvoiceBindings.ApplyReminder, onReviewRequired: InvoiceBindings.AwaitReview),
                Dispatch("second", ReminderCatalog.SendReminder, InvoiceBindings.BuildReminder,
                    InvoiceBindings.ReadDeadline, InvoiceBindings.ApplyReminder, onReviewRequired: InvoiceBindings.AwaitReview),
                Dispatch("third", ReminderCatalog.SendReminder, InvoiceBindings.BuildReminder,
                    InvoiceBindings.ReadDeadline, InvoiceBindings.ApplyReminder, onReviewRequired: InvoiceBindings.AwaitReview),
                Finish("done"),
            ];
        }
        """;

    private const string ExplicitInvoiceSource = ControlContracts + "\n" + InvoiceReducers + "\n" + InvoiceFlow + "\n" + ControlCatalog;
    private const string ExplicitDispatchSource = ControlContracts + "\n}\n" + DispatchFlow + "\n" + ControlCatalog;

    private const string FragmentDispatchSource = """
        using static Bifrost.SleepAndSignals.InvoiceBindings;

        """ + ControlContracts + "\n}\n" + """
        [Workflow("dispatch-control", 1, ReminderCatalog.StateSchemaId)]
        internal sealed class InvoiceReminderWorkflow : Workflow<InvoiceState>
        {
            private static WorkflowPlan<InvoiceState> Reminders =>
            [
                Dispatch("first", ReminderCatalog.SendReminder, BuildReminder, ReadDeadline, ApplyReminder, onReviewRequired: AwaitReview),
                Dispatch("second", ReminderCatalog.SendReminder, BuildReminder, ReadDeadline, ApplyReminder, onReviewRequired: AwaitReview),
                Dispatch("third", ReminderCatalog.SendReminder, BuildReminder, ReadDeadline, ApplyReminder, onReviewRequired: AwaitReview),
            ];

            public override WorkflowPlan<InvoiceState> Flow => [.. Reminders, Finish("done")];
        }
        """ + "\n" + ControlCatalog;

    private static readonly string Repository = FindRepository();
    private static readonly JsonNode Vocabulary = JsonNode.Parse(File.ReadAllText(Path.Combine(Repository, "eng/api/workflow-vocabulary.yml")))!;

    /// <summary>Removes the JSON context because this fixture runs only the Bifrost generator.</summary>
    private static string InvoiceSample()
    {
        var source = File.ReadAllText(Path.Combine(Repository, "samples/Bifrost.SleepAndSignals/InvoiceReminderWorkflow.cs"));
        var root = CSharpSyntaxTree.ParseText(source).GetRoot();
        var context = root.DescendantNodes().OfType<ClassDeclarationSyntax>().Single(type => type.Identifier.Text == "ReminderJson");
        return "using System;\n" + root.RemoveNode(context, SyntaxRemoveOptions.KeepNoTrivia)!.ToFullString();
    }

    private static string Fixture(string name) =>
        File.ReadAllText(Path.Combine(AppContext.BaseDirectory, "Services", "RouteFixtures", name));

    [Test]
    [Arguments(true, "Coordinator", "9a2d3855bff400279ada8b379bd076dcb4682e360726e999d179cf4677a680b6")]
    [Arguments(true, "Dispatcher", "37da8e5906e68154f05c092081fe0c31807721d3c92693fc353ea67273cb0b24")]
    [Arguments(true, "Worker", "b754a08f26c375da0f18844ffa46d3e2d00dd472db2d449c09058a238bfafdd4")]
    [Arguments(false, "Coordinator", "f4d77179b295a758c2d2b2481c9d7a1f873b6c1a5ff4c73ce90558360922dd40")]
    [Arguments(false, "Dispatcher", "38f7e5e6fd85ba20d49d89b8d15e640571d3e27ac77b27404ee8977808ad30a6")]
    [Arguments(false, "Worker", "20263816dcfd7ac62a94926b6826b2a10c12d72a2a2a95c90688bab8ec964ef2")]
    public async Task ExplicitControlsPreserveRoleArtifactsAndTransitions(bool invoice, string role, string manifestHash)
    {
        var source = invoice ? ExplicitInvoiceSource : ExplicitDispatchSource;
        var result = GenerateWithOutput(role, source, out var compilation);
        await Assert.That(result.Diagnostics).IsEmpty();
        var json = PortableJson(result);
        var compiled = ServiceCompiler.CompileJson(json).Service!;
        var digest = invoice
            ? "685f60fac4bd9255ae6d2bd6596649f008690d2941b0ca5eacaeae80b9d86268"
            : "4c8cfd47051c2b3a3766b72dd4c2361e87e0d4b2a2cd50444ed13743e36ecef6";
        await Assert.That(compiled.PortableJson).IsEqualTo(json);
        await Assert.That(compiled.Digest).IsEqualTo(digest);
        await Assert.That(Hash(json)).IsEqualTo(digest);

        var manifest = ManifestJson(result);
        await Assert.That(Hash(manifest)).IsEqualTo(manifestHash);
        var generatedNames = result.GeneratedTrees.SelectMany(tree => DeclarationNames(compilation, tree)).ToArray();
        await Assert.That(generatedNames).IsNotEmpty();
        await Assert.That(generatedNames.Where(Forbidden)).IsEmpty();

        var bindings = compiled.Coordinator.Bindings.Select(binding => binding.Id);
        string[] shared = ["invoice.apply-reminder", "invoice.await-review", "invoice.build-reminder", "invoice.deadline"];
        string[] expected = invoice
            ? ["invoice.apply-payment", .. shared, "invoice.mark-overdue", "invoice.reminder-cancelled", "invoice.reminder-failed", "invoice.select-cooldown"]
            : shared;
        await Assert.That(bindings).IsEquivalentTo(expected);

        var flow = compiled.Transitions.Single();
        await Assert.That(flow.Entry).IsEqualTo(invoice ? "grace-period" : "first");
        await Assert.That(flow.Nodes.Count).IsEqualTo(invoice ? 6 : 4);
        var path = invoice ? new[] { "send-reminder", "await-payment" } : ["first", "second", "third", "done"];
        foreach (var (current, next) in path.Zip(path.Skip(1)))
        {
            await Assert.That(flow.Nodes[current].Kind).IsEqualTo(NodeKind.Dispatch);
            await Assert.That(flow.FindEdge(current, EdgeKind.Success)!.Target).IsEqualTo(next);
            foreach (var kind in new[] { EdgeKind.Failure, EdgeKind.Cancelled, EdgeKind.Superseded, EdgeKind.ReviewRequired })
            {
                await Assert.That(flow.FindEdge(current, kind)!.Target).IsNull();
            }
        }

        if (invoice)
        {
            await Assert.That(flow.FindEdge("grace-period", EdgeKind.Next)!.Target).IsEqualTo("send-reminder");
            await Assert.That(flow.FindEdge("await-payment", EdgeKind.Signaled)!.Target).IsEqualTo("paid");
            await Assert.That(flow.FindEdge("await-payment", EdgeKind.TimedOut)!.Target).IsEqualTo("collections-cooldown");
            await Assert.That(flow.FindEdge("collections-cooldown", EdgeKind.Next)!.Target).IsEqualTo("sent-to-collections");
        }

        var terminal = flow.Nodes[invoice ? "paid" : "done"];
        await Assert.That(terminal.Kind).IsEqualTo(NodeKind.End);
        await Assert.That(terminal.Emit).IsNull();

        await Assert.That(AuthoringCounts(compilation)).IsEqualTo(invoice ? (6, 9, 9, 1) : (4, 4, 4, 0));
    }

    private static string ManifestJson(GeneratorDriverRunResult result) =>
        CSharpSyntaxTree.ParseText(RoleArtifact(result)).GetRoot().DescendantNodes()
            .OfType<VariableDeclaratorSyntax>().Single(v => v.Identifier.ValueText == "RoleManifestJson")
            .Initializer!.Value.GetFirstToken().ValueText;

    private static (int Keys, int Attributes, int Methods, int Policies) AuthoringCounts(Compilation compilation)
    {
        var declarations = compilation.SyntaxTrees.First().GetRoot().DescendantNodes().ToArray();
        var methods = declarations.OfType<MethodDeclarationSyntax>().Count();
        var attributes = declarations.OfType<AttributeSyntax>().Count(attribute => attribute.Name.ToString() == "Binding");
        var arguments = declarations.OfType<ArgumentSyntax>().Count(argument => argument.NameColon?.Name.Identifier.Text == "policy");
        var keys = declarations.OfType<InvocationExpressionSyntax>().Count(invocation =>
            invocation.ArgumentList.Arguments.FirstOrDefault()?.Expression.IsKind(SyntaxKind.StringLiteralExpression) == true);
        return (keys, attributes, methods, arguments);
    }

    [Test]
    [Arguments(true, "Coordinator")]
    [Arguments(true, "Dispatcher")]
    [Arguments(true, "Worker")]
    [Arguments(false, "Coordinator")]
    [Arguments(false, "Dispatcher")]
    [Arguments(false, "Worker")]
    public async Task MigratedControlsRetainPlansAndRoleManifests(bool invoice, string role)
    {
        var original = RunForRole(role, invoice ? ExplicitInvoiceSource : ExplicitDispatchSource);
        var migrated = GenerateWithOutput(role, invoice ? InvoiceSample() : FragmentDispatchSource, out var compilation);
        await Assert.That(migrated.Diagnostics).IsEmpty();
        await Assert.That(PortableJson(migrated)).IsEqualTo(PortableJson(original));
        await Assert.That(ManifestJson(migrated)).IsEqualTo(ManifestJson(original));
        await Assert.That(AuthoringCounts(compilation)).IsEqualTo(invoice ? (5, 9, 1, 0) : (4, 4, 4, 0));
    }

    [Test]
    [Arguments(true)]
    [Arguments(false)]
    public async Task RecompiledControlsPinDifferentExecutablesButPreserveEffects(bool invoice)
    {
        var original = Activate(invoice ? ExplicitInvoiceSource : ExplicitDispatchSource);
        var migrated = Activate(invoice ? InvoiceSample() : FragmentDispatchSource);
        await Assert.That(migrated.Manifest.GraphDigest).IsEqualTo(original.Manifest.GraphDigest);
        await Assert.That(migrated.Manifest.CoordinatorArtifact).IsNotEqualTo(original.Manifest.CoordinatorArtifact);
        await Assert.That(migrated.Manifest.Identity).IsNotEqualTo(original.Manifest.Identity);
        await Assert.That(migrated.Manifest.Workers.SequenceEqual(original.Manifest.Workers)).IsTrue();
        var initial = JsonSerializer.SerializeToElement(new
        {
            invoiceId = "INV-001", customer = "acme", amountDue = 1250m, deadline = DateTimeOffset.MaxValue,
        });
        if (!invoice)
        {
            var expected = await DispatchTrace(original.Service, original.Adapter, initial);
            var actual = await DispatchTrace(migrated.Service, migrated.Adapter, initial);
            await Assert.That(actual.SequenceEqual(expected)).IsTrue();
            return;
        }

        foreach (var binding in original.Service.Coordinator.Bindings)
        {
            object? payload = binding.Id switch
            {
                "invoice.apply-reminder" => new { messageId = "receipt", sentAt = DateTimeOffset.UnixEpoch },
                "invoice.await-review" => new { code = "review" },
                "invoice.reminder-failed" => new { code = "failure" },
                "invoice.reminder-cancelled" => new { reason = "cancelled" },
                "invoice.apply-payment" => new { amount = 1250m, reference = "ref" },
                _ => null,
            };
            ImmutableArray<JsonElement> args = payload is null ? [initial] : [initial, JsonSerializer.SerializeToElement(payload)];
            var expected = original.Adapter.Invoke(binding, args);
            await Assert.That(migrated.Adapter.Invoke(binding, args).GetRawText()).IsEqualTo(expected.GetRawText());
        }
    }

    private static (CompiledService Service, IContinuationBindings Adapter, ActivationManifest Manifest) Activate(string source)
    {
        var result = GenerateWithOutput("Coordinator", source, out var compilation);
        using var stream = new MemoryStream();
        var emitted = compilation.WithOptions(compilation.Options.WithDeterministic(true)).Emit(stream);
        if (!emitted.Success || result.Diagnostics.Any())
        {
            throw new InvalidOperationException(string.Join("\n", result.Diagnostics.Concat(emitted.Diagnostics)));
        }

        var image = stream.ToArray();
        var assembly = System.Reflection.Assembly.Load(image);
        var service = ServiceCompiler.CompileJson(PortableJson(result)).Service!;
        var generated = assembly.GetType("Bifrost.SleepAndSignals.ReminderCatalogContinuationBindings", throwOnError: true)!;
        var adapter = (IContinuationBindings)Activator.CreateInstance(generated, JsonSerializerOptions.Web)!;
        var digest = Convert.ToHexStringLower(SHA256.HashData(image));
        var activated = (IActivatedContinuationBindings)generated.GetMethod("Activate")!.Invoke(adapter, [service.Coordinator, digest])!;
        var worker = Hash("unchanged reminder worker");
        var manifest = ActivationManifest.Create(service.Coordinator, service.Worker, digest, activated.Bindings, activated.Readers,
            service.Worker.Jobs.Select(job => new ActivatedJobExecutable(job.Key, job.Handler.Id, worker, worker, worker, worker)),
            JsonSerializer.SerializeToElement(new { environment = "local" }));
        return (service, adapter, manifest);
    }

    private static async Task<List<string>> DispatchTrace(CompiledService service, IContinuationBindings adapter, JsonElement initial)
    {
        var trace = new List<string>();
        var job = new TypedJob<JsonElement, JsonElement>(new VersionedKey("send-reminder", 1),
            new("invoice.reminder.request.v1"), new("invoice.reminder.receipt.v1"));
        var metadata = (JsonTypeInfo<JsonElement>)JsonSerializerOptions.Web.GetTypeInfo(typeof(JsonElement));
        var worker = new WorkerBindings(service.Worker, service.Digest).Bind(job, "billing.send-reminder", (_, request, _) =>
        {
            trace.Add(request.GetRawText());
            return ValueTask.FromResult(JsonSerializer.SerializeToElement(new { messageId = $"sent-{trace.Count}", sentAt = DateTimeOffset.UnixEpoch }));
        }).Build();
        await using var dispatcher = new LocalDispatcher(service.Dispatcher, worker, service.Digest,
            new Dictionary<string, LocalPoolLimits> { ["billing"] = new() { Pending = 16, PendingPerTenant = 16, Concurrency = 4 } });
        var runner = new LocalWorkflowRunner(service, adapter, dispatcher, new LocalWorkflowJobs().Bind(job, metadata, metadata));
        var result = await runner.RunJsonAsync(new VersionedKey("dispatch-control", 1),
            new LocalWorkflowScope { Tenant = "contoso", Scope = "INV-001" }, initial);
        await Assert.That(result.Outcome).IsEqualTo(EdgeKind.Success);
        await Assert.That(trace.Count).IsEqualTo(3);
        await Assert.That(result.State.GetProperty("reminderMessageId").GetString()).IsEqualTo("sent-3");
        trace.Add(result.State.GetRawText());
        return trace;
    }

    [Test]
    public async Task CompiledDeclarationsIncludeProtectedExtensionsAndGeneratedHandles()
    {
        const string source = """
            using System.Threading.Tasks;
            using Bifrost.Services;
            using Bifrost.Services.Routes;

            public abstract class Author : Workflow<int>
            {
                protected static WorkflowPlan<int> DispatchAsync() => [];
                protected static WorkflowPlan<int> Prepare() => [];
                private static WorkflowPlan<int> PrivateGraph() => [];
            }

            public static class Helpers
            {
                public static WorkflowPlan<int> ConnectEdge(this WorkflowPlan<int> plan) => plan;
                public static WorkflowPlan<int> Prepare(this WorkflowPlan<int> plan) => plan;
                public static void AddVertex(this SuccessRoute<int> route) { }
                public static Task RunAsync() => Task.CompletedTask;
            }

            namespace Bifrost.Ontology
            {
                public static class Graph
                {
                    public static void Edge() { }
                }
            }
            """;
        var result = GenerateWithOutput("Coordinator", source, out var compilation);
        await Assert.That(result.Diagnostics).IsEmpty();
        var names = DeclarationNames(compilation, compilation.SyntaxTrees.First()).ToArray();
        await Assert.That(names.Where(Forbidden)).IsEquivalentTo(["DispatchAsync", "ConnectEdge", "AddVertex"]);
        await Assert.That(names.Where(name => !Forbidden(name))).IsEquivalentTo(["Prepare", "Prepare"]);

        var generated = GenerateWithOutput("Coordinator",
            ExplicitInvoiceSource.Replace("invoice-reminder\"", "invoice-graph\"", StringComparison.Ordinal), out var output);
        await Assert.That(generated.Diagnostics).IsEmpty();
        var violations = generated.GeneratedTrees.SelectMany(tree => DeclarationNames(output, tree)).Where(Forbidden);
        await Assert.That(violations.Count()).IsEqualTo(2);
    }

    private static string Hash(string value) => Convert.ToHexStringLower(SHA256.HashData(Encoding.UTF8.GetBytes(value)));

    private static string FindRepository()
    {
        for (var directory = new DirectoryInfo(AppContext.BaseDirectory); directory != null; directory = directory.Parent)
        {
            if (File.Exists(Path.Combine(directory.FullName, "bifrost.slnx")))
            {
                return directory.FullName;
            }
        }

        throw new DirectoryNotFoundException("Missing repository root for the workflow vocabulary.");
    }

    private static bool Forbidden(string name) =>
        name.EndsWith(Vocabulary["forbiddenSuffix"]!.GetValue<string>(), StringComparison.Ordinal) ||
        Vocabulary["forbiddenTerms"]!.AsArray().Any(term => name.Contains(term!.GetValue<string>(), StringComparison.Ordinal));

    private static IEnumerable<string> DeclarationNames(Compilation compilation, SyntaxTree tree)
    {
        var model = compilation.GetSemanticModel(tree);
        foreach (var declaration in tree.GetRoot().DescendantNodes().OfType<MemberDeclarationSyntax>())
        {
            var symbol = model.GetDeclaredSymbol(declaration);
            if (symbol?.DeclaredAccessibility is not (Accessibility.Public or Accessibility.Protected or Accessibility.ProtectedOrInternal))
            {
                continue;
            }

            if (symbol is IMethodSymbol { MethodKind: MethodKind.Ordinary } method &&
                (AuthoringType(method.ContainingType) || AuthoringType(method.ReturnType) ||
                    (method.IsExtensionMethod && AuthoringType(method.Parameters[0].Type))) ||
                symbol is IPropertySymbol property && AuthoringType(property.Type))
            {
                yield return symbol.Name;
            }
        }
    }

    private static bool AuthoringType(ITypeSymbol? type)
    {
        for (var current = type as INamedTypeSymbol; current != null; current = current.BaseType)
        {
            var ns = current.ContainingNamespace?.ToDisplayString();
            if ((ns == "Bifrost.Services" && current.Name is "Workflow" or "WorkflowPlan" or "WorkflowFlowItem") ||
                (ns == "Bifrost.Services.Routes" && current.Name.EndsWith("Route", StringComparison.Ordinal)) ||
                (ns == "Bifrost.Contracts" && current.Name == "WorkflowHandle"))
            {
                return true;
            }
        }

        return false;
    }

    [Test]
    public async Task ParallelWithoutMergeIsACompilationError()
    {
        const string source = """
            using Bifrost.Services;

            internal sealed class MissingMerge : Workflow<int>
            {
                public override WorkflowPlan<int> Flow =>
                [
                    Parallel("fork", "join", [[Step("left", Copy)], [Step("right", Copy)]]),
                    Finish("done"),
                ];

                private static int Copy(int state) => state;
            }
            """;
        var error = await Assert.ThrowsAsync<InvalidOperationException>(
            () => Task.FromResult(RunForRole("Coordinator", source)));
        await Assert.That(error!.Message).Contains("CS7036");
        await Assert.That(error.Message).Contains("merge");
    }

    [Test]
    [Arguments("Coordinator", false)]
    [Arguments("Dispatcher", false)]
    [Arguments("Worker", false)]
    [Arguments("Coordinator", true)]
    [Arguments("Dispatcher", true)]
    [Arguments("Worker", true)]
    public async Task RepairFindingUnifiedFlowMatchesCanonicalRoutesAndJsonFixturesByteForByte(string role, bool emit)
    {
        var unifiedSource = BuildUnifiedAssuranceSource(emit, includeReview: false);
        var routesSource = BuildRoutesAssuranceSource(emit, includeReview: false);
        var goldenJson = Fixture(emit ? "emitting.service.json" : "assurance.service.json");

        var unified = RunForRole(role, unifiedSource);
        var routes = RunForRole(role, routesSource);
        var imported = RunForRole(role, string.Empty, new TestFile("assurance.service.json", goldenJson));

        await Assert.That(unified.Diagnostics.ExceptReviewReducers()).IsEmpty();
        await Assert.That(routes.Diagnostics.ExceptReviewReducers()).IsEmpty();
        await Assert.That(imported.Diagnostics).IsEmpty();

        var goldenCompiled = ServiceCompiler.CompileJson(goldenJson).Service!;
        var routesCompiled = ServiceCompiler.CompileJson(PortableJson(routes)).Service!;
        var unifiedCompiled = ServiceCompiler.CompileJson(PortableJson(unified)).Service!;

        await Assert.That(unifiedCompiled.PortableJson).IsEqualTo(routesCompiled.PortableJson);
        await Assert.That(unifiedCompiled.PortableJson).IsEqualTo(goldenCompiled.PortableJson);
        await Assert.That(unifiedCompiled.Digest).IsEqualTo(routesCompiled.Digest);
        await Assert.That(unifiedCompiled.Digest).IsEqualTo(goldenCompiled.Digest);
        await Assert.That(RoleArtifact(unified)).IsEqualTo(RoleArtifact(routes));
        await Assert.That(RoleArtifact(unified)).IsEqualTo(RoleArtifact(imported));
        await Assert.That(AllArtifacts(unified)).IsEqualTo(AllArtifacts(routes));
    }

    [Test]
    public async Task RepairFindingUnifiedFlowPreservesApprovalReviewContracts()
    {
        var unifiedSource = BuildUnifiedAssuranceSource(emit: true, includeReview: true);
        var routesSource = BuildRoutesAssuranceSource(emit: true, includeReview: true);

        var unifiedResult = GenerateWithOutput("Coordinator", unifiedSource, out var unifiedCompilation);
        var routesResult = GenerateWithOutput("Coordinator", routesSource, out var routesCompilation);

        await Assert.That(unifiedResult.Diagnostics.ExceptReviewReducers()).IsEmpty();
        await Assert.That(routesResult.Diagnostics.ExceptReviewReducers()).IsEmpty();
        await Assert.That(PortableJson(unifiedResult)).IsEqualTo(PortableJson(routesResult));
        await Assert.That(RoleArtifact(unifiedResult)).IsEqualTo(RoleArtifact(routesResult));

        var unifiedReviews = LoadCatalogReviews(unifiedCompilation, "Assurance");
        var routesReviews = LoadCatalogReviews(routesCompilation, "Assurance");

        await Assert.That(unifiedReviews.Length).IsEqualTo(1);
        var review = unifiedReviews.Single();
        var expected = routesReviews.Single();
        await Assert.That(review.ServiceKey).IsEqualTo(expected.ServiceKey);
        await Assert.That(review.Workflow).IsEqualTo(expected.Workflow);
        await Assert.That(review.Node).IsEqualTo("approve-patch");
        await Assert.That(review.RequiredGrant).IsEqualTo("assurance.repair.apply");
        await Assert.That(review.ApproverId).IsEqualTo("engineer");
        await Assert.That(review.Prompt).IsEqualTo("Review the change.");
        await Assert.That(review.Options.SequenceEqual(expected.Options)).IsTrue();
        await Assert.That(review.DecisionFor("ship")).IsEqualTo(ApprovalDecision.Approved);
        await Assert.That(review.DecisionFor("hold")).IsEqualTo(ApprovalDecision.Rejected);
    }

    // The published route fixture predates required flow merges. Certify the same graph with an explicit merge.
    [Test]
    [Arguments("Coordinator")]
    [Arguments("Dispatcher")]
    [Arguments("Worker")]
    public async Task OrderExportUnifiedFlowMatchesCanonicalRoutesAndJsonFixturesByteForByte(string role)
    {
        var unified = RunForRole(role, UnifiedOrderExportSource);
        var routes = RunForRole(role, Fixture("OrderExportRoutes.cs.txt")
            .Replace("public Join MetadataReady { get; } = new();",
                "public Join<ExportState> MetadataReady { get; } = new() { Merge = ExportFlow.MergeMetadata };",
                StringComparison.Ordinal)
            .Replace("internal static class ExportFlow\n{", "internal static class ExportFlow\n{\n" + MetadataMerge,
                StringComparison.Ordinal));

        var graph = JsonNode.Parse(Fixture("order-export.service.json"))!;
        var workflow = graph["workflows"]!.AsArray().Single(entry => entry!["key"]!["name"]!.GetValue<string>() == "prepare-export")!;
        var join = workflow["nodes"]!.AsArray().Single(node => node!["key"]!.GetValue<string>() == "metadata-ready")!;
        join["function"] = JsonNode.Parse("""
            {"id":"orders.export.merge-metadata","inputSchemas":["orders.state.v1","bifrost.join-arms.v1"],"outputSchema":"orders.state.v1"}
            """);
        var goldenJson = graph.ToJsonString();
        var imported = RunForRole(role, string.Empty, new TestFile("order-export.service.json", goldenJson));

        await Assert.That(unified.Diagnostics.ExceptReviewReducers()).IsEmpty();
        await Assert.That(routes.Diagnostics.ExceptReviewReducers()).IsEmpty();
        await Assert.That(imported.Diagnostics).IsEmpty();

        var goldenCompiled = ServiceCompiler.CompileJson(goldenJson).Service!;
        var routesCompiled = ServiceCompiler.CompileJson(PortableJson(routes)).Service!;
        var unifiedCompiled = ServiceCompiler.CompileJson(PortableJson(unified)).Service!;

        await Assert.That(unifiedCompiled.Digest).IsEqualTo(routesCompiled.Digest);
        await Assert.That(unifiedCompiled.Digest).IsEqualTo(goldenCompiled.Digest);
        await Assert.That(unifiedCompiled.PortableJson).IsEqualTo(routesCompiled.PortableJson);
        await Assert.That(unifiedCompiled.PortableJson).IsEqualTo(goldenCompiled.PortableJson);
        await Assert.That(RoleArtifact(unified)).IsEqualTo(RoleArtifact(routes));
        await Assert.That(RoleArtifact(unified)).IsEqualTo(RoleArtifact(imported));
        await Assert.That(AllArtifacts(unified)).IsEqualTo(AllArtifacts(routes));
    }

    [Test]
    public async Task BareCollectionParallelArmsSharedPoliciesJoinPoliciesAndRejectionBranchesLowerCleanly()
    {
        const string source = """
            using System;
            using System.Collections.Immutable;
            using Bifrost.Services;
            using Bifrost.Services.Routes;

            [Service("policy-flow")]
            [IncludesWorkflow<CountWorkflow>]
            internal static partial class PolicyCatalog
            {
                public static ServiceOptions Options { get; } = new() { NormalizationVersion = 2 };
                public static Pool Counts { get; } = new("counts");
                public static Job<int, int> Count { get; } = new("count", 1)
                {
                    InputSchema = "count.v1",
                    ResultSchema = "count.v1",
                    Pool = Counts,
                    Recovery = JobRecovery.Idempotent,
                    HandlerKey = "count.handle",
                };
                public static VisitPolicy<int> StandardDispatchPolicy { get; } = new(
                    Retry: new(3, TimeSpan.FromSeconds(4)),
                    Timeout: TimeSpan.FromMinutes(2),
                    Context: "count.context",
                    Diagnostic: "count.diagnostic");
            }

            [Workflow("process", 1, "count.v1")]
            internal sealed class CountWorkflow : Workflow<int>
            {
                private WorkflowTerminalTarget<int> FailedEnd { get; } = Finish("failed-end");

                private static VisitPolicy<int> JoinVisitPolicy { get; } = new()
                {
                    Timeout = TimeSpan.FromSeconds(15),
                    Diagnostic = "join.diagnostic",
                };

                public override WorkflowPlan<int> Flow =>
                [
                    Parallel(
                        "fork",
                        "join",
                        [
                            [Step("right", PolicyBindings.Copy)],
                            [Step("left", PolicyBindings.Copy)],
                        ],
                        merge: PolicyBindings.Merge,
                        joinPolicy: JoinVisitPolicy),
                    Approve(
                        "gate",
                        "count.approve",
                        timeout: TimeSpan.FromMinutes(10),
                        onRejectedOrTimedOut:
                        [
                            Step("audit-rejection", PolicyBindings.Copy),
                            FailedEnd,
                        ]),
                    Dispatch(
                        "dispatch",
                        PolicyCatalog.Count,
                        PolicyBindings.Request,
                        PolicyBindings.StringOperationKey,
                        PolicyBindings.Deadline,
                        PolicyBindings.Add,
                        onFailure: PolicyBindings.Fail,
                        ifFailed: FailedEnd,
                        policy: PolicyCatalog.StandardDispatchPolicy),
                    Finish("done"),
                ];
            }

            internal static class PolicyBindings
            {
                [Binding("count.copy")]
                public static int Copy(int state) => state;

                [Binding("count.merge")]
                public static int Merge(int forkState, ImmutableArray<JoinedWorkflowArm<int>> arms) => forkState + arms.Length;

                [Binding("count.request")]
                public static int Request(int state) => state;

                [Binding("count.operation")]
                public static string StringOperationKey(int state) => "op-" + state;

                [Binding("count.deadline")]
                public static DateTimeOffset Deadline(int state) => DateTimeOffset.UnixEpoch;

                [Binding("count.add")]
                public static int Add(int state, int delta) => state + delta;

                [Binding("count.fail")]
                public static int Fail(int state, DispatchFailure failure) => state;
            }
            """;

        var result = RunForRole("Coordinator", source);
        await Assert.That(result.Diagnostics.ExceptReviewReducers()).IsEmpty();
        var compiled = ServiceCompiler.CompileJson(PortableJson(result)).Service!;
        var flow = compiled.Transitions.Single(t => t.Key.Name == "process");
        await Assert.That(flow.Entry).IsEqualTo("fork");
        await Assert.That(flow.Nodes["fork"].Edges.Select(e => e.Label)).IsEquivalentTo(["right", "left"]);
        await Assert.That(flow.Nodes["dispatch"].Dispatch!.Operation!.Id).IsEqualTo("count.operation");
        await Assert.That(flow.Nodes["dispatch"].Timeout).IsEqualTo(TimeSpan.FromMinutes(2));
        await Assert.That(flow.Nodes["dispatch"].Context).IsEqualTo("count.context");
        await Assert.That(flow.Nodes["dispatch"].Diagnostic).IsEqualTo("count.diagnostic");
        await Assert.That(flow.FindEdge("dispatch", EdgeKind.Failure)!.Target).IsEqualTo("failed-end");
        await Assert.That(flow.FindEdge("gate", EdgeKind.Rejected)!.Target).IsEqualTo("audit-rejection");
        await Assert.That(flow.FindEdge("audit-rejection", EdgeKind.Next)!.Target).IsEqualTo("failed-end");
        await Assert.That(flow.Nodes["join"].Function!.Id).IsEqualTo("count.merge");
        await Assert.That(flow.Nodes["join"].Timeout).IsEqualTo(TimeSpan.FromSeconds(15));
        await Assert.That(flow.Nodes["join"].Diagnostic).IsEqualTo("join.diagnostic");
    }

    [Test]
    public async Task MissingWorkflowAttributeOnWorkflowReportsDeclarationDiagnostic()
    {
        var invalid = BuildUnifiedAssuranceSource(emit: false, includeReview: false)
            .Replace(
                "[Workflow(\"review-generation\", 1, \"assurance.evaluation.v1\")]",
                string.Empty,
                StringComparison.Ordinal);

        var result = RunForRole("Worker", invalid);
        await Assert.That(result.Diagnostics.Any(d => d.Id == "BF002")).IsTrue();
        await Assert.That(result.GeneratedTrees).IsEmpty();
    }

    [Test]
    public async Task ServiceWorkflowFlowRetainsFullTypedRuntimeAstWithoutCompilation()
    {
        var workflow = new RuntimeAstParentWorkflow();
        var plan = workflow.Flow;

        await Assert.That(plan.Count).IsEqualTo(6);

        var parallel = (WorkflowParallelItem<int>)plan[0];
        await Assert.That(parallel.Key).IsEqualTo("fork");
        await Assert.That(parallel.JoinKey).IsEqualTo("join");
        await Assert.That(parallel.Arms.Length).IsEqualTo(2);
        await Assert.That(parallel.Arms[0].Label).IsNull();
        await Assert.That(((WorkflowStepItem<int>)parallel.Arms[0].Flow[0]).Key).IsEqualTo("arm-a");
        await Assert.That(parallel.Arms[1].Label).IsEqualTo("custom-b");
        await Assert.That(parallel.JoinPolicy!.Timeout).IsEqualTo(TimeSpan.FromSeconds(20));

        var call = (WorkflowCallItem<int, int, RuntimeAstChildWorkflow>)plan[1];
        await Assert.That(call.WorkflowType).IsEqualTo(typeof(RuntimeAstChildWorkflow));
        await Assert.That(call.Input(4)).IsEqualTo(5);
        await Assert.That(call.OnCompleted(4, 10)).IsEqualTo(14);

        var loop = (WorkflowRepeatItem<int>)plan[2];
        await Assert.That(loop.MaxIterations).IsEqualTo(3);
        await Assert.That(loop.Condition(2)).IsTrue();
        await Assert.That(loop.Body.Count).IsEqualTo(1);

        var sw = (WorkflowSwitchItem<int>)plan[3];
        await Assert.That(sw.Cases.Length).IsEqualTo(1);
        await Assert.That(sw.Cases[0].Label).IsEqualTo("positive");
        await Assert.That(sw.Cases[0].Guard(1)).IsTrue();
        await Assert.That(sw.Otherwise!.Count).IsEqualTo(1);

        var approval = (WorkflowApprovalItem<int>)plan[4];
        await Assert.That(approval.Grant).IsEqualTo("orders.approve");
        await Assert.That(approval.Timeout).IsEqualTo(TimeSpan.FromHours(2));
        await Assert.That(approval.OnRejectedOrTimedOut!.Count).IsEqualTo(1);

        var terminal = (WorkflowTerminalTarget<int>)plan[5];
        await Assert.That(terminal.Key).IsEqualTo("emitted");
        await Assert.That(terminal.MessageSchema).IsEqualTo("orders.done.v1");
        await Assert.That(terminal.MessageVersion).IsEqualTo(1);
    }

    private static string BuildUnifiedAssuranceSource(bool emit, bool includeReview)
    {
        var reviewArg = includeReview
            ? """
            ,
                        review: new ApprovalReview<RepairFinding>("engineer")
                        {
                            Prompt = "Review the change.",
                            Options =
                            [
                                new("ship", "Ship", "Publish it", Bifrost.Models.ApprovalDecision.Approved),
                                new("hold", "Hold", "Request changes", Bifrost.Models.ApprovalDecision.Rejected),
                            ],
                        }
            """
            : string.Empty;

        var assessedTerminal = emit
            ? "Emit(\"done\", AssuranceContracts.ReviewAssessed, EmitAssessed.Project)"
            : "Finish(\"done\")";
        var closedTerminal = emit
            ? "Emit(\"closed-without-change\", AssuranceContracts.RepairClosed, EmitClosed.Project)"
            : "Finish(\"closed-without-change\")";
        var authorizedTerminal = emit
            ? "Emit(\"publication-authorized\", AssuranceContracts.PatchAuthorized, EmitAuthorized.Project)"
            : "Finish(\"publication-authorized\")";
        var roleContracts = emit
            ? """
                public static ServiceOptions Options { get; } = new()
                {
                    RoleContracts =
                    [
                        new(ServiceRole.Coordinator, 2, ["bifrost.terminal-emission.postgresql.v1"]),
                    ],
                };
            """
            : string.Empty;
        var contractHelpers = emit
            ? """
            internal static class AssuranceContracts
            {
                public static MessageContract<string> ReviewAssessed { get; } = new("assurance.review-assessed.v1", 1);
                public static MessageContract<string> PatchAuthorized { get; } = new("assurance.patch-authorized.v1", 1);
                public static MessageContract<string> RepairClosed { get; } = new("assurance.repair-closed.v1", 1);
            }

            internal static class EmitAssessed
            {
                [Bifrost.Services.Routes.Binding("assurance.emit-review-assessed")]
                public static string Project(ReviewState state, CompletionReceipt receipt) => receipt.End;
            }

            internal static class EmitAuthorized
            {
                [Bifrost.Services.Routes.Binding("assurance.emit-patch-authorized")]
                public static string Project(RepairState state, CompletionReceipt receipt) => receipt.End;
            }

            internal static class EmitClosed
            {
                [Bifrost.Services.Routes.Binding("assurance.emit-repair-closed")]
                public static string Project(RepairState state, CompletionReceipt receipt) => receipt.End;
            }
            """
            : string.Empty;

        return $$"""
            using System;
            using Bifrost.Services;
            using Bifrost.Services.Routes;

            [Service("pr-assurance")]
            [IncludesWorkflow<ReviewGeneration>]
            [IncludesWorkflow<RepairFinding>]
            internal static partial class Assurance
            {
            {{roleContracts}}
                public static Pool Reviews { get; } = new("reviews")
                {
                    PerTenantConcurrency = 1,
                    PendingCapacity = new() { Default = 16, Minimum = 1, Maximum = 64 },
                };

                public static Pool Repairs { get; } = new("repairs")
                {
                    PerTenantConcurrency = 1,
                    PendingCapacity = new() { Default = 8, Minimum = 1, Maximum = 32 },
                };

                public static Job<ReviewRequest, Report> Review { get; } =
                    new("static-review", 1)
                    { InputSchema = "assurance.review-request.v1", ResultSchema = "assurance.evidence-artifact.v1", Pool = Reviews, HandlerKey = "assurance.static-review", Recovery = JobRecovery.Idempotent };

                public static Job<RepairRequest, Patch> Repair { get; } =
                    new("prepare-patch", 1)
                    { InputSchema = "assurance.repair-request.v1", ResultSchema = "assurance.patch.v1", Pool = Repairs, HandlerKey = "assurance.repair.run" };
            }

            [Workflow("review-generation", 1, "assurance.evaluation.v1")]
            internal sealed class ReviewGeneration : Workflow<ReviewState>
            {
                public override WorkflowPlan<ReviewState> Flow =>
                [
                    Dispatch(
                        "review",
                        Assurance.Review,
                        Bindings.ReviewRequest,
                        Bindings.ReviewKey,
                        Bindings.ReviewDeadline,
                        Bindings.AttachReport),
                    {{assessedTerminal}},
                ];
            }

            [Workflow("repair-finding", 1, "assurance.repair-state.v1")]
            internal sealed class RepairFinding : Workflow<RepairState>
            {
                private WorkflowTerminalTarget<RepairState> Closed { get; } = {{closedTerminal}};

                public override WorkflowPlan<RepairState> Flow =>
                [
                    Approve(
                        "authorize-repair",
                        "assurance.repair.spend",
                        TimeSpan.FromHours(24),
                        onRejectedOrTimedOut: Closed),
                    Dispatch(
                        "prepare-patch",
                        Assurance.Repair,
                        Bindings.RepairRequest,
                        Bindings.RepairKey,
                        Bindings.RepairDeadline,
                        Bindings.AttachPatch),
                    Approve(
                        "approve-patch",
                        "assurance.repair.apply",
                        TimeSpan.FromHours(24),
                        onRejectedOrTimedOut: Closed{{reviewArg}}),
                    {{authorizedTerminal}},
                ];
            }

            {{Fixture("AssuranceBindings.cs.txt")}}
            {{contractHelpers}}
            """;
    }

    private static string BuildRoutesAssuranceSource(bool emit, bool includeReview)
    {
        var source = Fixture("AssuranceRoutes.cs.txt") + "\n" + Fixture("AssuranceBindings.cs.txt");
        if (includeReview)
        {
            const string grant = "RequiredGrant = \"assurance.repair.apply\",";
            const string reviewInit = """
                Review = new ApprovalReview<RepairFinding>("engineer")
                {
                    Prompt = "Review the change.",
                    Options =
                    [
                        new("ship", "Ship", "Publish it", Bifrost.Models.ApprovalDecision.Approved),
                        new("hold", "Hold", "Request changes", Bifrost.Models.ApprovalDecision.Rejected),
                    ],
                },
                """;
            source = source.Replace(grant, grant + "\n" + reviewInit, StringComparison.Ordinal);
        }

        if (!emit)
        {
            return source;
        }

        source = source.Replace(
            "public static Pool Reviews",
            """
            public static ServiceOptions Options { get; } = new()
            {
                RoleContracts =
                [
                    new(ServiceRole.Coordinator, 2, ["bifrost.terminal-emission.postgresql.v1"]),
                ],
            };
            public static Pool Reviews
            """,
            StringComparison.Ordinal);

        foreach (var (state, property, contract) in new[]
        {
            ("ReviewState", "Assessed", "review-assessed"),
            ("RepairState", "Authorized", "patch-authorized"),
            ("RepairState", "Closed", "repair-closed"),
        })
        {
            var schema = $"\"assurance.{contract}.v1\"";
            var binding = $"\"assurance.emit-{contract}\"";
            source = source.Replace(
                $"End<{state}> {property} {{ get; }} = new();",
                $"End<{state}, string> {property} {{ get; }} = new({schema}, 1) {{ Emit = Emit{property}.Project }};",
                StringComparison.Ordinal);
            source += $"\ninternal static class Emit{property} {{ [Bifrost.Services.Routes.Binding({binding})] " +
                $"public static string Project({state} state, CompletionReceipt receipt) => receipt.End; }}";
        }

        return source;
    }

    private const string MetadataMerge = """
        [Binding("orders.export.merge-metadata")]
        public static ExportState MergeMetadata(
            ExportState state,
            System.Collections.Immutable.ImmutableArray<Bifrost.Services.JoinedWorkflowArm<ExportState>> arms) => state;
        """;

    private static readonly string UnifiedOrderExportSource = Fixture("OrderExportCanonical.cs.txt");

    private sealed class RuntimeAstChildWorkflow : Workflow<int>
    {
        public override WorkflowPlan<int> Flow => [Finish("child-done")];
    }

    private sealed class RuntimeAstParentWorkflow : Workflow<int>
    {
        private static MessageContract<string> DoneContract { get; } = new("orders.done.v1", 1);

        private WorkflowTerminalTarget<int> Rejected { get; } = Finish("rejected");

        public override WorkflowPlan<int> Flow =>
        [
            Parallel(
                "fork",
                "join",
                [
                    [Step("arm-a", static s => s + 1)],
                    Arm("custom-b", [Step("arm-b", static s => s + 2)]),
                ],
                merge: static (state, _) => state,
                joinPolicy: new(Timeout: TimeSpan.FromSeconds(20))),
            Call<int, RuntimeAstChildWorkflow>(
                "call-child",
                static s => s + 1,
                static (parent, child) => parent + child),
            RepeatWhile(
                "loop",
                3,
                static s => s > 0,
                [Step("decrement", static s => s - 1)]),
            Switch(
                "branch",
                [When("positive", static s => s > 0, [Step("boost", static s => s * 2)])],
                otherwise: [Step("zero", static s => s)]),
            Approve(
                "approve",
                "orders.approve",
                timeout: TimeSpan.FromHours(2),
                onRejectedOrTimedOut: Rejected),
            Emit("emitted", DoneContract, static (state, receipt) => $"{receipt.End}:{state}"),
        ];
    }

    private static ImmutableArray<ApprovalReviewContract> LoadCatalogReviews(
        Compilation compilation,
        string catalogName)
    {
        using var binary = new MemoryStream();
        var emitted = compilation.Emit(binary);
        if (!emitted.Success)
        {
            throw new InvalidOperationException(string.Join("\n", emitted.Diagnostics));
        }

        var assembly = System.Reflection.Assembly.Load(binary.ToArray());
        var catalog = assembly.GetType(catalogName, throwOnError: true)!;
        return (ImmutableArray<ApprovalReviewContract>)catalog.GetProperty("ApprovalReviews")!.GetValue(null)!;
    }

    private static string RoleArtifact(GeneratorDriverRunResult result) =>
        result.GeneratedTrees.Single(t => Path.GetFileName(t.FilePath).StartsWith("BifrostService_", StringComparison.Ordinal)).ToString();

    private static string AllArtifacts(GeneratorDriverRunResult result) =>
        string.Join("\n", result.GeneratedTrees.OrderBy(tree => tree.FilePath, StringComparer.Ordinal).Select(tree => tree.ToString()));

    private static string PortableJson(GeneratorDriverRunResult result) =>
        result.GeneratedTrees.Single(t => Path.GetFileName(t.FilePath).StartsWith("BifrostHandles_", StringComparison.Ordinal))
            .GetRoot().DescendantNodes().OfType<InvocationExpressionSyntax>()
            .Single(call => call.Expression.ToString().EndsWith(".CompileJson", StringComparison.Ordinal))
            .ArgumentList.Arguments.First().Expression.GetFirstToken().ValueText;

    private static GeneratorDriverRunResult RunForRole(string role, string source, params AdditionalText[] additionalFiles) =>
        GenerateWithOutput(role, source, out _, additionalFiles);

    private static GeneratorDriverRunResult GenerateWithOutput(
        string role,
        string source,
        out Compilation output,
        params AdditionalText[] additionalFiles)
    {
        var parse = CSharpParseOptions.Default.WithLanguageVersion(LanguageVersion.Preview);
        var files = ((string)AppContext.GetData("TRUSTED_PLATFORM_ASSEMBLIES")!).Split(Path.PathSeparator)
            .Append(typeof(ServiceDefinition).Assembly.Location)
            .Distinct(StringComparer.Ordinal);
        var syntaxTrees = string.IsNullOrEmpty(source)
            ? Array.Empty<SyntaxTree>()
            : [CSharpSyntaxTree.ParseText(source, parse, "AuthoredService.cs")];
        var compilation = CSharpCompilation.Create(
            "Bifrost.UnifiedFlowFixture",
            syntaxTrees,
            files.Select(path => MetadataReference.CreateFromFile(path)),
            new CSharpCompilationOptions(OutputKind.DynamicallyLinkedLibrary));
        var driver = CSharpGeneratorDriver.Create(
            [new WorkflowIncrementalGenerator().AsSourceGenerator()],
            additionalFiles,
            parse,
            new RoleOptions(role));
        var result = driver.RunGeneratorsAndUpdateCompilation(compilation, out output, out var diagnostics)
            .GetRunResult();
        if (!diagnostics.Any(d => d.Severity == DiagnosticSeverity.Error))
        {
            var errors = output.GetDiagnostics().Where(d => d.Severity == DiagnosticSeverity.Error).ToArray();
            if (errors.Length > 0)
            {
                throw new InvalidOperationException(string.Join("\n", errors.Select(e => e.ToString())));
            }
        }

        return result;
    }

    private sealed class TestFile(string path, string content) : AdditionalText
    {
        public override string Path => path;

        public override SourceText GetText(CancellationToken cancellationToken = default) =>
            SourceText.From(content, Encoding.UTF8);
    }

    private sealed class RoleOptions(string role) : AnalyzerConfigOptionsProvider
    {
        public override AnalyzerConfigOptions GlobalOptions { get; } = new Options(role);

        public override AnalyzerConfigOptions GetOptions(SyntaxTree tree) => new Options(null);

        public override AnalyzerConfigOptions GetOptions(AdditionalText textFile) => new Options(null);

        private sealed class Options(string? selectedRole) : AnalyzerConfigOptions
        {
            public override bool TryGetValue(string key, out string value)
            {
                var match = selectedRole is not null && key == "build_property.BifrostServiceRole";
                value = match ? selectedRole! : string.Empty;
                return match;
            }
        }
    }
}
