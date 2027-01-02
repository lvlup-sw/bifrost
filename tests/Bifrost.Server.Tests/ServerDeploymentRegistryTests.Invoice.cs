// =============================================================================
// <copyright file="ServerDeploymentRegistryTests.Invoice.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Collections.Concurrent;
using System.Net;
using System.Net.Http.Headers;
using System.Net.Sockets;
using System.Text.Json;
using System.Text.Json.Nodes;
using Bifrost.Client;
using Bifrost.Contracts.Generated;
using Bifrost.Postgres;
using Bifrost.Server.Sdk;
using Bifrost.Server.Tests.Invoices;
using Bifrost.Services;
using Bifrost.Services.Compilation;
using Bifrost.Services.Routes;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Server.Kestrel.Core;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Npgsql;
using Routes = Bifrost.Services.Routes;

namespace Bifrost.Server.Tests.Invoices
{
    /// <summary>The state of an invoice. The C# author of the acceptance test declares it, and the generator pins its schema.</summary>
    /// <param name="Id">The invoice number.</param>
    /// <param name="Amount">The amount in cents.</param>
    /// <param name="Status">The stage of the invoice.</param>
    /// <param name="Receipt">The receipt of the payment, or an empty text.</param>
    /// <param name="Due">The admission deadline of the payment.</param>
    public sealed record Invoice(string Id, int Amount, string Status, string Receipt, DateTimeOffset Due);

    /// <summary>Version 1 of the invoice workflow: submit, ask for an approval, then pay.</summary>
    [Workflow("invoice", 1, "invoice.v1")]
    public sealed class InvoiceFlowV1 : Routes.WorkflowDefinition<Invoice>
    {
        /// <inheritdoc/>
        public override void Define(WorkflowRoute<Invoice> flow)
        {
            flow.StartWith(this.Submit).Then(this.Ask);
            flow.From(this.Ask).IfRejectedOrTimedOut(this.Reject).Then(this.Pay);
            flow.From(this.Pay).IfFailed(this.Reject).IfCancelled(null).IfSuperseded(null).IfReviewRequired(null).Then(this.Done);
            flow.From(this.Done).Complete();
            flow.From(this.Reject).Complete();
        }

        /// <summary>Gets the first step.</summary>
        [Node("submit")]
        public Step<Invoice> Submit { get; } = new() { Run = InvoiceRules.SubmitV1 };

        /// <summary>Gets the approval. Its timeout is long, so the decision of the test comes first.</summary>
        [Node("ask")]
        public Approval Ask { get; } = new() { RequiredGrant = "invoices.approve", Timeout = TimeSpan.FromMinutes(10) };

        /// <summary>Gets the payment.</summary>
        [Node("pay")]
        public Dispatch<Invoice, Invoice, Invoice> Pay { get; } = new()
        {
            Job = Invoices.Pay,
            Request = InvoiceRules.Request,
            OperationKey = InvoiceRules.Operation,
            AdmissionDeadline = InvoiceRules.Deadline,
            OnSuccess = InvoiceRules.Paid,
            OnFailure = InvoiceRules.Failed,
            OnReviewRequired = InvoiceRules.Held,
        };

        /// <summary>Gets the step after the payment.</summary>
        [Node("done")]
        public Step<Invoice> Done { get; } = new() { Run = InvoiceRules.Close };

        /// <summary>Gets the step of a refused invoice.</summary>
        [Node("reject")]
        public Step<Invoice> Reject { get; } = new() { Run = InvoiceRules.Refuse };
    }

    /// <summary>
    /// Version 2 of the invoice workflow: a small invoice is paid at once, and a large one needs an approval that times
    /// out after one second.
    /// </summary>
    [Workflow("invoice", 2, "invoice.v1")]
    public sealed class InvoiceFlowV2 : Routes.WorkflowDefinition<Invoice>
    {
        /// <inheritdoc/>
        public override void Define(WorkflowRoute<Invoice> flow)
        {
            flow.StartWith(this.Submit).Then(this.Decide);
            flow.From(this.Decide).When("small", InvoiceRules.Small, this.Pay).Otherwise(this.Ask);
            flow.From(this.Ask).IfRejectedOrTimedOut(this.Reject).Then(this.Pay);
            flow.From(this.Pay).IfFailed(this.Reject).IfCancelled(null).IfSuperseded(null).IfReviewRequired(null).Then(this.Done);
            flow.From(this.Done).Complete();
            flow.From(this.Reject).Complete();
        }

        /// <summary>Gets the first step.</summary>
        [Node("submit")]
        public Step<Invoice> Submit { get; } = new() { Run = InvoiceRules.SubmitV2 };

        /// <summary>Gets the branch on the amount.</summary>
        [Node("decide")]
        public Branch Decide { get; } = new();

        /// <summary>Gets the approval of a large invoice.</summary>
        [Node("ask")]
        public Approval Ask { get; } = new() { RequiredGrant = "invoices.approve", Timeout = TimeSpan.FromSeconds(1) };

        /// <summary>Gets the payment.</summary>
        [Node("pay")]
        public Dispatch<Invoice, Invoice, Invoice> Pay { get; } = new()
        {
            Job = Invoices.Pay,
            Request = InvoiceRules.Request,
            OperationKey = InvoiceRules.Operation,
            AdmissionDeadline = InvoiceRules.Deadline,
            OnSuccess = InvoiceRules.Paid,
            OnFailure = InvoiceRules.Failed,
            OnReviewRequired = InvoiceRules.Held,
        };

        /// <summary>Gets the step after the payment.</summary>
        [Node("done")]
        public Step<Invoice> Done { get; } = new() { Run = InvoiceRules.Close };

        /// <summary>Gets the step of a refused invoice.</summary>
        [Node("reject")]
        public Step<Invoice> Reject { get; } = new() { Run = InvoiceRules.Refuse };
    }

    /// <summary>The functions of the invoice workflows. The generator lowers each one to a portable expression.</summary>
    public static class InvoiceRules
    {
        /// <summary>Marks a submitted invoice of version 1.</summary>
        /// <param name="s">The state.</param>
        /// <returns>The new state.</returns>
        [Binding("invoice.submit-v1")]
        public static Invoice SubmitV1(Invoice s) => s with { Status = "submitted" };

        /// <summary>Marks a submitted invoice of version 2.</summary>
        /// <param name="s">The state.</param>
        /// <returns>The new state.</returns>
        [Binding("invoice.submit-v2")]
        public static Invoice SubmitV2(Invoice s) => s with { Status = "submitted-v2" };

        /// <summary>Selects a small invoice.</summary>
        /// <param name="s">The state.</param>
        /// <returns>True when the amount is at most 100.</returns>
        [Binding("invoice.small")]
        public static bool Small(Invoice s) => s.Amount <= 100;

        /// <summary>Makes the request of the payment.</summary>
        /// <param name="s">The state.</param>
        /// <returns>The request.</returns>
        [Binding("invoice.request")]
        public static Invoice Request(Invoice s) => s;

        /// <summary>Makes the operation key of the payment.</summary>
        /// <param name="s">The state.</param>
        /// <returns>The key.</returns>
        [Binding("invoice.operation")]
        public static OperationKey Operation(Invoice s) => new OperationKey($"pay-{s.Id}");

        /// <summary>Reads the admission deadline of the payment.</summary>
        /// <param name="s">The state.</param>
        /// <returns>The deadline.</returns>
        [Binding("invoice.deadline")]
        public static DateTimeOffset Deadline(Invoice s) => s.Due;

        /// <summary>Takes the result of the payment.</summary>
        /// <param name="s">The state.</param>
        /// <param name="result">The result.</param>
        /// <returns>The new state.</returns>
        [Binding("invoice.paid")]
        public static Invoice Paid(Invoice s, Invoice result) => s with { Status = result.Status, Receipt = result.Receipt };

        /// <summary>Marks a failed payment.</summary>
        /// <param name="s">The state.</param>
        /// <param name="failure">The failure.</param>
        /// <returns>The new state.</returns>
        [Binding("invoice.failed")]
        public static Invoice Failed(Invoice s, DispatchFailure failure) => s with { Status = "failed" };

        /// <summary>Marks an invoice whose payment waits for review.</summary>
        /// <param name="s">The state.</param>
        /// <param name="review">The review.</param>
        /// <returns>The new state.</returns>
        [Binding("invoice.held")]
        public static Invoice Held(Invoice s, DispatchReviewRequired review) => s with { Status = "held" };

        /// <summary>Marks a closed invoice.</summary>
        /// <param name="s">The state.</param>
        /// <returns>The new state.</returns>
        [Binding("invoice.close")]
        public static Invoice Close(Invoice s) => s with { Status = "closed-" + s.Status };

        /// <summary>Marks a refused invoice.</summary>
        /// <param name="s">The state.</param>
        /// <returns>The new state.</returns>
        [Binding("invoice.refuse")]
        public static Invoice Refuse(Invoice s) => s with { Status = "rejected" };
    }

    /// <summary>
    /// The service of the C# author. Its build holds both versions of the workflow. The document of the build before,
    /// which held only version 1, is this document without the workflow of version 2.
    /// </summary>
    [Service("invoices", Portable = true)]
    [IncludesWorkflow(typeof(InvoiceFlowV1))]
    [IncludesWorkflow(typeof(InvoiceFlowV2))]
    public static partial class Invoices
    {
        /// <summary>Gets the pool of the payments.</summary>
        public static Pool Payments { get; } = new("payments");

        /// <summary>Gets the payment job, which a worker in the other language serves.</summary>
        public static Job<Invoice, Invoice> Pay { get; } = new("pay", 1)
        {
            InputSchema = "invoice.v1",
            ResultSchema = "invoice.v1",
            Pool = Payments,
            Recovery = JobRecovery.Idempotent,
            HandlerKey = "pay",
        };
    }
}

namespace Bifrost.Server.Tests
{
    /// <summary>
    /// The acceptance test of the release (task 5.13, DR-13, DR-15). The invoice workflow is written once by a C# author
    /// and once by a TypeScript author. Each author publishes the program and exits. Then every server is replaced,
    /// version 2 goes live while a run of version 1 waits, one approval beats its timeout, a worker in the other language
    /// pays, a server crashes in the middle of a payment and its standby finishes it with one payment, and a payment whose
    /// reply is lost holds its run for review. The TypeScript side runs in Node: without Node the test fails.
    /// </summary>
    public sealed partial class ServerDeploymentRegistryTests
    {
        private const string InvoiceTenant = "tenant-invoices";
        private const string InvoiceSchema = "invoice.v1";

        /// <summary>The authors of the acceptance test.</summary>
        public static IEnumerable<string> InvoiceAuthors() => ["csharp", "typescript"];

        /// <summary>
        /// The invoice workflow runs to its end with its author gone, every server replaced and version 2 live. The
        /// worker of the payment is in the other language than the author.
        /// </summary>
        /// <param name="author">The language of the author: <c>csharp</c> or <c>typescript</c>.</param>
        /// <remarks>
        /// <para>
        /// The crash is a crash for the store and the network: the front door and the database link of the server close
        /// every connection of it at once, and only then does its process stop. So the server cannot commit anything after
        /// the crash, as a process that dies cannot.
        /// </para>
        /// <para>
        /// Broken controls, run by hand: when the recovery sweep scans only the pools of the default kernel, the crashed
        /// payment in the pool <c>payments</c> never settles; when <c>effects:authorize</c> does not give back the
        /// recorded observation, the attempt on the standby cannot pay and the run of version 1 fails.
        /// </para>
        /// </remarks>
        [Test]
        [MethodDataSource(nameof(InvoiceAuthors))]
        public async Task TheInvoiceWorkflowOfEachAuthorRunsAcrossReplacedServersAndTwoVersions(string author)
        {
            var outcome = await RunInvoiceAcceptanceAsync(author, nodeSearchPath: null);
            await Assert.That(outcome.Failures).IsEmpty().Because(outcome.Log);
        }

        /// <summary>
        /// The acceptance test needs Node for the side that is not C#. Without Node it fails with an error that names
        /// Node; it does not skip and it does not pass.
        /// </summary>
        /// <param name="author">The language of the author.</param>
        [Test]
        [MethodDataSource(nameof(InvoiceAuthors))]
        public async Task TheInvoiceAcceptanceTestFailsWithoutNode(string author)
        {
            var failure = await Assert.ThrowsAsync<InvalidOperationException>(async () => await RunInvoiceAcceptanceAsync(author, nodeSearchPath: string.Empty));
            await Assert.That(failure!.Message).Contains("Node 22 or 24");
        }

        /// <summary>Runs the acceptance scenario of one author and lists each clause that does not hold.</summary>
        /// <param name="author">The language of the author.</param>
        /// <param name="nodeSearchPath">The directories in which to find Node, or null for <c>PATH</c>.</param>
        private static async Task<InvoiceOutcome> RunInvoiceAcceptanceAsync(string author, string? nodeSearchPath)
        {
            bool csharpAuthor = author switch
            {
                "csharp" => true,
                "typescript" => false,
                _ => throw new ArgumentOutOfRangeException(nameof(author), author, "The author is csharp or typescript."),
            };
            var outcome = new InvoiceOutcome();
            await using var db = await PrivateDatabase.CreateAsync(RequireDatabase());
            await using var frontDoor = FrontDoor.Start();
            var servers = new List<RunningApp>();
            InvoicePayer? payer = null;
            try
            {
                var first = await StartInvoiceServerAsync(db.ConnectionString);
                servers.Add(first);
                var firstStandby = await StartInvoiceServerAsync(db.ConnectionString);
                servers.Add(firstStandby);
                frontDoor.Route(first.BaseUri, firstStandby.BaseUri);

                var programs = await AuthorAsync(csharpAuthor, version: 1, frontDoor.Uri, expectedActivationId: null, nodeSearchPath);
                outcome.Check(programs.AuthorExited, "the author of version 1 did not exit");
                var contract = InvoiceContract(programs.Document);
                payer = csharpAuthor
                    ? await InvoicePayer.StartTypeScriptAsync(frontDoor.Uri, contract, nodeSearchPath)
                    : await InvoicePayer.StartCSharpAsync(frontDoor.Uri, contract);
                await first.App.Services.GetRequiredService<ServerDeploymentRegistry>().RegisterDeploymentAsync(
                    InvoiceTenant, new ServerRegisterDeploymentRequest { DeploymentId = "dep-invoice-payer", BaseUri = payer.BaseUri });

                var firstRuntime = first.App.Services.GetRequiredService<ServerWorkflowRuntime>();
                var startV1 = InvoiceStart(csharpAuthor, 1, "inv-crash-1", amount: 500, operationKey: "op-crash-1");
                var started = await firstRuntime.StartWorkflowAsync(InvoiceTenant, startV1);
                var repeated = await firstRuntime.StartWorkflowAsync(InvoiceTenant, startV1);
                outcome.Check(started.RunId == repeated.RunId, "a repeated start with the same operation key made a second run");
                outcome.Check(started.DeploymentId.StartsWith("program:", StringComparison.Ordinal), $"the run of version 1 is not a portable run: {started.DeploymentId}");
                var waiting = await WaitForInvoiceAsync(firstRuntime, 1, "inv-crash-1", static run => run.CurrentNode == "ask" && run.Status == ServerWorkflowRunStatus.Waiting);
                outcome.Check(InvoiceStatus(waiting) == "submitted", $"the run of version 1 waits with status {InvoiceStatus(waiting)}");

                await using var crashLink = FrontDoor.Start();
                var database = new NpgsqlConnectionStringBuilder(db.ConnectionString);
                crashLink.Route(new Uri($"tcp://{database.Host}:{database.Port}/"));
                var replacement = await StartInvoiceServerAsync(new NpgsqlConnectionStringBuilder(db.ConnectionString) { Host = "127.0.0.1", Port = crashLink.Uri.Port }.ConnectionString);
                servers.Add(replacement);
                var standby = await StartInvoiceServerAsync(db.ConnectionString);
                servers.Add(standby);
                frontDoor.Route(replacement.BaseUri, standby.BaseUri);
                foreach (var old in new[] { first, firstStandby })
                {
                    outcome.Check(old.App.Services.GetRequiredService<ServerWorkflowRuntime>().RemoteBindingBatchCount == 0, "a server asked a worker to evaluate a binding");
                    await old.DisposeAsync();
                    servers.Remove(old);
                }

                var runtime = replacement.App.Services.GetRequiredService<ServerWorkflowRuntime>();
                var secondRuntime = standby.App.Services.GetRequiredService<ServerWorkflowRuntime>();
                var afterReplacement = await runtime.QueryWorkflowStateAsync(InvoiceTenant, "invoice", 1, "inv-crash-1");
                outcome.Check(afterReplacement is { Status: ServerWorkflowRunStatus.Waiting, CurrentNode: "ask" }, $"after the replacement the run of version 1 is {afterReplacement?.Status} at {afterReplacement?.CurrentNode}");

                var live = await AuthorAsync(csharpAuthor, version: 2, frontDoor.Uri, programs.ActivationId, nodeSearchPath);
                outcome.Check(live.AuthorExited, "the author of version 2 did not exit");
                outcome.Check(live.Digest != programs.Digest, "version 2 has the digest of version 1");

                outcome.Check(await StartIsRefusedAsync(runtime, InvoiceStart(csharpAuthor, 1, "inv-old-1", amount: 10, operationKey: "op-old-1")), "a start of version 1 after version 2 went live was not refused");
                var lost = await runtime.StartWorkflowAsync(InvoiceTenant, InvoiceStart(csharpAuthor, 2, "inv-lost-2", amount: 50, operationKey: "op-lost-2"));
                outcome.Check(lost.DeploymentId != started.DeploymentId, "a start after version 2 went live still used version 1");
                _ = await runtime.StartWorkflowAsync(InvoiceTenant, InvoiceStart(csharpAuthor, 2, "inv-late-2", amount: 900, operationKey: "op-late-2"));
                _ = await runtime.StartWorkflowAsync(InvoiceTenant, InvoiceStart(csharpAuthor, 2, "inv-small-2", amount: 40, operationKey: "op-small-2"));
                var small = await AttachInvoiceAsync(runtime, 2, "inv-small-2", db.ConnectionString);
                outcome.Check(small.Status == ServerWorkflowRunStatus.Succeeded && InvoiceStatus(small) == "closed-paid", $"the small invoice of version 2 is {small.Status} with status {InvoiceStatus(small)}");
                await payer.WaitForCountsAsync("inv-small-2", expectedProviderCalls: 1, expectedAttempts: 1);
                outcome.Check(payer.ProviderCalls("inv-small-2") == 1 && payer.Attempts("inv-small-2") == 1, $"the small invoice took {payer.Attempts("inv-small-2")} attempts and {payer.ProviderCalls("inv-small-2")} provider calls");

                Guid approval = await PendingApprovalAsync(db.ConnectionString, InvoiceTenant, "inv-crash-1");
                using var approver = InvoiceClient(frontDoor.Uri, "approver-1|invoices.approve");
                var decision = new ApprovalDecisionRequestV1 { DecisionId = Guid.NewGuid().ToString("D"), Outcome = ApprovalOutcomeV1.Approved };
                var decided = await new BifrostClient(approver).DecideApprovalAsync(approval, decision);
                var decidedAgain = await new BifrostClient(approver).DecideApprovalAsync(approval, decision);
                outcome.Check(decided.Disposition == ServerCommitDispositionV1.Committed, $"the approval was {decided.Disposition}");
                outcome.Check(decidedAgain.Disposition == ServerCommitDispositionV1.Duplicate, $"a repeated approval was {decidedAgain.Disposition}");
                outcome.Check(await ApprovalBeatItsTimeoutAsync(db.ConnectionString, approval), "the approval was not decided before its timeout");

                await payer.WaitForHeldAsync("inv-crash-1");
                frontDoor.Route(standby.BaseUri);
                await frontDoor.CutAsync(replacement.BaseUri);
                await crashLink.CutAsync(null);
                await Bifrost.Tests.Shared.AsyncResourceStack.StopWebApplicationAsync(replacement.App, ShutdownMode.SimulatedCrash);
                await replacement.App.DisposeAsync();
                servers.Remove(replacement);

                var paid = await AttachInvoiceAsync(secondRuntime, 1, "inv-crash-1", db.ConnectionString);
                outcome.Check(paid.Status == ServerWorkflowRunStatus.Succeeded, $"the run of version 1 is {paid.Status} at {paid.CurrentNode}: {await InvoiceHistoryAsync(db.ConnectionString, "inv-crash-1")}");
                outcome.Check(InvoiceStatus(paid) == "closed-paid", $"the run of version 1 ended with status {InvoiceStatus(paid)}");
                outcome.Check(InvoiceReceipt(paid) == "r-inv-crash-1-1", $"the run of version 1 has the receipt {InvoiceReceipt(paid)}");
                await payer.WaitForCountsAsync("inv-crash-1", expectedProviderCalls: 1, expectedAttempts: 2);
                outcome.Check(payer.ProviderCalls("inv-crash-1") == 1, $"the provider was called {payer.ProviderCalls("inv-crash-1")} times for the crashed payment");
                outcome.Check(payer.Attempts("inv-crash-1") == 2, $"the crashed payment had {payer.Attempts("inv-crash-1")} attempts");
                outcome.Check(await QueueRowsAsync(db.ConnectionString, "inv-crash-1") == 0, "the approval timeout of the paid run is still armed");

                var held = await AttachInvoiceAsync(secondRuntime, 2, "inv-lost-2", db.ConnectionString);
                outcome.Check(held.Status == ServerWorkflowRunStatus.ReviewRequired, $"the payment with a lost reply left the run {held.Status} at {held.CurrentNode}");
                await payer.WaitForCountsAsync("inv-lost-2", expectedProviderCalls: 1, expectedAttempts: 1);
                outcome.Check(payer.ProviderCalls("inv-lost-2") == 1, $"the provider was called {payer.ProviderCalls("inv-lost-2")} times for the lost reply");

                var late = await AttachInvoiceAsync(secondRuntime, 2, "inv-late-2", db.ConnectionString);
                outcome.Check(late.Status == ServerWorkflowRunStatus.Succeeded && InvoiceStatus(late) == "rejected", $"the large invoice of version 2 is {late.Status} with status {InvoiceStatus(late)}");
                outcome.Check(payer.ProviderCalls("inv-late-2") == 0, "the timed-out invoice was paid");

                await secondRuntime.RecoverInFlightWorkflowsAsync(CancellationToken.None);
                await secondRuntime.WaitForRecoveredTasksAsync(CancellationToken.None);
                outcome.Check(payer.ProviderCalls("inv-lost-2") == 1, "recovery paid the held invoice again");
                outcome.Check(secondRuntime.RemoteBindingBatchCount == 0, "a server asked a worker to evaluate a binding");
                outcome.Log = payer.Describe();
            }
            finally
            {
                foreach (var server in servers)
                {
                    await server.DisposeAsync();
                }

                if (payer is not null)
                {
                    await payer.DisposeAsync();
                }
            }

            return outcome;
        }

        /// <summary>Publishes and activates the invoice program of one author and version, as that author does it.</summary>
        private static async Task<AuthoredProgram> AuthorAsync(bool csharpAuthor, int version, Uri server, string? expectedActivationId, string? nodeSearchPath)
        {
            string bearer = $"{InvoiceTenant}|author-1|programs.publish";
            if (!csharpAuthor)
            {
                var (result, exitCode) = await NodeProcess.RunToExitAsync("author", new { Url = server.ToString(), BearerToken = bearer, Version = version, ExpectedActivationId = expectedActivationId }, nodeSearchPath);
                if (!result.TryGetProperty("ok", out var ok))
                {
                    throw new InvalidOperationException("The TypeScript author failed: " + result.GetRawText());
                }

                return new AuthoredProgram(ok.GetProperty("digest").GetString()!, ok.GetProperty("document").GetString()!, ok.GetProperty("activationId").GetString()!, exitCode == 0);
            }

            var compiled = ServiceCompiler.CompileJson(CSharpInvoiceDocument(version));
            var program = compiled.IsSuccess && compiled.Service is { } service
                ? service
                : throw new InvalidOperationException("The C# invoice program did not compile: " + string.Join("; ", compiled.Diagnostics.Select(static d => $"{d.Code} {d.Path} {d.Message}")));
            using var http = InvoiceClient(server, "author-1|programs.publish");
            var client = new BifrostClient(http);
            await client.PublishProgramAsync(new ProgramPublishRequestV1 { Format = 4, Digest = program.Digest, Document = program.PortableJson });
            var activated = await client.ActivateProgramAsync(
                new ProgramActivateRequestV1 { ServiceSchema = "invoices", ServiceKey = "invoices", Digest = program.Digest, ExpectedActivationId = expectedActivationId });
            return new AuthoredProgram(program.Digest, program.PortableJson, activated.ActivationId, AuthorExited: true);
        }

        /// <summary>
        /// The document of one build of the C# author. The catalog declares both versions of the workflow, because an
        /// assembly declares a service key once. The build of version 1 held only the workflow of version 1, and the build
        /// of version 2 replaced it, so each document is the generated document with only the workflow of its version.
        /// </summary>
        private static string CSharpInvoiceDocument(int version)
        {
            var document = JsonNode.Parse(InvoicesPortableExpressions.Document)!.AsObject();
            var workflows = document["workflows"]!.AsArray();
            foreach (var workflow in workflows.Where(w => w!["key"]!["version"]!.GetValue<int>() != version).ToList())
            {
                workflows.Remove(workflow);
            }

            return document.ToJsonString();
        }

        /// <summary>The contract of the payment job, with the schema digests that the program pins.</summary>
        private static HandlerJobContractV1 InvoiceContract(string document)
        {
            using var parsed = JsonDocument.Parse(document);
            string digest = parsed.RootElement.GetProperty("schemas").EnumerateArray()
                .Single(static schema => schema.GetProperty("id").GetString() == InvoiceSchema)
                .GetProperty("digest").GetString()!;
            return new HandlerJobContractV1
            {
                JobName = "pay",
                JobVersion = 1,
                RequestSchemaId = InvoiceSchema,
                RequestSchemaDigest = digest,
                ResultSchemaId = InvoiceSchema,
                ResultSchemaDigest = digest,
            };
        }

        private static ServerWorkflowStartRequest InvoiceStart(bool csharpAuthor, int version, string id, int amount, string operationKey)
        {
            var payload = csharpAuthor
                ? JsonSerializer.SerializeToElement(new { id, amount, status = "new", receipt = string.Empty, due = "9000-01-01T00:00:00.000Z" })
                : JsonSerializer.SerializeToElement(new { id, amount, status = "new", receipt = string.Empty });
            return new ServerWorkflowStartRequest
            {
                WorkflowName = "invoice",
                WorkflowVersion = version,
                Scope = id,
                OperationKey = operationKey,
                InitialState = MakeEnvelope(InvoiceSchema, 1, payload),
            };
        }

        private static async Task<bool> StartIsRefusedAsync(ServerWorkflowRuntime runtime, ServerWorkflowStartRequest request)
        {
            try
            {
                _ = await runtime.StartWorkflowAsync(InvoiceTenant, request);
                return false;
            }
            catch (Exception error) when (error is InvalidOperationException or ArgumentException or KeyNotFoundException)
            {
                return true;
            }
        }

        private static string? InvoiceStatus(ServerWorkflowSnapshot run) =>
            ((JsonElement)run.State.Payload!).TryGetProperty("status", out var status) ? status.GetString() : null;

        private static string? InvoiceReceipt(ServerWorkflowSnapshot run) =>
            ((JsonElement)run.State.Payload!).TryGetProperty("receipt", out var receipt) ? receipt.GetString() : null;

        private static async Task<ServerWorkflowSnapshot> WaitForInvoiceAsync(
            ServerWorkflowRuntime runtime, int version, string scope, Func<ServerWorkflowSnapshot, bool> reached)
        {
            using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(30));
            while (true)
            {
                if (await runtime.QueryWorkflowStateAsync(InvoiceTenant, "invoice", version, scope, timeout.Token) is { } run && reached(run))
                {
                    return run;
                }

                await Task.Delay(TimeSpan.FromMilliseconds(20), timeout.Token);
            }
        }

        private static async Task<ServerWorkflowSnapshot> AttachInvoiceAsync(ServerWorkflowRuntime runtime, int version, string scope, string connectionString)
        {
            using var attach = new CancellationTokenSource(TimeSpan.FromSeconds(60));
            try
            {
                return await runtime.AttachWorkflowAsync(InvoiceTenant, "invoice", version, scope, attach.Token)
                    ?? throw new InvalidOperationException($"The invoice {scope} was not found.");
            }
            catch (OperationCanceledException) when (attach.IsCancellationRequested)
            {
                var current = await runtime.QueryWorkflowStateAsync(InvoiceTenant, "invoice", version, scope);
                throw new TimeoutException($"The invoice {scope} did not settle: {current?.Status} at {current?.CurrentNode}. {await InvoiceHistoryAsync(connectionString, scope)}");
            }
        }

        private static HttpClient InvoiceClient(Uri server, string actorAndGrants)
        {
            var http = CreateHttp2Client(server, InvoiceTenant);
            http.DefaultRequestHeaders.Authorization = new AuthenticationHeaderValue("Bearer", $"{InvoiceTenant}|{actorAndGrants}");
            return http;
        }

        private static async Task<RunningApp> StartInvoiceServerAsync(string connectionString)
        {
            var app = await StartPortableHostAsync(connectionString, counter: null, configure: static opts =>
            {
                opts.AddPool("payments", 8);
                opts.StepLeaseDuration = TimeSpan.FromSeconds(Math.Min(10, 2 * TestTiming.Scale));
            });
            return app;
        }

        /// <summary>Reads whether the approval has a timeout and was approved before it, both in database time.</summary>
        private static async Task<bool> ApprovalBeatItsTimeoutAsync(string connectionString, Guid approval)
        {
            await using var connectionScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(connectionString);
            var connection = connectionScope.Connection;
            await using var read = new NpgsqlCommand(
                "SELECT status = 'Approved' AND timeout_at IS NOT NULL AND decided_at < timeout_at FROM bifrost_server.workflow_approval WHERE approval_id = $1", connection);
            PgParamBuilder.For(read.Parameters).Uuid(approval);
            return await read.ExecuteScalarAsync() is true;
        }

        private static async Task<long> QueueRowsAsync(string connectionString, string scope)
        {
            await using var connectionScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(connectionString);
            var connection = connectionScope.Connection;
            await using var read = new NpgsqlCommand("SELECT count(*) FROM bifrost_server.workflow_queue WHERE tenant = $1 AND scope = $2", connection);
            PgParamBuilder.For(read.Parameters)
                .Text(InvoiceTenant)
                .Text(scope);
            return (long)(await read.ExecuteScalarAsync())!;
        }

        /// <summary>Describes the history, the decision failures and the lease of one invoice, for the message of a failed clause.</summary>
        private static async Task<string> InvoiceHistoryAsync(string connectionString, string scope)
        {
            await using var connectionScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(connectionString);
            var connection = connectionScope.Connection;
            await using var read = new NpgsqlCommand(
                """
                SELECT concat_ws(' | ',
                    (SELECT string_agg(kind || ' ' || node_key || ' ' || coalesce(attempt::text, '-') || ' ' || coalesce(detail, ''), '; ' ORDER BY sequence)
                     FROM bifrost_server.workflow_history WHERE tenant = $1 AND scope = $2),
                    (SELECT string_agg(node_key || ': ' || reason, '; ') FROM bifrost_server.workflow_decision_failure WHERE tenant = $1 AND scope = $2),
                    (SELECT status || ' lease ' || coalesce(lease_expires_at::text, 'none') || ' attempt ' || attempt FROM bifrost_server.workflow_run WHERE tenant = $1 AND scope = $2),
                    (SELECT string_agg(queue_kind::text || ' ' || pool, '; ') FROM bifrost_server.workflow_queue WHERE tenant = $1 AND scope = $2),
                    (SELECT 'intents ' || string_agg(i.pool || ' lease ' || coalesce(i.lease_expires_at::text, 'none') || ' outcome ' || coalesce(i.outcome_kind::text, '-'), '; ') FROM bifrost_allocation.intent i
                     WHERE i.tenant = $1 AND i.work_id = (SELECT active_work_id FROM bifrost_server.workflow_run WHERE tenant = $1 AND scope = $2)),
                    (SELECT 'slots ' || string_agg(pool || ' ' || taken_at::text, '; ') FROM bifrost_server.workflow_slot WHERE tenant = $1 AND scope = $2),
                    (SELECT 'checkpoints ' || string_agg(coalesce(node_key, '-') || '@' || revision, ' ' ORDER BY revision) FROM bifrost_server.workflow_checkpoint WHERE run_id = (SELECT run_id FROM bifrost_server.workflow_run WHERE tenant = $1 AND scope = $2)),
                    (SELECT 'run ' || coalesce(current_node, '-') || ' rev ' || revision || ' work ' || coalesce(active_work_id::text, '-') || ' staged ' || coalesce(staged_dispatch::text, '-') FROM bifrost_server.workflow_run WHERE tenant = $1 AND scope = $2))
                """,
                connection);
            PgParamBuilder.For(read.Parameters)
                .Text(InvoiceTenant)
                .Text(scope);
            return await read.ExecuteScalarAsync() as string ?? "no history";
        }

        /// <summary>A published program: its digest, its canonical document, its activation, and whether its author exited.</summary>
        private sealed record AuthoredProgram(string Digest, string Document, string ActivationId, bool AuthorExited);

        /// <summary>The clauses of one run of the scenario that did not hold.</summary>
        private sealed class InvoiceOutcome
        {
            public List<string> Failures { get; } = [];

            public string Log { get; set; } = string.Empty;

            public void Check(bool holds, string failure)
            {
                if (!holds)
                {
                    this.Failures.Add(failure);
                }
            }
        }

        /// <summary>
        /// The worker that pays, in the language that the author does not use. The payment provider is an effect: it
        /// records each call. A <c>lost</c> invoice gets no reply from the provider, and the first attempt of a
        /// <c>crash</c> invoice waits after the payment until its server stops.
        /// </summary>
        private sealed class InvoicePayer : IAsyncDisposable
        {
            private readonly NodeProcess? node;
            private readonly RunningApp? app;
            private readonly ConcurrentQueue<(string Event, string Id, int Attempt)> events = new();
            private readonly ConcurrentDictionary<string, TaskCompletionSource> holds = new(StringComparer.Ordinal);

            private InvoicePayer(NodeProcess? node, RunningApp? app, Uri baseUri)
            {
                this.node = node;
                this.app = app;
                this.BaseUri = baseUri;
            }

            public Uri BaseUri { get; }

            public static async Task<InvoicePayer> StartTypeScriptAsync(Uri server, HandlerJobContractV1 contract, string? nodeSearchPath)
            {
                var node = await NodeProcess.StartWorkerAsync(
                    new { Behaviour = "invoice-pay", ServerUrl = server.ToString(), Sessions = true, DeploymentName = "ts-payer", Contract = contract },
                    nodeSearchPath);
                return new InvoicePayer(node, null, node.Url);
            }

            public static async Task<InvoicePayer> StartCSharpAsync(Uri server, HandlerJobContractV1 contract)
            {
                InvoicePayer? payer = null;
                var builder = WebApplication.CreateSlimBuilder();
                builder.Logging.ClearProviders();
                builder.WebHost.ConfigureKestrel(static kestrel => kestrel.Listen(IPAddress.Loopback, 0, static listen => listen.Protocols = HttpProtocols.Http2));
                builder.Services.Configure<HostOptions>(static host => host.ShutdownTimeout = TimeSpan.FromSeconds(1));
                builder.Services.AddBifrostHandlerSdk(
                    opts =>
                    {
                        opts.DeploymentName = "cs-payer";
                        opts.ServerBaseUri = server;
                    },
                    registry => registry
                        .AddJobContract(contract)
                        .AddRawJobHandler("pay", 1, (context, input, cancellationToken) => payer!.PayAsync(context, input, cancellationToken), InvoiceSchema, InvoiceSchema));
                var app = builder.Build();
                app.MapBifrostHandlerSdk();
                await Bifrost.Tests.Shared.AsyncResourceStack.StartWebApplicationAsync(app);
                var running = new RunningApp(app, new Uri(app.Urls.First()));
                payer = new InvoicePayer(null, running, running.BaseUri);
                return payer;
            }

            public int ProviderCalls(string id) => this.node is { } node
                ? node.Events.Count(e => Event(e) == "provider-call" && e.GetProperty("id").GetString() == id)
                : this.events.Count(e => e.Event == "provider-call" && e.Id == id);

            public int Attempts(string id) => this.node is { } node
                ? node.Events.Count(e => Event(e) == "pay-attempt" && e.GetProperty("id").GetString() == id)
                : this.events.Count(e => e.Event == "attempt" && e.Id == id);

            public async Task WaitForCountsAsync(string id, int expectedProviderCalls, int expectedAttempts)
            {
                if (this.node is not { } node)
                {
                    return;
                }

                if (expectedProviderCalls > 0)
                {
                    await node.WaitForCountAsync(e => Event(e) == "provider-call" && e.GetProperty("id").GetString() == id, expectedProviderCalls);
                }

                if (expectedAttempts > 0)
                {
                    await node.WaitForCountAsync(e => Event(e) == "pay-attempt" && e.GetProperty("id").GetString() == id, expectedAttempts);
                }
            }

            public async Task WaitForHeldAsync(string id)
            {
                if (this.node is { } node)
                {
                    _ = await node.WaitForAsync(e => Event(e) == "pay-held" && e.GetProperty("id").GetString() == id);
                    return;
                }

                await this.Hold(id).Task.WaitAsync(TimeSpan.FromSeconds(60));
            }

            public string Describe() => this.node is { } node
                ? string.Join(" ", node.Events.Select(static e => e.GetRawText())) + " " + node.ErrorText
                : string.Join(" ", this.events.Select(static e => $"{e.Event}:{e.Id}:{e.Attempt}"));

            public async ValueTask DisposeAsync()
            {
                if (this.node is not null)
                {
                    await this.node.DisposeAsync();
                }

                if (this.app is not null)
                {
                    await this.app.DisposeAsync();
                }
            }

            private TaskCompletionSource Hold(string id) =>
                this.holds.GetOrAdd(id, static _ => new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously));

            private async ValueTask<JsonElement> PayAsync(HandlerAttemptContext context, JsonElement input, CancellationToken cancellationToken)
            {
                string id = input.GetProperty("id").GetString()!;
                int amount = input.GetProperty("amount").GetInt32();
                this.events.Enqueue(("attempt", id, context.Attempt));
                var receipt = await context.ExecuteExternalEffectAsync(
                    "charge",
                    "payments",
                    new { id, amount },
                    _ =>
                    {
                        this.events.Enqueue(("provider-call", id, context.Attempt));
                        return id.Contains("lost", StringComparison.Ordinal)
                            ? throw new TimeoutException("The payment provider sent no reply.")
                            : ValueTask.FromResult(new PaymentReceipt($"r-{id}-{context.Attempt}"));
                    },
                    cancellationToken);
                if (id.Contains("crash", StringComparison.Ordinal) && this.Hold(id) is { Task.IsCompleted: false } hold)
                {
                    hold.TrySetResult();
                    await Bifrost.Tests.Shared.DeterministicLatch.WaitUntilCanceledAsync(cancellationToken);
                }

                var paid = JsonNode.Parse(input.GetRawText())!.AsObject();
                paid["status"] = "paid";
                paid["receipt"] = receipt.Receipt;
                return JsonSerializer.SerializeToElement(paid);
            }
        }

        /// <summary>The observation of the payment provider.</summary>
        /// <param name="Receipt">The receipt.</param>
        private sealed record PaymentReceipt(string Receipt);

        /// <summary>
        /// One address for the servers, as a load balancer gives it. Each new connection goes to the first server of the
        /// current route that accepts it, so the servers behind it can be replaced while the workers and clients keep the
        /// address. Only the accept loop adds pumps. Shutdown joins that loop before draining every
        /// connection, including the pending half of a link that the test cut during a payment.
        /// </summary>
        private sealed class FrontDoor : IAsyncDisposable
        {
            private readonly object gate = new();
            private readonly TcpListener listener;
            private readonly CancellationTokenSource stop = new();
            private readonly List<Task> pumps = [];
            private readonly Task accepting;
            private readonly Dictionary<(TcpClient Client, TcpClient Server), Uri> links = [];
            private readonly Dictionary<Uri, long> backendCutEpochs = [];
            private Uri[] backends = [];
            private long allCutEpoch;

            private FrontDoor(TcpListener listener)
            {
                this.listener = listener;
                this.Uri = new Uri($"http://127.0.0.1:{((IPEndPoint)listener.LocalEndpoint).Port}/");
                this.accepting = this.AcceptAsync();
            }

            public Uri Uri { get; }

            public static FrontDoor Start()
            {
                var listener = new TcpListener(IPAddress.Loopback, 0);
                listener.Start();
                return new FrontDoor(listener);
            }

            public void Route(params Uri[] servers)
            {
                lock (this.gate)
                {
                    this.backends = servers;
                }
            }

            /// <summary>
            /// Closes each open connection to a backend at once, as a crash of that backend does. With no backend, it
            /// closes every connection and routes no new one.
            /// </summary>
            /// <param name="backend">The backend, or null for all.</param>
            public Task CutAsync(Uri? backend)
            {
                List<KeyValuePair<(TcpClient Client, TcpClient Server), Uri>> toClose;
                lock (this.gate)
                {
                    if (backend is null)
                    {
                        this.allCutEpoch++;
                        this.backends = [];
                    }
                    else
                    {
                        this.backendCutEpochs[backend] = this.GetBackendCutEpochLocked(backend) + 1;
                    }

                    toClose = this.links.Where(link => backend is null || link.Value == backend).ToList();
                }

                foreach (var link in toClose)
                {
                    ClosePair(link.Key.Client, link.Key.Server);
                }

                return Task.CompletedTask;
            }

            public async ValueTask DisposeAsync()
            {
                try
                {
                    await this.stop.CancelAsync();
                    using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(5));
                    await this.accepting.WaitAsync(timeout.Token);
                    await Task.WhenAll(this.pumps).WaitAsync(timeout.Token);
                }
                finally
                {
                    this.listener.Stop();
                    this.stop.Dispose();
                }
            }

            private static void ClosePair(TcpClient client, TcpClient server)
            {
                try
                {
                    client.Client?.Close(0);
                    server.Client?.Close(0);
                }
                catch (ObjectDisposedException)
                {
                }
            }

            private long GetBackendCutEpochLocked(Uri backend) =>
                this.backendCutEpochs.TryGetValue(backend, out long epoch) ? epoch : 0;

            private async Task AcceptAsync()
            {
                while (!this.stop.IsCancellationRequested)
                {
                    TcpClient client;
                    try
                    {
                        client = await this.listener.AcceptTcpClientAsync(this.stop.Token);
                    }
                    catch (Exception error) when (error is OperationCanceledException or SocketException or ObjectDisposedException)
                    {
                        return;
                    }

                    this.pumps.Add(this.ForwardAsync(client));
                }
            }

            private static async Task CopyAsync(NetworkStream source, NetworkStream destination, CancellationToken cancellationToken)
            {
                try
                {
                    await source.CopyToAsync(destination, cancellationToken);
                }
                catch (Exception error) when (error is OperationCanceledException or IOException or SocketException or ObjectDisposedException)
                {
                }
            }

            private async Task ForwardAsync(TcpClient client)
            {
                using (client)
                {
                    if (await ProcessBackendsAsync(client))
                    {
                        return;
                    }
                }

                async ValueTask<bool> ProcessBackendsAsync(TcpClient client)
                {
                    using var server = new TcpClient();
                    Uri? connected = null;
                    long observedAllCut = 0;
                    long observedBackendCut = 0;
                    Uri[] snapshot;
                    lock (this.gate)
                    {
                        snapshot = this.backends;
                        observedAllCut = this.allCutEpoch;
                    }

                    foreach (var backend in snapshot)
                    {
                        lock (this.gate)
                        {
                            if (this.allCutEpoch != observedAllCut || !this.backends.Contains(backend))
                            {
                                continue;
                            }

                            observedBackendCut = this.GetBackendCutEpochLocked(backend);
                        }

                        try
                        {
                            await server.ConnectAsync(backend.Host, backend.Port, this.stop.Token);
                            connected = backend;
                            break;
                        }
                        catch (OperationCanceledException) when (this.stop.IsCancellationRequested)
                        {
                            return true;
                        }
                        catch (SocketException)
                        {
                        }
                    }

                    if (connected is null)
                    {
                        return true;
                    }

                    var inbound = client.GetStream();
                    var outbound = server.GetStream();
                    bool cutDuringConnect;
                    lock (this.gate)
                    {
                        cutDuringConnect = this.allCutEpoch != observedAllCut ||
                                           this.GetBackendCutEpochLocked(connected) != observedBackendCut ||
                                           !this.backends.Contains(connected);
                        if (!cutDuringConnect)
                        {
                            this.links[(client, server)] = connected;
                        }
                    }

                    if (cutDuringConnect)
                    {
                        ClosePair(client, server);
                        return true;
                    }

                    using var linked = CancellationTokenSource.CreateLinkedTokenSource(this.stop.Token);
                    try
                    {
                        var request = CopyAsync(inbound, outbound, linked.Token);
                        var response = CopyAsync(outbound, inbound, linked.Token);
                        await Task.WhenAny(request, response);
                        await linked.CancelAsync();
                        await Task.WhenAll(request, response);
                    }
                    finally
                    {
                        lock (this.gate)
                        {
                            this.links.Remove((client, server));
                        }
                    }

                    return false;
                }
            }
        }
    }
}
