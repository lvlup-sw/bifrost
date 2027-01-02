using System.Text.Json;
using Bifrost.Contracts;
using Bifrost.Execution;
using Microsoft.CodeAnalysis;
using Microsoft.CodeAnalysis.CSharp;

namespace Bifrost.Tests.Execution;

public sealed class TypedWorkflowClientTests
{
    [Test]
    public async Task TypedWaitPreservesTheExistingContractAndReducers()
    {
        var item = (WorkflowSignalItem<Invoice, Payment>)new Reminder().Flow.Single();
        await Assert.That(item.Key).IsEqualTo("wait");
        await Assert.That(item.SignalName).IsEqualTo("payment");
        await Assert.That(item.PayloadSchema).IsEqualTo("payment.v1");
        await Assert.That(item.Timeout).IsEqualTo(TimeSpan.FromDays(1));
        await Assert.That(item.SignaledLabel).IsEqualTo("paid");
        await Assert.That(item.TimedOutLabel).IsEqualTo("expired");
        var before = new Invoice(15);
        await Assert.That(item.OnSignaled(before, new Payment(5))).IsEqualTo(new Invoice(10));
        await Assert.That((item.OnTimedOut ?? throw new InvalidOperationException("Expected non-null value."))(before)).IsEqualTo(before with { Overdue = true });
        await Assert.That(before).IsEqualTo(new Invoice(15));
    }

    [Test]
    public async Task SignalRequiresAPositiveWireVersion()
    {
        await Assert.That(() => new WorkflowSignal<Payment>("payment", new("payment.v1", 0)))
            .Throws<ArgumentOutOfRangeException>();
    }

    [Test]
    public async Task ReconnectUsesTheOpaqueIdWithoutSerializingTheLiveHandle()
    {
        var run = new LimitedRun();
        var accepted = new WorkflowStartResult<Invoice>.Accepted(run,
            new WorkflowStartReceipt("tenant", "scope", 1, "billing", "reminder", 1, "graph", "activation"), true);
        var json = JsonSerializer.SerializeToElement(accepted);
        await Assert.That(json.TryGetProperty("Run", out _)).IsFalse();
        await Assert.That(json.GetProperty("Replayed").GetBoolean()).IsTrue();
        var restoredId = JsonSerializer.Deserialize<WorkflowRunId>(JsonSerializer.Serialize(run.Id));
        await Assert.That(restoredId).IsEqualTo(run.Id);
    }

    [Test]
    public async Task UnsupportedCapabilitiesCannotLookLikeSuccessfulOperations()
    {
        WorkflowRun<Invoice> run = new LimitedRun();
        await Assert.That(async () => await run.SignalAsync(Reminder.PaymentReceived, new Payment(5), "payment-1"))
            .Throws<NotSupportedException>();
        await Assert.That(async () => await run.GetSnapshotAsync()).Throws<NotSupportedException>();
        await Assert.That(async () => await run.WaitForCompletionAsync()).Throws<NotSupportedException>();
        await Assert.That(async () => await run.RequestCancellationAsync()).Throws<NotSupportedException>();
        await Assert.That(() => run.ReadHistoryAsync()).Throws<NotSupportedException>();
        await Assert.That(() => run.WatchAsync()).Throws<NotSupportedException>();
    }

    [Test]
    public async Task ConsumerCanAwaitCompletionButCannotAwaitARunOrUseARejectedRun()
    {
        var files = ((string)(AppContext.GetData("TRUSTED_PLATFORM_ASSEMBLIES") ?? throw new InvalidOperationException("Expected non-null value."))).Split(Path.PathSeparator)
            .Append(typeof(WorkflowRun<>).Assembly.Location)
            .Append(typeof(WorkflowCompletion<>).Assembly.Location)
            .Distinct();
        var references = files.Select(path => MetadataReference.CreateFromFile(path)).ToArray();
        Diagnostic[] Errors(string statement)
        {
            var source = $$"""
                using System.Threading.Tasks;
                using Bifrost.Execution;
                class Consumer
                {
                    async Task Observe(WorkflowRun<string> run, WorkflowStartResult<string>.Rejected rejected)
                    {
                        {{statement}}
                    }
                }
                """;
            var compilation = Bifrost.Tests.Shared.InMemoryCompilationHost.CreateWithReferences(
                "Consumer",
                [CSharpSyntaxTree.ParseText(source)],
                references,
                new CSharpCompilationOptions(OutputKind.DynamicallyLinkedLibrary));
            return compilation.GetDiagnostics().Where(d => d.Severity == DiagnosticSeverity.Error).ToArray();
        }

        await Assert.That(Errors("await run.WaitForCompletionAsync();")).IsEmpty();
        await Assert.That(Errors("await run;").Single().Id).IsEqualTo("CS1061");
        await Assert.That(Errors("await rejected.Run.WaitForCompletionAsync();").Single().Id).IsEqualTo("CS1061");
        await Assert.That(Errors("await run.SignalAsync(new WorkflowSignal<int>(\"payment\", new(\"payment.v1\", 1)), \"invalid\", \"key\");")
            .Single().Id).IsEqualTo("CS0411");
    }

    private sealed class LimitedRun() : WorkflowRun<Invoice>(new("limited"));

    private sealed record Payment(int Amount);

    private sealed record Invoice(int Balance, bool Overdue = false);

    private sealed class Reminder : Workflow<Invoice>
    {
        internal static WorkflowSignal<Payment> PaymentReceived { get; } = new("payment", new("payment.v1", 1));

        public override WorkflowPlan<Invoice> Flow =>
        [
            AwaitSignal("wait", PaymentReceived, static (state, payment) => state with { Balance = state.Balance - payment.Amount },
                timeout: TimeSpan.FromDays(1), onTimedOut: static state => state with { Overdue = true },
                signaledLabel: "paid", timedOutLabel: "expired"),
        ];
    }
}
