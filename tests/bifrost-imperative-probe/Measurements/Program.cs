extern alias probe;

using System.Collections.Immutable;
using System.Diagnostics;
using System.Globalization;
using System.Reflection;
using System.Text;
using System.Text.Json;
using Bifrost.Execution;
using Bifrost.Execution.Continuation;
using Bifrost.Services;
using Bifrost.Services.Compilation;
using Microsoft.CodeAnalysis;
using Microsoft.CodeAnalysis.CSharp;
using Microsoft.Extensions.Time.Testing;
using Probe = Bifrost.ImperativeProbe.ExecutionFixtures;
using PlanGenerator = Bifrost.Generators.WorkflowIncrementalGenerator;
using MethodGenerator = probe::Bifrost.Generators.WorkflowIncrementalGenerator;

namespace Bifrost.ImperativeProbe;

internal static class Program
{
    private const int Count = 128;
    private const int Rounds = 8;
    private const string Root = "tests/bifrost-imperative-probe/";
    private static readonly ImmutableArray<MetadataReference> References =
        [.. ((string)AppContext.GetData("TRUSTED_PLATFORM_ASSEMBLIES")!).Split(Path.PathSeparator)
            .Except([typeof(Program).Assembly.Location, typeof(PlanGenerator).Assembly.Location, typeof(MethodGenerator).Assembly.Location])
            .Select(path => MetadataReference.CreateFromFile(path))];

    public static async Task Main(string[] args)
    {
        CultureInfo.CurrentCulture = CultureInfo.InvariantCulture;
        if (Environment.ProcessorCount != 4) throw new InvalidOperationException("Use four logical processors.");
        var header = "sdk,runtime,roslyn,cpu_set,workflow,form,round,position,clean_ms,edit_ms,generated_utf8,pe_bytes," +
            "runs,p50_us,p95_us,runs_per_s,allocated_per_run,initial_utf8,waiting_utf8,terminal_utf8,graph";
        await using var output = new StreamWriter(args[0]);
        await output.WriteLineAsync(header);
        var version = typeof(CSharpCompilation).Assembly.GetName().Version;
        foreach (var invoice in new[] { true, false })
        {
            var name = invoice ? "Invoice" : "Order";
            var forms = new[] { new Consumer(invoice, false), new Consumer(invoice, true) };
            var local = forms.Select(f => Load(f.Build().Image, invoice)).ToArray();
            var sizes = await ValidateAsync(invoice, local);
            for (var round = -1; round <= Rounds; round++)
            {
                for (var position = 1; position <= 2; position++)
                {
                    var index = (round + position) & 1;
                    var form = forms[index];
                    Collect();
                    var build = form.Build();
                    Collect();
                    var runtime = await MeasureAsync(invoice, local[index]);
                    if (round < 1) continue;
                    var style = index == 0 ? "plan" : "method";
                    await output.WriteLineAsync($"{args[1]},{Environment.Version},{version},\"{args[2]}\",{name},{style},{round},{position}," +
                        $"{build.Clean:F4},{build.Edit:F4},{build.Generated},{build.Image.Length}," +
                        $"{Count},{runtime.Median:F3},{runtime.P95:F3},{runtime.Rate:F2},{runtime.Bytes:F1}," +
                        $"{sizes.Initial},{sizes.Waiting},{sizes.Terminal},{local[index].Graph.Digest}");
                }
            }
        }
    }

    private static void Collect()
    {
        GC.Collect();
        GC.WaitForPendingFinalizers();
        GC.Collect();
    }

    private sealed record BuildSample(byte[] Image, int Generated, double Clean, double Edit);

    /// <summary>Both forms use cached reference metadata and source text. Each clean build
    /// creates a compilation and driver. The edit reuses both and replaces one tree.</summary>
    private sealed class Consumer(bool invoice, bool method)
    {
        private readonly string catalog = File.ReadAllText(Root + (invoice ? "Controls/Invoice.cs" : "Controls/Order.cs"));
        private readonly string body = File.ReadAllText(Root + (invoice ? "Invoice/Reminder.cs" : "Order/Payment.cs"));

        internal BuildSample Build()
        {
            var start = Stopwatch.GetTimestamp();
            var symbols = new List<string>();
#if NET11_0_OR_GREATER
            symbols.Add("NET11_0_OR_GREATER");
#endif
            if (method) symbols.Add("IMPERATIVE_BODY");
            var options = new CSharpParseOptions(LanguageVersion.Preview, preprocessorSymbols: symbols);
            var trees = new List<SyntaxTree> { CSharpSyntaxTree.ParseText(catalog, options, "Catalog.cs") };
            if (method) trees.Add(CSharpSyntaxTree.ParseText(body, options, "Workflow.cs"));
            var compilation = CSharpCompilation.Create("Consumer", trees, References, new CSharpCompilationOptions(
                OutputKind.DynamicallyLinkedLibrary, optimizationLevel: OptimizationLevel.Release,
                deterministic: true, nullableContextOptions: NullableContextOptions.Enable));
            IIncrementalGenerator generator = method ? new MethodGenerator() : new PlanGenerator();
            GeneratorDriver driver = CSharpGeneratorDriver.Create([generator.AsSourceGenerator()], parseOptions: options);
            byte[] Emit(Compilation source)
            {
                driver = driver.RunGeneratorsAndUpdateCompilation(source, out var target, out var diagnostics);
                using var stream = new MemoryStream();
                var result = target.Emit(stream);
                if (!result.Success || diagnostics.Length != 0)
                {
                    throw new InvalidOperationException(string.Join(Environment.NewLine, diagnostics.Concat(result.Diagnostics)));
                }

                return stream.ToArray();
            }

            var image = Emit(compilation);
            var clean = Stopwatch.GetElapsedTime(start).TotalMilliseconds;
            var files = driver.GetRunResult().GeneratedTrees;
            var generated = files.Sum(t => Encoding.UTF8.GetByteCount(t.ToString()));
            var edited = (method ? body : catalog).Replace(invoice ? "FromDays(3)" : "FromDays(1)", "FromDays(2)", StringComparison.Ordinal);
            var editStart = Stopwatch.GetTimestamp();
            var replacement = CSharpSyntaxTree.ParseText(edited, options, trees[^1].FilePath);
            var changed = Emit(compilation.ReplaceSyntaxTree(trees[^1], replacement));
            var edit = Stopwatch.GetElapsedTime(editStart).TotalMilliseconds;
            if (generated == 0 || changed.AsSpan().SequenceEqual(image) ||
                files.Select(t => t.ToString()).SequenceEqual(driver.GetRunResult().GeneratedTrees.Select(t => t.ToString())))
            {
                throw new InvalidOperationException("The duration edit must invalidate the generated graph.");
            }

            return new(image, generated, clean, edit);
        }
    }

    private sealed record ConsumerCode(CompiledService Graph, IContinuationBindings Bindings);

    private static ConsumerCode Load(byte[] image, bool invoice)
    {
        var assembly = Assembly.Load(image);
        var name = "Bifrost.ImperativeProbe." + (invoice ? "Billing" : "OrderCatalog");
        var graph = (CompiledService)assembly.GetType(name, true)!.GetProperty("CompiledService")!.GetValue(null)!;
        var adapter = assembly.GetType(name + "ContinuationBindings", true)!;
        return new(graph, (IContinuationBindings)Activator.CreateInstance(adapter, JsonSerializerOptions.Web)!);
    }

    private static async Task<(int Initial, int Waiting, int Terminal)> ValidateAsync(bool invoice, ConsumerCode[] pair)
    {
        static async Task<string[]> States(bool invoice, ConsumerCode sample)
        {
            using var stop = new CancellationTokenSource(TimeSpan.FromSeconds(30));
            var recorder = new ObservedBindings(sample.Bindings);
            await RunAsync(invoice, sample with { Bindings = recorder }, stop.Token);
            var pending = recorder.Calls.Single(c => c.Id == (invoice ? "invoice.sent" : "order.manual"));
            var end = recorder.Calls.Single(c => c.Id == (invoice ? "invoice.paid" : "order.approved"));
            return [recorder.Calls[0].Inputs[0].GetRawText(), pending.Result.GetRawText(), end.Result.GetRawText()];
        }

        var states = await States(invoice, pair[0]);
        var other = await States(invoice, pair[1]);
        if (pair[0].Graph.PortableJson != pair[1].Graph.PortableJson || !states.SequenceEqual(other))
        {
            throw new InvalidOperationException("Ineligible comparison: graph or state mismatch.");
        }

        return (Encoding.UTF8.GetByteCount(states[0]), Encoding.UTF8.GetByteCount(states[1]), Encoding.UTF8.GetByteCount(states[2]));
    }

    private static async Task<(double Median, double P95, double Rate, double Bytes)> MeasureAsync(bool invoice, ConsumerCode code)
    {
        using var stop = new CancellationTokenSource(TimeSpan.FromSeconds(60));
        var samples = new double[Count];
        var initial = GC.GetTotalAllocatedBytes(precise: true);
        var start = Stopwatch.GetTimestamp();
        for (var i = 0; i < Count; i++)
        {
            var begin = Stopwatch.GetTimestamp();
            await RunAsync(invoice, code, stop.Token);
            samples[i] = Stopwatch.GetElapsedTime(begin).TotalMicroseconds;
        }

        var seconds = Stopwatch.GetElapsedTime(start).TotalSeconds;
        var allocated = GC.GetTotalAllocatedBytes(precise: true) - initial;
        Array.Sort(samples);
        return ((samples[Count / 2 - 1] + samples[Count / 2]) / 2, samples[(int)Math.Ceiling(Count * 0.95) - 1],
            Count / seconds, (double)allocated / Count);
    }

    private static Task RunAsync(bool invoice, ConsumerCode code, CancellationToken token) =>
        invoice
            ? ExecuteAsync(code, Probe.Issued, Probe.Amount, Probe.Sent, token)
            : ExecuteAsync(code, Probe.Open, Probe.Open.Id, new Payment(new Review("manual-review")), token);

    private static async Task ExecuteAsync<TState, TResult>(ConsumerCode code, TState initial, int expected,
        TResult response, CancellationToken token)
    {
        var graph = code.Graph;
        var table = graph.Transitions.Single();
        var contract = graph.Worker.Jobs.Single();
        var job = new TypedJob<int, TResult>(contract.Key, new(contract.InputSchema), new(contract.ResultSchema));
        var worker = new WorkerBindings(graph.Worker, graph.Digest).Bind(job, contract.Handler.Id,
            (_, input, _) => input == expected ? ValueTask.FromResult(response) : throw new InvalidOperationException("Unexpected input.")).Build();
        var clock = new LocalClock();
        await using var dispatcher = new LocalDispatcher(graph.Dispatcher, worker, graph.Digest,
            new Dictionary<string, LocalPoolLimits> { ["billing"] = new() { Pending = 4, PendingPerTenant = 4, Concurrency = 1 } }, clock);
        var runner = new LocalWorkflowRunner(graph, code.Bindings, dispatcher,
            new LocalWorkflowJobs().Bind(job, Probe.Metadata<int>(), Probe.Metadata<TResult>()), clock,
            (prompt, _) => prompt.Grant == Probe.Grant && prompt.Timeout == TimeSpan.FromDays(1)
                ? ValueTask.FromResult(LocalApprovalDecision.Approved) : throw new UnauthorizedAccessException());
        var scope = new LocalWorkflowScope { Tenant = Probe.Tenant, Scope = "measurement" };
        var running = runner.RunAsync(table.Key, scope, initial, Probe.Metadata<TState>(), token);
        if (initial is Invoice)
        {
            await clock.Grace.Task.WaitAsync(token);
            clock.Time.Advance(TimeSpan.FromDays(3));
            await clock.Payment.Task.WaitAsync(token);
            var signal = await runner.DeliverSignalAsync(scope, Probe.Signal, Probe.Amount, Probe.Metadata<int>(), token);
            if (signal.Disposition != LocalSignalDeliveryDisposition.Consumed) throw new InvalidOperationException("Signal not consumed.");
        }

        var result = await running;
        if (result.Outcome != EdgeKind.Success || result.State is not (Invoice { Status: "paid", Balance: 0, Receipt: null }
            or Order { Status: "approved", Decision.Value: Review { ReviewId: "manual-review" } }))
        {
            throw new InvalidOperationException("Unexpected terminal workflow state.");
        }
    }

    private sealed class LocalClock : TimeProvider
    {
        internal FakeTimeProvider Time { get; } = new(Probe.Start);
        internal TaskCompletionSource Grace { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);
        internal TaskCompletionSource Payment { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public override DateTimeOffset GetUtcNow() => Time.GetUtcNow();

        public override ITimer CreateTimer(TimerCallback callback, object? state, TimeSpan dueTime, TimeSpan period)
        {
            var timer = Time.CreateTimer(callback, state, dueTime, period);
            if (dueTime == TimeSpan.FromDays(3)) Grace.TrySetResult();
            if (dueTime == TimeSpan.FromDays(7)) Payment.TrySetResult();
            return timer;
        }
    }
}
