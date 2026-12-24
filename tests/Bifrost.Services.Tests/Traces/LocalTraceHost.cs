using System.Collections.Concurrent;
using System.Text.Json;
using System.Text.Json.Serialization;
using Microsoft.Extensions.Time.Testing;
using Bifrost.Execution;
using Bifrost.Services;
using Bifrost.Services.Tests.Traces;

namespace Bifrost.Tests.Traces;

[JsonSerializable(typeof(int))]
internal sealed partial class TraceJsonContext : JsonSerializerContext;

/// <summary>Replays a trace on the in-process <see cref="LocalWorkflowRunner"/>.</summary>
public static class LocalTraceHost
{
    /// <summary>Runs the trace once and reports what the runner did.</summary>
    /// <remarks>
    /// With <paramref name="portable"/> the workflows run as a format 4 program: each function is an expression that
    /// the runner evaluates, and the bindings of the trace only record the calls. The jobs, the pool, the approvals,
    /// the signals and the clock are the same in both forms. The pool and the worker come from the program that runs, so a
    /// format 4 program binds its dispatcher and its worker with the digest of each role manifest.
    /// A portable program has no modulus, so its state is the exact integer, and the host reduces it to compare.
    /// </remarks>
    public static async Task<TraceObservation> ReplayAsync(
        TraceDocument document,
        CancellationToken cancellationToken,
        TraceMutation mutation = TraceMutation.None,
        bool portable = false)
    {
        var program = TraceProgramBuilder.Build(document);
        var bindings = new TraceBindings(document, () => DateTimeOffset.UtcNow) { Mutation = mutation };
        var workflows = program.Service;
        Bifrost.Execution.Continuation.IContinuationBindings functions = bindings;
        PortableTrace? lowered = null;
        if (portable)
        {
            lowered = TracePortableProgram.Lower(document, program.Service, mutation);
            workflows = lowered.Service;
            functions = new Bifrost.Execution.Portable.PortableFunctions(workflows)
            {
                Observer = function => bindings.Observe(lowered.LegacyIds[function.Id]),
            };
        }

        var number = new Schema<int>(TraceProgramBuilder.NumberSchema);
        var operations = new ConcurrentDictionary<string, ConcurrentQueue<string>>(StringComparer.Ordinal);
        var cursors = new ConcurrentDictionary<string, int>(StringComparer.Ordinal);
        var nodes = document.Workflows.SelectMany(w => w.Nodes).ToDictionary(n => n.Key, StringComparer.Ordinal);

        var worker = new WorkerBindings(workflows.Worker, workflows.Worker.Header.GraphDigest);
        var jobs = new LocalWorkflowJobs();
        foreach (var job in program.Jobs)
        {
            var typed = new TypedJob<int, int>(job.Key, number, number);
            var node = nodes[job.NodeKey];
            var captured = job;
            worker.Bind(typed, job.HandlerId, async (context, input, token) =>
            {
                if (captured.Compensation)
                {
                    return input;
                }

                if (node.Operation is not null)
                {
                    operations.GetOrAdd(captured.NodeKey, _ => new()).Enqueue(context.Operation.Value);
                }

                if (document.Gates.TryGetValue(input.ToString(System.Globalization.CultureInfo.InvariantCulture), out int gate))
                {
                    await bindings.WhenFoldsAsync(gate, token);
                }

                int index = cursors.AddOrUpdate(captured.NodeKey, 0, (_, value) => value + 1);
                if (!document.Script.TryGetValue(captured.NodeKey, out var steps) || index >= steps.Length)
                {
                    throw new TraceScriptExhaustedException(captured.NodeKey);
                }

                if (steps[index] != "ok")
                {
                    throw new InvalidOperationException("scripted failure");
                }

                return (int)((input + node.Add) % TraceEval.Modulus);
            });
            jobs.Bind(typed, TraceJsonContext.Default.Int32, TraceJsonContext.Default.Int32);
        }

        var clock = document.Signals.ContainsValue("timeout") ? new TraceClock(new FakeTimeProvider(DateTimeOffset.UtcNow)) : null;
        await using var dispatcher = new LocalDispatcher(
            workflows.Dispatcher,
            worker.Build(),
            workflows.Dispatcher.Header.GraphDigest,
            new Dictionary<string, LocalPoolLimits>
            {
                [TraceProgramBuilder.Pool] = new() { Pending = 64, PendingPerTenant = 64, Concurrency = 8 },
            },
            clock);

        var approvals = new Queue<string>(document.Approvals);
        var runner = new LocalWorkflowRunner(
            workflows,
            functions,
            dispatcher,
            jobs,
            clock: clock,
            approvalHandler: (_, _) => ValueTask.FromResult((approvals.TryDequeue(out var nextApproval) ? nextApproval : throw new TraceScriptExhaustedException("approval")) switch
            {
                "approved" => LocalApprovalDecision.Approved,
                "rejected" => LocalApprovalDecision.Rejected,
                _ => LocalApprovalDecision.TimedOut,
            }));

        var scope = new LocalWorkflowScope { Tenant = "trace-tenant", Scope = "trace-" + document.Name };
        foreach (var (node, signal) in document.Signals.Where(s => s.Value.StartsWith("deliver:", StringComparison.Ordinal)))
        {
            long payload = long.Parse(signal.AsSpan(8), System.Globalization.CultureInfo.InvariantCulture);
            var delivery = await runner.DeliverSignalJsonAsync(
                scope,
                new WorkflowSignal { Name = nodes[node].SignalName!, PayloadSchema = TraceProgramBuilder.NumberSchema, DeliveryKey = "delivery-" + node },
                JsonSerializer.SerializeToElement(payload),
                cancellationToken);
            if (delivery.Disposition != LocalSignalDeliveryDisposition.Buffered)
            {
                throw new InvalidOperationException("The trace expects an early signal to be buffered.");
            }
        }

        var running = runner.RunJsonAsync(
            new VersionedKey(document.Workflow, 1),
            scope,
            JsonSerializer.SerializeToElement(document.Initial),
            cancellationToken);
        if (clock is not null)
        {
            int waits = document.Signals.Values.Count(v => v == "timeout");
            for (int wait = 1; wait <= waits; wait++)
            {
                var armed = clock.WhenTimerArmedAsync(wait, cancellationToken);
                if (await Task.WhenAny(running, armed) == running)
                {
                    break;
                }

                await armed;
                clock.Advance(TimeSpan.FromSeconds(nodes.Values.Where(n => n.TimeoutSeconds > 0).Max(n => n.TimeoutSeconds) + 1));
            }
        }

        var result = await running;

        string[] calls = [.. bindings.Calls];
        if (document.Unordered)
        {
            Array.Sort(calls, StringComparer.Ordinal);
        }

        long state = result.State.GetInt64();
        return new TraceObservation
        {
            Terminal = result.Outcome.ToString(),
            State = portable ? ((state % TraceEval.Modulus) + TraceEval.Modulus) % TraceEval.Modulus : state,
            Calls = calls,
            Operations =
            [
                .. document.Workflows.SelectMany(w => w.Nodes)
                    .Where(n => operations.ContainsKey(n.Key))
                    .SelectMany(n => operations[n.Key].Select(key => n.Key + "=" + key)),
            ],
            RolledBack = result.RolledBack,
        };
    }
}

/// <summary>
/// A fake clock that reports when the runner arms a timer, so a test moves time only after a wait is registered.
/// </summary>
internal sealed class TraceClock(FakeTimeProvider inner) : TimeProvider
{
    private readonly Lock gate = new();
    private readonly List<(int Count, TaskCompletionSource Ready)> waiters = [];
    private int armed;

    public override long TimestampFrequency => inner.TimestampFrequency;

    public override TimeZoneInfo LocalTimeZone => inner.LocalTimeZone;

    public override DateTimeOffset GetUtcNow() => inner.GetUtcNow();

    public override long GetTimestamp() => inner.GetTimestamp();

    public override ITimer CreateTimer(TimerCallback callback, object? state, TimeSpan dueTime, TimeSpan period)
    {
        var timer = inner.CreateTimer(callback, state, dueTime, period);
        if (dueTime != Timeout.InfiniteTimeSpan)
        {
            lock (this.gate)
            {
                this.armed++;
                foreach (var waiter in this.waiters.Where(w => w.Count <= this.armed).ToArray())
                {
                    this.waiters.Remove(waiter);
                    waiter.Ready.TrySetResult();
                }
            }
        }

        return timer;
    }

    public void Advance(TimeSpan by) => inner.Advance(by);

    public Task WhenTimerArmedAsync(int count, CancellationToken cancellationToken)
    {
        TaskCompletionSource ready;
        lock (this.gate)
        {
            if (this.armed >= count)
            {
                return Task.CompletedTask;
            }

            ready = new(TaskCreationOptions.RunContinuationsAsynchronously);
            this.waiters.Add((count, ready));
        }

        return ready.Task.WaitAsync(cancellationToken);
    }
}
