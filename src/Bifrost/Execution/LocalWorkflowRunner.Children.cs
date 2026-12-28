using System.Text.Json;
using System.Threading.Channels;
using Bifrost.Conventions;
using Bifrost.Execution.Continuation;
using Bifrost.Services;
using Bifrost.Services.Compilation;

namespace Bifrost.Execution;

public sealed partial class LocalWorkflowRunner
{
    private readonly record struct ChildWaitOutcome(ChildCompletion<JsonElement> Completion, string? ReviewReason);

    private async Task<(JsonElement State, bool ReviewRequired, string? ReviewReason)> ExecuteFirstChildrenAsync(
        SubworkflowDefinition link, WorkflowPlanner child, int limit, string tenant, string scope, long generation,
        string node, long visit, JsonElement state, PoolWorkClass workClass, bool isChild, TransitionMeter? meter, CancellationToken token)
    {
        var owner = ChildSelectionRules.Id(Guid.Empty,
            FormattableString.Invariant($"{tenant.Length}:{tenant}:{scope.Length}:{scope}:{generation}:{node}:{visit}"));
        var active = new Dictionary<string, Task<ChildWaitOutcome>>(StringComparer.Ordinal);
        var ready = new List<string>();
        var queue = Channel.CreateBounded<string>(limit);
        await using var children = new ActiveChildrenDrainScope(active, token);
        long occurrence = 0;
        while (true)
        {
            token.ThrowIfCancellationRequested();
            var selection = ReadChildSelection(child, link, state, active.Keys, limit, meter);
            if (selection.Complete)
            {
                return (state, ReviewRequired: false, ReviewReason: null);
            }

            var wait = ChildSelectionRules.Id(owner, (++occurrence).ToString(System.Globalization.CultureInfo.InvariantCulture));
            foreach (var start in selection.Starts)
            {
                var call = ChildSelectionRules.Id(wait, start.Key);
                active.Add(start.Key, this.ExecuteChildCallAsync(child, tenant, workClass, start, call, queue.Writer, children.Token));
            }

            var eligible = selection.Eligible.ToHashSet(StringComparer.Ordinal);
            int index;
            while ((index = ready.FindIndex(eligible.Contains)) < 0)
            {
                ready.Add(await queue.Reader.ReadAsync(token));
            }

            string key = ready[index];
            ready.RemoveAt(index);
            var winner = active[key];
            active.Remove(key);
            var winnerOutcome = await winner;
            if (winnerOutcome.Completion.Outcome == EdgeKind.ReviewRequired)
            {
                return (state, ReviewRequired: true, winnerOutcome.ReviewReason);
            }

            meter?.Begin("child call " + winnerOutcome.Completion.CallId.ToString("N"));
            state = FoldChildSelection(child, link, state, winnerOutcome.Completion, meter);
            if (!isChild && this.Lifetime is { } lifetime)
            {
                lifetime.Position = state;
            }
        }
    }

    private static ChildSelection<JsonElement> ReadChildSelection(
        WorkflowPlanner child,
        SubworkflowDefinition link,
        JsonElement state,
        IEnumerable<string> activeKeys,
        int limit,
        TransitionMeter? meter)
    {
        using var budgetScope = Enter(meter);
        return ChildSelectionRules.Read(child.Functions.Invoke(link.Input, [state]), activeKeys, limit);
    }

    private static JsonElement FoldChildSelection(
        WorkflowPlanner child,
        SubworkflowDefinition link,
        JsonElement state,
        ChildCompletion<JsonElement> completion,
        TransitionMeter? meter)
    {
        using var budgetScope = Enter(meter);
        return ChildSelectionRules.Fold(child.Functions, link, state, completion);
    }

    private async Task<ChildWaitOutcome> ExecuteChildCallAsync(
        WorkflowPlanner child,
        string tenant,
        PoolWorkClass workClass,
        ChildStart<JsonElement> start,
        Guid call,
        ChannelWriter<string> writer,
        CancellationToken childToken)
    {
        using var writeOnExit = new ChildCompletionWriteScope(writer, start.Key);
        var result = await this.ExecuteTableAsync(child, tenant, $"bifrost-child:{call:N}", 1,
            start.Input, new VisitTracker(workClass), isChild: true, childToken);
        return new(new(start.Key, call, result.Outcome, result.State), result.ReviewReason);
    }

    [MustScopeResource]
    [ResourcePrimitive]
    private readonly struct ChildCompletionWriteScope(ChannelWriter<string> writer, string key) : IDisposable
    {
        public void Dispose() => writer.TryWrite(key);
    }

    [MustScopeResource]
    [ResourcePrimitive]
    private readonly struct ActiveChildrenDrainScope : IAsyncDisposable
    {
        private readonly Dictionary<string, Task<ChildWaitOutcome>> active;
        private readonly CancellationTokenSource stop;
        private readonly CancellationTokenRegistration parentLink;

        public ActiveChildrenDrainScope(Dictionary<string, Task<ChildWaitOutcome>> active, CancellationToken parentToken)
        {
            this.active = active;
            this.stop = new CancellationTokenSource();
            this.parentLink = parentToken.CanBeCanceled
                ? parentToken.UnsafeRegister(
                    static state =>
                    {
                        if (state is CancellationTokenSource cts)
                        {
                            cts.Cancel();
                        }
                    },
                    this.stop)
                : default;
        }

        public CancellationToken Token => this.stop.Token;

        public async ValueTask DisposeAsync()
        {
            try
            {
                if (this.active.Count == 0)
                {
                    return;
                }

                await this.stop.CancelAsync();
                Task drain = Task.WhenAll(this.active.Values);
                await drain.ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
            }
            finally
            {
                await this.parentLink.DisposeAsync();
                this.stop.Dispose();
            }
        }
    }
}
