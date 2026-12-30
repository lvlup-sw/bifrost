using System.Text.Json;
using System.Threading.Channels;
using Bifrost.Concurrency;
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
        var ready = new List<string>();
        var queue = Channel.CreateBounded<string>(limit);
        await using var children = new ActiveChildrenDrainScope(token);
        long occurrence = 0;
        while (true)
        {
            token.ThrowIfCancellationRequested();
            var selection = ReadChildSelection(child, link, state, children.Keys, limit, meter);
            if (selection.Complete)
            {
                return (state, ReviewRequired: false, ReviewReason: null);
            }

            var wait = ChildSelectionRules.Id(owner, (++occurrence).ToString(System.Globalization.CultureInfo.InvariantCulture));
            foreach (var start in selection.Starts)
            {
                var call = ChildSelectionRules.Id(wait, start.Key);
                children.Track(start.Key,
                    this.ExecuteChildCallAsync(child, tenant, workClass, start, call, queue.Writer, children.Token));
            }

            var eligible = selection.Eligible.ToHashSet(StringComparer.Ordinal);
            int index;
            while ((index = ready.FindIndex(eligible.Contains)) < 0)
            {
                ready.Add(await queue.Reader.ReadAsync(token));
            }

            string key = ready[index];
            ready.RemoveAt(index);
            var winnerOutcome = await children.Take(key);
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
        return ChildSelectionRules.TryRead(child.Functions, link.Input, state, activeKeys, limit).Match(
            static selection => selection,
            static failure =>
            {
                failure.Throw();
                throw failure.Exception;
            });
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
    private readonly struct ActiveChildrenDrainScope(CancellationToken parentToken) : IAsyncDisposable
    {
        private readonly Dictionary<string, Task<ChildWaitOutcome>> active = new(StringComparer.Ordinal);
        private readonly DeadlineScope.Cutoff stop = new(parentToken);

        public CancellationToken Token => this.stop.Token;

        public IEnumerable<string> Keys => this.active.Keys;

        public void Track(string key, Task<ChildWaitOutcome> child) => this.active.Add(key, child);

        public Task<ChildWaitOutcome> Take(string key) =>
            this.active.Remove(key, out var task) ? task : throw new KeyNotFoundException(key);

        /// <summary>Join every losing child before releasing the shared token, even if a cancellation callback faults.</summary>
        public async ValueTask DisposeAsync()
        {
            using var lifetime = this.stop;
            if (this.active.Count == 0)
            {
                return;
            }

            var cancellation = lifetime.CancelAsync();
            Task drain = Task.WhenAll(this.active.Values);
            await drain.ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
            await cancellation;
        }
    }
}
