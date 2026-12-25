using System.Text.Json;
using System.Threading.Channels;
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
        using var children = CancellationTokenSource.CreateLinkedTokenSource(token);
        long occurrence = 0;
        try
        {
            while (true)
            {
                token.ThrowIfCancellationRequested();
                ChildSelection<JsonElement> selection;
                using (Enter(meter))
                {
                    selection = ChildSelectionRules.Read(child.Functions.Invoke(link.Input, [state]), active.Keys, limit);
                }

                if (selection.Complete)
                {
                    return (state, ReviewRequired: false, ReviewReason: null);
                }

                var wait = ChildSelectionRules.Id(owner, (++occurrence).ToString(System.Globalization.CultureInfo.InvariantCulture));
                foreach (var start in selection.Starts)
                {
                    var call = ChildSelectionRules.Id(wait, start.Key);
                    active.Add(start.Key, ExecuteAsync(start, call));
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
                using (Enter(meter))
                {
                    state = ChildSelectionRules.Fold(child.Functions, link, state, winnerOutcome.Completion);
                }

                if (!isChild && this.Lifetime is { } lifetime)
                {
                    lifetime.Position = state;
                }
            }
        }
        finally
        {
            if (active.Count != 0)
            {
                await children.CancelAsync();
                Task drain = Task.WhenAll(active.Values);
                await drain.ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
            }
        }

        async Task<ChildWaitOutcome> ExecuteAsync(ChildStart<JsonElement> start, Guid call)
        {
            try
            {
                var result = await this.ExecuteTableAsync(child, tenant, $"bifrost-child:{call:N}", 1,
                    start.Input, new VisitTracker(workClass), isChild: true, children.Token);
                return new(new(start.Key, call, result.Outcome, result.State), result.ReviewReason);
            }
            finally
            {
                queue.Writer.TryWrite(start.Key);
            }
        }
    }
}
