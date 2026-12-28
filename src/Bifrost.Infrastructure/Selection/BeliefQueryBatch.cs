// =============================================================================
// <copyright file="BeliefQueryBatch.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Runtime.ExceptionServices;

using Bifrost.Abstractions;
using Bifrost.Buffers;
using Bifrost.Primitives;
using Bifrost.Selection;

namespace Bifrost.Infrastructure.Selection;

/// <summary>Completes the outstanding belief queries before either selector samples or releases its buffers.</summary>
internal static class BeliefQueryBatch
{
    /// <remarks>
    /// Observe every launched operation, even if a later launch failed synchronously. Each selector awaits the completed tasks
    /// in candidate order so the first failure, cancellation and seeded sampling order are independent of completion order.
    /// </remarks>
    internal static async ValueTask<int> DrainAsync(
        IBeliefStore store,
        IReadOnlyList<string> available,
        int firstIndex,
        string firstAgentId,
        ValueTask<Result<AgentBelief>> firstTask,
        IReadOnlyList<string>? smallExcluded,
        IReadOnlySet<string>? excludedSet,
        string categoryName,
        string[] agents,
        PooledArrayLease<Task<Result<AgentBelief>>> taskBuffer,
        CancellationToken cancellationToken)
    {
        var tasks = taskBuffer.RawArray;
        agents[0] = firstAgentId;
        tasks[0] = firstTask.AsTask();
        var count = 1;
        ExceptionDispatchInfo? launchFailure = null;
        try
        {
            for (var i = firstIndex + 1; i < available.Count; i++)
            {
                var agentId = available[i];
                if (BetaSampler.IsExcluded(agentId, smallExcluded, excludedSet))
                {
                    continue;
                }

                tasks[count] = store.GetBeliefAsync(agentId, categoryName, cancellationToken).AsTask();
                agents[count++] = agentId;
            }
        }
        catch (Exception exception)
        {
            launchFailure = ExceptionDispatchInfo.Capture(exception);
        }

        await Task.WhenAll(new ReadOnlySpan<Task>(tasks, 0, count)).ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
        launchFailure?.Throw();
        return count;
    }
}
