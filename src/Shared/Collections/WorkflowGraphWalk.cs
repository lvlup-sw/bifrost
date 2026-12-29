// =============================================================================
// <copyright file="WorkflowGraphWalk.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

#nullable enable

using System;
using System.Collections.Generic;
#if BIFROST_ANALYZER
using Bifrost.Generators.ServiceModel;
#else
using Bifrost.Services;
#endif

namespace Bifrost.Collections;

/// <summary>Expands workflow edges in declaration order for the compiler, generator and runtime.</summary>
internal static class WorkflowGraphWalk
{
    /// <summary>
    /// When a node map is supplied, only declared targets enter the frontier. A caller that must
    /// report an unknown target omits the map and checks each dequeued key itself. An optional
    /// edge kind restricts the first hop of a dispatch outcome.
    /// </summary>
    internal static void EnqueueTargets(
        this BoundedGraphWalk<string> walk,
        ReadOnlySpan<EdgeDefinition> edges,
        IReadOnlyDictionary<string, NodeDefinition>? nodes = null,
        EdgeKind? kind = null)
    {
        foreach (var edge in edges)
        {
            if (edge?.Target is not { } target || (kind.HasValue && edge.Kind != kind.Value))
            {
                continue;
            }

            if (nodes is not null && !nodes.ContainsKey(target))
            {
                continue;
            }

            walk.TryEnqueue(target);
        }
    }
}
