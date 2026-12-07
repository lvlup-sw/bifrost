// =============================================================================
// <copyright file="TaskCategoryNames.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Runtime.CompilerServices;

using Strategos.Selection;

namespace Strategos.Infrastructure.Selection;

/// <summary>
/// Zero-allocation interned string lookup for <see cref="TaskCategory"/> enum values.
/// </summary>
internal static class TaskCategoryNames
{
    /// <summary>
    /// Returns the canonical interned string name for the specified <paramref name="category"/>.
    /// </summary>
    /// <param name="category">The task category value.</param>
    /// <returns>The string name matching <see cref="Enum.ToString()"/>.</returns>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    internal static string ToName(TaskCategory category)
    {
        return category switch
        {
            TaskCategory.General => nameof(TaskCategory.General),
            TaskCategory.CodeGeneration => nameof(TaskCategory.CodeGeneration),
            TaskCategory.DataAnalysis => nameof(TaskCategory.DataAnalysis),
            TaskCategory.WebSearch => nameof(TaskCategory.WebSearch),
            TaskCategory.FileOperation => nameof(TaskCategory.FileOperation),
            TaskCategory.FileOperations => nameof(TaskCategory.FileOperations),
            TaskCategory.Reasoning => nameof(TaskCategory.Reasoning),
            TaskCategory.TextGeneration => nameof(TaskCategory.TextGeneration),
            TaskCategory.Documentation => nameof(TaskCategory.Documentation),
            TaskCategory.Testing => nameof(TaskCategory.Testing),
            _ => category.ToString(),
        };
    }
}
