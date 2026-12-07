// =============================================================================
// <copyright file="TaskLedgerHashContent.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using MemoryPack;

namespace Strategos.Infrastructure.Ledgers;

/// <summary>
/// MemoryPackable content structure for TaskLedger serialization compatibility.
/// </summary>
[MemoryPackable]
public sealed partial class TaskLedgerHashContent
{
    /// <summary>
    /// Gets or sets the original request.
    /// </summary>
    public string OriginalRequest { get; set; } = string.Empty;

    /// <summary>
    /// Gets or sets the task IDs.
    /// </summary>
    public List<string> TaskIds { get; set; } = [];

    /// <summary>
    /// Gets or sets the task descriptions.
    /// </summary>
    public List<string> TaskDescriptions { get; set; } = [];
}
