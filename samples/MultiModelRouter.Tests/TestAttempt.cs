// =============================================================================
// <copyright file="TestAttempt.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using Bifrost.Execution;
using Bifrost.Services;

namespace MultiModelRouter.Tests;

/// <summary>Creates the attempt context a typed job handler receives from the dispatcher.</summary>
internal static class TestAttempt
{
    /// <summary>An attempt with no step memoizer, so every sub-step runs.</summary>
    internal static JobAttemptContext Create() =>
        new("tests", Guid.NewGuid(), Guid.NewGuid(), Guid.NewGuid(), new OperationKey(Guid.NewGuid().ToString("N")));
}
