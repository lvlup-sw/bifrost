// =============================================================================
// <copyright file="TestConventionMarkers.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

#nullable enable

namespace Bifrost.Conventions;

/// <summary>
/// Marks a test helper method or class that intentionally controls lock-wait timing probes (DR-31, BFI013).
/// </summary>
[System.AttributeUsage(System.AttributeTargets.Class | System.AttributeTargets.Method, AllowMultiple = true, Inherited = false)]
internal sealed class LockWaitTimingControlAttribute : System.Attribute
{
}
