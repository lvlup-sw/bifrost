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

/// <summary>
/// Marks a resource type as requiring lexical <c>using</c>/<c>await using</c> scoping (BFI011).
/// </summary>
[System.AttributeUsage(System.AttributeTargets.Class | System.AttributeTargets.Struct, Inherited = false)]
internal sealed class MustScopeResourceAttribute : System.Attribute
{
}

/// <summary>
/// Marks a zero-allocation RAII struct or canonical resource wrapper (BFI026).
/// </summary>
[System.AttributeUsage(System.AttributeTargets.Class | System.AttributeTargets.Struct, Inherited = false)]
internal sealed class ResourcePrimitiveAttribute : System.Attribute
{
}

/// <summary>
/// Marks a canonical retry policy struct or driver (BFI020, BFI026).
/// </summary>
[System.AttributeUsage(System.AttributeTargets.Class | System.AttributeTargets.Struct | System.AttributeTargets.Method, Inherited = false)]
internal sealed class RetryPolicyAttribute : System.Attribute
{
}

/// <summary>
/// Marks a closed outcome type (BFI009).
/// </summary>
[System.AttributeUsage(System.AttributeTargets.Class | System.AttributeTargets.Struct | System.AttributeTargets.Enum | System.AttributeTargets.Interface, Inherited = false)]
internal sealed class ClosedOutcomeAttribute : System.Attribute
{
}

/// <summary>
/// Marks an expected transient exception boundary (BFI008).
/// </summary>
[System.AttributeUsage(System.AttributeTargets.Method | System.AttributeTargets.Class | System.AttributeTargets.Struct, Inherited = false)]
internal sealed class ExpectedTransientExceptionAttribute : System.Attribute
{
    /// <summary>Gets or sets the reason the transient exception is expected.</summary>
    public string Reason { get; set; } = string.Empty;
}
