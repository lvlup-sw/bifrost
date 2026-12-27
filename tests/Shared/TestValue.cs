// =============================================================================
// <copyright file="TestValue.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

#nullable enable

using System;
using System.Diagnostics.CodeAnalysis;
using System.Runtime.CompilerServices;

namespace Bifrost.Tests.Shared;

/// <summary>Checks an optional test result once and names the missing expression on failure.</summary>
internal static class TestValue
{
    internal static T Required<T>([NotNull] T? value, [CallerArgumentExpression(nameof(value))] string? expression = null)
        where T : class =>
        value ?? throw new InvalidOperationException($"Expected a value for {expression}.");

    internal static T Required<T>([NotNull] T? value, [CallerArgumentExpression(nameof(value))] string? expression = null)
        where T : struct =>
        value ?? throw new InvalidOperationException($"Expected a value for {expression}.");
}
