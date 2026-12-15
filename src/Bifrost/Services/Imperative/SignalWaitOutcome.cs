// =============================================================================
// <copyright file="SignalWaitOutcome.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

namespace Bifrost.Services;

/// <summary>
/// Represents the outcome of awaiting a durable workflow signal: either delivery with a payload
/// or timeout expiration. <see cref="Value"/> is only defined when <see cref="Received"/> is <see langword="true"/>.
/// </summary>
/// <typeparam name="T">The portable signal payload type.</typeparam>
/// <param name="Received"><see langword="true"/> when a signal was delivered; <see langword="false"/> when the wait timed out.</param>
/// <param name="Value">The delivered signal payload when <paramref name="Received"/> is <see langword="true"/>.</param>
public readonly record struct SignalWaitOutcome<T>(bool Received, T Value);
