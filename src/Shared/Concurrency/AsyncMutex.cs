// =============================================================================
// <copyright file="AsyncMutex.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

#nullable enable

using Bifrost.Conventions;

namespace Bifrost.Concurrency;

/// <summary>Serializes callers with a single scoped permit.</summary>
[MustScopeResource]
[ResourcePrimitive]
internal sealed class AsyncMutex() : AsyncPermitGate(1);
