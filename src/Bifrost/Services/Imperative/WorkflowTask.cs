// =============================================================================
// <copyright file="WorkflowTask.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Diagnostics.CodeAnalysis;
using System.Runtime.CompilerServices;
using Bifrost.Services.CompilerServices;

namespace Bifrost.Services;

/// <summary>
/// Marks an async durable workflow declaration method.
/// This type has no awaiter or runtime scheduling behavior; calling a method that returns it
/// throws before entering the method body.
/// </summary>
/// <typeparam name="TState">The portable workflow state type.</typeparam>
[AsyncMethodBuilder(typeof(WorkflowTaskMethodBuilder<>))]
[SuppressMessage("Performance", "CA1815:Override equals and operator equals on value types", Justification = "Marker task-like type for compile-time workflow declarations; instances are never constructed.")]
public readonly struct WorkflowTask<TState>;
