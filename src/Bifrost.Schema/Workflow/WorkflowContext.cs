// =============================================================================
// <copyright file="WorkflowContext.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using Microsoft.EntityFrameworkCore;

namespace Bifrost.Schema.Workflow;

/// <summary>The migration context of the <c>workflow</c> store, which owns the <c>bifrost_server</c> schema.</summary>
/// <remarks>
/// The model is empty. Only the lane functions and hand-written SQL read and write these tables, so no code maps them,
/// and the migrations are SQL. The store's shape digest is the guard of the layout.
/// </remarks>
internal sealed class WorkflowContext(DbContextOptions<WorkflowContext> options) : DbContext(options);
