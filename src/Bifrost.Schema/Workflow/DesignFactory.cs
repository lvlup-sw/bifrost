// =============================================================================
// <copyright file="DesignFactory.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Design;

namespace Bifrost.Schema.Workflow;

internal sealed class DesignFactory : IDesignTimeDbContextFactory<WorkflowContext>
{
    public WorkflowContext CreateDbContext(string[] args) => new(
        new DbContextOptionsBuilder<WorkflowContext>().UseNpgsql().Options);
}
