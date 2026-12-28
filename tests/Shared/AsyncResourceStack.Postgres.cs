// =============================================================================
// <copyright file="AsyncResourceStack.Postgres.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

#nullable enable

using System;
using Bifrost.Postgres;

namespace Bifrost.Tests.Shared;

internal sealed partial class AsyncResourceStack
{
    /// <summary>Builds a quoted PostgreSQL database creation statement tracked by <see cref="AsyncResourceStack"/>.</summary>
    /// <param name="databaseName">The unquoted database identifier.</param>
    /// <param name="templateDatabase">Optional template database name.</param>
    /// <returns>The SQL statement.</returns>
    public static string CreateDatabaseSql(string databaseName, string? templateDatabase = null)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(databaseName);
        var quoted = PgIdentifier.Quote(databaseName).Sql;
        if (string.IsNullOrWhiteSpace(templateDatabase))
        {
            return "CREATE DATABASE " + quoted;
        }

        var quotedTemplate = PgIdentifier.Quote(templateDatabase).Sql;
        return "CREATE DATABASE " + quoted + " TEMPLATE " + quotedTemplate;
    }

    /// <summary>Builds a quoted PostgreSQL role creation statement tracked by <see cref="AsyncResourceStack"/>.</summary>
    /// <param name="roleName">The unquoted role identifier.</param>
    /// <param name="clauses">Optional role attribute clauses (for example, <c>LOGIN PASSWORD '...'</c>).</param>
    /// <returns>The SQL statement.</returns>
    public static string CreateRoleSql(string roleName, string? clauses = null)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(roleName);
        var quoted = PgIdentifier.Quote(roleName).Sql;
        return string.IsNullOrWhiteSpace(clauses)
            ? "CREATE ROLE " + quoted
            : "CREATE ROLE " + quoted + " " + clauses;
    }
}
