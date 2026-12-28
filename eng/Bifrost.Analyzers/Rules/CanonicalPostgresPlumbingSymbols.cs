// =============================================================================
// <copyright file="CanonicalPostgresPlumbingSymbols.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Collections.Generic;
using System.Collections.Immutable;
using System.Linq;
using Microsoft.CodeAnalysis;

namespace Bifrost.Analyzers.Rules;

/// <summary>
/// The Npgsql and ADO.NET declarations that BFI020 restricts, resolved once for a compilation. A set holds each
/// declaration of a metadata name, so two referenced versions of Npgsql cannot turn a check off. The ADO.NET base
/// of an Npgsql type is in the same set as the type, because a receiver typed as the base reaches the same member:
/// <c>DbTransaction.CommitAsync</c> on an <c>NpgsqlTransaction</c> is still a raw commit.
/// </summary>
internal sealed class CanonicalPostgresPlumbingSymbols
{
    private const string ArrayMember = "Array";

    private readonly Dictionary<INamedTypeSymbol, Creation> creations;
    private readonly ImmutableArray<IFieldSymbol> arrayMembers;

    private CanonicalPostgresPlumbingSymbols(BfiSymbolCache cache)
    {
        this.Connections = cache.GetTypesByMetadataName("Npgsql.NpgsqlConnection");
        this.ParameterCollections = cache.GetTypesByMetadataName("Npgsql.NpgsqlParameterCollection");
        this.DataSourceFactories = cache.GetTypesByMetadataName("Npgsql.NpgsqlDataSource");
        this.ConnectionFactories = this.DataSourceFactories
            .AddRange(cache.GetTypesByMetadataName("System.Data.Common.DbDataSource"))
            .AddRange(cache.GetTypesByMetadataName("System.Data.Common.DbProviderFactory"))
            .AddRange(cache.GetTypesByMetadataName("Npgsql.NpgsqlFactory"));
        this.DataSourceBuilders = cache.GetTypesByMetadataName("Npgsql.NpgsqlDataSourceBuilder")
            .AddRange(cache.GetTypesByMetadataName("Npgsql.NpgsqlSlimDataSourceBuilder"));
        this.Transactions = cache.GetTypesByMetadataName("Npgsql.NpgsqlTransaction")
            .AddRange(cache.GetTypesByMetadataName("System.Data.Common.DbTransaction"))
            .AddRange(cache.GetTypesByMetadataName("System.Data.IDbTransaction"));
        this.Readers = cache.GetTypesByMetadataName("System.Data.Common.DbDataReader")
            .AddRange(cache.GetTypesByMetadataName("System.Data.IDataRecord"));
        var created = cache.GetTypesByMetadataName("Npgsql.NpgsqlCommand")
            .AddRange(cache.GetTypesByMetadataName("Npgsql.NpgsqlBatchCommand"));
        this.Commands = created
            .AddRange(cache.GetTypesByMetadataName("System.Data.Common.DbCommand"))
            .AddRange(cache.GetTypesByMetadataName("System.Data.Common.DbBatchCommand"))
            .AddRange(cache.GetTypesByMetadataName("System.Data.IDbCommand"));
        this.Faults = cache.GetTypesByMetadataName("System.Data.Common.DbException");
        this.DbTypes = cache.GetTypesByMetadataName("NpgsqlTypes.NpgsqlDbType");
        this.arrayMembers = ArrayMembers(this.DbTypes);
        this.creations = new Dictionary<INamedTypeSymbol, Creation>(SymbolEqualityComparer.Default);
        this.AddCreations(this.Connections, Creation.Connection);
        this.AddCreations(cache.GetTypesByMetadataName("Npgsql.NpgsqlCommandBuilder"), Creation.CommandBuilder);
        this.AddCreations(this.DataSourceBuilders, Creation.DataSourceBuilder);
        this.AddCreations(created, Creation.Command);
        this.AddCreations(cache.GetTypesByMetadataName("Npgsql.NpgsqlParameter"), Creation.Parameter);
        this.AddCreations(cache.GetTypesByMetadataName("Npgsql.NpgsqlParameter`1"), Creation.Parameter);
    }

    /// <summary>What the construction of a type means to the rule.</summary>
    public enum Creation
    {
        /// <summary>The rule does not restrict the construction.</summary>
        None,

        /// <summary>A raw <c>NpgsqlConnection</c>.</summary>
        Connection,

        /// <summary>An <c>NpgsqlCommandBuilder</c>.</summary>
        CommandBuilder,

        /// <summary>An <c>NpgsqlDataSourceBuilder</c> or an <c>NpgsqlSlimDataSourceBuilder</c>.</summary>
        DataSourceBuilder,

        /// <summary>An <c>NpgsqlCommand</c> or an <c>NpgsqlBatchCommand</c>, whose text arguments the rule reads.</summary>
        Command,

        /// <summary>An <c>NpgsqlParameter</c> or <c>NpgsqlParameter&lt;T&gt;</c>, whose array bindings belong to the array owner.</summary>
        Parameter,
    }

    /// <summary>Gets <c>NpgsqlConnection</c>.</summary>
    public ImmutableArray<INamedTypeSymbol> Connections { get; }

    /// <summary>Gets <c>NpgsqlParameterCollection</c>.</summary>
    public ImmutableArray<INamedTypeSymbol> ParameterCollections { get; }

    /// <summary>Gets <c>NpgsqlDataSource</c>, the owner of the static <c>Create</c>.</summary>
    public ImmutableArray<INamedTypeSymbol> DataSourceFactories { get; }

    /// <summary>Gets the data sources and provider factories that open or create connections.</summary>
    public ImmutableArray<INamedTypeSymbol> ConnectionFactories { get; }

    /// <summary>Gets <c>NpgsqlDataSourceBuilder</c> and <c>NpgsqlSlimDataSourceBuilder</c>.</summary>
    public ImmutableArray<INamedTypeSymbol> DataSourceBuilders { get; }

    /// <summary>Gets <c>NpgsqlTransaction</c>, <c>DbTransaction</c> and <c>IDbTransaction</c>.</summary>
    public ImmutableArray<INamedTypeSymbol> Transactions { get; }

    /// <summary>Gets <c>DbDataReader</c> and <c>IDataRecord</c>.</summary>
    public ImmutableArray<INamedTypeSymbol> Readers { get; }

    /// <summary>Gets the command types whose <c>CommandText</c> the rule reads, with their ADO.NET bases.</summary>
    public ImmutableArray<INamedTypeSymbol> Commands { get; }

    /// <summary>Gets <c>DbException</c>, the base of <c>NpgsqlException</c> and <c>PostgresException</c>.</summary>
    public ImmutableArray<INamedTypeSymbol> Faults { get; }

    /// <summary>Gets <c>NpgsqlDbType</c>.</summary>
    public ImmutableArray<INamedTypeSymbol> DbTypes { get; }

    /// <summary>Resolves the declarations for a compilation.</summary>
    /// <param name="cache">The shared symbol cache.</param>
    /// <returns>The declarations, or <see langword="null"/> when the compilation does not reference Npgsql.</returns>
    public static CanonicalPostgresPlumbingSymbols? Resolve(BfiSymbolCache cache)
    {
        var resolved = new CanonicalPostgresPlumbingSymbols(cache);
        return resolved.Connections.IsEmpty && resolved.ParameterCollections.IsEmpty ? null : resolved;
    }

    /// <summary>Tells whether a type is one of the roots or derives from one.</summary>
    /// <param name="type">The type, such as the type that declares a called method.</param>
    /// <param name="roots">The original definitions to look for.</param>
    /// <returns><see langword="true"/> when the type or one of its bases is a root.</returns>
    public static bool IsOrDerivesFrom(ITypeSymbol? type, ImmutableArray<INamedTypeSymbol> roots)
    {
        for (var current = type as INamedTypeSymbol; current is not null; current = current.BaseType)
        {
            if (Contains(roots, current.OriginalDefinition))
            {
                return true;
            }
        }

        return false;
    }

    /// <summary>Tells whether a type is exactly one of the definitions.</summary>
    /// <param name="definitions">The original definitions.</param>
    /// <param name="type">The original definition to look for.</param>
    /// <returns><see langword="true"/> when the type is in the set.</returns>
    public static bool Contains(ImmutableArray<INamedTypeSymbol> definitions, ITypeSymbol type)
    {
        foreach (var definition in definitions)
        {
            if (SymbolEqualityComparer.Default.Equals(definition, type))
            {
                return true;
            }
        }

        return false;
    }

    /// <summary>Tells whether a catch of this type also catches a Postgres fault, as <c>catch (Exception)</c> does.</summary>
    /// <param name="type">The declared exception type of a catch clause.</param>
    /// <returns><see langword="true"/> when the type is a strict base of <c>DbException</c>.</returns>
    public bool IsBaseOfFault(ITypeSymbol type)
    {
        var definition = type.OriginalDefinition;
        foreach (var fault in this.Faults)
        {
            if (HasBase(fault, definition))
            {
                return true;
            }
        }

        return false;
    }

    /// <summary>Classifies the construction of a type.</summary>
    /// <param name="type">The constructed type.</param>
    /// <returns>What the rule does with the construction.</returns>
    public Creation CreationOf(ITypeSymbol? type)
    {
        if (type is not INamedTypeSymbol { TypeKind: TypeKind.Class } created)
        {
            return Creation.None;
        }

        for (var current = created; current is not null; current = current.BaseType)
        {
            if (this.creations.TryGetValue(current.OriginalDefinition, out var creation))
            {
                return creation;
            }
        }

        return Creation.None;
    }

    /// <summary>Tells whether a type is a command type, exactly.</summary>
    /// <param name="type">The return type of a call.</param>
    /// <returns><see langword="true"/> when the call hands out a command.</returns>
    public bool IsCommand(ITypeSymbol type) =>
        type.Name.EndsWith("Command", System.StringComparison.Ordinal) && Contains(this.Commands, type.OriginalDefinition);

    /// <summary>Tells whether a field is <c>NpgsqlDbType.Array</c>.</summary>
    /// <param name="field">A referenced field.</param>
    /// <returns><see langword="true"/> for the array flag.</returns>
    public bool IsArrayMember(IFieldSymbol field)
    {
        if (!field.IsConst || field.Name != ArrayMember)
        {
            return false;
        }

        foreach (var member in this.arrayMembers)
        {
            if (SymbolEqualityComparer.Default.Equals(member, field))
            {
                return true;
            }
        }

        return false;
    }

    private static bool HasBase(INamedTypeSymbol type, ITypeSymbol candidate)
    {
        for (var current = type.BaseType; current is not null; current = current.BaseType)
        {
            if (SymbolEqualityComparer.Default.Equals(current.OriginalDefinition, candidate))
            {
                return true;
            }
        }

        return false;
    }

    private static ImmutableArray<IFieldSymbol> ArrayMembers(ImmutableArray<INamedTypeSymbol> dbTypes)
    {
        var members = ImmutableArray.CreateBuilder<IFieldSymbol>(dbTypes.Length);
        foreach (var dbType in dbTypes)
        {
            members.AddRange(dbType.GetMembers(ArrayMember).OfType<IFieldSymbol>());
        }

        return members.ToImmutable();
    }

    private void AddCreations(ImmutableArray<INamedTypeSymbol> types, Creation creation)
    {
        foreach (var type in types)
        {
            this.creations[type] = creation;
        }
    }
}
