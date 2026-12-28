// =============================================================================
// <copyright file="PgParamBuilder.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

#nullable enable

using System;
using System.Runtime.CompilerServices;
using Npgsql;
using NpgsqlTypes;
#if BIFROST_SCHEMA_LOCAL
using Bifrost.Schema.Conventions;

namespace Bifrost.Schema.Postgres;
#else
using Bifrost.Conventions;

namespace Bifrost.Postgres;
#endif

/// <summary>
/// Zero-overhead typed parameter builder over <see cref="NpgsqlParameterCollection"/> pinning explicit
/// <see cref="NpgsqlDbType"/> OIDs via <see cref="NpgsqlParameter{T}"/> and enforcing <see cref="PooledUnnestColumn{T}"/>
/// for <c>UNNEST</c> array parameters (BFI020).
/// </summary>
[ResourcePrimitive]
internal readonly ref struct PgParamBuilder
{
    private readonly NpgsqlParameterCollection parameters;

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private PgParamBuilder(NpgsqlParameterCollection parameters)
    {
        ArgumentNullException.ThrowIfNull(parameters);
        this.parameters = parameters;
    }

    /// <summary>Creates a <see cref="PgParamBuilder"/> over <paramref name="parameters"/>.</summary>
    /// <param name="parameters">The command or batch-command parameter collection.</param>
    /// <returns>A stack-only <see cref="PgParamBuilder"/>.</returns>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public static PgParamBuilder For(NpgsqlParameterCollection parameters) => new(parameters);

    /// <summary>Appends a positional <see cref="NpgsqlDbType.Text"/> parameter.</summary>
    public PgParamBuilder Text(string? value) => this.AddNullableRef(null, NpgsqlDbType.Text, value);

    /// <summary>Appends a named <see cref="NpgsqlDbType.Text"/> parameter.</summary>
    public PgParamBuilder Text(string name, string? value) => this.AddNullableRef(name, NpgsqlDbType.Text, value);

    /// <summary>Appends a positional <see cref="NpgsqlDbType.Jsonb"/> string parameter.</summary>
    public PgParamBuilder Jsonb(string? json) => this.AddNullableRef(null, NpgsqlDbType.Jsonb, json);

    /// <summary>Appends a named <see cref="NpgsqlDbType.Jsonb"/> string parameter.</summary>
    public PgParamBuilder Jsonb(string name, string? json) => this.AddNullableRef(name, NpgsqlDbType.Jsonb, json);

    /// <summary>Appends a positional <see cref="NpgsqlDbType.Jsonb"/> UTF-8 byte array parameter.</summary>
    public PgParamBuilder JsonbBytes(byte[]? utf8Json) => this.AddNullableRef(null, NpgsqlDbType.Jsonb, utf8Json);

    /// <summary>Appends a named <see cref="NpgsqlDbType.Jsonb"/> UTF-8 byte array parameter.</summary>
    public PgParamBuilder JsonbBytes(string name, byte[]? utf8Json) => this.AddNullableRef(name, NpgsqlDbType.Jsonb, utf8Json);

    /// <summary>Appends a positional <see cref="NpgsqlDbType.Smallint"/> parameter.</summary>
    public PgParamBuilder SmallInt(short value) => this.AddStruct(null, NpgsqlDbType.Smallint, value);

    /// <summary>Appends a named <see cref="NpgsqlDbType.Smallint"/> parameter.</summary>
    public PgParamBuilder SmallInt(string name, short value) => this.AddStruct(name, NpgsqlDbType.Smallint, value);

    /// <summary>Appends a positional nullable <see cref="NpgsqlDbType.Smallint"/> parameter.</summary>
    public PgParamBuilder SmallInt(short? value) => this.AddNullableStruct(null, NpgsqlDbType.Smallint, value);

    /// <summary>Appends a named nullable <see cref="NpgsqlDbType.Smallint"/> parameter.</summary>
    public PgParamBuilder SmallInt(string name, short? value) => this.AddNullableStruct(name, NpgsqlDbType.Smallint, value);

    /// <summary>Appends a positional <see cref="NpgsqlDbType.Integer"/> parameter.</summary>
    public PgParamBuilder Int(int value) => this.AddStruct(null, NpgsqlDbType.Integer, value);

    /// <summary>Appends a named <see cref="NpgsqlDbType.Integer"/> parameter.</summary>
    public PgParamBuilder Int(string name, int value) => this.AddStruct(name, NpgsqlDbType.Integer, value);

    /// <summary>Appends a positional nullable <see cref="NpgsqlDbType.Integer"/> parameter.</summary>
    public PgParamBuilder Int(int? value) => this.AddNullableStruct(null, NpgsqlDbType.Integer, value);

    /// <summary>Appends a named nullable <see cref="NpgsqlDbType.Integer"/> parameter.</summary>
    public PgParamBuilder Int(string name, int? value) => this.AddNullableStruct(name, NpgsqlDbType.Integer, value);

    /// <summary>Appends a positional <see cref="NpgsqlDbType.Bigint"/> parameter.</summary>
    public PgParamBuilder BigInt(long value) => this.AddStruct(null, NpgsqlDbType.Bigint, value);

    /// <summary>Appends a named <see cref="NpgsqlDbType.Bigint"/> parameter.</summary>
    public PgParamBuilder BigInt(string name, long value) => this.AddStruct(name, NpgsqlDbType.Bigint, value);

    /// <summary>Appends a positional nullable <see cref="NpgsqlDbType.Bigint"/> parameter.</summary>
    public PgParamBuilder BigInt(long? value) => this.AddNullableStruct(null, NpgsqlDbType.Bigint, value);

    /// <summary>Appends a named nullable <see cref="NpgsqlDbType.Bigint"/> parameter.</summary>
    public PgParamBuilder BigInt(string name, long? value) => this.AddNullableStruct(name, NpgsqlDbType.Bigint, value);

    /// <summary>Appends a positional <see cref="NpgsqlDbType.Boolean"/> parameter.</summary>
    public PgParamBuilder Bool(bool value) => this.AddStruct(null, NpgsqlDbType.Boolean, value);

    /// <summary>Appends a named <see cref="NpgsqlDbType.Boolean"/> parameter.</summary>
    public PgParamBuilder Bool(string name, bool value) => this.AddStruct(name, NpgsqlDbType.Boolean, value);

    /// <summary>Appends a positional nullable <see cref="NpgsqlDbType.Boolean"/> parameter.</summary>
    public PgParamBuilder Bool(bool? value) => this.AddNullableStruct(null, NpgsqlDbType.Boolean, value);

    /// <summary>Appends a named nullable <see cref="NpgsqlDbType.Boolean"/> parameter.</summary>
    public PgParamBuilder Bool(string name, bool? value) => this.AddNullableStruct(name, NpgsqlDbType.Boolean, value);

    /// <summary>Appends a positional <see cref="NpgsqlDbType.Uuid"/> parameter.</summary>
    public PgParamBuilder Uuid(Guid value) => this.AddStruct(null, NpgsqlDbType.Uuid, value);

    /// <summary>Appends a named <see cref="NpgsqlDbType.Uuid"/> parameter.</summary>
    public PgParamBuilder Uuid(string name, Guid value) => this.AddStruct(name, NpgsqlDbType.Uuid, value);

    /// <summary>Appends a positional nullable <see cref="NpgsqlDbType.Uuid"/> parameter.</summary>
    public PgParamBuilder Uuid(Guid? value) => this.AddNullableStruct(null, NpgsqlDbType.Uuid, value);

    /// <summary>Appends a named nullable <see cref="NpgsqlDbType.Uuid"/> parameter.</summary>
    public PgParamBuilder Uuid(string name, Guid? value) => this.AddNullableStruct(name, NpgsqlDbType.Uuid, value);

    /// <summary>Appends a positional <see cref="NpgsqlDbType.TimestampTz"/> parameter normalized to UTC.</summary>
    public PgParamBuilder TimestampTz(DateTimeOffset value) => this.AddStruct(null, NpgsqlDbType.TimestampTz, value.ToUniversalTime());

    /// <summary>Appends a named <see cref="NpgsqlDbType.TimestampTz"/> parameter normalized to UTC.</summary>
    public PgParamBuilder TimestampTz(string name, DateTimeOffset value) => this.AddStruct(name, NpgsqlDbType.TimestampTz, value.ToUniversalTime());

    /// <summary>Appends a positional nullable <see cref="NpgsqlDbType.TimestampTz"/> parameter normalized to UTC.</summary>
    public PgParamBuilder TimestampTz(DateTimeOffset? value) =>
        this.AddNullableStruct(null, NpgsqlDbType.TimestampTz, value?.ToUniversalTime());

    /// <summary>Appends a named nullable <see cref="NpgsqlDbType.TimestampTz"/> parameter normalized to UTC.</summary>
    public PgParamBuilder TimestampTz(string name, DateTimeOffset? value) =>
        this.AddNullableStruct(name, NpgsqlDbType.TimestampTz, value?.ToUniversalTime());

    /// <summary>Appends a positional <see cref="NpgsqlDbType.TimestampTz"/> <see cref="DateTime"/> parameter normalized to UTC.</summary>
    public PgParamBuilder TimestampTz(DateTime value) =>
        this.AddStruct(null, NpgsqlDbType.TimestampTz, NormalizeUtc(value));

    /// <summary>Appends a named <see cref="NpgsqlDbType.TimestampTz"/> <see cref="DateTime"/> parameter normalized to UTC.</summary>
    public PgParamBuilder TimestampTz(string name, DateTime value) =>
        this.AddStruct(name, NpgsqlDbType.TimestampTz, NormalizeUtc(value));

    /// <summary>Appends a positional nullable <see cref="NpgsqlDbType.TimestampTz"/> <see cref="DateTime"/> parameter normalized to UTC.</summary>
    public PgParamBuilder TimestampTz(DateTime? value) =>
        this.AddNullableStruct<DateTime>(null, NpgsqlDbType.TimestampTz, value is { } dt ? NormalizeUtc(dt) : null);

    /// <summary>Appends a named nullable <see cref="NpgsqlDbType.TimestampTz"/> <see cref="DateTime"/> parameter normalized to UTC.</summary>
    public PgParamBuilder TimestampTz(string name, DateTime? value) =>
        this.AddNullableStruct<DateTime>(name, NpgsqlDbType.TimestampTz, value is { } dt ? NormalizeUtc(dt) : null);

    /// <summary>Appends a positional <see cref="NpgsqlDbType.Interval"/> parameter.</summary>
    public PgParamBuilder Interval(TimeSpan value) => this.AddStruct(null, NpgsqlDbType.Interval, value);

    /// <summary>Appends a named <see cref="NpgsqlDbType.Interval"/> parameter.</summary>
    public PgParamBuilder Interval(string name, TimeSpan value) => this.AddStruct(name, NpgsqlDbType.Interval, value);

    /// <summary>Appends a positional nullable <see cref="NpgsqlDbType.Interval"/> parameter.</summary>
    public PgParamBuilder Interval(TimeSpan? value) => this.AddNullableStruct(null, NpgsqlDbType.Interval, value);

    /// <summary>Appends a named nullable <see cref="NpgsqlDbType.Interval"/> parameter.</summary>
    public PgParamBuilder Interval(string name, TimeSpan? value) => this.AddNullableStruct(name, NpgsqlDbType.Interval, value);

    /// <summary>Appends a positional <see cref="NpgsqlDbType.Double"/> parameter.</summary>
    public PgParamBuilder Double(double value) => this.AddStruct(null, NpgsqlDbType.Double, value);

    /// <summary>Appends a named <see cref="NpgsqlDbType.Double"/> parameter.</summary>
    public PgParamBuilder Double(string name, double value) => this.AddStruct(name, NpgsqlDbType.Double, value);

    /// <summary>Appends a positional nullable <see cref="NpgsqlDbType.Double"/> parameter.</summary>
    public PgParamBuilder Double(double? value) => this.AddNullableStruct(null, NpgsqlDbType.Double, value);

    /// <summary>Appends a named nullable <see cref="NpgsqlDbType.Double"/> parameter.</summary>
    public PgParamBuilder Double(string name, double? value) => this.AddNullableStruct(name, NpgsqlDbType.Double, value);

    /// <summary>Appends a positional <see cref="NpgsqlDbType.Real"/> parameter.</summary>
    public PgParamBuilder Real(float value) => this.AddStruct(null, NpgsqlDbType.Real, value);

    /// <summary>Appends a named <see cref="NpgsqlDbType.Real"/> parameter.</summary>
    public PgParamBuilder Real(string name, float value) => this.AddStruct(name, NpgsqlDbType.Real, value);

    /// <summary>Appends a positional <see cref="NpgsqlDbType.Numeric"/> parameter.</summary>
    public PgParamBuilder Numeric(decimal value) => this.AddStruct(null, NpgsqlDbType.Numeric, value);

    /// <summary>Appends a named <see cref="NpgsqlDbType.Numeric"/> parameter.</summary>
    public PgParamBuilder Numeric(string name, decimal value) => this.AddStruct(name, NpgsqlDbType.Numeric, value);

    /// <summary>Appends a positional nullable <see cref="NpgsqlDbType.Numeric"/> parameter.</summary>
    public PgParamBuilder Numeric(decimal? value) => this.AddNullableStruct(null, NpgsqlDbType.Numeric, value);

    /// <summary>Appends a named nullable <see cref="NpgsqlDbType.Numeric"/> parameter.</summary>
    public PgParamBuilder Numeric(string name, decimal? value) => this.AddNullableStruct(name, NpgsqlDbType.Numeric, value);

    /// <summary>Appends a positional <see cref="NpgsqlDbType.Bytea"/> parameter.</summary>
    public PgParamBuilder Bytea(byte[]? value) => this.AddNullableRef(null, NpgsqlDbType.Bytea, value);

    /// <summary>Appends a named <see cref="NpgsqlDbType.Bytea"/> parameter.</summary>
    public PgParamBuilder Bytea(string name, byte[]? value) => this.AddNullableRef(name, NpgsqlDbType.Bytea, value);

    /// <summary>Appends a positional <see cref="NpgsqlDbType.Bytea"/> <see cref="ReadOnlyMemory{T}"/> parameter.</summary>
    public PgParamBuilder Bytea(ReadOnlyMemory<byte> value) => this.AddStruct(null, NpgsqlDbType.Bytea, value);

    /// <summary>Appends a named <see cref="NpgsqlDbType.Bytea"/> <see cref="ReadOnlyMemory{T}"/> parameter.</summary>
    public PgParamBuilder Bytea(string name, ReadOnlyMemory<byte> value) => this.AddStruct(name, NpgsqlDbType.Bytea, value);

    /// <summary>Appends a positional <c>UNNEST</c> array parameter backed by a <see cref="PooledUnnestColumn{T}"/>.</summary>
    /// <typeparam name="T">The column element type.</typeparam>
    /// <param name="elementDbType">The scalar <see cref="NpgsqlDbType"/> of each array element (without <see cref="NpgsqlDbType.Array"/>).</param>
    /// <param name="column">The pooled <c>UNNEST</c> column.</param>
    /// <returns>This builder.</returns>
    public PgParamBuilder Array<T>(NpgsqlDbType elementDbType, PooledUnnestColumn<T> column) =>
        this.AddStruct(null, ArrayType(elementDbType), column.Segment);

    /// <summary>Appends a named <c>UNNEST</c> array parameter backed by a <see cref="PooledUnnestColumn{T}"/>.</summary>
    /// <typeparam name="T">The column element type.</typeparam>
    /// <param name="name">The parameter name.</param>
    /// <param name="elementDbType">The scalar <see cref="NpgsqlDbType"/> of each array element.</param>
    /// <param name="column">The pooled <c>UNNEST</c> column.</param>
    /// <returns>This builder.</returns>
    public PgParamBuilder Array<T>(string name, NpgsqlDbType elementDbType, PooledUnnestColumn<T> column) =>
        this.AddStruct(name, ArrayType(elementDbType), column.Segment);

    /// <summary>Adds a one-row column whose backing array is held until the command batch finishes.</summary>
    internal PgParamBuilder Single<T>(NpgsqlDbType elementDbType, PooledUnnestBatch owner, T value)
    {
        using var column = owner.Rent<T>(1);
        column[0] = value;
        return this.Array(elementDbType, column);
    }

    /// <summary>Binds a column when present, preserving SQL null separately from an empty array.</summary>
    public PgParamBuilder OptionalArray<T>(NpgsqlDbType elementDbType, PooledUnnestColumn<T> column, bool present) =>
        present ? this.Array(elementDbType, column) : this.NullArray(elementDbType);

    /// <summary>Returns the array OID for a prepared statement signature or a column binding.</summary>
    public static NpgsqlDbType ArrayType(NpgsqlDbType elementDbType) => NpgsqlDbType.Array | elementDbType;

    /// <summary>Appends an absent optional column. A SQL null is distinct from a present empty column.</summary>
    public PgParamBuilder NullArray(NpgsqlDbType elementDbType) => this.AddTypedDbNull(null, ArrayType(elementDbType));

    /// <summary>Appends a reusable array parameter for a prepared command that owns its buffers.</summary>
    public NpgsqlParameter<ArraySegment<T>> AddReusableColumn<T>(NpgsqlDbType elementDbType) =>
        this.AddTyped(null, ArrayType(elementDbType), ArraySegment<T>.Empty);

    /// <summary>Adds a scalar to a prepared statement and returns its handle for subsequent executions.</summary>
    public NpgsqlParameter<T> AddReusable<T>(NpgsqlDbType dbType, T initial)
    {
        if ((dbType & NpgsqlDbType.Array) != 0)
        {
            throw new ArgumentException("Use AddReusableColumn for prepared arrays.", nameof(dbType));
        }

        return this.AddTyped(null, dbType, initial);
    }

    /// <summary>Adds a typed null while preparing a command from a server-provided signature.</summary>
    public PgParamBuilder Null(NpgsqlDbType dbType) => this.AddTypedDbNull(null, dbType);

    /// <summary>Copies an existing argument without moving its collection membership or recovery tag.</summary>
    public PgParamBuilder CopyArgument(NpgsqlParameter source)
    {
        this.parameters.Add(new NpgsqlParameter
        {
            NpgsqlDbType = source.NpgsqlDbType,
            Value = source.Value ?? DBNull.Value,
        });
        return this;
    }

    /// <summary>Binds a rental to a prepared array slot for exactly one execution.</summary>
    public PreparedColumn<T> BindColumn<T>(int ordinal, int count) =>
        new((NpgsqlParameter<ArraySegment<T>>)this.parameters[ordinal], count);

    /// <summary>Binds a caller-owned column for one execution without copying or retaining its array.</summary>
    public PreparedColumn<T> BindColumn<T>(int ordinal, PooledUnnestColumn<T> borrowed) =>
        new((NpgsqlParameter<ArraySegment<T>>)this.parameters[ordinal], borrowed);

    /// <summary>Detaches a prepared command's view before returning the backing column to the pool.</summary>
    [ResourcePrimitive]
    [MustScopeResource]
    internal readonly struct PreparedColumn<T> : IDisposable
    {
        private readonly NpgsqlParameter<ArraySegment<T>> parameter;
        private readonly PooledUnnestColumn<T> column;

        internal PreparedColumn(NpgsqlParameter<ArraySegment<T>> parameter, int count)
        {
            this.parameter = RequireAvailable(parameter);
            this.column = PooledUnnestColumn<T>.Rent(count);
            this.parameter.TypedValue = this.column.Segment;
        }

        internal PreparedColumn(NpgsqlParameter<ArraySegment<T>> parameter, PooledUnnestColumn<T> borrowed)
        {
            this.parameter = RequireAvailable(parameter);
            this.column = borrowed.BindBorrowed();
            this.parameter.TypedValue = this.column.Segment;
        }

        private static NpgsqlParameter<ArraySegment<T>> RequireAvailable(NpgsqlParameter<ArraySegment<T>> parameter) =>
            parameter.TypedValue.Count == 0
                ? parameter
                : throw new InvalidOperationException("The prepared parameter already has an active column.");

        public ref T this[int index] => ref this.column.Span[index];

        public void Dispose() => this.column.Return(this.parameter);
    }

    /// <summary>Appends a positional <c>text[]</c> scalar array parameter (for array-typed table columns or predicates).</summary>
    public PgParamBuilder TextArray(string[]? values) =>
        this.AddNullableRef(null, ArrayType(NpgsqlDbType.Text), values);

    /// <summary>Appends a named <c>text[]</c> scalar array parameter (for array-typed table columns or predicates).</summary>
    public PgParamBuilder TextArray(string name, string[]? values) =>
        this.AddNullableRef(name, ArrayType(NpgsqlDbType.Text), values);

    /// <summary>Appends a positional strongly-typed extension parameter (such as <c>Pgvector.Vector</c>).</summary>
    public PgParamBuilder Custom<T>(T? value)
    {
        var param = value is null
            ? new NpgsqlParameter { Value = DBNull.Value }
            : new NpgsqlParameter<T> { TypedValue = value };
        this.parameters.Add(param);
        return this;
    }

    /// <summary>Appends a named strongly-typed extension parameter (such as <c>Pgvector.Vector</c>).</summary>
    public PgParamBuilder Custom<T>(string name, T? value)
    {
        string cleanName = NormalizeName(name);
        var param = value is null
            ? new NpgsqlParameter { ParameterName = cleanName, Value = DBNull.Value }
            : new NpgsqlParameter<T> { ParameterName = cleanName, TypedValue = value };
        this.parameters.Add(param);
        return this;
    }

    /// <summary>
    /// Appends a positional dynamic value by mapping known CLR scalars to their pinned
    /// <see cref="NpgsqlDbType"/> and falling back to <see cref="NpgsqlParameter"/> for extension types.
    /// </summary>
    public PgParamBuilder Dynamic(object? value)
    {
        return value switch
        {
            null or DBNull => this.AddPositionalDbNull(),
            string s => this.Text(s),
            int i => this.Int(i),
            long l => this.BigInt(l),
            short sh => this.SmallInt(sh),
            bool b => this.Bool(b),
            Guid g => this.Uuid(g),
            DateTimeOffset dto => this.TimestampTz(dto),
            DateTime dt => this.AddDynamicDateTime(null, dt),
            TimeSpan ts => this.Interval(ts),
            double d => this.Double(d),
            float f => this.Real(f),
            decimal m => this.Numeric(m),
            byte[] bytes => this.Bytea(bytes),
            string[] arr => this.TextArray(arr),
            _ => this.AddPositionalUntypedObject(value),
        };
    }

    /// <summary>
    /// Appends a named dynamic filter predicate value by mapping known CLR scalars to their pinned
    /// <see cref="NpgsqlDbType"/> and falling back to <see cref="NpgsqlParameter"/> for extension types.
    /// </summary>
    public PgParamBuilder Dynamic(string name, object? value)
    {
        return value switch
        {
            null or DBNull => this.AddDbNull(name),
            string s => this.Text(name, s),
            int i => this.Int(name, i),
            long l => this.BigInt(name, l),
            short sh => this.SmallInt(name, sh),
            bool b => this.Bool(name, b),
            Guid g => this.Uuid(name, g),
            DateTimeOffset dto => this.TimestampTz(name, dto),
            DateTime dt => this.AddDynamicDateTime(name, dt),
            TimeSpan ts => this.Interval(name, ts),
            double d => this.Double(name, d),
            float f => this.Real(name, f),
            decimal m => this.Numeric(name, m),
            byte[] bytes => this.Bytea(name, bytes),
            string[] arr => this.TextArray(name, arr),
            _ => this.AddUntypedObject(name, value),
        };
    }

    // Preserve Npgsql's inference for predicates. A wall-clock value must be
    // interpreted in the database session's time zone when compared to timestamptz.
    private PgParamBuilder AddDynamicDateTime(string? name, DateTime value) =>
        this.AddStruct(name, value.Kind == DateTimeKind.Utc ? NpgsqlDbType.TimestampTz : NpgsqlDbType.Timestamp, value);

    private static DateTime NormalizeUtc(DateTime value) =>
        value.Kind switch
        {
            DateTimeKind.Utc => value,
            DateTimeKind.Local => value.ToUniversalTime(),
            _ => DateTime.SpecifyKind(value, DateTimeKind.Utc),
        };

    private static string NormalizeName(string name)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(name);
        return name[0] == '@' ? name.Substring(1) : name;
    }

    private PgParamBuilder AddStruct<T>(string? name, NpgsqlDbType dbType, T value)
    {
        this.AddTyped(name, dbType, value);
        return this;
    }

    private NpgsqlParameter<T> AddTyped<T>(string? name, NpgsqlDbType dbType, T value)
    {
        var param = new NpgsqlParameter<T>
        {
            NpgsqlDbType = dbType,
            TypedValue = value,
        };
        if (name is not null)
        {
            param.ParameterName = NormalizeName(name);
        }

        this.parameters.Add(param);
        return param;
    }

    private PgParamBuilder AddNullableStruct<T>(string? name, NpgsqlDbType dbType, T? value)
        where T : struct
    {
        if (value is { } present)
        {
            return this.AddStruct(name, dbType, present);
        }

        return this.AddTypedDbNull(name, dbType);
    }

    private PgParamBuilder AddNullableRef<T>(string? name, NpgsqlDbType dbType, T? value)
        where T : class
    {
        if (value is not null)
        {
            return this.AddStruct(name, dbType, value);
        }

        return this.AddTypedDbNull(name, dbType);
    }

    private PgParamBuilder AddTypedDbNull(string? name, NpgsqlDbType dbType)
    {
        var param = new NpgsqlParameter
        {
            NpgsqlDbType = dbType,
            Value = DBNull.Value,
        };
        if (name is not null)
        {
            param.ParameterName = NormalizeName(name);
        }

        this.parameters.Add(param);
        return this;
    }

    private PgParamBuilder AddDbNull(string name)
    {
        this.parameters.Add(new NpgsqlParameter
        {
            ParameterName = NormalizeName(name),
            Value = DBNull.Value,
        });
        return this;
    }

    private PgParamBuilder AddPositionalDbNull()
    {
        this.parameters.Add(new NpgsqlParameter { Value = DBNull.Value });
        return this;
    }

    private PgParamBuilder AddPositionalUntypedObject(object value)
    {
        this.parameters.Add(new NpgsqlParameter { Value = value });
        return this;
    }

    private PgParamBuilder AddUntypedObject(string name, object value)
    {
        this.parameters.Add(new NpgsqlParameter
        {
            ParameterName = NormalizeName(name),
            Value = value,
        });
        return this;
    }
}
