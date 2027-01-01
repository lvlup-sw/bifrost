// =============================================================================
// <copyright file="PgRowReader.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

#nullable enable

using System;
using System.Data.Common;
using System.Runtime.CompilerServices;
#if BIFROST_SCHEMA_LOCAL
using Bifrost.Schema.Conventions;

namespace Bifrost.Schema.Postgres;
#else
using Bifrost.Conventions;

namespace Bifrost.Postgres;
#endif

/// <summary>
/// Synchronous, zero-allocation column reader over an already-buffered <see cref="DbDataReader"/> row
/// (BFI020). Eliminates per-column <c>await reader.IsDBNullAsync(...)</c> async state-machine overhead
/// once <c>await reader.ReadAsync(ct)</c> has received the PostgreSQL <c>DataRow</c> message.
/// </summary>
[ResourcePrimitive]
internal readonly ref struct PgRowReader
{
    private readonly DbDataReader reader;

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private PgRowReader(DbDataReader reader)
    {
        ArgumentNullException.ThrowIfNull(reader);
        this.reader = reader;
    }

    /// <summary>Gets the number of columns in the current row.</summary>
    public int FieldCount => this.reader.FieldCount;

    /// <summary>Wraps <paramref name="reader"/> at its current buffered row.</summary>
    /// <param name="reader">The active data reader positioned on a row.</param>
    /// <returns>A stack-only <see cref="PgRowReader"/>.</returns>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public static PgRowReader Over(DbDataReader reader) => new(reader);

    /// <summary>Determines synchronously whether column <paramref name="ordinal"/> is <c>NULL</c>.</summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public bool IsNull(int ordinal) => this.reader.IsDBNull(ordinal);

    /// <summary>Reads non-null <see cref="string"/> column <paramref name="ordinal"/>.</summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public string String(int ordinal) => this.reader.GetString(ordinal);

    /// <summary>Reads nullable <see cref="string"/> column <paramref name="ordinal"/>.</summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public string? StringOrNull(int ordinal) => this.reader.IsDBNull(ordinal) ? null : this.reader.GetString(ordinal);

    /// <summary>Reads nullable <see cref="string"/> column <paramref name="ordinal"/>, defaulting to <see cref="string.Empty"/> when <c>NULL</c>.</summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public string StringOrEmpty(int ordinal) => this.reader.IsDBNull(ordinal) ? string.Empty : this.reader.GetString(ordinal);

    /// <summary>Reads non-null <see cref="short"/> column <paramref name="ordinal"/>.</summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public short Int16(int ordinal) => this.reader.GetInt16(ordinal);

    /// <summary>Reads nullable <see cref="short"/> column <paramref name="ordinal"/>.</summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public short? Int16OrNull(int ordinal) => this.reader.IsDBNull(ordinal) ? null : this.reader.GetInt16(ordinal);

    /// <summary>Reads non-null <see cref="int"/> column <paramref name="ordinal"/>.</summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public int Int32(int ordinal) => this.reader.GetInt32(ordinal);

    /// <summary>Reads nullable <see cref="int"/> column <paramref name="ordinal"/>.</summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public int? Int32OrNull(int ordinal) => this.reader.IsDBNull(ordinal) ? null : this.reader.GetInt32(ordinal);

    /// <summary>Reads non-null <see cref="long"/> column <paramref name="ordinal"/>.</summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public long Int64(int ordinal) => this.reader.GetInt64(ordinal);

    /// <summary>Reads nullable <see cref="long"/> column <paramref name="ordinal"/>.</summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public long? Int64OrNull(int ordinal) => this.reader.IsDBNull(ordinal) ? null : this.reader.GetInt64(ordinal);

    /// <summary>Reads non-null <see cref="bool"/> column <paramref name="ordinal"/>.</summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public bool Boolean(int ordinal) => this.reader.GetBoolean(ordinal);

    /// <summary>Reads nullable <see cref="bool"/> column <paramref name="ordinal"/>.</summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public bool? BooleanOrNull(int ordinal) => this.reader.IsDBNull(ordinal) ? null : this.reader.GetBoolean(ordinal);

    /// <summary>Reads non-null <see cref="System.Guid"/> column <paramref name="ordinal"/>.</summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public Guid Guid(int ordinal) => this.reader.GetGuid(ordinal);

    /// <summary>Reads nullable <see cref="System.Guid"/> column <paramref name="ordinal"/>.</summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public Guid? GuidOrNull(int ordinal) => this.reader.IsDBNull(ordinal) ? null : this.reader.GetGuid(ordinal);

    /// <summary>Reads non-null <see cref="System.DateTimeOffset"/> column <paramref name="ordinal"/>.</summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public DateTimeOffset DateTimeOffset(int ordinal) => this.reader.GetFieldValue<DateTimeOffset>(ordinal);

    /// <summary>Reads nullable <see cref="System.DateTimeOffset"/> column <paramref name="ordinal"/>.</summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public DateTimeOffset? DateTimeOffsetOrNull(int ordinal) =>
        this.reader.IsDBNull(ordinal) ? null : this.reader.GetFieldValue<DateTimeOffset>(ordinal);

    /// <summary>Reads non-null UTC <see cref="DateTime"/> column <paramref name="ordinal"/>.</summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public DateTime DateTimeUtc(int ordinal) => this.reader.GetFieldValue<DateTimeOffset>(ordinal).UtcDateTime;

    /// <summary>Reads nullable UTC <see cref="DateTime"/> column <paramref name="ordinal"/>.</summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public DateTime? DateTimeUtcOrNull(int ordinal) =>
        this.reader.IsDBNull(ordinal) ? null : this.reader.GetFieldValue<DateTimeOffset>(ordinal).UtcDateTime;

    /// <summary>Reads non-null <see cref="System.TimeSpan"/> column <paramref name="ordinal"/>.</summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public TimeSpan TimeSpan(int ordinal) => this.reader.GetFieldValue<TimeSpan>(ordinal);

    /// <summary>Reads nullable <see cref="System.TimeSpan"/> column <paramref name="ordinal"/>.</summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public TimeSpan? TimeSpanOrNull(int ordinal) =>
        this.reader.IsDBNull(ordinal) ? null : this.reader.GetFieldValue<TimeSpan>(ordinal);

    /// <summary>Reads non-null <see cref="double"/> column <paramref name="ordinal"/>.</summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public double Double(int ordinal) => this.reader.GetDouble(ordinal);

    /// <summary>Reads nullable <see cref="double"/> column <paramref name="ordinal"/>.</summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public double? DoubleOrNull(int ordinal) => this.reader.IsDBNull(ordinal) ? null : this.reader.GetDouble(ordinal);

    /// <summary>Reads non-null <see cref="float"/> column <paramref name="ordinal"/>.</summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public float Float(int ordinal) => this.reader.GetFloat(ordinal);

    /// <summary>Reads nullable <see cref="float"/> column <paramref name="ordinal"/>.</summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public float? FloatOrNull(int ordinal) => this.reader.IsDBNull(ordinal) ? null : this.reader.GetFloat(ordinal);

    /// <summary>Reads non-null <see cref="decimal"/> column <paramref name="ordinal"/>.</summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public decimal Decimal(int ordinal) => this.reader.GetDecimal(ordinal);

    /// <summary>Reads nullable <see cref="decimal"/> column <paramref name="ordinal"/>.</summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public decimal? DecimalOrNull(int ordinal) => this.reader.IsDBNull(ordinal) ? null : this.reader.GetDecimal(ordinal);

    /// <summary>Reads non-null <c>byte[]</c> column <paramref name="ordinal"/>.</summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public byte[] Bytes(int ordinal) => this.reader.GetFieldValue<byte[]>(ordinal);

    /// <summary>Reads nullable <c>byte[]</c> column <paramref name="ordinal"/>.</summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public byte[]? BytesOrNull(int ordinal) =>
        this.reader.IsDBNull(ordinal) ? null : this.reader.GetFieldValue<byte[]>(ordinal);

    /// <summary>Reads non-null raw UTF-8 bytes from a <c>bytea</c>, <c>text</c>, or JSON column without materializing a UTF-16 string.</summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public byte[] Utf8Bytes(int ordinal)
    {
        if (this.reader.GetFieldType(ordinal) == typeof(byte[]))
        {
            return this.reader.GetFieldValue<byte[]>(ordinal);
        }

        using var stream = this.reader.GetStream(ordinal);
        if (!stream.CanSeek)
        {
            return System.Text.Encoding.UTF8.GetBytes(this.reader.GetString(ordinal));
        }

        int length = checked((int)stream.Length);
        if (length == 0)
        {
            return [];
        }

        var bytes = new byte[length];
        stream.ReadExactly(bytes);
        return bytes;
    }

    /// <summary>Reads nullable raw UTF-8 bytes from a <c>bytea</c>, <c>text</c>, or JSON column without materializing a UTF-16 string.</summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public byte[]? Utf8BytesOrNull(int ordinal) =>
        this.reader.IsDBNull(ordinal) ? null : this.Utf8Bytes(ordinal);

    /// <summary>Reads non-null typed column <paramref name="ordinal"/> via <see cref="DbDataReader.GetFieldValue{T}"/>.</summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public T Value<T>(int ordinal) => this.reader.GetFieldValue<T>(ordinal);

    /// <summary>Reads nullable reference-typed column <paramref name="ordinal"/>.</summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public T? ClassOrNull<T>(int ordinal)
        where T : class =>
        this.reader.IsDBNull(ordinal) ? null : this.reader.GetFieldValue<T>(ordinal);

    /// <summary>Reads nullable value-typed column <paramref name="ordinal"/>.</summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public T? StructOrNull<T>(int ordinal)
        where T : struct =>
        this.reader.IsDBNull(ordinal) ? null : this.reader.GetFieldValue<T>(ordinal);
}
