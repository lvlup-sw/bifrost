// =============================================================================
// <copyright file="DurableRecordSessionTestExtensions.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Text.Json;
using System.Text.Json.Serialization.Metadata;
using Bifrost.Durable.Workflow;

namespace Bifrost.Durable.Tests;

internal static class DurableRecordSessionTestExtensions
{
    private static readonly JsonSerializerOptions DefaultRecordOptions = new(JsonSerializerDefaults.General)
    {
        TypeInfoResolver = new DefaultJsonTypeInfoResolver(),
    };

    public static void RegisterTestRecord<T>(this DurableRecordStore store, Func<T, string> keySelector)
        where T : class
    {
        var typeInfo = (JsonTypeInfo<T>)DefaultRecordOptions.GetTypeInfo(typeof(T));
        store.RegisterCustomRecord(keySelector, typeInfo);
    }

    public static DurableRecordTestQuery<T> Query<T>(this DurableRecordSession session)
        where T : class =>
        new(ct => session.ListAllAsync<T>(ct));
}

internal sealed class DurableRecordTestQuery<T>(Func<CancellationToken, Task<IReadOnlyList<T>>> source)
{
    public DurableRecordTestQuery<T> Where(Func<T, bool> predicate) =>
        new(async ct => (await source(ct)).Where(predicate).ToArray());

    public DurableRecordTestQuery<T> OrderBy<TKey>(Func<T, TKey> keySelector) =>
        new(async ct => (await source(ct)).OrderBy(keySelector).ToArray());

    public DurableRecordTestQuery<T> OrderByDescending<TKey>(Func<T, TKey> keySelector) =>
        new(async ct => (await source(ct)).OrderByDescending(keySelector).ToArray());

    public DurableRecordTestQuery<TResult> Select<TResult>(Func<T, TResult> selector) =>
        new(async ct => (await source(ct)).Select(selector).ToArray());

    public async Task<int> CountAsync(CancellationToken cancellationToken = default) =>
        (await source(cancellationToken)).Count;

    public async Task<int> CountAsync(Func<T, bool> predicate, CancellationToken cancellationToken = default) =>
        (await source(cancellationToken)).Count(predicate);

    public async Task<bool> AnyAsync(CancellationToken cancellationToken = default) =>
        (await source(cancellationToken)).Count > 0;

    public async Task<bool> AnyAsync(Func<T, bool> predicate, CancellationToken cancellationToken = default) =>
        (await source(cancellationToken)).Any(predicate);

    public async Task<T> SingleAsync(CancellationToken cancellationToken = default) =>
        (await source(cancellationToken)).Single();

    public async Task<T> SingleAsync(Func<T, bool> predicate, CancellationToken cancellationToken = default) =>
        (await source(cancellationToken)).Single(predicate);

    public async Task<T?> SingleOrDefaultAsync(CancellationToken cancellationToken = default) =>
        (await source(cancellationToken)).SingleOrDefault();

    public async Task<T?> SingleOrDefaultAsync(Func<T, bool> predicate, CancellationToken cancellationToken = default) =>
        (await source(cancellationToken)).SingleOrDefault(predicate);

    public async Task<T?> FirstOrDefaultAsync(CancellationToken cancellationToken = default) =>
        (await source(cancellationToken)).FirstOrDefault();

    public async Task<T?> FirstOrDefaultAsync(Func<T, bool> predicate, CancellationToken cancellationToken = default) =>
        (await source(cancellationToken)).FirstOrDefault(predicate);

    public async Task<List<T>> ToListAsync(CancellationToken cancellationToken = default) =>
        [.. await source(cancellationToken)];
}
