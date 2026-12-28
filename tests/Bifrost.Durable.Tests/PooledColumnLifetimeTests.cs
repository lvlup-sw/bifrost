// =============================================================================
// <copyright file="PooledColumnLifetimeTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using Bifrost.Postgres;
using Npgsql;
using NpgsqlTypes;
using TUnit.Core;

namespace Bifrost.Durable.Tests;

public sealed class PooledColumnLifetimeTests
{
    [Test]
    public async Task CopiesCannotReturnOrClearAReusedColumn()
    {
        using var original = PooledUnnestColumn<string>.Rent(2);
        var stale = original;
        original.Dispose();
        using var current = PooledUnnestColumn<string>.Rent(2);
        current[0] = "active";
        stale.Dispose();

        await Assert.That(current[0]).IsEqualTo("active");
        await Assert.That(original.Count).IsZero();
        await Assert.That(stale.Segment.Count).IsZero();
        await Assert.That(stale.Span.IsEmpty).IsTrue();
    }

    [Test]
    public async Task BatchViewsRemainValidUntilTheOwningBatchReturnsThem()
    {
        using var batch = PooledUnnestBatch.Open();
        using var earlier = batch.Rent<int>(2);
        var view = earlier;
        earlier.Dispose();
        view[1] = 123;
        await Assert.That(view[1]).IsEqualTo(123);

        batch.Dispose();
        using var next = PooledUnnestBatch.Open();
        using var current = next.Rent<int>(3);
        current[1] = 456;
        batch.Dispose();
        view.Dispose();

        await Assert.That(view.Count).IsZero();
        await Assert.That(earlier.Span.IsEmpty).IsTrue();
        await Assert.That(current[1]).IsEqualTo(456);
    }

    [Test]
    public async Task ReturningAPreparedColumnCopyCannotDetachTheNextExecution()
    {
        await using var command = new NpgsqlCommand();
        var parameter = PgParamBuilder.For(command.Parameters).AddReusableColumn<int>(NpgsqlDbType.Integer);
        using var initial = PgParamBuilder.For(command.Parameters).BindColumn<int>(0, 3);
        var stale = initial;
        initial.Dispose();
        using var live = PgParamBuilder.For(command.Parameters).BindColumn<int>(0, 1);
        live[0] = 41;
        stale.Dispose();

        await Assert.That(parameter.TypedValue.Count).IsEqualTo(1);
        await Assert.That(parameter.TypedValue[0]).IsEqualTo(41);
        live.Dispose();
        await Assert.That(parameter.TypedValue.Count).IsZero();
    }

    [Test]
    public async Task SteadyStateColumnAndBatchRentalsAllocateZeroBytes()
    {
        await using var command = new NpgsqlCommand();
        PgParamBuilder.For(command.Parameters).AddReusableColumn<long>(NpgsqlDbType.Bigint);
        ExerciseColumns(command, 16);
        long before = GC.GetAllocatedBytesForCurrentThread();
        long total = ExerciseColumns(command, 1_000);
        long allocated = GC.GetAllocatedBytesForCurrentThread() - before;

        await Assert.That(total).IsEqualTo(13_000L);
        await Assert.That(allocated).IsZero();
    }

    private static long ExerciseColumns(NpgsqlCommand command, int iterations)
    {
        long total = 0;
        for (int i = 0; i < iterations; i++)
        {
            using var first = PooledUnnestColumn<int>.Rent(12);
            using var second = PooledUnnestColumn<string>.Rent(7);
            using var batch = PooledUnnestBatch.Open();
            using var view = batch.Rent<short>(3);
            using var prepared = PgParamBuilder.For(command.Parameters).BindColumn<long>(0, 16);
            first[1] = 2;
            second[0] = "abc";
            view[1] = 7;
            prepared[1] = 1;
            total += first[1] + second[0].Length + view[1] + prepared[1];
        }

        return total;
    }
}
