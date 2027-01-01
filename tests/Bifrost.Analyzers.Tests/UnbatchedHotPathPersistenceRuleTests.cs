// =============================================================================
// <copyright file="UnbatchedHotPathPersistenceRuleTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using Bifrost.Analyzers.Tests.Fixtures;

namespace Bifrost.Analyzers.Tests;

/// <summary>
/// Positive and broken-control tests for <see cref="BfiCatalog.UnbatchedHotPathPersistence"/> (U-21).
/// </summary>
public sealed class UnbatchedHotPathPersistenceRuleTests
{
    [Test]
    public async Task RejectsSingleRowStoreCommandInsideHotExecutionPath()
    {
        var scope = AnalyzerHarness.Scope(BfiCatalog.Bfi028, """
            "owners": ["Fixture.GroupCommitLane`2"]
            """);
        const string source = """
            using System.Threading.Tasks;
            using Bifrost.Conventions;
            namespace Fixture;

            public sealed class GroupCommitLane<TIn, TOut>
            {
                public ValueTask<TOut> EnqueueAsync(TIn item) => ValueTask.FromResult(default(TOut)!);
                public Task FlushAsync(Store store) => store.RotateLeaseSingleRowAsync();
            }

            public sealed class Store
            {
                [SingleRowStoreCommand]
                public Task RotateLeaseSingleRowAsync() => Task.CompletedTask;
            }

            public sealed class HotWorker
            {
                private readonly GroupCommitLane<int, int> lane = new();

                [HotExecutionPath]
                public Task BadRetryAsync(Store store) => store.RotateLeaseSingleRowAsync();

                [HotExecutionPath]
                public ValueTask<int> GoodRetryAsync() => this.lane.EnqueueAsync(1);

                public Task ColdOperatorPathAsync(Store store) => store.RotateLeaseSingleRowAsync();
            }
            """;

        var result = await AnalyzerHarness.RunAsync(source, scope, markers: true);

        await Assert.That(result.CompilerErrors).IsEmpty();
        await Assert.That(result.Ids).IsEquivalentTo([BfiCatalog.Bfi028]);
    }

    [Test]
    public async Task RejectsRawNpgsqlCommandExecutionInsideHotExecutionPathType()
    {
        var scope = AnalyzerHarness.Scope(BfiCatalog.Bfi028, """
            "owners": ["Fixture.GroupCommitLane`2"]
            """);
        const string source = """
            using System.Threading.Tasks;
            using Bifrost.Conventions;
            namespace Npgsql
            {
                public sealed class NpgsqlCommand
                {
                    public Task<int> ExecuteNonQueryAsync() => Task.FromResult(1);
                }
            }

            namespace Fixture
            {
                public sealed class GroupCommitLane<TIn, TOut>
                {
                    public Task ExecuteBatchAsync(Npgsql.NpgsqlCommand cmd) => cmd.ExecuteNonQueryAsync();
                }

                [HotExecutionPath]
                public sealed class BadHotIngress
                {
                    public Task WriteMemoAsync(Npgsql.NpgsqlCommand cmd) => cmd.ExecuteNonQueryAsync();
                }
            }
            """;

        var result = await AnalyzerHarness.RunAsync(source, scope, markers: true);

        await Assert.That(result.CompilerErrors).IsEmpty();
        await Assert.That(result.Ids).IsEquivalentTo([BfiCatalog.Bfi028]);
    }

    [Test]
    public async Task ArrayParametersOnlyCoverTheCommandTheyBindBeforeExecution()
    {
        var scope = AnalyzerHarness.Scope(BfiCatalog.Bfi028, """
            "owners": ["Fixture.GroupCommitLane`2"]
            """);
        const string source = """
            using Bifrost.Conventions;
            namespace Npgsql
            {
                public enum NpgsqlDbType { Array }

                public sealed class Parameters
                {
                    public void Add(NpgsqlDbType type) { }
                }

                public sealed class NpgsqlCommand
                {
                    public Parameters Parameters => new();
                    public int ExecuteNonQuery() => 1;
                }
            }

            namespace Fixture
            {
                [HotExecutionPath]
                public sealed class Ingress
                {
                    public void Write(Npgsql.NpgsqlCommand batch, Npgsql.NpgsqlCommand single)
                    {
                        batch.Parameters.Add(Npgsql.NpgsqlDbType.Array);
                        batch.ExecuteNonQuery();
                        single.ExecuteNonQuery();
                        single.Parameters.Add(Npgsql.NpgsqlDbType.Array);
                    }
                }
            }
            """;

        var result = await AnalyzerHarness.RunAsync(source, scope, markers: true);
        await Assert.That(result.CompilerErrors).IsEmpty();
        await Assert.That(result.Ids).IsEquivalentTo([BfiCatalog.Bfi028]);
    }

    [Test]
    public async Task RejectsSingleRowStoreCommandInsideHotExecutionPathLocalFunction()
    {
        var scope = AnalyzerHarness.Scope(BfiCatalog.Bfi028, """
            "owners": ["Fixture.GroupCommitLane`2"]
            """);
        const string source = """
            using System.Threading.Tasks;
            using Bifrost.Conventions;
            namespace Fixture;

            public sealed class GroupCommitLane<TIn, TOut>
            {
            }

            public sealed class Store
            {
                [SingleRowStoreCommand]
                public Task RotateLeaseSingleRowAsync() => Task.CompletedTask;
            }

            public sealed class OuterCaller
            {
                public async Task UnmarkedOuterAsync(Store store)
                {
                    await BadLocalAsync();
                    await ColdLocalAsync();

                    [HotExecutionPath]
                    Task BadLocalAsync() => store.RotateLeaseSingleRowAsync();

                    Task ColdLocalAsync() => store.RotateLeaseSingleRowAsync();
                }
            }
            """;

        var result = await AnalyzerHarness.RunAsync(source, scope, markers: true);

        await Assert.That(result.CompilerErrors).IsEmpty();
        await Assert.That(result.Ids).IsEquivalentTo([BfiCatalog.Bfi028]);
    }

    [Test]
    public async Task RejectsUnscopedEnterFenceAsyncInsideBatchExecutor()
    {
        var scope = AnalyzerHarness.Scope(BfiCatalog.Bfi028, """
            "owners": ["Fixture.GroupCommitLane`2"]
            """);
        const string source = """
            using System;
            using System.Threading;
            using System.Threading.Tasks;
            namespace Fixture;

            public sealed class GroupCommitLane<TIn, TOut>
            {
            }

            public sealed class BatchKernel
            {
                private ValueTask<int> EnterFenceAsync(CancellationToken ct) => ValueTask.FromResult(0);
                private ValueTask<int> EnterFenceAsync(CancellationToken ct, ReadOnlySpan<string> tenants, ReadOnlySpan<string> scopes) => ValueTask.FromResult(0);

                public async ValueTask BadBatchAsync(ReadOnlyMemory<string> inputs, CancellationToken ct)
                {
                    _ = await this.EnterFenceAsync(ct);
                }

                public async ValueTask GoodBatchAsync(ReadOnlyMemory<string> inputs, CancellationToken ct)
                {
                    _ = await this.EnterFenceAsync(ct, ReadOnlySpan<string>.Empty, ReadOnlySpan<string>.Empty);
                }
            }
            """;

        var result = await AnalyzerHarness.RunAsync(source, scope, markers: true);

        await Assert.That(result.CompilerErrors).IsEmpty();
        await Assert.That(result.Ids).IsEquivalentTo([BfiCatalog.Bfi028]);
    }

    [Test]
    public async Task RejectsTransitiveSingleRowStoreCommandAndDirectSingleElementBatchCall()
    {
        var scope = AnalyzerHarness.Scope(BfiCatalog.Bfi028, """
            "owners": ["Fixture.GroupCommitLane`2"]
            """);
        const string source = """
            using System.Threading.Tasks;
            using Bifrost.Conventions;
            namespace Fixture;

            public sealed class GroupCommitLane<TIn, TOut>
            {
            }

            public sealed class Store
            {
                [SingleRowStoreCommand]
                public Task WriteSingleRowAsync() => Task.CompletedTask;

                public Task WriteBatchAsync(int[] items) => Task.CompletedTask;
            }

            public sealed class Coordinator
            {
                [HotExecutionPath]
                public async Task StartAsync(Store store)
                {
                    await IntermediateHelperAsync(store);
                    await store.WriteBatchAsync([1]);
                }

                private static Task IntermediateHelperAsync(Store store) => store.WriteSingleRowAsync();
            }
            """;

        var result = await AnalyzerHarness.RunAsync(source, scope, markers: true);

        await Assert.That(result.CompilerErrors).IsEmpty();
        await Assert.That(result.Ids).IsEquivalentTo([BfiCatalog.Bfi028, BfiCatalog.Bfi028]);
    }
}
