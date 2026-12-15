// =============================================================================
// <copyright file="WorkflowOperationVocabularyTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using Bifrost.Tests.Shared;

using Microsoft.CodeAnalysis;

namespace Bifrost.Architecture.Tests;

/// <summary>Checks actual product symbols and the negative controls for the workflow vocabulary.</summary>
public sealed class WorkflowOperationVocabularyTests
{
    [Test]
    public async Task CurrentOperationsAndRegistrationsUseTheSharedVocabulary()
    {
        var products = RepoTree.Files("src", "PublicAPI.Unshipped.txt")
            .Select(file => new FileInfo(file).Directory!.Parent!.Parent!.Name).ToHashSet(StringComparer.Ordinal);
        foreach (var product in products)
        {
            foreach (var target in new[] { "net10.0", "net11.0" })
            {
                RepoTree.RequireFile($"src/{product}/PublicAPI/{target}/PublicAPI.Shipped.txt");
                RepoTree.RequireFile($"src/{product}/PublicAPI/{target}/PublicAPI.Unshipped.txt");
            }
        }

        products.Add("Bifrost.Contracts");
        var assemblies = WorkflowVocabularyTests.Compilation.SourceModule.ReferencedAssemblySymbols
            .Where(assembly => products.Contains(assembly.Name)).ToArray();
        await Assert.That(products.Except(assemblies.Select(assembly => assembly.Name))).IsEmpty();
        var members = assemblies.SelectMany(assembly => WorkflowVocabularyChecker.Surface(assembly.GlobalNamespace)).ToArray();
        var identities = members.OfType<IMethodSymbol>().Select(method => (WorkflowVocabularyChecker.Receiver(method), method.Name)).ToHashSet();
        var checker = WorkflowVocabularyTests.Checker;
        await Assert.That(checker.Operations.Except(identities)).IsEmpty();
        await Assert.That(identities.Contains(("Bifrost.Services.Workflow", "Dispatch"))).IsTrue();
        await Assert.That(identities.Contains(("Bifrost.Services.Routes.WorkflowRoute", "From"))).IsTrue();
        await Assert.That(identities.Contains(("Microsoft.Extensions.DependencyInjection.IServiceCollection", "AddBifrost"))).IsTrue();
        await Assert.That(members.Where(checker.Violates).Select(member => member.ToDisplayString())).IsEmpty();
    }

    [Test]
    public async Task OperationNamesAreSpecificToTheirReceiver()
    {
        const string source = """
            using System.Collections.Generic;
            using System.Threading;
            using System.Threading.Tasks;
            using Bifrost.Durable.Workflow;
            using Bifrost.Execution;
            using Microsoft.Extensions.DependencyInjection;
            public static class Extensions
            {
                public static IAsyncEnumerable<WorkflowUpdate> WatchAsync<T>(this WorkflowRun<T> run, CancellationToken cancellationToken) => null!;
                public static Task WatchAsync<T>(this WorkflowRun<T> run, CancellationToken cancellationToken, int count) => null!;
                public static IAsyncEnumerable<WorkflowUpdate> ReadHistoryAsync<T>(this WorkflowRun<T> run, CancellationToken token) => null!;
                public static IAsyncEnumerable<WorkflowUpdate> SubscribeAsync<T>(this WorkflowRun<T> run) => null!;
                public static ValueTask<WorkflowSnapshot<T>> GetSnapshotAsync<T>(this WorkflowRun<T> run, CancellationToken cancellationToken) => default;
                public static ValueTask<WorkflowSnapshot<int>> GetSnapshotAsync<T>(this WorkflowRun<T> run, int n, CancellationToken cancellationToken) => default;
                public static Task Signal<T>(this WorkflowRun<T> run) => null!;
                public static ValueTask SignalAsync<T>(this WorkflowRun<T> run, CancellationToken cancellationToken) => default;
                public static ValueTask DisposeAsync<T>(this WorkflowRun<T> run) => default;
                public static Task RunAsync(this LocalWorkflowRunner runner) => null!;
                public static Task CommitAsync<T>(this StagedWorkflowStart<T>.Accepted stage) => null!;
                public static Bifrost.Services.WorkflowPlan<int> RegisterFlow(this IServiceCollection services) => [];
                public static IServiceCollection RegisterBilling(this IServiceCollection services) => services;
                public static IServiceCollection AddBilling(this IServiceCollection services) => services;
                public static void UseBilling(this IServiceCollection services) { }
                public static Task AddBillingAsync(this IServiceCollection services) => null!;
                public static void RegisterSignal(this WorkflowDeployment deployment) { }
                public static void Register(this string other) { }
            }
            """;
        await WorkflowVocabularyTests.AssertViolationsAsync(source, ["WatchAsync", "ReadHistoryAsync", "SubscribeAsync",
            "GetSnapshotAsync", "Signal", "SignalAsync", "DisposeAsync", "RunAsync", "CommitAsync", "RegisterFlow", "RegisterBilling", "UseBilling",
            "AddBillingAsync", "RegisterSignal"]);
    }

    [Test]
    public async Task CompiledStreamSymbolsKeepTheBclContract()
    {
        const string source = """
            using System;
            using System.Collections.Generic;
            using System.Threading;
            using System.Threading.Tasks;
            namespace Bifrost.Execution;
            public abstract class LocalWorkflowRunner : IAsyncEnumerable<WorkflowUpdate>, IAsyncDisposable
            {
                public abstract IAsyncEnumerator<WorkflowUpdate> GetAsyncEnumerator(CancellationToken cancellationToken);
                public abstract ValueTask DisposeAsync();
                public abstract Task DisposeAsync(int count);
                public abstract ValueTask RunAsync(CancellationToken cancellationToken, int count);
                protected abstract Task SubscribeAsync();
                public Task RunAsyncProperty => Task.CompletedTask;
                public readonly Task Run = Task.CompletedTask;
            }
            """;
        await WorkflowVocabularyTests.AssertViolationsAsync(source, ["DisposeAsync", "RunAsync", "SubscribeAsync", "RunAsyncProperty", "Run"]);
    }
}
