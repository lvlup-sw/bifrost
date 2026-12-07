using System.Reflection;
using System.Runtime.CompilerServices;

using Bifrost.Durable.Allocation;
using Bifrost.Durable.Workflow;
using Bifrost.Execution;
using Bifrost.Execution.Continuation;
using Marten;
using Microsoft.Extensions.Logging.Abstractions;
using Npgsql;
using Wolverine.RDBMS;
using Wolverine.Runtime;

namespace Bifrost.Durable.Tests;

public sealed class DurableP15Tests
{
    [Test]
    public async Task PublicSurface_NeverExposesCSharp15UnionOrClosedTypes()
    {
        var assembly = typeof(WorkflowTransactions).Assembly;
        foreach (var type in assembly.GetExportedTypes())
        {
            var attrs = type.GetCustomAttributesData();
            bool hasUnionOrClosed = attrs.Any(a =>
                a.AttributeType.FullName == "System.Runtime.CompilerServices.UnionAttribute" ||
                a.AttributeType.FullName == "System.Runtime.CompilerServices.IsClosedTypeAttribute");
            await Assert.That(hasUnionOrClosed).IsFalse();
        }
    }

#if NET11_0_OR_GREATER
    [Test]
    public async Task Net11_DurableCompletionBatch_EmitsInternalUnionAndClosedMetadata()
    {
        var batchType = typeof(DurableCompletionBatch);
        var dispositionType = batchType.GetNestedType("SubmitDisposition", BindingFlags.NonPublic)!;
        var outcomeType = batchType.GetNestedType("FlushOutcome", BindingFlags.NonPublic)!;

        await Assert.That(dispositionType.GetCustomAttributesData().Any(a => a.AttributeType == typeof(UnionAttribute))).IsTrue();
        await Assert.That(outcomeType.GetCustomAttributesData().Any(a => a.AttributeType.FullName == "System.Runtime.CompilerServices.IsClosedTypeAttribute")).IsTrue();
        await Assert.That(dispositionType.IsPublic).IsFalse();
        await Assert.That(outcomeType.IsPublic).IsFalse();
    }
#endif

    [Test]
    public async Task DurableCompletionBatch_JoinsAndSplitsOnFailureAcrossSingleAndMultiEntryBatches()
    {
        await using var dataSource = NpgsqlDataSource.Create("Host=localhost;Database=bifrost_p15_unit");
        var documents = DispatchProxy.Create<IDocumentStore, NoopDocumentStoreProxy>();
        var runtime = DispatchProxy.Create<IWolverineRuntime, NonPostgresRuntimeProxy>();
        var tx = new WorkflowTransactions(dataSource, documents, runtime, NullLogger<WorkflowTransactions>.Instance);

        var batch = new DurableCompletionBatch(new DurableCompletionBatchOptions { MaxBatchSize = 4 });
        var batchError = await Assert.ThrowsAsync<InvalidOperationException>(() => Task.WhenAll(
            batch.SubmitAsync(
                tx,
                new DispatchAddress("t1", "s1", 1, Guid.NewGuid()),
                (_, _) => Task.FromResult(new OutcomeResult(OutcomeStatus.Applied)),
                CancellationToken.None),
            batch.SubmitAsync(
                tx,
                new DispatchAddress("t1", "s1", 1, Guid.NewGuid()),
                (_, _) => Task.FromResult(new OutcomeResult(OutcomeStatus.Applied)),
                CancellationToken.None)));
        await Assert.That(batchError!.Message).Contains("PostgreSQL message store");

        var singleBatch = new DurableCompletionBatch(new DurableCompletionBatchOptions { MaxBatchSize = 1 });
        await Assert.ThrowsAsync<InvalidOperationException>(() => singleBatch.SubmitAsync(
            tx,
            new DispatchAddress("t1", "s1", 1, Guid.NewGuid()),
            (_, _) => Task.FromResult(new OutcomeResult(OutcomeStatus.Applied)),
            CancellationToken.None));
    }

    private class NoopDocumentStoreProxy : DispatchProxy
    {
        protected override object? Invoke(MethodInfo? targetMethod, object?[]? args) => null;
    }

    private class NonPostgresRuntimeProxy : DispatchProxy
    {
        private readonly IServiceProvider services = new EmptyServiceProvider();

        protected override object? Invoke(MethodInfo? targetMethod, object?[]? args)
        {
            if (targetMethod?.Name == "get_Services")
            {
                return this.services;
            }

            return null;
        }

        private sealed class EmptyServiceProvider : IServiceProvider
        {
            public object? GetService(Type serviceType) => null;
        }
    }
}
