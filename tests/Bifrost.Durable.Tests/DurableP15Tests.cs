using System.Reflection;
using System.Runtime.CompilerServices;

using Bifrost.Durable.Allocation;
using Bifrost.Durable.Workflow;
using Bifrost.Execution;
using Bifrost.Execution.Continuation;
using Bifrost.Postgres;
using Microsoft.Extensions.Logging.Abstractions;
using Npgsql;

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
        var dispositionType = batchType.GetNestedType("SubmitDisposition", BindingFlags.NonPublic)
            ?? throw new MissingMemberException(batchType.FullName, "SubmitDisposition");
        var outcomeType = batchType.GetNestedType("FlushOutcome", BindingFlags.NonPublic)
            ?? throw new MissingMemberException(batchType.FullName, "FlushOutcome");

        await Assert.That(dispositionType.GetCustomAttributesData().Any(a => a.AttributeType == typeof(UnionAttribute))).IsTrue();
        await Assert.That(outcomeType.GetCustomAttributesData().Any(a => a.AttributeType.FullName == "System.Runtime.CompilerServices.IsClosedTypeAttribute")).IsTrue();
        await Assert.That(dispositionType.IsPublic).IsFalse();
        await Assert.That(outcomeType.IsPublic).IsFalse();
    }
#endif

    [Test]
    public async Task DurableCompletionBatch_JoinsAndSplitsOnFailureAcrossSingleAndMultiEntryBatches()
    {
        await using var dataSource = BifrostNpgsqlDataSourceDefaults.CreatePooled("Host=localhost;Database=bifrost_p15_unit");
        var documents = new VisitAndResultStore(dataSource, "bifrost_p15_docs");
        var tx = new WorkflowTransactions(dataSource, documents, new EmptyServiceProvider(), NullLogger<WorkflowTransactions>.Instance);

        using var batch = new DurableCompletionBatch(new DurableCompletionBatchOptions { MaxBatchSize = 4 });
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
        await Assert.That(batchError!.Message).Contains(nameof(IDurableTransactionOutbox));
        await Assert.That(batchError.Message).Contains(nameof(DurableWorkflowRegistration.AddBifrostDurableWorkflow));
        var missingInbox = Assert.Throws<InvalidOperationException>(() => _ = tx.InboxTransaction);
        await Assert.That(missingInbox!.Message).Contains(nameof(IDurableInboxTransaction));

        using var singleBatch = new DurableCompletionBatch(new DurableCompletionBatchOptions { MaxBatchSize = 1 });
        await Assert.ThrowsAsync<InvalidOperationException>(() => singleBatch.SubmitAsync(
            tx,
            new DispatchAddress("t1", "s1", 1, Guid.NewGuid()),
            (_, _) => Task.FromResult(new OutcomeResult(OutcomeStatus.Applied)),
            CancellationToken.None));
    }

    private sealed class EmptyServiceProvider : IServiceProvider
    {
        public object? GetService(Type serviceType) => null;
    }
}
