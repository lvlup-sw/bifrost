// =============================================================================
// <copyright file="HttpStepExecutorLifetimeTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.IO.Pipelines;
using Bifrost.Postgres;
using Npgsql;

namespace Bifrost.Server.Tests;

public sealed class HttpStepExecutorLifetimeTests
{
    [Test]
    public async Task RuntimeResourcesAreReleasedExactlyOnceEvenAfterAnEarlierFailure()
    {
        await using var database = BifrostNpgsqlDataSourceDefaults.CreatePooled("Host=localhost;Database=unused");
        using var client = new HttpClient();
        using var executor = CreateExecutor(client, database);
        executor.AttachRuntimeResources(new Probe(fail: true), out var first);
        executor.AttachRuntimeResources(new Probe(), out var second);

        var failure = Assert.Throws<AggregateException>(() => executor.Dispose());
        executor.Dispose();

        await Assert.That(failure?.InnerExceptions.Count).IsEqualTo(1);
        await Assert.That(first.Disposals).IsEqualTo(1);
        await Assert.That(second.Disposals).IsEqualTo(1);
        await Assert.That(executor.IsDisposed).IsTrue();
    }

    [Test]
    public async Task ConcurrentAttachmentEitherSucceedsOrReleasesTheRejectedResource()
    {
        await using var database = BifrostNpgsqlDataSourceDefaults.CreatePooled("Host=localhost;Database=unused");
        using var client = new HttpClient();
        for (int attempt = 0; attempt < 32; attempt++)
        {
            using var executor = CreateExecutor(client, database);
            var counts = new Counts();
            Parallel.Invoke(executor.Dispose, () => TryAttach(executor, counts));
            await Assert.That(counts.Disposals).IsEqualTo(1);
        }

        static void TryAttach(HttpStepExecutor executor, Counts counts)
        {
            try
            {
                executor.AttachRuntimeResources<Probe>(new Probe(counts), out _);
            }
            catch (ObjectDisposedException) when (executor.IsDisposed)
            {
            }
        }
    }

    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task DuplexContentReleasesABackpressuredWriterWhetherOrNotTheUploadStarts(bool startUpload)
    {
        var pipe = new Pipe(new PipeOptions(pauseWriterThreshold: 64, resumeWriterThreshold: 32, useSynchronizationContext: false));
        using var content = new HttpStepExecutor.DuplexPipeHttpContent(pipe.Reader);
        using var target = new MemoryStream();
        var blocked = pipe.Writer.WriteAsync(new byte[128]).AsTask();
        await Assert.That(blocked.IsCompleted).IsFalse();
        var upload = startUpload ? content.CopyToAsync(target) : Task.CompletedTask;
        content.Dispose();

        var flushed = await blocked.WaitAsync(TimeSpan.FromSeconds(10));
        await pipe.Writer.CompleteAsync();
        await upload.WaitAsync(TimeSpan.FromSeconds(10));
        await Assert.That(flushed.IsCompleted).IsEqualTo(!startUpload);
        await Assert.That(content.IsReaderCompleted).IsTrue();
        await Assert.That(target.Length).IsEqualTo(startUpload ? 128L : 0L);
    }

    private static HttpStepExecutor CreateExecutor(HttpClient client, NpgsqlDataSource database)
    {
        var codec = new ServerLeaseTokenCodec(new byte[32]);
        return new HttpStepExecutor(client, new ServerHandlerEndpointRegistry(new Uri("https://worker.invalid")),
            new ServerStepStore(database, codec), codec);
    }

    private sealed class Counts
    {
        internal int Disposals;
    }

    private sealed class Probe(Counts? counts = null, bool fail = false) : IDisposable
    {
        private readonly Counts counter = counts ?? new();

        internal int Disposals => Volatile.Read(ref this.counter.Disposals);

        public void Dispose()
        {
            Interlocked.Increment(ref this.counter.Disposals);
            if (fail)
            {
                throw new InvalidOperationException("Injected disposal failure.");
            }
        }
    }
}
