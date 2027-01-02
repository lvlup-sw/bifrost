// =============================================================================
// <copyright file="ZeroArrowPrimitivesTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

#nullable enable

using System.Buffers;
using System.IO.Pipelines;
using System.Runtime.CompilerServices;
using System.Text;
using System.Text.Json;
using System.Threading.Channels;
using Bifrost.Buffers;
using Bifrost.Collections;
using Bifrost.Concurrency;
using Bifrost.Numerics;
using Bifrost.Postgres;
using Bifrost.Tests.Shared;
using Npgsql;
using NpgsqlTypes;

namespace Bifrost.Architecture.Tests;

/// <summary>
/// Deterministic unit and regression tests for Layer 1 shared zero-allocation primitives
/// across <c>Bifrost.Buffers</c>, <c>Bifrost.Collections</c>, <c>Bifrost.Concurrency</c>,
/// <c>Bifrost.Numerics</c>, and <c>Bifrost.Postgres</c>.
/// </summary>
public sealed class ZeroArrowPrimitivesTests
{
    [Test]
    public async Task PooledArrayLease_SlicesExactLengthAndClearsReferencesOnDispose()
    {
        string[] backing;
        using (var lease = PooledArrayLease<string>.Rent(3))
        {
            await Assert.That(lease.Length).IsEqualTo(3);
            await Assert.That(lease.Span.Length).IsEqualTo(3);
            lease[0] = "alpha";
            lease[1] = "beta";
            lease[2] = "gamma";
            backing = lease.RawArray;
        }

        await Assert.That(backing[0]).IsNull();
        await Assert.That(backing[1]).IsNull();
        await Assert.That(backing[2]).IsNull();
    }

    [Test]
    public async Task CopiesOfAnExpiredRentalCannotReadOrReturnItsReplacement()
    {
        PooledArrayLease<string> copy;
        using (var original = PooledArrayLease<string>.Rent(3))
        {
            original[0] = "before";
            copy = original;
        }

        using var replacement = PooledArrayLease<string>.Rent(3);
        replacement[0] = "after";
        copy.Dispose();
        await Assert.That(copy.Length).IsEqualTo(0);
        await Assert.That(copy.Span.IsEmpty).IsTrue();
        await Assert.That(copy.Memory.IsEmpty).IsTrue();
        await Assert.That(copy.RawArray.Length).IsEqualTo(0);
        await Assert.That(copy.Segment.Count).IsEqualTo(0);
        await Assert.That(replacement[0]).IsEqualTo("after");
    }

    [Test]
    public async Task ExpiredJsonScopesCannotResetAnActiveWriter()
    {
        PooledJsonWriterScope stale;
        using (var first = PooledJsonWriterScope.RentBounded(64))
        {
            first.Writer.WriteNumberValue(12);
            first.Writer.Flush();
            stale = first;
        }

        using var next = PooledJsonWriterScope.RentBounded(64);
        next.Writer.WriteStartArray();
        stale.Dispose();
        next.Writer.WriteBooleanValue(true);
        next.Writer.WriteEndArray();
        next.Writer.Flush();
        await Assert.That(Encoding.UTF8.GetString(next.WrittenSpan)).IsEqualTo("[true]");
        await Assert.That(() => stale.Writer).Throws<InvalidOperationException>();
        await Assert.That(() => stale.WrittenMemory).Throws<InvalidOperationException>();
    }

    [Test]
    public async Task ACopyOfAGrowingScratchBufferCannotReleaseItsOldArrayTwice()
    {
        var pool = new CountingBytePool();
        var value = GrowWithStaleCopy(pool);
        await Assert.That(value).IsEqualTo((byte)0x2A);
        await Assert.That(pool.Rents).IsEqualTo(2);
        await Assert.That(pool.Outstanding).IsEqualTo(0);
    }

    private static byte GrowWithStaleCopy(CountingBytePool pool) =>
        ValueByteBuffer.WithBuffer(stackalloc byte[4], 8, static (ref ValueByteBuffer owner, int count) =>
        {
            owner.AllocateSpan(count).Fill(0x2A);
            var copy = owner;
            owner.EnsureCapacity(32);
            copy.Dispose();
            return owner.WrittenSpan[0];
        }, pool);

    [Test]
    public async Task ValueByteBuffer_StaysOnStackScratchAndSpillsToPoolCleanly()
    {
        var (initialCap, grownCap, b0, b7) = ExerciseValueByteBuffer();
        await Assert.That(initialCap).IsEqualTo(16);
        await Assert.That(grownCap >= 128).IsTrue();
        await Assert.That(b0).IsEqualTo((byte)0x2A);
        await Assert.That(b7).IsEqualTo((byte)0x2A);
    }

    private static (int InitialCap, int GrownCap, byte First, byte Eighth) ExerciseValueByteBuffer()
    {
        Span<byte> scratch = stackalloc byte[16];
        return ValueByteBuffer.WithBuffer(scratch, (byte)0x2A, static (ref ValueByteBuffer buf, byte value) =>
        {
            buf.AllocateSpan(8).Fill(value);
            int initialCap = buf.Capacity;
            buf.EnsureCapacity(128);
            return (initialCap, buf.Capacity, buf.WrittenSpan[0], buf.WrittenSpan[7]);
        });
    }

    [Test]
    public async Task ValueByteBuffer_ReturnsEveryRentalEvenIfTheWriterFails()
    {
        var pool = new CountingBytePool();
        await Assert.That(() => FillBuffer(pool, fail: true)).Throws<InvalidDataException>();
        await Assert.That(pool.Rents).IsEqualTo(2);
        await Assert.That(pool.Outstanding).IsEqualTo(0);

        await Assert.That(FillBuffer(pool, fail: false)).IsEqualTo((byte)0x2A);
        await Assert.That(pool.Rents).IsEqualTo(4);
        await Assert.That(pool.Outstanding).IsEqualTo(0);
    }

    private static byte FillBuffer(ArrayPool<byte> pool, bool fail)
    {
        Span<byte> scratch = stackalloc byte[4];
        return ValueByteBuffer.WithBuffer(scratch, fail, static (ref ValueByteBuffer buffer, bool shouldFail) =>
        {
            buffer.AllocateSpan(4).Fill(0x2A);
            buffer.EnsureCapacity(8);
            buffer.EnsureCapacity(32);
            return shouldFail ? throw new InvalidDataException() : buffer.WrittenSpan[3];
        }, pool);
    }

    private sealed class CountingBytePool : ArrayPool<byte>
    {
        private readonly HashSet<byte[]> active = [];

        internal int Rents { get; private set; }

        internal int Outstanding => this.active.Count;

        public override byte[] Rent(int minimumLength)
        {
            this.Rents++;
            var bytes = new byte[minimumLength];
            this.active.Add(bytes);
            return bytes;
        }

        public override void Return(byte[] array, bool clearArray = false)
        {
            if (!this.active.Remove(array))
            {
                throw new InvalidOperationException("A rental may be returned only once.");
            }
        }
    }

    [Test]
    public async Task BoundedStreamReader_EnforcesMaxBytesCeilingAndStripsUtf8Bom()
    {
        byte[] payload = [0xEF, 0xBB, 0xBF, (byte)'o', (byte)'k'];
        using var okStream = new MemoryStream(payload);
        byte[] read = await BoundedStreamReader.ReadToByteArrayAsync(okStream, maxBytes: 16, stripUtf8Bom: true);
        await Assert.That(Encoding.UTF8.GetString(read)).IsEqualTo("ok");

        using var bigStream = new MemoryStream(new byte[64]);
        await Assert.That(async () => await BoundedStreamReader.ReadToByteArrayAsync(bigStream, maxBytes: 32))
            .Throws<InvalidDataException>();
    }

    [Test]
    public async Task BoundedNdjsonFrameReader_ReadsTrimmedFramesAndRejectsOversizedLine()
    {
        byte[] raw = Encoding.UTF8.GetBytes("\uFEFF{\"a\":1}\r\n\n   \n{\"b\":2}");
        using var stream = new MemoryStream(raw);
        using var reader = new BoundedNdjsonFrameReader(stream, maxFrameBytes: 32, initialCapacity: 8);

        var first = await reader.ReadNextFrameAsync() ?? throw new InvalidOperationException("Expected first frame.");
        await Assert.That(Encoding.UTF8.GetString(first.Span)).IsEqualTo("{\"a\":1}");

        var second = await reader.ReadNextFrameAsync() ?? throw new InvalidOperationException("Expected second frame.");
        await Assert.That(Encoding.UTF8.GetString(second.Span)).IsEqualTo("{\"b\":2}");

        var third = await reader.ReadNextFrameAsync();
        await Assert.That(third).IsNull();

        using var oversizedStream = new MemoryStream(Encoding.UTF8.GetBytes("{\"too\":\"long-line\"}\n"));
        using var strictReader = new BoundedNdjsonFrameReader(oversizedStream, maxFrameBytes: 8, initialCapacity: 4);
        await Assert.That(async () => await strictReader.ReadNextFrameAsync())
            .Throws<InvalidDataException>();
    }

    [Test]
    public async Task NdjsonPipeReader_FramesMultiSegmentSequenceAndEnforcesLineLimit()
    {
        var pipe = new Pipe();
        await pipe.Writer.WriteAsync(Encoding.UTF8.GetBytes("\uFEFF{\"x\":"));
        await pipe.Writer.WriteAsync(Encoding.UTF8.GetBytes("10}\r\n{\"y\":20}"));
        await pipe.Writer.CompleteAsync();

        await using var reader = new NdjsonPipeReader(pipe.Reader, maxLineBytes: 64);
        var line1 = await reader.ReadNextLineAsync() ?? throw new InvalidOperationException("Expected first line.");
        await Assert.That(Encoding.UTF8.GetString(line1.Span)).IsEqualTo("{\"x\":10}");

        var line2 = await reader.ReadNextLineAsync() ?? throw new InvalidOperationException("Expected second line.");
        await Assert.That(Encoding.UTF8.GetString(line2.Span)).IsEqualTo("{\"y\":20}");

        await Assert.That(await reader.ReadNextLineAsync()).IsNull();
    }

    [Test]
    public async Task BoundedStreamReader_AllowsExactLimitWithNonPowerOfTwoRental()
    {
        using var stream = new MemoryStream(new byte[17]);
        using var writer = await BoundedStreamReader.ReadToPooledWriterAsync(stream, maxBytes: 17, initialCapacity: 3);
        await Assert.That(writer.WrittenCount).IsEqualTo(17);
        await Assert.That(writer.Capacity).IsEqualTo(17);
        await Assert.That(() => writer.Advance(-1)).Throws<ArgumentOutOfRangeException>();
        await Assert.That(() => writer.GetMemory(1)).Throws<InvalidDataException>();
        await Assert.That(() => writer.GetMemory(int.MaxValue)).Throws<InvalidDataException>();
        await Assert.That(writer.WrittenCount).IsEqualTo(17);
    }

    [Test]
    public async Task BoundedNdjsonFrameReader_SkipsBlankLinesWithoutReadingPastAnAvailableFrame()
    {
        var pipe = new Pipe();
        await pipe.Writer.WriteAsync("\n \r\n{}\n"u8.ToArray());
        await using var stream = pipe.Reader.AsStream();
        using var reader = new BoundedNdjsonFrameReader(stream);
        using var limit = new CancellationTokenSource(TimeSpan.FromSeconds(5));
        var frame = await reader.ReadNextFrameAsync(limit.Token);
        await Assert.That(Encoding.UTF8.GetString(frame!.Value.Span)).IsEqualTo("{}");
        await pipe.Writer.CompleteAsync();
        await reader.VerifyNoTrailingDataAsync("Unexpected trailing data.");
        await Assert.That(reader.EndOfStream).IsTrue();
    }

    [Test]
    public async Task BoundedNdjsonFrameReader_HandlesFragmentedBomAndRejectsExtraBytes()
    {
        using var stream = new ByteAtATimeStream("\uFEFF{}\r\nx"u8.ToArray());
        using var reader = new BoundedNdjsonFrameReader(stream, maxFrameBytes: 3, requireTrailingNewline: true);
        var frame = await reader.ReadNextFrameAsync();
        await Assert.That(Encoding.UTF8.GetString(frame!.Value.Span)).IsEqualTo("{}");
        await Assert.That(async () => await reader.VerifyNoTrailingDataAsync("Trailing data.")).Throws<InvalidDataException>();
    }

    [Test]
    [Arguments(true)]
    [Arguments(false)]
    public async Task BoundedNdjsonFrameReader_ExposesCompleteFramesBeforeTheCumulativeLimit(bool fragmented)
    {
        var payload = "a\nb\nc\n"u8.ToArray();
        using var stream = fragmented ? new ByteAtATimeStream(payload) : new MemoryStream(payload);
        using var reader = new BoundedNdjsonFrameReader(stream, maxFrameBytes: 1, maxTotalBytes: 4);
        var first = await reader.ReadNextFrameAsync();
        await Assert.That(Encoding.UTF8.GetString(first!.Value.Span)).IsEqualTo("a");
        var second = await reader.ReadNextFrameAsync();
        await Assert.That(Encoding.UTF8.GetString(second!.Value.Span)).IsEqualTo("b");
        await Assert.That(stream.Position).IsEqualTo(4L);
        await Assert.That(reader.TotalBytesRead).IsEqualTo(4L);
        await Assert.That(async () => await reader.ReadNextFrameAsync()).Throws<InvalidDataException>();
        await Assert.That(stream.Position).IsEqualTo(5L);
    }

    [Test]
    public async Task BoundedNdjsonFrameReader_RejectsMissingTerminalNewline()
    {
        using var tail = new MemoryStream("a"u8.ToArray());
        using var strict = new BoundedNdjsonFrameReader(tail, maxFrameBytes: 1, requireTrailingNewline: true);
        await Assert.That(async () => await strict.ReadNextFrameAsync()).Throws<InvalidDataException>();
    }

    [Test]
    public async Task BoundedNdjsonFrameReader_DrainConsumesBufferedDataAndHonorsTheStreamBudget()
    {
        using var stream = new MemoryStream("a\nb\n"u8.ToArray());
        using var reader = new BoundedNdjsonFrameReader(stream, maxTotalBytes: 4);
        await Assert.That(await reader.ReadNextFrameAsync()).IsNotNull();
        await Assert.That(reader.HasBufferedBytes).IsTrue();
        await reader.DrainAsync(CancellationToken.None);
        await Assert.That(reader.HasBufferedBytes).IsFalse();
        await Assert.That(reader.TotalBytesRead).IsEqualTo(4L);
        await Assert.That(await reader.ReadNextFrameAsync()).IsNull();

        using var overflow = new ByteAtATimeStream("a\nb\nx"u8.ToArray());
        using var limited = new BoundedNdjsonFrameReader(overflow, maxTotalBytes: 4);
        await Assert.That(await limited.ReadNextFrameAsync()).IsNotNull();
        await Assert.That(async () => await limited.DrainAsync(CancellationToken.None)).Throws<InvalidDataException>();
    }

    [Test]
    public async Task BoundedNdjsonFrameReader_CancellationStopsBufferedFramesAndUncooperativeDrain()
    {
        using var stream = new MemoryStream("a\nb\n"u8.ToArray());
        using var reader = new BoundedNdjsonFrameReader(stream);
        await Assert.That(await reader.ReadNextFrameAsync()).IsNotNull();
        var canceled = new CancellationToken(canceled: true);
        await Assert.That(async () => await reader.ReadNextFrameAsync(canceled)).Throws<OperationCanceledException>();

        using var stop = new CancellationTokenSource();
        using var producer = new CancelAfterOneReadStream(stop);
        using var drain = new BoundedNdjsonFrameReader(producer);
        await Assert.That(async () => await drain.DrainAsync(stop.Token)).Throws<OperationCanceledException>();
        await Assert.That(producer.Reads).IsEqualTo(1);
    }

    private sealed class CancelAfterOneReadStream(CancellationTokenSource stop) : MemoryStream
    {
        public int Reads { get; private set; }

        public override ValueTask<int> ReadAsync(Memory<byte> buffer, CancellationToken cancellationToken = default)
        {
            this.Reads++;
            stop.Cancel();
            return ValueTask.FromResult(this.Reads == 1 ? 1 : 0);
        }
    }

    [Test]
    public async Task NdjsonPipeReader_PreservesRecordsAfterBlankLinesInACompletedPipe()
    {
        var pipe = new Pipe();
        await pipe.Writer.WriteAsync("\r\n \t\n{}\nabc"u8.ToArray());
        await pipe.Writer.CompleteAsync();
        await using var reader = new NdjsonPipeReader(pipe.Reader, maxLineBytes: 2);
        var line = await reader.ReadNextLineAsync();
        await Assert.That(Encoding.UTF8.GetString(line!.Value.Span)).IsEqualTo("{}");
        await Assert.That(async () => await reader.ReadNextLineAsync()).Throws<InvalidDataException>();
    }

    [Test]
    public async Task FragmentedLinesAdvanceThePipeWithoutRescanningThePrefix()
    {
        const int Limit = 1025;
        string payload = new string('x', Limit);
        byte[] data = Encoding.UTF8.GetBytes(payload + "\n" + payload);
        using var stream = new ByteAtATimeStream(data);
        var pipe = new MeteredPipeReader(PipeReader.Create(stream));
        await using var reader = new NdjsonPipeReader(pipe, Limit);
        for (int i = 0; i < 2; i++)
        {
            var record = await reader.ReadNextLineAsync() ?? throw new InvalidOperationException("Expected a record.");
            await Assert.That(Encoding.UTF8.GetString(record.Span)).IsEqualTo(payload);
        }

        await Assert.That(await reader.ReadNextLineAsync()).IsNull();
        await Assert.That(pipe.Offered).IsEqualTo((long)data.Length);
    }

    [Test]
    public async Task FragmentedLinesChargeEveryChunkAgainstTheSameLimit()
    {
        using var stream = new ByteAtATimeStream("\uFEFF{}\r\nabcde\n"u8.ToArray());
        await using var reader = new NdjsonPipeReader(stream, maxLineBytes: 6);
        var record = await reader.ReadNextLineAsync() ?? throw new InvalidOperationException("Expected a record.");
        await Assert.That(Encoding.UTF8.GetString(record.Span)).IsEqualTo("{}");
        using var tooLong = new ByteAtATimeStream("abcdefg"u8.ToArray());
        await using var strict = new NdjsonPipeReader(tooLong, maxLineBytes: 6);
        await Assert.That(() => strict.ReadNextLineAsync().AsTask()).Throws<InvalidDataException>();
    }

    private sealed class MeteredPipeReader(PipeReader inner) : PipeReader
    {
        internal long Offered { get; private set; }

        public override void AdvanceTo(SequencePosition consumed) => inner.AdvanceTo(consumed);

        public override void AdvanceTo(SequencePosition consumed, SequencePosition examined) => inner.AdvanceTo(consumed, examined);

        public override void CancelPendingRead() => inner.CancelPendingRead();

        public override void Complete(Exception? exception = null) => inner.Complete(exception);

        public override ValueTask CompleteAsync(Exception? exception = null) => inner.CompleteAsync(exception);

        public override bool TryRead(out ReadResult result) => inner.TryRead(out result);

        public override async ValueTask<ReadResult> ReadAsync(CancellationToken cancellationToken = default)
        {
            var result = await inner.ReadAsync(cancellationToken);
            this.Offered += result.Buffer.Length;
            return result;
        }
    }

    private sealed class ByteAtATimeStream(byte[] bytes) : MemoryStream(bytes)
    {
        public override ValueTask<int> ReadAsync(Memory<byte> buffer, CancellationToken cancellationToken = default) =>
            base.ReadAsync(buffer[..Math.Min(1, buffer.Length)], cancellationToken);
    }

    [Test]
    public async Task PooledJsonWriterScope_IsReentrancySafeAndSupportsStreamingTargets()
    {
        using var outer = PooledJsonWriterScope.RentRelaxed();
        outer.Writer.WriteStartObject();
        outer.Writer.WriteNumber("outer", 1);

        using (var inner = PooledJsonWriterScope.RentRelaxed())
        {
            inner.Writer.WriteStartObject();
            inner.Writer.WriteNumber("inner", 2);
            inner.Writer.WriteEndObject();
            inner.Writer.Flush();
            await Assert.That(Encoding.UTF8.GetString(inner.WrittenSpan)).IsEqualTo("{\"inner\":2}");
        }

        outer.Writer.WriteEndObject();
        outer.Writer.Flush();
        await Assert.That(Encoding.UTF8.GetString(outer.WrittenSpan)).IsEqualTo("{\"outer\":1}");

        using var targetWriter = new PooledByteBufferWriter();
        using (var streamed = PooledJsonWriterScope.RentForTarget(targetWriter))
        {
            streamed.Writer.WriteStartArray();
            streamed.Writer.WriteStringValue("direct");
            streamed.Writer.WriteEndArray();
            streamed.Writer.Flush();
        }

        await Assert.That(Encoding.UTF8.GetString(targetWriter.WrittenSpan)).IsEqualTo("[\"direct\"]");
    }

    [Test]
    public async Task BoundedJsonChargesCommittedBytesAndRejectsTheNextByte()
    {
        using var exact = PooledJsonWriterScope.RentBounded(8);
        exact.Writer.WriteStringValue("\u0001");
        exact.Writer.Flush();
        await Assert.That(Encoding.UTF8.GetString(exact.WrittenSpan)).IsEqualTo("\"\\u0001\"");
        await Assert.That(Overflow).Throws<InvalidDataException>();
        await Assert.That(exact.WrittenCount).IsEqualTo(8);

        using var literal = PooledJsonWriterScope.RentBounded(8);
        literal.Writer.WriteStringValue("<");
        literal.Writer.Flush();
        await Assert.That(Encoding.UTF8.GetString(literal.WrittenSpan)).IsEqualTo("\"\\u003C\"");
        await Assert.That(literal.WrittenCount).IsEqualTo(8);

        using var small = PooledJsonWriterScope.RentBounded(1);
        small.Writer.WriteNumberValue(1);
        small.Writer.Flush();
        await Assert.That(small.WrittenSpan[0]).IsEqualTo((byte)'1');

        static void Overflow()
        {
            using var overflow = PooledJsonWriterScope.RentBounded(7);
            overflow.Writer.WriteStringValue("\u0001");
            overflow.Writer.Flush();
        }
    }

    [Test]
    public async Task MeasurementDoesNotOverwriteTheParentOrReuseItsDepthLimit()
    {
        using var outer = PooledJsonWriterScope.RentBounded(32);
        outer.Writer.WriteStartArray();
        outer.Writer.WriteNumberValue(1);
        outer.Writer.Flush();
        using (var measurement = PooledJsonWriterScope.RentForMeasurement())
        {
            measurement.Writer.WriteStringValue(new string('a', 8192));
            measurement.Writer.Flush();
            await Assert.That(measurement.Writer.BytesCommitted).IsEqualTo(8194L);
            await Assert.That(measurement.WrittenCount).IsEqualTo(0);
            await Assert.That(measurement.Writer.Options.MaxDepth).IsEqualTo(64);
        }

        outer.Writer.WriteEndArray();
        outer.Writer.Flush();
        await Assert.That(Encoding.UTF8.GetString(outer.WrittenSpan)).IsEqualTo("[1]");
    }

    [Test]
    public async Task DetachedJson_AndUtf8Sha256_ProduceExactDigestsAndElements()
    {
        JsonElement element = DetachedJson.ParseElement("{\"k\":\"v\"}"u8);
        await Assert.That(element.GetProperty("k").GetString()).IsEqualTo("v");
        await Assert.That(DetachedJson.TryParseElement("{bad", out _)).IsFalse();

        string expectedHex = Convert.ToHexStringLower(System.Security.Cryptography.SHA256.HashData("bifrost-🚀"u8));
        await Assert.That(Utf8Sha256.HexLower("bifrost-🚀")).IsEqualTo(expectedHex);
    }

    [Test]
    [Arguments(true)]
    [Arguments(false)]
    public async Task DetachedJsonRejectsMalformedUtf16UnderEitherDuplicatePolicy(bool allowDuplicates)
    {
        var options = new JsonDocumentOptions { AllowDuplicateProperties = allowDuplicates };

        await Assert.That(DetachedJson.TryParseElement("\"\uD800\"", out _, options)).IsFalse();
        await Assert.That(() => DetachedJson.ParseElement("\"\uD800\"", options)).Throws<ArgumentException>();
        await Assert.That(DetachedJson.TryParseElement("\"\uD83D\uDE80\"", out var paired, options)).IsTrue();
        await Assert.That(paired.GetString()).IsEqualTo("\uD83D\uDE80");
    }

    /// <summary>The runtime commits only the touched pages of the large array, so the test stays cheap.</summary>
    [Test]
    public async Task ARotatedStartInALargeSpanDoesNotOverflow()
    {
        const int limitWords = 1 << 25;
        const int spanWords = (1 << 24) + 1;
        const int target = spanWords * 64 - 1;
        var words = new ulong[limitWords];
        words[spanWords - 1] = 1UL << 63;

        await Assert.That(FirstRotated(words.AsSpan(0, spanWords), target)).IsEqualTo(target);
        await Assert.That(FirstRotated(words.AsSpan(0, spanWords), -1)).IsEqualTo(target);
        await Assert.That(() => FirstRotated(words, 0)).Throws<ArgumentOutOfRangeException>();

        static int FirstRotated(ReadOnlySpan<ulong> words, int start)
        {
            var bits = BitMask64.SetBitsRotated(words, start).GetEnumerator();
            return bits.MoveNext() ? bits.Current : -1;
        }
    }

    [Test]
    public async Task BitMask64_IteratesSingleAndMultiWordRotatedSetBitsInExactOrder()
    {
        var single = new List<int>();
        foreach (int bit in BitMask64.SetBitsRotated((1UL << 1) | (1UL << 5) | (1UL << 60), startBit: 4))
        {
            single.Add(bit);
        }

        StrictSequenceAssert.Equal([5, 60, 1], single);

        ulong[] words = [(1UL << 2) | (1UL << 63), 1UL << 4];
        var rotated = new List<int>();
        foreach (int idx in BitMask64.SetBitsRotated(words, startBitIndex: 63))
        {
            rotated.Add(idx);
        }

        StrictSequenceAssert.Equal([63, 68, 2], rotated);
    }

    [Test]
    public async Task WrappedFrontierGrowthPreservesBothEndsAndTheVisitBudget()
    {
        using var walk = BoundedGraphWalk<int>.Create(initialCapacity: 8, maxVisited: 13);
        walk.EnqueueAll([0, 1, 2, 3, 4, 5, 6, 7]);
        var result = new List<int>();
        for (int i = 0; i < 4; i++)
        {
            if (walk.TryDequeueBfs(out int node))
            {
                result.Add(node);
            }
        }

        walk.EnqueueAll([8, 9, 10, 11, 12], depth: 1);
        await Assert.That(walk.TryPopDfs(out var newest, out int depth)).IsTrue();
        await Assert.That(newest).IsEqualTo(12);
        await Assert.That(depth).IsEqualTo(1);
        while (walk.TryDequeueBfs(out int node))
        {
            result.Add(node);
        }

        StrictSequenceAssert.Equal([0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11], result);
        await Assert.That(walk.TryEnqueue(0)).IsFalse();
        await Assert.That(walk.VisitLimitExceeded).IsFalse();
        await Assert.That(walk.TryEnqueue(13)).IsFalse();
        await Assert.That(walk.VisitLimitExceeded).IsTrue();
    }

    [Test]
    public async Task ADisposedWalkOutsideTheCacheReleasesItsNodes()
    {
        var (walk, node) = DisposeUncachedWalk();
        GC.Collect();
        await Assert.That(node.IsAlive).IsFalse();
        await Assert.That(() => walk.VisitedCount).Throws<ObjectDisposedException>();
    }

    /// <summary>The private comparer keeps the walk out of the idle slot. No frame of the caller holds the node.</summary>
    [MethodImpl(MethodImplOptions.NoInlining)]
    private static (BoundedGraphWalk<object> Walk, WeakReference Node) DisposeUncachedWalk()
    {
        var node = new object();
        using var walk = BoundedGraphWalk<object>.Create(EqualityComparer<object>.Create(ReferenceEquals, static item => item.GetHashCode()));
        walk.TryEnqueue(node);
        return (walk, new WeakReference(node));
    }

    [Test]
    public async Task ReentrantWalksAndStaleHandlesCannotShareAFrontier()
    {
        BoundedGraphWalk<string> stale;
        using (var first = BoundedGraphWalk<string>.Create(StringComparer.Ordinal, maxVisited: 1))
        {
            first.TryEnqueue("one");
            first.TryEnqueue("two");
            stale = first;
        }

        using var current = BoundedGraphWalk<string>.Create(StringComparer.Ordinal, maxDepth: 0);
        using var nested = BoundedGraphWalk<string>.Create(StringComparer.OrdinalIgnoreCase);
        current.TryEnqueue("a");
        current.TryEnqueue("A");
        nested.TryEnqueue("a");
        nested.TryEnqueue("A");
        stale.Dispose();
        await Assert.That(current.VisitLimitExceeded).IsFalse();
        await Assert.That(current.PendingCount).IsEqualTo(2);
        await Assert.That(nested.PendingCount).IsEqualTo(1);
        await Assert.That(() => stale.MarkVisited("three")).Throws<ObjectDisposedException>();
        var visited = new List<string>();
        foreach (var node in current.Visited)
        {
            visited.Add(node);
        }

        await Assert.That(visited).IsEquivalentTo(["a", "A"]);
    }

    [Test]
    public async Task BoundedGraphWalk_AndDirectedCycleDetector_DeduplicateAtEnqueueAndExtractCycles()
    {
        using var walk = BoundedGraphWalk<string>.Create(StringComparer.Ordinal, maxVisited: 4, maxDepth: 2);
        await Assert.That(walk.TryEnqueue("A", depth: 0)).IsTrue();
        await Assert.That(walk.TryEnqueue("A", depth: 0)).IsFalse();
        await Assert.That(walk.EnqueueAll(["B", "C", "B"], depth: 1)).IsEqualTo(2);
        await Assert.That(walk.TryEnqueue("TOO_DEEP", depth: 3)).IsFalse();
        await Assert.That(walk.DepthLimitExceeded).IsTrue();

        var edges = new Dictionary<string, string[]>(StringComparer.Ordinal)
        {
            ["n1"] = ["n2"],
            ["n2"] = ["n3"],
            ["n3"] = ["n2"],
        };
        bool cyclic = DirectedCycleDetector.TryFindCycle(
            ["n1", "n2", "n3"],
            node => edges.TryGetValue(node, out var next) ? next : [],
            out var witness,
            StringComparer.Ordinal);
        await Assert.That(cyclic).IsTrue();
        StrictSequenceAssert.Equal(["n2", "n3", "n2"], witness);

        var diamond = new Dictionary<string, string[]>(StringComparer.Ordinal)
        {
            ["root"] = ["left", "right"],
            ["left"] = ["leaf"],
            ["right"] = ["leaf"],
            ["leaf"] = [],
        };
        var closure = DirectedCycleDetector.ComputeTransitiveClosure(
            ["root", "left", "right", "leaf"],
            n => diamond[n],
            StringComparer.Ordinal);
        await Assert.That(closure["root"].Count).IsEqualTo(3);
    }

    [Test]
    public async Task CycleIndexConsumesBorrowedEdgesOnceAndKeepsTheFirstDeclaration()
    {
        string[] names = ["A", "a", "B", "C", "d"];
        string[] shared = new string[9];
        int calls = 0;

        ReadOnlySpan<string> Outgoing(string name)
        {
            calls++;
            Array.Fill(shared, name switch
            {
                "A" => "b",
                "B" => "C",
                "C" => "a",
                _ => "missing",
            });
            return shared;
        }

        bool found = DirectedCycleDetector.TryFindCycle(names, Outgoing, out var witness, StringComparer.OrdinalIgnoreCase);
        await Assert.That(found).IsTrue();
        await Assert.That(calls).IsEqualTo(4);
        StrictSequenceAssert.Equal(["A", "B", "C", "A"], witness);
    }

    [Test]
    public async Task TheFirstCycleFollowsDeclarationOrderThroughAnAcyclicRoot()
    {
        string[] nodes = ["root", "b", "c"];
        string[] b = ["b"];
        string[] c = ["c"];

        bool found = DirectedCycleDetector.TryFindCycle(nodes, node => node == "b" ? b : c, out var path);

        await Assert.That(found).IsTrue();
        StrictSequenceAssert.Equal(["c", "c"], path);
    }

    // A enters the cycle, D hangs off it, and C has two different ways back to itself.
    [Test]
    public async Task CycleWitnessesIncludeOnlyNodesThatCanReturnToThemselves()
    {
        string[] nodes = ["A", "B", "C", "D", "E"];
        var edges = new Dictionary<string, string[]>
        {
            ["A"] = ["B"],
            ["B"] = ["C", "D"],
            ["C"] = ["E", "B"],
            ["D"] = [],
            ["E"] = ["C"],
        };

        var cycles = DirectedCycleDetector.FindCyclesByNode(nodes, n => edges[n], CancellationToken.None);
        await Assert.That(cycles).HasCount().EqualTo(3);
        StrictSequenceAssert.Equal(["B", "C", "B"], cycles["B"]);
        StrictSequenceAssert.Equal(["C", "E", "C"], cycles["C"]);
        StrictSequenceAssert.Equal(["E", "C", "E"], cycles["E"]);
    }

    [Test]
    public async Task CycleSearchIndexesEachVertexOfADeepDiamondOnlyOnce()
    {
        int[] nodes = Enumerable.Range(0, 100).ToArray();
        int[] scratch = new int[2];
        int calls = 0;

        ReadOnlySpan<int> Outgoing(int n)
        {
            calls++;
            scratch[0] = (n & ~1) + 2;
            scratch[1] = scratch[0] + 1;
            return scratch;
        }

        var cycles = DirectedCycleDetector.FindCyclesByNode(nodes, Outgoing, CancellationToken.None);
        await Assert.That(cycles).IsEmpty();
        await Assert.That(calls).IsEqualTo(nodes.Length);
        await Assert.That(() => DirectedCycleDetector.FindCyclesByNode(nodes, Outgoing, new CancellationToken(true)))
            .Throws<OperationCanceledException>();
    }

    [Test]
    public async Task DeepCycleSearchDoesNotRecurseAndReturnsOnlyTheBackEdgePath()
    {
        const int length = 50_000;
        int[] nodes = Enumerable.Range(0, length).ToArray();
        int[] scratch = new int[1];
        int terminal = length;

        ReadOnlySpan<int> Outgoing(int node)
        {
            scratch[0] = node == length - 1 ? terminal : node + 1;
            return scratch;
        }

        await Assert.That(DirectedCycleDetector.HasCycle(nodes, Outgoing)).IsFalse();
        terminal = length - 2;
        await Assert.That(DirectedCycleDetector.TryFindCycle(nodes, Outgoing, out var cycle)).IsTrue();
        StrictSequenceAssert.Equal([length - 2, length - 1, length - 2], cycle);
    }

    [Test]
    public async Task NestedCycleCallbacksCannotReuseAnActiveIndexAndFaultsReturnTheScratchState()
    {
        int[] nodes = [1, 2, 3];
        int[] edge = [1];

        ReadOnlySpan<int> Nested(int node)
        {
            if (!DirectedCycleDetector.HasCycle(nodes, _ => edge))
            {
                throw new InvalidOperationException("The nested self-loop was lost.");
            }

            return node == 1 ? [] : edge;
        }

        await Assert.That(() => DirectedCycleDetector.HasCycle(nodes, _ => throw new FormatException())).Throws<FormatException>();
        await Assert.That(DirectedCycleDetector.HasCycle(nodes, Nested)).IsFalse();
        await Assert.That(DirectedCycleDetector.TryFindCycle(nodes, _ => edge, out var cycle)).IsTrue();
        StrictSequenceAssert.Equal([1, 1], cycle);
    }

    [Test]
    public async Task CutoffKeepsOneSignalAcrossGraceArmingAndParentCancellation()
    {
        using var parent = new CancellationTokenSource();
        using var cutoff = new DeadlineScope.Cutoff(parent.Token);
        var observed = cutoff.Token;
        cutoff.Arm(TimeSpan.FromHours(1));
        await Assert.That(observed.IsCancellationRequested).IsFalse();
        await parent.CancelAsync();
        await Assert.That(observed.IsCancellationRequested).IsTrue();
        await Assert.That(observed).IsEqualTo(cutoff.Token);
    }

    [Test]
    public async Task CutoffShortensAGracePeriodThatNoTimerCanHold()
    {
        using var cutoff = new DeadlineScope.Cutoff();

        cutoff.Arm(DeadlineScope.MaxTimerDuration + TimeSpan.FromDays(1));
        cutoff.Arm(TimeSpan.MaxValue);

        await Assert.That(cutoff.Token.IsCancellationRequested).IsFalse();
        cutoff.Arm(TimeSpan.Zero);
        await Bifrost.Tests.Shared.DeterministicLatch.PollUntilAsync(
            _ => Task.FromResult(cutoff.Token.IsCancellationRequested), TimeSpan.FromSeconds(10));
        await Assert.That(cutoff.Token.IsCancellationRequested).IsTrue();
    }

    [Test]
    public async Task BoundedWaitTimesOutButKeepsTheOperationTokenAliveUntilLateFailure()
    {
        var clock = new ManualClock();
        var operation = new UncooperativeOperation();
        var running = DeadlineScope.RunBoundedAsync(
            operation, TimeSpan.FromMinutes(1), CancellationToken.None, static (state, token) => state.Start(token), clock);
        clock.FireAll();
        await Assert.That(() => running.AsTask()).Throws<TimeoutException>();
        await Assert.That(operation.Token.IsCancellationRequested).IsTrue();
        var handle = operation.Token.WaitHandle.SafeWaitHandle;
        await Assert.That(handle.IsClosed).IsFalse();
        operation.Completion.SetException(new InvalidOperationException("late failure"));
        await Bifrost.Tests.Shared.DeterministicLatch.PollUntilAsync(
            _ => Task.FromResult(handle.IsClosed), TimeSpan.FromSeconds(10));
        await Assert.That(handle.IsClosed).IsTrue();
    }

    [Test]
    public async Task BoundedWaitPreservesCallerCancellationAndSupportsSynchronousCompletion()
    {
        using var caller = new CancellationTokenSource();
        var operation = new UncooperativeOperation();
        var running = DeadlineScope.RunBoundedAsync(
            operation, TimeSpan.FromDays(1), caller.Token, static (state, token) => state.Start(token));
        await caller.CancelAsync();
        var canceled = await Assert.ThrowsAsync<OperationCanceledException>(() => running.AsTask());
        await Assert.That(canceled?.CancellationToken).IsEqualTo(caller.Token);
        operation.Completion.SetResult(7);

        int completed = await DeadlineScope.RunBoundedAsync(
            9, TimeSpan.FromDays(1), CancellationToken.None, static (state, _) => ValueTask.FromResult(state));
        await Assert.That(completed).IsEqualTo(9);
    }

    [Test]
    public async Task BoundedWaitRejectsExpiredAndCanceledCallsBeforeDispatch()
    {
        var operation = new UncooperativeOperation();
        await Assert.That(() => DeadlineScope.RunBoundedAsync(
            operation, TimeSpan.Zero, CancellationToken.None, static (state, token) => state.Start(token)).AsTask())
            .Throws<TimeoutException>();
        var canceled = new CancellationToken(canceled: true);
        var error = await Assert.ThrowsAsync<OperationCanceledException>(() => DeadlineScope.RunBoundedAsync(
            operation, TimeSpan.FromMinutes(1), canceled, static (state, token) => state.Start(token)).AsTask());
        await Assert.That(error?.CancellationToken).IsEqualTo(canceled);
        await Assert.That(operation.Token.CanBeCanceled).IsFalse();
    }

    private sealed class UncooperativeOperation
    {
        internal CancellationToken Token { get; private set; }
        internal TaskCompletionSource<int> Completion { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        internal ValueTask<int> Start(CancellationToken token)
        {
            this.Token = token;
            return new ValueTask<int>(this.Completion.Task);
        }
    }

    [Test]
    public async Task AnExpiredCopyCannotCancelOrResetTheNextDeadline()
    {
        var clock = new ManualClock();
        DeadlineScope stale;
        using (var original = DeadlineScope.Start(default, TimeSpan.FromMinutes(1), clock, reuseSource: true))
        {
            stale = original;
        }

        using var caller = new CancellationTokenSource();
        using var next = DeadlineScope.Start(caller.Token, TimeSpan.FromMinutes(2), TimeProvider.System, reuseSource: true);
        var token = next.Token;
        stale.Dispose();
        clock.FireAll();
        bool unaffected = !token.IsCancellationRequested;
        caller.Cancel();
        await Assert.That(unaffected).IsTrue();
        await Assert.That(token.IsCancellationRequested).IsTrue();
        await Assert.That(() => stale.Token).Throws<ObjectDisposedException>();
    }

    [Test]
    [Arguments(true)]
    [Arguments(false)]
    public async Task AFailingClockAlwaysDetachesTheCaller(bool failOnCreate)
    {
        using var caller = new CancellationTokenSource();
        var clock = new FailingClock(failOnCreate);
        await Assert.That(() => UseDeadline(caller.Token, clock)).Throws<InvalidOperationException>();
        caller.Cancel();
        await Assert.That(caller.IsCancellationRequested).IsTrue();
    }

    private static void UseDeadline(CancellationToken token, TimeProvider provider)
    {
        using var deadline = DeadlineScope.Start(token, TimeSpan.FromSeconds(1), provider);
    }

    private sealed class FailingClock(bool failOnCreate) : TimeProvider
    {
        public override ITimer CreateTimer(TimerCallback callback, object? state, TimeSpan dueTime, TimeSpan period) =>
            failOnCreate ? throw new InvalidOperationException("timer creation") : new FailingTimer();

        private sealed class FailingTimer : ITimer
        {
            public bool Change(TimeSpan dueTime, TimeSpan period) => false;

            public void Dispose() => throw new InvalidOperationException("timer disposal");

            public ValueTask DisposeAsync() => ValueTask.FromException(new InvalidOperationException("timer disposal"));
        }
    }

    [Test]
    public async Task ALinkedStopIsCancellationRegardlessOfWhichParentFires()
    {
        using var caller = new CancellationTokenSource();
        using var stopping = new CancellationTokenSource();
        using var linked = DeadlineScope.Link(caller.Token, stopping.Token);
        await stopping.CancelAsync();
        await Assert.That(linked.Token.IsCancellationRequested).IsTrue();
        await Assert.That(linked.IsDeadlineExpired).IsFalse();
        var canceled = new OperationCanceledException(linked.Token);
        await Assert.That(ReferenceEquals(linked.Translate(canceled), canceled)).IsTrue();
        using var alreadyStopped = DeadlineScope.Link(caller.Token, stopping.Token);
        await Assert.That(alreadyStopped.IsDeadlineExpired).IsFalse();
        await caller.CancelAsync();
        await Assert.That(ReferenceEquals(linked.Translate(canceled, "ignored"), canceled)).IsTrue();
    }

    [Test]
    public async Task AProviderTimeoutCanPrecedeTheOuterDeadlineButCannotOverrideCallerCancellation()
    {
        using var caller = new CancellationTokenSource();
        using var deadline = DeadlineScope.Start(caller.Token, TimeSpan.FromHours(1));
        var timeout = new TimeoutException("Provider response timed out.");
        var failure = new TaskCanceledException("Request stopped.", timeout, new CancellationToken(canceled: true));
        await Assert.That(deadline.IsDeadlineExpired).IsFalse();
        await Assert.That(deadline.IsTimeout(failure)).IsTrue();
        await Assert.That(deadline.IsTimeout(new OperationCanceledException())).IsFalse();
        await Assert.That(deadline.Translate(failure) is TimeoutException).IsTrue();
        await Assert.That(ReferenceEquals(DeadlineScope.ProviderTimeout(failure, caller.Token), timeout)).IsTrue();
        await caller.CancelAsync();
        await Assert.That(deadline.IsTimeout(failure)).IsFalse();
        await Assert.That(ReferenceEquals(deadline.Translate(failure, "ignored"), failure)).IsTrue();
        await Assert.That(DeadlineScope.ProviderTimeout(failure, caller.Token)).IsNull();
    }

    [Test]
    public async Task DeadlineScope_DiscriminatesClockExpiryFromCallerCancellationAndClampsLongTimeouts()
    {
        var clock = new ManualClock();
        using var callerCts = new CancellationTokenSource();

        using (var expiredScope = DeadlineScope.Start(callerCts.Token, TimeSpan.FromSeconds(10), clock))
        {
            await Assert.That(expiredScope.Token.IsCancellationRequested).IsFalse();
            clock.FireAll();
            await Assert.That(expiredScope.Token.IsCancellationRequested).IsTrue();
            await Assert.That(expiredScope.IsDeadlineExpired).IsTrue();

            var translated = expiredScope.Translate(new OperationCanceledException(expiredScope.Token), "tool timed out");
            await Assert.That(translated is TimeoutException).IsTrue();
        }

        using (var callerCanceledScope = DeadlineScope.Start(callerCts.Token, TimeSpan.FromDays(365), clock))
        {
            callerCts.Cancel();
            await Assert.That(callerCanceledScope.Token.IsCancellationRequested).IsTrue();
            await Assert.That(callerCanceledScope.IsDeadlineExpired).IsFalse();

            var oce = new OperationCanceledException(callerCts.Token);
            await Assert.That(ReferenceEquals(callerCanceledScope.Translate(oce, "ignored"), oce)).IsTrue();
        }
    }

    [Test]
    public async Task AStaleCopyCannotUnlockTheNextOwner()
    {
        using var mutex = new AsyncMutex();
        using var first = await mutex.AcquireAsync();
        var copy = first;
        var next = mutex.AcquireAsync().AsTask();
        first.Dispose();
        using var second = await next.WaitAsync(TimeSpan.FromSeconds(5));
        copy.Dispose();
        bool granted = mutex.TryAcquire(out var extra);
        extra.Dispose();
        await Assert.That(granted).IsFalse();
        second.Dispose();
        await Assert.That(mutex.IsAvailable).IsTrue();
    }

    [Test]
    public async Task ClosingAMutexLetsTheLastOwnerReleaseAndSettlesAllWaiters()
    {
        using var mutex = new AsyncMutex();
        using var first = mutex.AcquireSynchronously();
        var next = mutex.AcquireAsync().AsTask();
        var last = mutex.AcquireAsync().AsTask();
        mutex.Dispose();
        first.Dispose();
        var bound = TimeSpan.FromSeconds(5);
        await Assert.That(() => next.WaitAsync(bound)).Throws<ObjectDisposedException>();
        await Assert.That(() => last.WaitAsync(bound)).Throws<ObjectDisposedException>();
        await Assert.That(() => mutex.AcquireAsync().AsTask()).Throws<ObjectDisposedException>();
        await Assert.That(mutex.IsAvailable).IsFalse();
    }

    [Test]
    public async Task AFailedTimerReturnDoesNotKeepTheAcquiredGate()
    {
        using var mutex = new AsyncMutex();
        await Assert.That(() => mutex.AcquireAsync(TimeSpan.FromMinutes(1), timeProvider: new FailingClock(false)).AsTask())
            .Throws<InvalidOperationException>();
        await Assert.That(mutex.IsAvailable).IsTrue();
    }

    [Test]
    public async Task CopiedKeyLeasesAndCancellationCannotEvictALiveKey()
    {
        using var keys = new KeyedAsyncMutex<string>(StringComparer.OrdinalIgnoreCase);
        using var first = await keys.AcquireAsync("a");
        var copy = first;
        var next = keys.AcquireAsync("A").AsTask();
        first.Dispose();
        using var second = await next.WaitAsync(TimeSpan.FromSeconds(5));
        copy.Dispose();
        using var caller = new CancellationTokenSource();
        var pending = keys.AcquireAsync("a", caller.Token).AsTask();
        await Assert.That(pending.IsCompleted).IsFalse();
        await caller.CancelAsync();
        await Assert.ThrowsAsync<OperationCanceledException>(() => pending.WaitAsync(TimeSpan.FromSeconds(5)));
        await Assert.That(keys.ActiveKeyCount).IsEqualTo(1);
        second.Dispose();
        await Assert.That(keys.ActiveKeyCount).IsEqualTo(0);
        using var late = await keys.AcquireAsync("b");
        keys.Dispose();
        late.Dispose();
        await Assert.That(() => keys.AcquireAsync("c").AsTask()).Throws<ObjectDisposedException>();
    }

    [Test]
    public async Task BoundedAdmissionCountsWaitersAndReclaimsTheirBudgetOnCancel()
    {
        using var gate = new AsyncPermitGate(1);
        using var owner = await gate.TryAcquireAsync(2, CancellationToken.None);
        using var cancellation = new CancellationTokenSource();
        var pending = gate.TryAcquireAsync(2, cancellation.Token).AsTask();
        await Assert.That(pending.IsCompleted).IsFalse();
        using var excess = await gate.TryAcquireAsync(2, CancellationToken.None);
        await Assert.That(excess.Granted).IsFalse();
        await cancellation.CancelAsync();
        await Assert.That(() => pending.WaitAsync(TimeSpan.FromSeconds(5))).Throws<OperationCanceledException>();

        var next = gate.TryAcquireAsync(2, CancellationToken.None).AsTask();
        await Assert.That(next.IsCompleted).IsFalse();
        owner.Dispose();
        using var holder = await next.WaitAsync(TimeSpan.FromSeconds(5));
        await Assert.That(holder.Granted).IsTrue();
        owner.Dispose();
        await Assert.That(owner.Granted).IsFalse();
        using var rejected = await gate.TryAcquireAsync(1, CancellationToken.None);
        await Assert.That(rejected.Granted).IsFalse();
    }

    [Test]
    public async Task TwoPermitsStayIndependentDuringShutdown()
    {
        using var gate = new AsyncPermitGate(2);
        using var a = await gate.AcquireAsync();
        using var b = await gate.AcquireAsync();
        var waiting = gate.AcquireAsync().AsTask();
        await Assert.That(waiting.IsCompleted).IsFalse();
        a.Dispose();
        using var c = await waiting.WaitAsync(TimeSpan.FromSeconds(5));
        a.Dispose();
        await Assert.That(gate.IsAvailable).IsFalse();
        gate.Dispose();
        b.Dispose();
        c.Dispose();
        await Assert.That(() => gate.AcquireAsync().AsTask()).Throws<ObjectDisposedException>();
    }

    [Test]
    public async Task ObserversCancelIndependentlyAndDelayedConsumersKeepTheirPublication()
    {
        using var signal = new AsyncMonotonicWakeSignal();
        using var caller = new CancellationTokenSource();
        var oldest = signal.WaitForNextAsync(0);
        var canceled = signal.WaitForNextAsync(0, caller.Token);
        var newest = signal.WaitForNextAsync(0);
        await caller.CancelAsync();
        var failure = await Assert.ThrowsAsync<OperationCanceledException>(() => canceled.AsTask());
        await Assert.That(failure?.CancellationToken).IsEqualTo(caller.Token);
        await Assert.That(oldest.IsCompleted).IsFalse();
        await Assert.That(newest.IsCompleted).IsFalse();
        long first = signal.Notify();
        await Assert.That(await newest).IsEqualTo(first);
        var late = signal.WaitForNextAsync(first);
        long second = signal.Notify();
        await Assert.That(await late).IsEqualTo(second);
        await Assert.That(await oldest).IsEqualTo(first);
        await Assert.That(await signal.WaitForNextAsync(first)).IsEqualTo(second);
    }

    [Test]
    public async Task ClosingAWaiterListSettlesEveryoneAndIgnoresLateNotifications()
    {
        using var signal = new AsyncMonotonicWakeSignal();
        using var caller = new CancellationTokenSource();
        var a = signal.WaitForNextAsync(0);
        var b = signal.WaitForNextAsync(0, caller.Token);
        signal.Complete();
        await caller.CancelAsync();
        await Assert.That(await a).IsEqualTo(-1L);
        await Assert.That(await b).IsEqualTo(-1L);
        signal.Notify();
        await Assert.That(await signal.WaitForNextAsync(0)).IsEqualTo(-1L);
        await Assert.That(signal.IsCompleted).IsTrue();
    }

    [Test]
    public async Task ExpiringOneObserverDoesNotConsumeAnotherObserversNotification()
    {
        using var signal = new AsyncMonotonicWakeSignal();
        var clock = new ManualClock();
        var waiting = signal.WaitForNextAsync(0);
        var bounded = signal.WaitForNextBoundedAsync(0, TimeSpan.FromSeconds(5), timeProvider: clock);
        clock.FireAll();
        await Assert.That(await bounded).IsFalse();
        await Assert.That(waiting.IsCompleted).IsFalse();
        signal.Notify();
        await Assert.That(await waiting).IsEqualTo(1L);
    }

    [Test]
    public async Task KeyedAsyncMutex_TryAcquireShardsBusyPoolsAndEvictsFailedAttempts()
    {
        using var keyed = new KeyedAsyncMutex<string>(StringComparer.Ordinal);
        using (var busy = await keyed.AcquireAsync("slow"))
        {
            await Assert.That(keyed.TryAcquire("slow", out _)).IsFalse();
            bool separate = keyed.TryAcquire("fast", out var fast);
            using (fast)
            {
                await Assert.That(separate).IsTrue();
                await Assert.That(keyed.ActiveKeyCount).IsEqualTo(2);
            }

            await Assert.That(keyed.ActiveKeyCount).IsEqualTo(1);
        }

        await Assert.That(keyed.ActiveKeyCount).IsEqualTo(0);
        bool returned = keyed.TryAcquire("slow", out var next);
        using (next)
        {
            await Assert.That(returned).IsTrue();
        }

        await Assert.That(keyed.ActiveKeyCount).IsEqualTo(0);
    }

    [Test]
    public async Task KeyedAsyncMutex_AndAsyncMonotonicWakeSignal_EvictIdleKeysAndPreventLostWakes()
    {
        using var keyed = new KeyedAsyncMutex<string>(StringComparer.Ordinal);
        using (var lease = await keyed.AcquireAsync("bucket-7"))
        {
            await Assert.That(keyed.ActiveKeyCount).IsEqualTo(1);
        }

        await Assert.That(keyed.ActiveKeyCount).IsEqualTo(0);

        using var wake = new AsyncMonotonicWakeSignal();
        long observed = wake.Observe();
        wake.Notify();
        long woken = await wake.WaitForNextAsync(observed);
        await Assert.That(woken).IsEqualTo(1L);

        var channel = Channel.CreateUnbounded<int>();
        channel.Writer.TryWrite(10);
        channel.Writer.TryWrite(20);
        var batch = new List<int>();
        bool hasItems = await ChannelCoalesceReader.ReadCoalescedBatchAsync(
            channel.Reader,
            batch,
            maxBatchSize: 8,
            coalesceWindow: TimeSpan.Zero,
            CancellationToken.None);
        await Assert.That(hasItems).IsTrue();
        StrictSequenceAssert.Equal([10, 20], batch);
    }

    [Test]
    public async Task VectorMath_ComputesExactCosineSimilarityAndRejectsDimensionMismatch()
    {
        double identical = VectorMath.CosineSimilarity([1.0f, 2.0f, 3.0f], [2.0f, 4.0f, 6.0f]);
        await Assert.That(Math.Abs(identical - 1.0) < 1e-6).IsTrue();
        await Assert.That(VectorMath.CosineSimilarity([0.0f, 0.0f], [1.0f, 1.0f])).IsEqualTo(0.0);
        await Assert.That(() => VectorMath.CosineSimilarity([1.0f], [1.0f, 2.0f])).Throws<ArgumentException>();
    }

    [Test]
    [Arguments(16, 1e-30f)]
    [Arguments(64, 1e-30f)]
    [Arguments(67, 3e-23f)]
    [Arguments(64, 1e-42f)]
    public async Task VectorMath_KeepsTheAngleOfVectorsWhoseSquaresUnderflowAFloat(int length, float scale)
    {
        float[] tiny = [.. Enumerable.Range(0, length).Select(index => scale * (1 + (index % 3)))];
        float[] normal = [.. Enumerable.Range(0, length).Select(index => 1f + (index % 3))];
        float[] opposite = [.. normal.Select(value => -value)];

        await Assert.That(VectorMath.CosineSimilarity(tiny, tiny)).IsEqualTo(1.0).Within(1e-6);
        await Assert.That(VectorMath.CosineSimilarityOrZero(tiny, normal)).IsEqualTo(1.0).Within(1e-3);
        await Assert.That(VectorMath.CosineSimilarityOrZero(opposite, tiny)).IsEqualTo(-1.0).Within(1e-3);
        await Assert.That(VectorMath.CosineSimilarity(new float[length], tiny)).IsEqualTo(0.0);
    }

    [Test]
    [Arguments(DateTimeKind.Unspecified, NpgsqlDbType.Timestamp)]
    [Arguments(DateTimeKind.Local, NpgsqlDbType.Timestamp)]
    [Arguments(DateTimeKind.Utc, NpgsqlDbType.TimestampTz)]
    public async Task DynamicDateTimePreservesInferredTypeAndExplicitTimestampRemainsUtc(DateTimeKind kind, NpgsqlDbType type)
    {
        var input = new DateTime(2025, 1, 1, 12, 0, 0, kind);
        await using var command = new NpgsqlCommand();
        PgParamBuilder.For(command.Parameters)
            .Dynamic(input)
            .Dynamic("@at", input)
            .TimestampTz(input);

        await Assert.That(command.Parameters[0].NpgsqlDbType).IsEqualTo(type);
        await Assert.That(command.Parameters[0].Value).IsEqualTo(input);
        await Assert.That(command.Parameters[1].NpgsqlDbType).IsEqualTo(type);
        await Assert.That(command.Parameters[1].ParameterName).IsEqualTo("at");
        await Assert.That(command.Parameters[1].Value).IsEqualTo(input);
        await Assert.That(command.Parameters[2].NpgsqlDbType).IsEqualTo(NpgsqlDbType.TimestampTz);
        var utc = (DateTime)(command.Parameters[2].Value ?? throw new InvalidOperationException("Missing instant."));
        await Assert.That(utc.Kind).IsEqualTo(DateTimeKind.Utc);
        var expected = kind == DateTimeKind.Local ? input.ToUniversalTime() : DateTime.SpecifyKind(input, DateTimeKind.Utc);
        await Assert.That(utc).IsEqualTo(expected);
    }

    [Test]
    public async Task PostgresPrimitives_QuoteIdentifiersBindTypedParametersAndConfigureDataSource()
    {
        QuotedPgIdentifier quoted = PgIdentifier.Quote("weird\"table");
        await Assert.That(quoted.Sql).IsEqualTo("\"weird\"\"table\"");
        await Assert.That(() => PgIdentifier.Quote("bad\0name")).Throws<ArgumentException>();

        var builder = BifrostNpgsqlDataSourceDefaults.CreateBuilder("Host=localhost;Database=bifrost_test");
        await Assert.That(builder.ConnectionStringBuilder.MaxAutoPrepare).IsEqualTo(64);
        await Assert.That(builder.ConnectionStringBuilder.AutoPrepareMinUsages).IsEqualTo(2);
        await Assert.That(builder.ConnectionStringBuilder.NoResetOnClose).IsTrue();

        await using var command = new NpgsqlCommand();
        using var col = PooledUnnestColumn<int>.CopyFrom([7, 8, 9]);
        PgParamBuilder.For(command.Parameters)
            .Text("tenant", "acme")
            .Int(42)
            .Int(null)
            .Array(NpgsqlDbType.Integer, col);

        await Assert.That(command.Parameters.Count).IsEqualTo(4);
        await Assert.That(command.Parameters[0].NpgsqlDbType).IsEqualTo(NpgsqlDbType.Text);
        await Assert.That(command.Parameters[0].ParameterName).IsEqualTo("tenant");
        await Assert.That(command.Parameters[2].Value).IsEqualTo(DBNull.Value);
        await Assert.That(command.Parameters[3].NpgsqlDbType).IsEqualTo(PgParamBuilder.ArrayType(NpgsqlDbType.Integer));
        var segment = (ArraySegment<int>)(command.Parameters[3].Value ?? throw new InvalidOperationException("Expected array segment."));
        StrictSequenceAssert.Equal([7, 8, 9], segment.ToArray());

        var pinned = BifrostNpgsqlDataSourceDefaults.CreateBuilder("Host=localhost;Max Auto Prepare=0;No Reset On Close=false");
        await Assert.That(pinned.ConnectionStringBuilder.MaxAutoPrepare).IsEqualTo(0);
        await Assert.That(pinned.ConnectionStringBuilder.NoResetOnClose).IsFalse();
    }

    [Test]
    public async Task PostgresRetry_StopsAfterConfiguredNumberOfAttempts()
    {
        var retry = PostgresTransientRetry.Start(maxAttempts: 3, initialBackoff: TimeSpan.FromTicks(1));
        var deadlock = new PostgresException("deadlock", "ERROR", "ERROR", PostgresErrorCodes.DeadlockDetected);
        await Assert.That(retry.ShouldRetry(deadlock)).IsTrue();
        await retry.DelayNextAsync();
        await Assert.That(retry.Attempt).IsEqualTo(2);
        var conflict = new PostgresException("conflict", "ERROR", "ERROR", PostgresErrorCodes.SerializationFailure);
        await Assert.That(retry.ShouldRetry(conflict)).IsTrue();
        await retry.DelayNextAsync();
        await Assert.That(retry.Attempt).IsEqualTo(3);
        await Assert.That(retry.ShouldRetry(deadlock)).IsFalse();
        await Assert.That(retry.ShouldRetry(conflict)).IsFalse();
    }

    private enum SampleEnum
    {
        Alpha = 0,
        Beta = 1,
        Gamma = 2,
        Delta = 3,
    }

    [Test]
    public async Task EnumMap_SupportsZeroHashIndexedLookupsAndCopyOnWriteMutation()
    {
        var empty = EnumMap<SampleEnum, string>.Empty;
        await Assert.That(empty.Count).IsEqualTo(0);
        await Assert.That(empty.ContainsKey(SampleEnum.Alpha)).IsFalse();
        await Assert.That(empty.TryGetValue(SampleEnum.Alpha, out _)).IsFalse();

        var initial = EnumMap<SampleEnum, string>.Create(
            [
                (SampleEnum.Alpha, "a"),
                (SampleEnum.Gamma, "g"),
            ]);
        await Assert.That(initial.Count).IsEqualTo(2);
        await Assert.That(initial[SampleEnum.Alpha]).IsEqualTo("a");
        await Assert.That(initial[SampleEnum.Gamma]).IsEqualTo("g");
        await Assert.That(initial.ContainsKey(SampleEnum.Beta)).IsFalse();

        var updated = initial.SetItem(SampleEnum.Beta, "b").SetItem(SampleEnum.Alpha, "a2");
        await Assert.That(initial[SampleEnum.Alpha]).IsEqualTo("a");
        await Assert.That(initial.ContainsKey(SampleEnum.Beta)).IsFalse();
        await Assert.That(updated.Count).IsEqualTo(3);
        await Assert.That(updated[SampleEnum.Alpha]).IsEqualTo("a2");
        await Assert.That(updated[SampleEnum.Beta]).IsEqualTo("b");

        var fromDict = EnumMap<SampleEnum, string>.From(new Dictionary<SampleEnum, string> { [SampleEnum.Delta] = "d" });
        await Assert.That(ReferenceEquals(EnumMap<SampleEnum, string>.From(fromDict), fromDict)).IsTrue();
        await Assert.That(fromDict[SampleEnum.Delta]).IsEqualTo("d");

        var removed = updated.Remove(SampleEnum.Beta);
        await Assert.That(removed.Count).IsEqualTo(2);
        await Assert.That(removed.ContainsKey(SampleEnum.Beta)).IsFalse();
        await Assert.That(ReferenceEquals(removed.Remove(SampleEnum.Delta), removed)).IsTrue();

        var values = new List<string>();
        foreach (var value in updated.EnumerateValues())
        {
            values.Add(value);
        }

        StrictSequenceAssert.Equal(["a2", "b", "g"], values);
    }

    [Test]
    public async Task DetachedJson_ParsesUtf8MemoryAndTryParseSpanWithoutIntermediateString()
    {
        ReadOnlyMemory<byte> utf8 = "{\"k\":42}"u8.ToArray();
        var parsed = DetachedJson.ParseElement(utf8);
        await Assert.That(parsed.GetProperty("k").GetInt32()).IsEqualTo(42);
        await Assert.That(DetachedJson.TryParseElement(utf8.Span, out var tried)).IsTrue();
        await Assert.That(tried.GetProperty("k").GetInt32()).IsEqualTo(42);
        await Assert.That(DetachedJson.TryParseElement("{bad"u8, out _)).IsFalse();
    }

    private sealed class ManualClock : TimeProvider
    {
        private readonly List<(TimerCallback Callback, object? State)> callbacks = [];

        public override ITimer CreateTimer(TimerCallback callback, object? state, TimeSpan dueTime, TimeSpan period)
        {
            this.callbacks.Add((callback, state));
            return new NoopTimer();
        }

        public void FireAll()
        {
            for (int i = 0; i < this.callbacks.Count; i++)
            {
                var (cb, state) = this.callbacks[i];
                cb(state);
            }
        }

        private sealed class NoopTimer : ITimer
        {
            public bool Change(TimeSpan dueTime, TimeSpan period) => true;

            public void Dispose()
            {
            }

            public ValueTask DisposeAsync() => ValueTask.CompletedTask;
        }
    }
}
