// =============================================================================
// <copyright file="BoundedBufferAndArrayPoolRuleTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Globalization;
using System.Text.Json.Nodes;
using System.Text.RegularExpressions;
using Bifrost.Analyzers.Configuration;
using Bifrost.Analyzers.Rules;
using Bifrost.Analyzers.Tests.Fixtures;
using Microsoft.CodeAnalysis;

namespace Bifrost.Analyzers.Tests;

/// <summary>
/// The bounded buffer and array pool rule (U-21) and the wider HTTP body ban that it reports under the id of the raw
/// HTTP boundary rule. Each clause has a fixture that breaks it, with the id, the line and the drop-in of the
/// message, a neighbouring fixture that stays legal, and an owner that is exempt. The fixtures named after a product
/// file are trimmed copies of the code that the plan cites for the clause.
/// </summary>
public sealed class BoundedBufferAndArrayPoolRuleTests
{
    private const string Buffer = BfiCatalog.Bfi021;

    private const string Http = BfiCatalog.Bfi012;

    private const string LeaseDropIn = "use using var lease = PooledArrayLease<T>.Rent(length), or ValueByteBuffer.Acquire(stackalloc byte[256], length)";

    private const string WriterDropIn = "use using var writer = new PooledByteBufferWriter(initialCapacity, maxBytes) instead";

    private const string StreamDropIn = "use using var payload = await BoundedStreamReader.ReadToPooledWriterAsync(stream, maxBytes, cancellationToken) instead";

    private const string PipeDropIn = "use await using var lines = new NdjsonPipeReader(reader, maxLineBytes) with lines.ReadNextLineAsync(cancellationToken)";

    private const string HashDropIn = "use Utf8Sha256.HexLower(text), Utf8Sha256.WriteDigest(text, destination) or Utf8Sha256.DeterministicGuid(text) instead";

    private const string CosineDropIn = "use VectorMath.CosineSimilarity(left, right) or VectorMath.CosineSimilarityOrZero(left, right) instead";

    private const string CacheDropIn = "use BoundedCache.Lru<TKey, TValue>(capacity) or BoundedCache.Lfu<TKey, TValue>(capacity) instead";

    private const string ManagedCacheDropIn = "use BoundedCache.Lru<TKey, TValue>(capacity), BoundedCache.Lfu<TKey, TValue>(capacity), or services.AddBifrostFusionCache() instead";

    private const string HttpDropIn = "use BoundedIngress.ReadAsync<T>, Http2RelayClient, BoundedStreamReader.ReadJsonAsync(content, typeInfo, maxBytes, cancellationToken), or BoundedStreamReader.ReadToPooledWriterAsync(stream, maxBytes, cancellationToken) instead";

    private const string RawPool = """
        using System;
        using System.Buffers;

        namespace Fixture;

        public static class Raw
        {
            public static int Sum(int count)
            {
                byte[] rented = ArrayPool<byte>.Shared.Rent(count);
                try
                {
                    return rented.Length;
                }
                finally
                {
                    ArrayPool<byte>.Shared.Return(rented);
                }
            }
        }
        """;

    private const string KeptPools = """
        using System;
        using System.Buffers;

        namespace Fixture;

        public sealed class Keeper
        {
            private static readonly ArrayPool<int> Pool = ArrayPool<int>.Shared;
            private readonly ArrayPool<byte> own = ArrayPool<byte>.Create();

            public int[] Take(int count) => Pool.Rent(count);

            public void Give(int[] array) => Pool.Return(array, clearArray: true);

            public Func<int, byte[]> Group() => ArrayPool<byte>.Shared.Rent;

            public Func<ArrayPool<long>> Factory() => ArrayPool<long>.Create;

            public byte[] Custom(CountingPool pool) => pool.Rent(this.own is null ? 1 : 8);
        }

        public sealed class CountingPool : ArrayPool<byte>
        {
            public override byte[] Rent(int minimumLength) => new byte[minimumLength];

            public override void Return(byte[] array, bool clearArray = false)
            {
            }
        }
        """;

    private const string LegalBuffers = """
        using System;
        using System.Buffers;
        using System.Buffers.Binary;
        using System.Numerics;
        using System.Runtime.InteropServices;

        namespace Fixture;

        public static class Legal
        {
            private static readonly SearchValues<byte> Delimiters = SearchValues.Create(","u8);

            public static int Run(ReadOnlySpan<byte> input, ReadOnlySequence<byte> sequence)
            {
                Span<byte> scratch = stackalloc byte[64];
                using IMemoryOwner<byte> owner = MemoryPool<byte>.Shared.Rent(128);
                var writer = new ArrayBufferWriter<byte>(256);
                writer.Write(input);
                var reader = new SequenceReader<byte>(sequence);
                reader.TryRead(out byte first);
                int comma = input.IndexOfAny(Delimiters);
                uint word = MemoryMarshal.Read<uint>(scratch);
                BinaryPrimitives.WriteInt32BigEndian(scratch, comma);
                return BitOperations.PopCount(word) + first + owner.Memory.Length + writer.WrittenCount + Random.Shared.Next(1);
            }
        }
        """;

    private const string PoolOwners = """
        namespace Fixture
        {
            using System.Buffers;

            public struct Lease<T>
            {
                public static T[] Rent(int length) => ArrayPool<T>.Shared.Rent(length);

                public static void Return(T[] array) => ArrayPool<T>.Shared.Return(array);

                private static class Inner
                {
                    public static T[] Again() => ArrayPool<T>.Shared.Rent(1);
                }
            }

            public static class WriterOwner
            {
                public static byte[] Take() => ArrayPool<byte>.Shared.Rent(2);
            }
        }

        namespace Elsewhere
        {
            using System.Buffers;

            public struct Lease<T>
            {
                public static T[] Rent(int length) => ArrayPool<T>.Shared.Rent(3);
            }
        }
        """;

    private const string WriterClones = """
        using System;
        using System.Buffers;

        namespace Fixture;

        public sealed class CloneWriter : IBufferWriter<byte>
        {
            private readonly byte[] buffer = new byte[256];
            private int written;

            public void Advance(int count) => this.written += count;

            public Memory<byte> GetMemory(int sizeHint = 0) => this.buffer.AsMemory(this.written);

            public Span<byte> GetSpan(int sizeHint = 0) => this.buffer.AsSpan(this.written);
        }

        public struct ValueWriter : IBufferWriter<byte>
        {
            public void Advance(int count)
            {
            }

            public Memory<byte> GetMemory(int sizeHint = 0) => new byte[16];

            public Span<byte> GetSpan(int sizeHint = 0) => new byte[16];
        }

        public abstract class OpenWriter<T> : IBufferWriter<T>
        {
            public abstract void Advance(int count);

            public abstract Memory<T> GetMemory(int sizeHint = 0);

            public abstract Span<T> GetSpan(int sizeHint = 0);
        }

        public interface IFramedWriter : IBufferWriter<byte>
        {
        }

        public abstract class FramedWriter : IFramedWriter
        {
            public abstract void Advance(int count);

            public abstract Memory<byte> GetMemory(int sizeHint = 0);

            public abstract Span<byte> GetSpan(int sizeHint = 0);
        }

        public abstract class DerivedWriter : FramedWriter
        {
        }
        """;

    private const string LegalWriters = """
        using System;
        using System.Buffers;
        using System.IO.Pipelines;
        using System.Threading;
        using System.Threading.Tasks;

        namespace Fixture;

        public sealed class CharWriter : IBufferWriter<char>
        {
            public void Advance(int count)
            {
            }

            public Memory<char> GetMemory(int sizeHint = 0) => new char[16];

            public Span<char> GetSpan(int sizeHint = 0) => new char[16];
        }

        public sealed class CountingPipeWriter : PipeWriter
        {
            public override void Advance(int bytes)
            {
            }

            public override void CancelPendingFlush()
            {
            }

            public override void Complete(Exception? exception = null)
            {
            }

            public override ValueTask<FlushResult> FlushAsync(CancellationToken cancellationToken = default) => default;

            public override Memory<byte> GetMemory(int sizeHint = 0) => new byte[16];

            public override Span<byte> GetSpan(int sizeHint = 0) => new byte[16];
        }

        public interface IFramedWriter : IBufferWriter<byte>
        {
        }

        public static class Uses
        {
            public static int Write(IBufferWriter<byte> target, ReadOnlySpan<byte> payload)
            {
                target.Write(payload);
                var local = new ArrayBufferWriter<byte>();
                local.Write(payload);
                return local.WrittenCount;
            }
        }
        """;

    private const string GrowingReads = """
        using System;
        using System.IO;
        using System.Threading;
        using System.Threading.Tasks;

        namespace Fixture;

        public static class Pool
        {
            public static byte[] Rent(int size) => new byte[size];
        }

        public static class Readers
        {
            public static async Task<byte[]> ResizeAsync(Stream stream, CancellationToken token)
            {
                byte[] buffer = new byte[4096];
                int total = 0;
                while (true)
                {
                    if (total == buffer.Length)
                    {
                        Array.Resize(ref buffer, buffer.Length * 2);
                    }

                    int read = await stream.ReadAsync(buffer.AsMemory(total), token);
                    if (read == 0)
                    {
                        return buffer;
                    }

                    total += read;
                }
            }

            public static byte[] Doubling(Stream stream)
            {
                byte[] buffer = new byte[4096];
                int total = 0;
                bool more = true;
                while (more)
                {
                    if (total == buffer.Length)
                    {
                        byte[] grown = new byte[buffer.Length * 2];
                        buffer.CopyTo(grown, 0);
                        buffer = grown;
                    }

                    int read = stream.Read(buffer, total, buffer.Length - total);
                    total += read;
                    more = read > 0;
                }

                return buffer;
            }

            public static byte[] RentedThroughALocal(FileStream stream)
            {
                byte[] buffer = Pool.Rent(4096);
                int total = 0;
                for (int read = -1; read != 0;)
                {
                    if (total == buffer.Length)
                    {
                        int next = buffer.Length << 1;
                        byte[] grown = Pool.Rent(next);
                        buffer.CopyTo(grown, 0);
                        buffer = grown;
                    }

                    read = stream.Read(buffer, total, buffer.Length - total);
                    total += read;
                }

                return buffer;
            }

            public static byte[] ByteAtATime(Stream stream)
            {
                byte[] buffer = new byte[16];
                int capacity = buffer.Length;
                int count = 0;
                int value;
                while ((value = stream.ReadByte()) >= 0)
                {
                    if (count == capacity)
                    {
                        capacity += 4096;
                        byte[] grown = new byte[capacity];
                        buffer.CopyTo(grown, 0);
                        buffer = grown;
                    }

                    buffer[count++] = (byte)value;
                }

                return buffer;
            }

            public static byte[] ThroughAHelper(Stream stream)
            {
                byte[] buffer = new byte[4096];
                int total = 0;
                bool done = false;
                while (!done)
                {
                    buffer = Grow(buffer, total);
                    int read = stream.Read(buffer, total, buffer.Length - total);
                    total += read;
                    done = read == 0;
                }

                return buffer;
            }

            private static byte[] Grow(byte[] buffer, int total)
            {
                if (total < buffer.Length)
                {
                    return buffer;
                }

                byte[] grown = new byte[buffer.Length + 4096];
                buffer.CopyTo(grown, 0);
                return grown;
            }
        }
        """;

    private const string LegalReads = """
        using System;
        using System.Collections.Generic;
        using System.IO;
        using System.Threading;
        using System.Threading.Tasks;

        namespace Fixture;

        public static class Bounded
        {
            public static async Task<List<byte[]>> ChunksAsync(Stream stream, CancellationToken token)
            {
                var chunks = new List<byte[]>();
                byte[] buffer = new byte[4096];
                while (true)
                {
                    int read = await stream.ReadAsync(buffer, token);
                    if (read == 0)
                    {
                        return chunks;
                    }

                    byte[] chunk = new byte[read];
                    buffer.AsSpan(0, read).CopyTo(chunk);
                    chunks.Add(chunk);
                }
            }

            public static byte[] GrowWithoutAStream(ReadOnlySpan<byte> input)
            {
                byte[] buffer = new byte[16];
                for (int index = 0; index < input.Length; index++)
                {
                    if (index == buffer.Length)
                    {
                        Array.Resize(ref buffer, buffer.Length * 2);
                    }

                    buffer[index] = input[index];
                }

                return buffer;
            }

            public static byte[] OneReadThenAResize(Stream stream)
            {
                byte[] buffer = new byte[4096];
                int read = stream.Read(buffer, 0, buffer.Length);
                Array.Resize(ref buffer, read * 2);
                return buffer;
            }

            public static void Drain(Stream stream)
            {
                byte[] buffer = new byte[4 * 1024];
                while (stream.Read(buffer, 0, buffer.Length) > 0)
                {
                }
            }
        }
        """;

    private const string StreamOwners = """
        using System;
        using System.IO;

        namespace Fixture;

        public static class BoundedReader
        {
            public static byte[] ReadAll(Stream stream)
            {
                byte[] buffer = new byte[4096];
                int total = 0;
                while (true)
                {
                    buffer = Grow(buffer, total);
                    int read = stream.Read(buffer, total, buffer.Length - total);
                    if (read == 0)
                    {
                        return buffer;
                    }

                    total += read;
                }
            }

            public static byte[] Grow(byte[] buffer, int total)
            {
                if (total == buffer.Length)
                {
                    Array.Resize(ref buffer, Math.Min(buffer.Length * 2, 1 << 20));
                }

                return buffer;
            }
        }

        public static class Caller
        {
            public static byte[] ThroughTheOwner(Stream stream)
            {
                byte[] buffer = new byte[4096];
                int total = 0;
                int read;
                do
                {
                    buffer = BoundedReader.Grow(buffer, total);
                    read = stream.Read(buffer, total, buffer.Length - total);
                    total += read;
                }
                while (read > 0);
                return buffer;
            }

            public static byte[] OnItsOwn(Stream stream)
            {
                byte[] buffer = new byte[4096];
                int total = 0;
                for (int read = 1; read > 0; total += read)
                {
                    Array.Resize(ref buffer, Math.Min(buffer.Length * 2, 1 << 20));
                    read = stream.Read(buffer, total, buffer.Length - total);
                }

                return buffer;
            }
        }
        """;

    private const string PipeFramers = """
        using System;
        using System.Buffers;
        using System.IO.Pipelines;
        using System.Threading;
        using System.Threading.Tasks;

        namespace Fixture;

        public static class Framers
        {
            private const byte LineFeed = 10;

            public static async Task<int> InlineAsync(PipeReader reader, CancellationToken token)
            {
                int lines = 0;
                while (true)
                {
                    ReadResult result = await reader.ReadAsync(token);
                    ReadOnlySequence<byte> buffer = result.Buffer;
                    SequencePosition? newline = buffer.PositionOf((byte)'\n');
                    if (newline is { } position)
                    {
                        lines++;
                        buffer = buffer.Slice(buffer.GetPosition(1, position));
                    }

                    reader.AdvanceTo(buffer.Start, buffer.End);
                    if (result.IsCompleted)
                    {
                        return lines;
                    }
                }
            }

            public static int WithSequenceReader(PipeReader reader)
            {
                int lines = 0;
                while (reader.TryRead(out ReadResult result))
                {
                    var sequence = new SequenceReader<byte>(result.Buffer);
                    if (sequence.TryReadTo(out ReadOnlySequence<byte> _, LineFeed))
                    {
                        lines++;
                    }

                    reader.AdvanceTo(sequence.Position, result.Buffer.End);
                }

                return lines;
            }

            public static async Task<int> ThroughAHelperAsync(PipeReader reader, CancellationToken token)
            {
                int lines = 0;
                for (bool more = true; more;)
                {
                    ReadResult result = await reader.ReadAtLeastAsync(1, token);
                    foreach (ReadOnlyMemory<byte> segment in result.Buffer)
                    {
                        lines += Count(segment.Span);
                    }

                    reader.AdvanceTo(result.Buffer.End);
                    more = !result.IsCompleted;
                }

                return lines;
            }

            public static async Task<int> WithAUtf8LiteralAsync(PipeReader reader, CancellationToken token)
            {
                int lines = 0;
                while (lines < 100)
                {
                    ReadResult result = await reader.ReadAsync(token);
                    if (result.Buffer.FirstSpan.IndexOf("\r\n"u8) >= 0)
                    {
                        lines++;
                    }

                    reader.AdvanceTo(result.Buffer.End);
                    if (result.IsCompleted)
                    {
                        break;
                    }
                }

                return lines;
            }

            private static int Count(ReadOnlySpan<byte> span)
            {
                int lines = 0;
                foreach (byte value in span)
                {
                    if (value == 10)
                    {
                        lines++;
                    }
                }

                return lines;
            }
        }
        """;

    private const string LegalPipes = """
        using System;
        using System.Buffers;
        using System.IO;
        using System.IO.Pipelines;
        using System.Threading;
        using System.Threading.Tasks;

        namespace Fixture;

        public static class Pumps
        {
            public static async Task CopyAsync(PipeReader reader, Stream target, CancellationToken token)
            {
                int frames = 0;
                while (true)
                {
                    ReadResult read = await reader.ReadAsync(token);
                    foreach (ReadOnlyMemory<byte> segment in read.Buffer)
                    {
                        await target.WriteAsync(segment, token);
                    }

                    target.WriteByte((byte)'\n');
                    frames++;
                    reader.AdvanceTo(read.Buffer.End);
                    if (read.IsCompleted || frames == 10)
                    {
                        return;
                    }
                }
            }

            public static int CountLines(ReadOnlySpan<byte> text)
            {
                int lines = 0;
                while (true)
                {
                    int at = text.IndexOf((byte)'\n');
                    if (at < 0)
                    {
                        return lines;
                    }

                    lines++;
                    text = text.Slice(at + 1);
                }
            }

            public static async Task<long> OneReadAsync(PipeReader reader, CancellationToken token)
            {
                ReadResult read = await reader.ReadAsync(token);
                long at = read.Buffer.FirstSpan.IndexOf((byte)'\n');
                reader.AdvanceTo(read.Buffer.End);
                return at;
            }
        }
        """;

    private const string PipeOwners = """
        using System;
        using System.Buffers;
        using System.IO.Pipelines;

        namespace Fixture;

        public static class LineReader
        {
            public static int Count(PipeReader reader)
            {
                int lines = 0;
                while (reader.TryRead(out ReadResult result))
                {
                    ReadOnlySequence<byte> buffer = result.Buffer;
                    lines += TryTakeLine(ref buffer) ? 1 : 0;
                    reader.AdvanceTo(buffer.Start, buffer.End);
                }

                return lines;
            }

            public static bool TryTakeLine(ref ReadOnlySequence<byte> buffer)
            {
                SequencePosition? newline = buffer.PositionOf((byte)'\n');
                if (newline is not { } position)
                {
                    return false;
                }

                buffer = buffer.Slice(buffer.GetPosition(1, position));
                return true;
            }
        }

        public static class Caller
        {
            public static int ThroughTheOwner(PipeReader reader)
            {
                int lines = 0;
                for (; reader.TryRead(out ReadResult result);)
                {
                    ReadOnlySequence<byte> buffer = result.Buffer;
                    lines += LineReader.TryTakeLine(ref buffer) ? 1 : 0;
                    reader.AdvanceTo(buffer.Start, buffer.End);
                }

                return lines;
            }

            public static int OnItsOwn(PipeReader reader)
            {
                int lines = 0;
                do
                {
                    if (!reader.TryRead(out ReadResult result))
                    {
                        return lines;
                    }

                    lines += result.Buffer.FirstSpan.Contains((byte)'\n') ? 1 : 0;
                    reader.AdvanceTo(result.Buffer.End);
                }
                while (lines < 3);
                return lines;
            }
        }
        """;

    private const string TextHashes = """
        using System;
        using System.Security.Cryptography;
        using System.Text;

        namespace Fixture;

        public sealed class Hashes
        {
            private readonly SHA256 shared = SHA256.Create();

            public static string Direct(string text) => Convert.ToHexString(SHA256.HashData(Encoding.UTF8.GetBytes(text)));

            public static byte[] ThroughALocal(string text)
            {
                byte[] bytes = Encoding.UTF8.GetBytes(text);
                return SHA256.HashData(bytes);
            }

            public static void ThroughAScratch(string text, Span<byte> digest)
            {
                Span<byte> utf8 = stackalloc byte[256];
                int written = Encoding.UTF8.GetBytes(text, utf8);
                SHA256.TryHashData(utf8.Slice(0, written), digest, out _);
            }

            public static byte[] WithAnInstance(string text)
            {
                using var sha = SHA256.Create();
                return sha.ComputeHash(Encoding.UTF8.GetBytes(text));
            }

            public static byte[] Incremental(string left, string right)
            {
                using var hash = IncrementalHash.CreateHash(HashAlgorithmName.SHA256);
                hash.AppendData(Encoding.UTF8.GetBytes(left));
                hash.AppendData(Encoding.UTF8.GetBytes(right));
                return hash.GetHashAndReset();
            }

            public byte[] WithTheField(string text) => this.shared.ComputeHash(Encoding.ASCII.GetBytes(text));
        }
        """;

    private const string LegalHashes = """
        using System;
        using System.IO;
        using System.Security.Cryptography;
        using System.Text;

        namespace Fixture;

        public static class LegalHashes
        {
            public static byte[] OfBytes(byte[] payload) => SHA256.HashData(payload);

            public static byte[] OfAStream(Stream stream) => SHA256.HashData(stream);

            public static byte[] OfALiteral() => SHA256.HashData("constant"u8);

            public static byte[] Unrelated(byte[] payload, string name, out byte[] label)
            {
                label = Encoding.UTF8.GetBytes(name);
                return SHA256.HashData(payload);
            }

            public static byte[] InstanceOverBytes(byte[] payload)
            {
                using var sha = SHA256.Create();
                return sha.ComputeHash(payload);
            }

            public static byte[] AnotherAlgorithm(string text) => SHA512.HashData(Encoding.UTF8.GetBytes(text));

            public static byte[] AnotherIncremental(string text)
            {
                using var hash = IncrementalHash.CreateHash(HashAlgorithmName.SHA512);
                hash.AppendData(Encoding.UTF8.GetBytes(text));
                return hash.GetHashAndReset();
            }
        }
        """;

    private const string HashOwners = """
        using System;
        using System.Security.Cryptography;
        using System.Text;

        namespace Fixture;

        public static class Digest
        {
            public static string Hex(string text) => Convert.ToHexString(SHA256.HashData(Encoding.UTF8.GetBytes(text)));
        }

        public static class Other
        {
            public static string Hex(string text) => Convert.ToHexString(SHA256.HashData(Encoding.UTF8.GetBytes(text)));
        }
        """;

    private const string Cosines = """
        namespace System.Numerics.Tensors
        {
            public static class TensorPrimitives
            {
                public static float CosineSimilarity(ReadOnlySpan<float> x, ReadOnlySpan<float> y) => 0f;

                public static float Dot(ReadOnlySpan<float> x, ReadOnlySpan<float> y) => 0f;
            }
        }

        namespace Fixture
        {
            using System;
            using System.Numerics.Tensors;

            public delegate float Metric(ReadOnlySpan<float> x, ReadOnlySpan<float> y);

            public static class Similarity
            {
                public static float Wrap(float[] left, float[] right) => TensorPrimitives.CosineSimilarity(left, right);

                public static Metric Group() => TensorPrimitives.CosineSimilarity;

                public static float Dot(float[] left, float[] right) => TensorPrimitives.Dot(left, right);

                public static float Own(float[] left, float[] right) => Local.CosineSimilarity(left, right);
            }

            public static class Local
            {
                public static float CosineSimilarity(float[] left, float[] right) => left.Length - right.Length;
            }

            public static class VectorOwner
            {
                public static float Cosine(float[] left, float[] right) => TensorPrimitives.CosineSimilarity(left, right);
            }
        }
        """;

    private const string Caches = """
        namespace BitFaster.Caching
        {
            public interface ICache<K, V>
            {
                bool TryGet(K key, out V value);

                void AddOrUpdate(K key, V value);
            }
        }

        namespace BitFaster.Caching.Lru
        {
            public sealed class ConcurrentLru<K, V> : BitFaster.Caching.ICache<K, V>
            {
                public ConcurrentLru(int capacity)
                {
                }

                public bool TryGet(K key, out V value)
                {
                    value = default!;
                    return false;
                }

                public void AddOrUpdate(K key, V value)
                {
                }
            }
        }

        namespace BitFaster.Caching.Lfu
        {
            public sealed class ConcurrentLfuBuilder<K, V>
            {
                public ConcurrentLfuBuilder<K, V> WithCapacity(int capacity) => this;

                public ConcurrentLfuBuilder<K, V> WithScheduler(object scheduler) => this;

                public BitFaster.Caching.ICache<K, V> Build() => null!;
            }
        }

        namespace BitFaster.Caching.Scheduler
        {
            public sealed class ForegroundScheduler
            {
            }
        }

        namespace BitFaster
        {
            public sealed class Unrelated
            {
            }
        }

        namespace Vendor.BitFaster.Caching
        {
            public sealed class LookAlike
            {
            }
        }

        namespace Fixture
        {
            using System.Collections.Generic;
            using BitFaster.Caching;
            using BitFaster.Caching.Lfu;
            using BitFaster.Caching.Lru;
            using BitFaster.Caching.Scheduler;

            public sealed class Registry
            {
                private readonly ConcurrentLru<string, int> direct = new(64);

                public ICache<string, int> Build() =>
                    new ConcurrentLfuBuilder<string, int>()
                        .WithCapacity(64)
                        .WithScheduler(new ForegroundScheduler())
                        .Build();

                public bool Use(ICache<string, int> cache)
                {
                    cache.AddOrUpdate("a", 1);
                    return cache.TryGet("a", out _) && this.direct.TryGet("a", out _);
                }

                public object Legal() => new object[] { new BitFaster.Unrelated(), new Vendor.BitFaster.Caching.LookAlike(), new Dictionary<string, int>() };
            }

            public static class CacheOwner
            {
                public static ICache<K, V> Lru<K, V>(int capacity) => new ConcurrentLru<K, V>(capacity);

                private static class Nested
                {
                    public static object Scheduler() => new ForegroundScheduler();
                }
            }
        }
        """;

    private const string HttpBodies = """
        using System;
        using System.IO;
        using System.IO.Pipelines;
        using System.Net.Http;
        using System.Threading;
        using System.Threading.Tasks;
        using Microsoft.AspNetCore.Http;

        namespace Fixture;

        public static class Bodies
        {
            public static PipeReader Reader(HttpContext context) => context.Request.BodyReader;

            public static Task<Stream> StreamAsync(HttpResponseMessage response, CancellationToken token) => response.Content.ReadAsStreamAsync(token);

            public static Task<byte[]> BytesAsync(HttpContent content) => content.ReadAsByteArrayAsync();

            public static Task<string> TextAsync(HttpContent content, CancellationToken token) => content.ReadAsStringAsync(token);

            public static Stream Sync(HttpContent content) => content.ReadAsStream();

            public static Func<Task<string>> Group(HttpContent content) => content.ReadAsStringAsync;
        }
        """;

    private const string HttpShortcuts = """
        using System;
        using System.Collections.Generic;
        using System.IO;
        using System.Net.Http;
        using System.Net.Http.Json;
        using System.Text.Json.Serialization.Metadata;
        using System.Threading;
        using System.Threading.Tasks;

        namespace Fixture;

        public sealed class RunnerClient : HttpClient
        {
        }

        public static class Shortcuts
        {
            public static Task<T?> JsonAsync<T>(HttpContent content, JsonTypeInfo<T> shape, CancellationToken token) => content.ReadFromJsonAsync(shape, token);

            public static Task<T?> StaticJsonAsync<T>(HttpContent content) => HttpContentJsonExtensions.ReadFromJsonAsync<T>(content);

            public static Task<T?> FetchJsonAsync<T>(HttpClient client) => client.GetFromJsonAsync<T>("x");

            public static IAsyncEnumerable<T?> ItemsAsync<T>(HttpContent content) => content.ReadFromJsonAsAsyncEnumerable<T>();

            public static IAsyncEnumerable<T?> FetchItemsAsync<T>(HttpClient client) => client.GetFromJsonAsAsyncEnumerable<T>("x");

            public static Task<T?> RemoveAsync<T>(HttpClient client) => client.DeleteFromJsonAsync<T>("x");

            public static Func<string, CancellationToken, Task<int>> RemoveGroup(HttpClient client) => client.DeleteFromJsonAsync<int>;

            public static Task<string> TextAsync(HttpClient client) => client.GetStringAsync("x");

            public static Task<byte[]> BytesAsync(RunnerClient client) => client.GetByteArrayAsync("x");

            public static Task<Stream> StreamAsync(HttpClient client) => client.GetStreamAsync("x");

            public static Func<string, Task<string>> Group(HttpClient client) => client.GetStringAsync;
        }
        """;

    private const string LegalHttp = """
        using System.IO.Pipelines;
        using System.Net.Http;
        using System.Threading.Tasks;
        using Microsoft.AspNetCore.Http;

        namespace Fixture;

        public static class Metadata
        {
            public static long? Length(HttpContext context) => context.Request.ContentLength;

            public static PipeWriter Writer(HttpContext context) => context.Response.BodyWriter;

            public static long? Length(HttpResponseMessage response) => response.EnsureSuccessStatusCode().Content.Headers.ContentLength;

            public static PipeReader Reader(BodyHolder holder) => holder.BodyReader;

            public static ValueTask<int> Ingress(HttpRequest request) => request.ReadFromJsonAsync<int>();

            public static Task<HttpResponseMessage> Send(HttpClient client) => client.GetAsync("x", HttpCompletionOption.ResponseHeadersRead);
        }

        public sealed class BodyHolder
        {
            public PipeReader BodyReader { get; } = PipeReader.Create(System.IO.Stream.Null);
        }
        """;

    private const string HttpOwners = """
        namespace Fixture
        {
            using System.IO.Pipelines;
            using Microsoft.AspNetCore.Http;

            public static class BoundedIngress
            {
                public static PipeReader Reader(HttpContext context) => context.Request.BodyReader;
            }
        }

        namespace Elsewhere
        {
            using System.IO.Pipelines;
            using Microsoft.AspNetCore.Http;

            public static class BoundedIngress
            {
                public static PipeReader Reader(HttpContext context) => context.Request.BodyReader;
            }
        }
        """;

    private const string RemoteContinuationBindings = """
        using System;
        using System.Buffers;
        using System.Net.Http;
        using System.Text.Json;
        using System.Threading;
        using System.Threading.Tasks;

        namespace Fixture;

        internal sealed class HttpRemoteContinuationBindings
        {
            public static async Task<JsonDocument> EvaluateAsync(HttpClient client, HttpRequestMessage httpRequest, CancellationToken effectiveToken)
            {
                using var response = await client.SendAsync(httpRequest, HttpCompletionOption.ResponseHeadersRead, effectiveToken);
                response.EnsureSuccessStatusCode();
                await using var responseStream = await response.Content.ReadAsStreamAsync(effectiveToken);
                byte[] rented = ArrayPool<byte>.Shared.Rent(4096);
                try
                {
                    int total = 0;
                    while (true)
                    {
                        if (total == rented.Length)
                        {
                            byte[] grown = ArrayPool<byte>.Shared.Rent(rented.Length * 2);
                            rented.AsSpan(0, total).CopyTo(grown);
                            ArrayPool<byte>.Shared.Return(rented);
                            rented = grown;
                        }

                        int n = await responseStream.ReadAsync(rented.AsMemory(total, rented.Length - total), effectiveToken);
                        if (n == 0)
                        {
                            break;
                        }

                        total += n;
                    }

                    return JsonDocument.Parse(rented.AsMemory(0, total));
                }
                finally
                {
                    ArrayPool<byte>.Shared.Return(rented, clearArray: false);
                }
            }
        }
        """;

    private const string RuntimeCalendarEndpoints = """
        using System.Text.Json;
        using System.Threading.Tasks;
        using Microsoft.AspNetCore.Http;

        namespace Fixture;

        internal static class RuntimeCalendarEndpoints
        {
            public static async Task<IResult> SaveAsync(HttpContext context)
            {
                if (context.Request.ContentLength > 131072)
                {
                    return Results.StatusCode(StatusCodes.Status413PayloadTooLarge);
                }

                var body = context.Request.BodyReader;
                var read = await body.ReadAtLeastAsync(131073, context.RequestAborted);
                try
                {
                    if (read.Buffer.Length > 131072)
                    {
                        return Results.StatusCode(StatusCodes.Status413PayloadTooLarge);
                    }

                    using var command = JsonDocument.Parse(read.Buffer);
                    return Results.Ok(command.RootElement.GetRawText());
                }
                finally
                {
                    body.AdvanceTo(read.Buffer.End);
                }
            }
        }
        """;

    private const string NdjsonArrayPoolBufferWriter = """
        using System;
        using System.Buffers;

        namespace Fixture;

        internal static class JobHttpEndpoints
        {
            private sealed class NdjsonArrayPoolBufferWriter : IBufferWriter<byte>, IDisposable
            {
                private byte[] buffer;
                private int index;

                public NdjsonArrayPoolBufferWriter(int initialCapacity)
                {
                    this.buffer = ArrayPool<byte>.Shared.Rent(initialCapacity);
                }

                public void Advance(int count)
                {
                    if (this.index + count > this.buffer.Length)
                    {
                        throw new InvalidOperationException("Cannot advance past the end of the rented buffer.");
                    }

                    this.index += count;
                }

                public Memory<byte> GetMemory(int sizeHint = 0)
                {
                    this.EnsureCapacity(sizeHint);
                    return this.buffer.AsMemory(this.index);
                }

                public Span<byte> GetSpan(int sizeHint = 0)
                {
                    this.EnsureCapacity(sizeHint);
                    return this.buffer.AsSpan(this.index);
                }

                public void Dispose()
                {
                    byte[] toReturn = this.buffer;
                    this.buffer = [];
                    this.index = 0;
                    ArrayPool<byte>.Shared.Return(toReturn);
                }

                private void EnsureCapacity(int sizeHint)
                {
                    int required = Math.Max(sizeHint, 1);
                    if (this.buffer.Length - this.index >= required)
                    {
                        return;
                    }

                    int nextSize = Math.Max(this.buffer.Length * 2, this.index + required);
                    byte[] next = ArrayPool<byte>.Shared.Rent(nextSize);
                    this.buffer.AsSpan(0, this.index).CopyTo(next);
                    ArrayPool<byte>.Shared.Return(this.buffer, clearArray: true);
                    this.buffer = next;
                }
            }
        }
        """;

    private const string ClientNdjsonLines = """
        using System;
        using System.Buffers;
        using System.Collections.Generic;
        using System.IO;
        using System.IO.Pipelines;
        using System.Net.Http;
        using System.Runtime.CompilerServices;
        using System.Threading;

        namespace Fixture;

        internal static class BifrostClient
        {
            private const int MaxNdjsonRecordBytes = 1 << 20;

            private static async IAsyncEnumerable<long> ReadNdjsonLinesAsync(Stream stream, [EnumeratorCancellation] CancellationToken cancellationToken)
            {
                var reader = PipeReader.Create(stream, new StreamPipeReaderOptions(leaveOpen: true));
                try
                {
                    while (true)
                    {
                        ReadResult result = await reader.ReadAsync(cancellationToken);
                        ReadOnlySequence<byte> buffer = result.Buffer;

                        while (TryReadNdjsonLine(ref buffer, out ReadOnlySequence<byte> line))
                        {
                            ThrowIfRecordTooLarge(line.Length);
                            yield return line.Length;
                        }

                        ThrowIfRecordTooLarge(buffer.Length);

                        if (result.IsCompleted)
                        {
                            reader.AdvanceTo(buffer.End);
                            break;
                        }

                        reader.AdvanceTo(buffer.Start, buffer.End);
                    }
                }
                finally
                {
                    await reader.CompleteAsync();
                }
            }

            private static void ThrowIfRecordTooLarge(long length)
            {
                if (length > MaxNdjsonRecordBytes)
                {
                    throw new HttpRequestException($"The server sent an NDJSON record longer than {MaxNdjsonRecordBytes} bytes.");
                }
            }

            private static bool TryReadNdjsonLine(ref ReadOnlySequence<byte> buffer, out ReadOnlySequence<byte> line)
            {
                SequencePosition? position = buffer.PositionOf((byte)'\n');
                if (position is null)
                {
                    line = default;
                    return false;
                }

                line = buffer.Slice(0, position.Value);
                buffer = buffer.Slice(buffer.GetPosition(1, position.Value));
                return true;
            }
        }
        """;

    private const string ProofKernel = """
        using System;
        using System.Buffers;
        using System.Numerics;
        using System.Threading;

        namespace Fixture;

        internal sealed class ActionCalculusProofKernel
        {
            private readonly int[] resources = new int[8];

            public int[] CollectDomainsForFormula(ulong active64, CancellationToken cancellationToken, out int[] rentedSlotByResource)
            {
                var domainCount = BitOperations.PopCount(active64);
                rentedSlotByResource = ArrayPool<int>.Shared.Rent(Math.Max(1, this.resources.Length));

                if (domainCount == 0)
                {
                    return [];
                }

                var domainResourceIds = ArrayPool<int>.Shared.Rent(domainCount);
                try
                {
                    cancellationToken.ThrowIfCancellationRequested();
                    var pos = 0;
                    while (active64 != 0)
                    {
                        var bit = BitOperations.TrailingZeroCount(active64);
                        active64 &= active64 - 1;
                        domainResourceIds[pos++] = bit;
                    }

                    return domainResourceIds.AsSpan(0, domainCount).ToArray();
                }
                finally
                {
                    ArrayPool<int>.Shared.Return(domainResourceIds);
                }
            }
        }
        """;

    private const string ProducerSession = """
        using System;
        using System.Security.Cryptography;
        using System.Text;

        namespace Fixture;

        internal static class ProducerSession
        {
            public static Guid DeliveryId(string identity)
            {
                var deliveryId = new Guid(SHA256.HashData(Encoding.UTF8.GetBytes(identity)).AsSpan(0, 16));
                return deliveryId;
            }

            private static string Hash(string text) => Convert.ToHexStringLower(SHA256.HashData(Encoding.UTF8.GetBytes(text)));
        }
        """;

    private const string VectorSearch = """
        namespace System.Numerics.Tensors
        {
            public static class TensorPrimitives
            {
                public static float CosineSimilarity(ReadOnlySpan<float> x, ReadOnlySpan<float> y) => 0f;
            }
        }

        namespace Fixture
        {
            using System;
            using System.Numerics.Tensors;

            internal static class VectorData
            {
                public static float Best(float[] query, float[][] documents)
                {
                    float best = float.MinValue;
                    foreach (float[] embedding in documents)
                    {
                        float similarity = TensorPrimitives.CosineSimilarity(query, embedding);
                        best = Math.Max(best, similarity);
                    }

                    return best;
                }
            }
        }
        """;

    private static readonly string[] SharedOwnerRoots =
    [
        "src/Shared",
        "src/Bifrost",
        "src/Bifrost.Caching.Fusion",
        "src/Bifrost.Durable",
        "src/Bifrost.Durable.EntityFrameworkCore",
        "src/Bifrost.Generators",
        "src/Bifrost.Infrastructure",
        "src/Bifrost.Schema",
        "src/Bifrost.Server",
    ];

    [Test]
    public async Task RentAndReturnOnTheSharedPoolAreRejected()
    {
        var result = await AnalyzerHarness.RunAsync(RawPool, Scope());

        await AssertReportedAsync(
            result,
            RawPool,
            new Expected(Buffer, "ArrayPool<byte>.Shared.Rent(count)", "'ArrayPool<byte>.Shared.Rent' is raw buffer plumbing in Raw", LeaseDropIn),
            new Expected(Buffer, "ArrayPool<byte>.Shared.Return(rented)", "'ArrayPool<byte>.Shared.Return' is raw buffer plumbing in Raw", LeaseDropIn));
    }

    [Test]
    public async Task AKeptPoolACreatedPoolADerivedPoolAndAMethodGroupAreRejected()
    {
        var result = await AnalyzerHarness.RunAsync(KeptPools, Scope());

        await AssertReportedAsync(
            result,
            KeptPools,
            new Expected(Buffer, "Pool = ArrayPool<int>.Shared", "'ArrayPool<int>.Shared' is raw buffer plumbing in Keeper", LeaseDropIn),
            new Expected(Buffer, "own = ArrayPool<byte>.Create()", "'ArrayPool<byte>.Create'", LeaseDropIn),
            new Expected(Buffer, "Pool.Rent(count)", "'ArrayPool<int>.Rent'", LeaseDropIn),
            new Expected(Buffer, "Pool.Return(array", "'ArrayPool<int>.Return'", LeaseDropIn),
            new Expected(Buffer, "Group() =>", "'ArrayPool<byte>.Shared.Rent'", LeaseDropIn),
            new Expected(Buffer, "Factory() =>", "'ArrayPool<long>.Create'", LeaseDropIn),
            new Expected(Buffer, "pool.Rent(this.own", "'CountingPool.Rent'", LeaseDropIn));
    }

    [Test]
    public async Task TheSpanAndBufferNamespacesStayLegal()
    {
        var result = await AnalyzerHarness.RunAsync(LegalBuffers, Scope());

        await AssertReportedAsync(result, LegalBuffers);
    }

    [Test]
    public async Task OnlyAnArrayPoolOwnerAndItsNestedTypesMayRent()
    {
        var scope = Scope(
            (BoundedBufferAndArrayPoolRule.ArrayPoolOwners, ["Fixture.Lease`1"]),
            (BoundedBufferAndArrayPoolRule.BufferWriterOwners, ["Fixture.WriterOwner"]));

        var result = await AnalyzerHarness.RunAsync(PoolOwners, scope);

        await AssertReportedAsync(
            result,
            PoolOwners,
            new Expected(Buffer, "Shared.Rent(2)", "is raw buffer plumbing in WriterOwner", LeaseDropIn),
            new Expected(Buffer, "Shared.Rent(3)", "is raw buffer plumbing in Lease", LeaseDropIn));
    }

    [Test]
    public async Task ATypeThatBringsItsOwnByteBufferWriterIsRejected()
    {
        var result = await AnalyzerHarness.RunAsync(WriterClones, Scope());

        await AssertReportedAsync(
            result,
            WriterClones,
            new Expected(Buffer, "class CloneWriter", "'CloneWriter : IBufferWriter<byte>' is raw buffer plumbing in Fixture", WriterDropIn),
            new Expected(Buffer, "struct ValueWriter", "'ValueWriter : IBufferWriter<byte>'", WriterDropIn),
            new Expected(Buffer, "class OpenWriter<T>", "'OpenWriter : IBufferWriter<byte>'", WriterDropIn),
            new Expected(Buffer, "class FramedWriter", "'FramedWriter : IBufferWriter<byte>'", WriterDropIn));
    }

    [Test]
    [Arguments("class", false)]
    [Arguments("IDisposable", false)]
    [Arguments("struct, Enum", false)]
    [Arguments("IComparable<int>", false)]
    [Arguments("unmanaged", true)]
    [Arguments("struct, IComparable<T>", true)]
    public async Task AGenericWriterMustAdmitByteToBeAClone(string constraints, bool admitsByte)
    {
        string source = $$"""
            using System;
            using System.Buffers;
            namespace Fixture;
            public abstract class Writer<T> : IBufferWriter<T> where T : {{constraints}}
            {
                public abstract void Advance(int count);
                public abstract Memory<T> GetMemory(int sizeHint = 0);
                public abstract Span<T> GetSpan(int sizeHint = 0);
            }
            """;

        var result = await AnalyzerHarness.RunAsync(source, Scope());
        Expected[] expected = admitsByte ? [new Expected(Buffer, "class Writer<T>", "'Writer : IBufferWriter<byte>'", WriterDropIn)] : [];
        await AssertReportedAsync(result, source, expected);
    }

    [Test]
    public async Task ACharWriterAPipeWriterAnInterfaceAndTheFrameworkWritersStayLegal()
    {
        var result = await AnalyzerHarness.RunAsync(LegalWriters, Scope(), productReferences: true);

        await AssertReportedAsync(result, LegalWriters);
    }

    [Test]
    public async Task OnlyTheBufferWriterOwnerMayImplementTheInterface()
    {
        var scope = Scope((BoundedBufferAndArrayPoolRule.BufferWriterOwners, ["Fixture.CloneWriter"]));

        var result = await AnalyzerHarness.RunAsync(WriterClones, scope);

        await AssertReportedAsync(
            result,
            WriterClones,
            new Expected(Buffer, "struct ValueWriter", "'ValueWriter : IBufferWriter<byte>'", WriterDropIn),
            new Expected(Buffer, "class OpenWriter<T>", "'OpenWriter : IBufferWriter<byte>'", WriterDropIn),
            new Expected(Buffer, "class FramedWriter", "'FramedWriter : IBufferWriter<byte>'", WriterDropIn));
    }

    [Test]
    public async Task AStreamReadLoopThatGrowsItsBufferIsRejected()
    {
        var result = await AnalyzerHarness.RunAsync(GrowingReads, Scope());

        await AssertReportedAsync(
            result,
            GrowingReads,
            new Expected(Buffer, "while (true)", "'Stream.ReadAsync loop that grows its buffer with Array.Resize' is raw buffer plumbing in Readers", StreamDropIn),
            new Expected(Buffer, "while (more)", "'Stream.Read loop that grows its buffer with a larger new byte[]'", StreamDropIn),
            new Expected(Buffer, "for (int read = -1; read != 0;)", "'Stream.Read loop that grows its buffer with a larger Rent'", StreamDropIn),
            new Expected(Buffer, "while ((value = stream.ReadByte()) >= 0)", "'Stream.ReadByte loop that grows its buffer with a larger new byte[]'", StreamDropIn),
            new Expected(Buffer, "while (!done)", "'Stream.Read loop that grows its buffer with a larger new byte[]'", StreamDropIn));
    }

    [Test]
    public async Task AFixedBufferReadAGrowthWithoutAStreamAndASingleReadStayLegal()
    {
        var result = await AnalyzerHarness.RunAsync(LegalReads, Scope());

        await AssertReportedAsync(result, LegalReads);
    }

    [Test]
    public async Task OnlyAStreamGrowthOwnerMayGrowAndACallOfItDoesNotTaintTheCaller()
    {
        var scope = Scope((BoundedBufferAndArrayPoolRule.StreamGrowthOwners, ["Fixture.BoundedReader"]));

        var result = await AnalyzerHarness.RunAsync(StreamOwners, scope);

        await AssertReportedAsync(
            result,
            StreamOwners,
            new Expected(Buffer, "for (int read = 1; read > 0; total += read)", "'Stream.Read loop that grows its buffer with Array.Resize' is raw buffer plumbing in Caller", StreamDropIn));
    }

    [Test]
    public async Task APipeReadLoopThatFramesOnANewlineIsRejected()
    {
        var result = await AnalyzerHarness.RunAsync(PipeFramers, Scope(), productReferences: true);

        await AssertReportedAsync(
            result,
            PipeFramers,
            new Expected(Buffer, "while (true)", "'PipeReader.ReadAsync loop that frames on a newline byte' is raw buffer plumbing in Framers", PipeDropIn),
            new Expected(Buffer, "while (reader.TryRead(out ReadResult result))", "'PipeReader.TryRead loop that frames on a newline byte'", PipeDropIn),
            new Expected(Buffer, "for (bool more = true; more;)", "'PipeReader.ReadAtLeastAsync loop that frames on a newline byte'", PipeDropIn),
            new Expected(Buffer, "while (lines < 100)", "'PipeReader.ReadAsync loop that frames on a newline byte'", PipeDropIn));
    }

    [Test]
    public async Task APipePumpANewlineSearchWithoutAPipeAndASingleReadStayLegal()
    {
        var result = await AnalyzerHarness.RunAsync(LegalPipes, Scope(), productReferences: true);

        await AssertReportedAsync(result, LegalPipes);
    }

    [Test]
    public async Task OnlyAPipeFramingOwnerMayFrameAndACallOfItDoesNotTaintTheCaller()
    {
        var scope = Scope((BoundedBufferAndArrayPoolRule.PipeFramingOwners, ["Fixture.LineReader"]));

        var result = await AnalyzerHarness.RunAsync(PipeOwners, scope, productReferences: true);

        await AssertReportedAsync(
            result,
            PipeOwners,
            new Expected(Buffer, "        do", "'PipeReader.TryRead loop that frames on a newline byte' is raw buffer plumbing in Caller", PipeDropIn));
    }

    [Test]
    public async Task ASha256OfConvertedTextIsRejected()
    {
        var result = await AnalyzerHarness.RunAsync(TextHashes, Scope());

        await AssertReportedAsync(
            result,
            TextHashes,
            new Expected(Buffer, "Direct(string text)", "'SHA256.HashData over Encoding.GetBytes' is raw buffer plumbing in Hashes", HashDropIn),
            new Expected(Buffer, "return SHA256.HashData(bytes)", "'SHA256.HashData over Encoding.GetBytes'", HashDropIn),
            new Expected(Buffer, "SHA256.TryHashData(utf8.Slice(0, written)", "'SHA256.TryHashData over Encoding.GetBytes'", HashDropIn),
            new Expected(Buffer, "using var sha = SHA256.Create()", "'SHA256.Create over Encoding.GetBytes'", HashDropIn),
            new Expected(Buffer, "IncrementalHash.CreateHash(HashAlgorithmName.SHA256)", "'IncrementalHash.CreateHash(HashAlgorithmName.SHA256) over Encoding.GetBytes'", HashDropIn),
            new Expected(Buffer, "this.shared.ComputeHash(", "'SHA256.ComputeHash over Encoding.GetBytes'", HashDropIn));
    }

    [Test]
    public async Task ByteDigestHelpersRejectFreshUtf8ArraysButPreserveStrictEncodingAndExistingBytes()
    {
        const string source = """
            using System;
            using System.Text;
            using Runtime = Bifrost.Services.PortablePlatform;
            using Generator = Bifrost.Generators.ServiceModel.PortablePlatform;
            using Bifrost.Buffers;
            namespace Bifrost.Services
            {
                internal static class PortablePlatform { internal static string Sha256Hex(byte[] bytes) => ""; }
            }
            namespace Bifrost.Generators.ServiceModel
            {
                internal static class PortablePlatform { internal static string Sha256Hex(byte[] bytes) => ""; }
            }
            namespace Bifrost.Buffers
            {
                internal static class Utf8Sha256
                {
                    public static string HexLower(ReadOnlySpan<char> text) => "";
                    public static string HexLower(ReadOnlySpan<byte> bytes) => "";
                }
            }
            namespace Fixture
            {
                public static class Digests
                {
                    public static string Direct(string text) => Runtime.Sha256Hex(Encoding.UTF8.GetBytes(text));
                    public static string FromLocal(string text)
                    {
                        var bytes = Encoding.UTF8.GetBytes(text);
                        return Generator.Sha256Hex(bytes);
                    }
                    public static string Span(string text) => Utf8Sha256.HexLower(Encoding.UTF8.GetBytes(text));
                    public static string Assigned(string text)
                    {
                        byte[] encoded;
                        encoded = Encoding.UTF8.GetBytes(text);
                        return Utf8Sha256.HexLower(encoded);
                    }
                    public static (string, byte[]) Relay(string text)
                    {
                        var body = Encoding.UTF8.GetBytes(text);
                        var digest = Utf8Sha256.HexLower(body);
                        return (digest, body);
                    }
                    public static string Segment(string text)
                    {
                        var body = Encoding.UTF8.GetBytes(text);
                        return Utf8Sha256.HexLower(body.AsSpan(1));
                    }
                    public static string Transformed(string text)
                    {
                        var payload = Transform(Encoding.UTF8.GetBytes(text));
                        return Utf8Sha256.HexLower(payload);
                    }
                    public static string TransformedAssignment(string text)
                    {
                        byte[] payload;
                        payload = Transform(Encoding.UTF8.GetBytes(text));
                        return Runtime.Sha256Hex(payload);
                    }
                    private static byte[] Transform(byte[] input) => input[1..];
                    public static string Borrowed(byte[] bytes) => Runtime.Sha256Hex(bytes);
                    public static string Strict(string text) => Runtime.Sha256Hex(new UTF8Encoding(false, true).GetBytes(text));
                    public static string Text(string text) => Utf8Sha256.HexLower(text);
                    public static string Written(string text, Span<byte> bytes)
                    {
                        int length = Encoding.UTF8.GetBytes(text, bytes);
                        return Utf8Sha256.HexLower(bytes.Slice(0, length));
                    }
                }
            }
            """;

        var result = await AnalyzerHarness.RunAsync(source, Scope());
        await AssertReportedAsync(
            result,
            source,
            new Expected(Buffer, "Direct(string text)", "'PortablePlatform.Sha256Hex over Encoding.GetBytes'", HashDropIn),
            new Expected(Buffer, "Generator.Sha256Hex(bytes)", "'PortablePlatform.Sha256Hex over Encoding.GetBytes'", HashDropIn),
            new Expected(Buffer, "Span(string text)", "'Utf8Sha256.HexLower over Encoding.GetBytes'", HashDropIn),
            new Expected(Buffer, "Utf8Sha256.HexLower(encoded)", "'Utf8Sha256.HexLower over Encoding.GetBytes'", HashDropIn));
    }

    [Test]
    public async Task AHashOfBytesOfAStreamAndOfAnotherAlgorithmStaysLegal()
    {
        var result = await AnalyzerHarness.RunAsync(LegalHashes, Scope());

        await AssertReportedAsync(result, LegalHashes);
    }

    [Test]
    public async Task OnlyTheUtf8HashOwnerMayHashConvertedText()
    {
        var scope = Scope((BoundedBufferAndArrayPoolRule.Utf8HashOwners, ["Fixture.Digest"]));

        var result = await AnalyzerHarness.RunAsync(HashOwners, scope);

        await Assert.That(result.CompilerErrors).IsEmpty();
        await Assert.That(result.Ids).IsEquivalentTo([Buffer]);
        await Assert.That(Message(result.Diagnostics[0])).Contains("is raw buffer plumbing in Other");
    }

    [Test]
    public async Task ACallOfTensorCosineSimilarityIsRejectedOutsideItsOwner()
    {
        var scope = Scope((BoundedBufferAndArrayPoolRule.CosineOwners, ["Fixture.VectorOwner"]));

        var result = await AnalyzerHarness.RunAsync(Cosines, scope);

        await AssertReportedAsync(
            result,
            Cosines,
            new Expected(Buffer, "Wrap(float[] left", "'TensorPrimitives.CosineSimilarity' is raw buffer plumbing in Similarity", CosineDropIn),
            new Expected(Buffer, "Metric Group()", "'TensorPrimitives.CosineSimilarity'", CosineDropIn));
    }

    /// <summary>
    /// A cache, a builder and a scheduler of the cache package are each reported where they are created. A call on
    /// the cache interface, a type in a namespace that only resembles the package and a framework collection stay
    /// legal, and the owner and its nested types are exempt.
    /// </summary>
    [Test]
    public async Task ACacheBuiltInPlaceIsRejectedOutsideItsOwner()
    {
        var scope = Scope((BoundedBufferAndArrayPoolRule.CacheOwners, ["Fixture.CacheOwner"]));

        var result = await AnalyzerHarness.RunAsync(Caches, scope);

        await AssertReportedAsync(
            result,
            Caches,
            new Expected(Buffer, "direct = new(64)", "'new ConcurrentLru<string, int>' is raw buffer plumbing in Registry", CacheDropIn),
            new Expected(Buffer, "new ConcurrentLfuBuilder<string, int>()", "'new ConcurrentLfuBuilder<string, int>'", CacheDropIn),
            new Expected(Buffer, ".WithScheduler(new ForegroundScheduler())", "'new ForegroundScheduler'", CacheDropIn));
    }

    /// <summary>Without an owner in the list, the type that plays the owner is reported like every other type.</summary>
    [Test]
    public async Task OnlyACacheOwnerOfTheExactNameMayConstructACache()
    {
        var scope = Scope((BoundedBufferAndArrayPoolRule.CacheOwners, ["Fixture.Other"]));

        var result = await AnalyzerHarness.RunAsync(Caches, scope);

        await Assert.That(result.CompilerErrors).IsEmpty();
        await Assert.That(result.Ids).IsEquivalentTo([Buffer, Buffer, Buffer, Buffer, Buffer]);
        await Assert.That(result.Diagnostics.Select(Message))
            .Contains(message => message.Contains("is raw buffer plumbing in CacheOwner", StringComparison.Ordinal));
        await Assert.That(result.Diagnostics.Select(Message))
            .Contains(message => message.Contains("is raw buffer plumbing in Nested", StringComparison.Ordinal));
    }

    /// <summary>Raw MemoryCache/FusionCache construction and DI/serializer bypasses are rejected outside fusionCacheOwners, with strict isolation from cacheOwners.</summary>
    [Test]
    public async Task RawMemoryCacheAndFusionCacheAreRejectedOutsideFusionCacheOwners()
    {
        const string source = """
            namespace BitFaster.Caching.Lru
            {
                public class ConcurrentLru<TKey, TValue>
                {
                }
            }

            namespace Microsoft.Extensions.Caching.Memory
            {
                public class MemoryCache
                {
                }
            }

            namespace Microsoft.Extensions.DependencyInjection
            {
                public interface IServiceCollection
                {
                }

                public static class MemoryCacheServiceCollectionExtensions
                {
                    public static IServiceCollection AddMemoryCache(this IServiceCollection services) => services;
                }

                public static class FusionCacheServiceCollectionExtensions
                {
                    public static ZiggyCreatures.Caching.Fusion.IFusionCacheBuilder AddFusionCache(this IServiceCollection services) => null!;
                }
            }

            namespace ZiggyCreatures.Caching.Fusion
            {
                public class FusionCache
                {
                }

                public interface IFusionCacheBuilder
                {
                }

                public static class FusionCacheSerializerExtensions
                {
                    public static IFusionCacheBuilder WithSystemTextJsonSerializer(this IFusionCacheBuilder builder) => builder;
                }
            }

            namespace Fixture
            {
                using BitFaster.Caching.Lru;
                using Microsoft.Extensions.Caching.Memory;
                using Microsoft.Extensions.DependencyInjection;
                using ZiggyCreatures.Caching.Fusion;

                public sealed class Unauthorized
                {
                    public MemoryCache MakeMemory() => new MemoryCache();

                    public FusionCache MakeFusion() => new FusionCache();

                    public void Wire(IServiceCollection services)
                    {
                        services.AddMemoryCache();
                        services.AddFusionCache().WithSystemTextJsonSerializer();
                    }
                }

                public sealed class BoundedCacheOwner
                {
                    public ConcurrentLru<string, int> MakeBitFaster() => new ConcurrentLru<string, int>();

                    public MemoryCache CrossAccessMemory() => new MemoryCache();
                }

                public sealed class FusionOwner
                {
                    public MemoryCache MakeMemory() => new MemoryCache();

                    public FusionCache MakeFusion() => new FusionCache();

                    public void Wire(IServiceCollection services)
                    {
                        services.AddMemoryCache();
                        services.AddFusionCache().WithSystemTextJsonSerializer();
                    }

                    public ConcurrentLru<string, int> CrossAccessBitFaster() => new ConcurrentLru<string, int>();
                }
            }
            """;

        var scope = Scope(
            (BoundedBufferAndArrayPoolRule.CacheOwners, ["Fixture.BoundedCacheOwner"]),
            (BoundedBufferAndArrayPoolRule.FusionCacheOwners, ["Fixture.FusionOwner"]));

        var result = await AnalyzerHarness.RunAsync(source, scope);

        await AssertReportedAsync(
            result,
            source,
            new Expected(Buffer, "MakeMemory() => new MemoryCache()", "'new MemoryCache' is raw buffer plumbing in Unauthorized", ManagedCacheDropIn),
            new Expected(Buffer, "MakeFusion() => new FusionCache()", "'new FusionCache' is raw buffer plumbing in Unauthorized", ManagedCacheDropIn),
            new Expected(Buffer, "services.AddMemoryCache()", "'MemoryCacheServiceCollectionExtensions.AddMemoryCache' is raw buffer plumbing in Unauthorized", ManagedCacheDropIn),
            new Expected(Buffer, "services.AddFusionCache()", "'FusionCacheServiceCollectionExtensions.AddFusionCache' is raw buffer plumbing in Unauthorized", ManagedCacheDropIn),
            new Expected(Buffer, "WithSystemTextJsonSerializer()", "'FusionCacheSerializerExtensions.WithSystemTextJsonSerializer' is raw buffer plumbing in Unauthorized", ManagedCacheDropIn),
            new Expected(Buffer, "CrossAccessMemory() => new MemoryCache()", "'new MemoryCache' is raw buffer plumbing in BoundedCacheOwner", ManagedCacheDropIn),
            new Expected(Buffer, "CrossAccessBitFaster() => new ConcurrentLru<string, int>()", "'new ConcurrentLru<string, int>' is raw buffer plumbing in FusionOwner", CacheDropIn));
    }

    [Test]
    public async Task ARawHttpBodyReadIsRejectedUnderTheHttpBoundaryId()
    {
        var result = await AnalyzerHarness.RunAsync(HttpBodies, HttpScope(), productReferences: true);

        await AssertReportedAsync(
            result,
            HttpBodies,
            new Expected(Http, "Reader(HttpContext context)", "'HttpRequest.BodyReader' bypasses the HTTP/2 boundary in Bodies", HttpDropIn),
            new Expected(Http, "StreamAsync(", "'HttpContent.ReadAsStreamAsync' bypasses the HTTP/2 boundary", HttpDropIn),
            new Expected(Http, "BytesAsync(", "'HttpContent.ReadAsByteArrayAsync'", HttpDropIn),
            new Expected(Http, "TextAsync(", "'HttpContent.ReadAsStringAsync'", HttpDropIn),
            new Expected(Http, "Sync(HttpContent content)", "'HttpContent.ReadAsStream'", HttpDropIn),
            new Expected(Http, "Group(HttpContent content)", "'HttpContent.ReadAsStringAsync'", HttpDropIn));
    }

    [Test]
    public async Task AShortcutThatReadsAWholeResponseWithoutALimitIsRejected()
    {
        var result = await AnalyzerHarness.RunAsync(HttpShortcuts, HttpScope(), productReferences: true);

        await AssertReportedAsync(
            result,
            HttpShortcuts,
            new Expected(Http, " JsonAsync<T>(", "'HttpContent.ReadFromJsonAsync' bypasses the HTTP/2 boundary in Shortcuts", HttpDropIn),
            new Expected(Http, "StaticJsonAsync<T>(", "'HttpContent.ReadFromJsonAsync'", HttpDropIn),
            new Expected(Http, "FetchJsonAsync<T>(", "'HttpClient.GetFromJsonAsync'", HttpDropIn),
            new Expected(Http, " ItemsAsync<T>(", "'HttpContent.ReadFromJsonAsAsyncEnumerable'", HttpDropIn),
            new Expected(Http, "FetchItemsAsync<T>(", "'HttpClient.GetFromJsonAsAsyncEnumerable'", HttpDropIn),
            new Expected(Http, "RemoveAsync<T>(", "'HttpClient.DeleteFromJsonAsync'", HttpDropIn),
            new Expected(Http, "RemoveGroup(HttpClient", "'HttpClient.DeleteFromJsonAsync'", HttpDropIn),
            new Expected(Http, "TextAsync(HttpClient", "'HttpClient.GetStringAsync'", HttpDropIn),
            new Expected(Http, "BytesAsync(RunnerClient", "'HttpClient.GetByteArrayAsync'", HttpDropIn),
            new Expected(Http, "StreamAsync(HttpClient", "'HttpClient.GetStreamAsync'", HttpDropIn),
            new Expected(Http, " Group(HttpClient", "'HttpClient.GetStringAsync'", HttpDropIn));
    }

    [Test]
    public async Task HttpMetadataTheResponseWriterAndAnotherBodyReaderStayLegal()
    {
        var result = await AnalyzerHarness.RunAsync(LegalHttp, HttpScope(), productReferences: true);

        await AssertReportedAsync(result, LegalHttp);
    }

    [Test]
    public async Task TheHttpBodyBanIsOffInAProjectThatItsListDoesNotName()
    {
        var result = await AnalyzerHarness.RunAsync(HttpBodies, Scope(), productReferences: true);

        await AssertReportedAsync(result, HttpBodies);
    }

    [Test]
    public async Task OnlyAnHttpBodyOwnerOfTheExactNameMayReadTheBody()
    {
        var scope = HttpScope((BoundedBufferAndArrayPoolRule.HttpBodyOwners, ["Fixture.BoundedIngress"]));

        var result = await AnalyzerHarness.RunAsync(HttpOwners, scope, productReferences: true);

        await Assert.That(result.CompilerErrors).IsEmpty();
        await Assert.That(result.Ids).IsEquivalentTo([Http]);
        await Assert.That(Line(result.Diagnostics[0])).IsEqualTo(LineOf(HttpOwners, "namespace Elsewhere") + 7);
    }

    /// <summary>P2: the unbounded <c>Length * 2</c> response read of <c>HttpRemoteContinuationBindings</c>.</summary>
    [Test]
    public async Task TheRuleCatchesTheUnboundedResponseReadOfHttpRemoteContinuationBindings()
    {
        var result = await AnalyzerHarness.RunAsync(RemoteContinuationBindings, HttpScope());

        await AssertReportedAsync(
            result,
            RemoteContinuationBindings,
            new Expected(Http, "response.Content.ReadAsStreamAsync(effectiveToken)", "'HttpContent.ReadAsStreamAsync' bypasses the HTTP/2 boundary in HttpRemoteContinuationBindings", HttpDropIn),
            new Expected(Buffer, "ArrayPool<byte>.Shared.Rent(4096)", "'ArrayPool<byte>.Shared.Rent'", LeaseDropIn),
            new Expected(Buffer, "while (true)", "'Stream.ReadAsync loop that grows its buffer with a larger Rent' is raw buffer plumbing in HttpRemoteContinuationBindings", StreamDropIn),
            new Expected(Buffer, "ArrayPool<byte>.Shared.Rent(rented.Length * 2)", "'ArrayPool<byte>.Shared.Rent'", LeaseDropIn),
            new Expected(Buffer, "ArrayPool<byte>.Shared.Return(rented);", "'ArrayPool<byte>.Shared.Return'", LeaseDropIn),
            new Expected(Buffer, "ArrayPool<byte>.Shared.Return(rented, clearArray: false)", "'ArrayPool<byte>.Shared.Return'", LeaseDropIn));
    }

    /// <summary>P2: <c>RuntimeCalendarEndpoints</c> reads <c>Request.BodyReader</c> and so passes by <c>BoundedIngress</c>.</summary>
    [Test]
    public async Task TheRuleCatchesTheBodyReaderOfRuntimeCalendarEndpoints()
    {
        var result = await AnalyzerHarness.RunAsync(RuntimeCalendarEndpoints, HttpScope(), productReferences: true);

        await AssertReportedAsync(
            result,
            RuntimeCalendarEndpoints,
            new Expected(Http, "var body = context.Request.BodyReader", "'HttpRequest.BodyReader' bypasses the HTTP/2 boundary in RuntimeCalendarEndpoints", HttpDropIn));
    }

    /// <summary>P2: the buffer writer clone of <c>JobHttpEndpoints.Ndjson.cs</c>.</summary>
    [Test]
    public async Task TheRuleCatchesTheBufferWriterCloneOfJobHttpEndpoints()
    {
        var result = await AnalyzerHarness.RunAsync(NdjsonArrayPoolBufferWriter, Scope());

        await AssertReportedAsync(
            result,
            NdjsonArrayPoolBufferWriter,
            new Expected(Buffer, "class NdjsonArrayPoolBufferWriter", "'NdjsonArrayPoolBufferWriter : IBufferWriter<byte>' is raw buffer plumbing in JobHttpEndpoints", WriterDropIn),
            new Expected(Buffer, "ArrayPool<byte>.Shared.Rent(initialCapacity)", "'ArrayPool<byte>.Shared.Rent'", LeaseDropIn),
            new Expected(Buffer, "ArrayPool<byte>.Shared.Return(toReturn)", "'ArrayPool<byte>.Shared.Return'", LeaseDropIn),
            new Expected(Buffer, "ArrayPool<byte>.Shared.Rent(nextSize)", "'ArrayPool<byte>.Shared.Rent'", LeaseDropIn),
            new Expected(Buffer, "ArrayPool<byte>.Shared.Return(this.buffer, clearArray: true)", "'ArrayPool<byte>.Shared.Return'", LeaseDropIn));
    }

    /// <summary>P2: the raw <c>PipeReader</c> line loop of <c>BifrostClient.Ndjson.cs</c>, with its search in a helper.</summary>
    [Test]
    public async Task TheRuleCatchesThePipeLineLoopOfBifrostClient()
    {
        var result = await AnalyzerHarness.RunAsync(ClientNdjsonLines, Scope(), productReferences: true);

        await AssertReportedAsync(
            result,
            ClientNdjsonLines,
            new Expected(Buffer, "while (true)", "'PipeReader.ReadAsync loop that frames on a newline byte' is raw buffer plumbing in BifrostClient", PipeDropIn));
    }

    /// <summary>
    /// P7: <c>ActionCalculusProofKernel.CollectDomainsForFormula</c> rented a slot array before a cancellation throw and
    /// outside the <see langword="try"/> of its callers, so the array leaked. The rule reports the rental itself.
    /// </summary>
    [Test]
    public async Task TheRuleCatchesTheLeakedRentalOfActionCalculusProofKernel()
    {
        var result = await AnalyzerHarness.RunAsync(ProofKernel, Scope());

        await AssertReportedAsync(
            result,
            ProofKernel,
            new Expected(Buffer, "rentedSlotByResource = ArrayPool<int>.Shared.Rent(", "'ArrayPool<int>.Shared.Rent' is raw buffer plumbing in ActionCalculusProofKernel", LeaseDropIn),
            new Expected(Buffer, "ArrayPool<int>.Shared.Rent(domainCount)", "'ArrayPool<int>.Shared.Rent'", LeaseDropIn),
            new Expected(Buffer, "ArrayPool<int>.Shared.Return(domainResourceIds)", "'ArrayPool<int>.Shared.Return'", LeaseDropIn));
    }

    /// <summary>P12: the heap-allocating UTF-8 SHA-256 of <c>ProducerSession</c> and the duplicate cosine call of the vector bench.</summary>
    [Test]
    public async Task TheRuleCatchesTheUtf8Sha256AndTheCosineCallOfThePlan()
    {
        var hashes = await AnalyzerHarness.RunAsync(ProducerSession, Scope());
        var cosine = await AnalyzerHarness.RunAsync(VectorSearch, Scope());

        await AssertReportedAsync(
            hashes,
            ProducerSession,
            new Expected(Buffer, "var deliveryId = new Guid(", "'SHA256.HashData over Encoding.GetBytes' is raw buffer plumbing in ProducerSession", HashDropIn),
            new Expected(Buffer, "Hash(string text)", "'SHA256.HashData over Encoding.GetBytes'", HashDropIn));
        await AssertReportedAsync(
            cosine,
            VectorSearch,
            new Expected(Buffer, "float similarity = TensorPrimitives.CosineSimilarity(", "'TensorPrimitives.CosineSimilarity' is raw buffer plumbing in VectorData", CosineDropIn));
    }

    /// <summary>
    /// A <c>#pragma</c> does not silence the rule, and a <c>[SuppressMessage]</c> does, so the guard reports each of
    /// them as the configuration diagnostic, which has no location for a suppression to cover. The guard reads the
    /// catalog, so it covers this rule and the wider body ban without a list of its own.
    /// </summary>
    [Test]
    public async Task ASourceSuppressionOfTheRuleIsItselfReported()
    {
        var pragma = $$"""
            using System.Buffers;

            namespace Fixture;

            public static class Quiet
            {
            #pragma warning disable {{Buffer}}
                public static byte[] Take() => ArrayPool<byte>.Shared.Rent(16);
            #pragma warning restore {{Buffer}}
            }
            """;
        var attribute = $$"""
            using System.Net.Http;
            using System.Threading.Tasks;

            namespace Fixture;

            public static class Quiet
            {
                [System.Diagnostics.CodeAnalysis.SuppressMessage("Bifrost.Conventions", "{{Http}}:Raw body")]
                public static Task<string> TextAsync(HttpContent content) => content.ReadAsStringAsync();
            }
            """;

        var pragmaResult = await AnalyzerHarness.RunAsync(pragma, Scope());
        var attributeResult = await AnalyzerHarness.RunAsync(attribute, HttpScope());

        await Assert.That(pragmaResult.CompilerErrors).IsEmpty();
        await Assert.That(attributeResult.CompilerErrors).IsEmpty();
        var pragmaOpen = pragmaResult.Diagnostics.Where(diagnostic => !diagnostic.IsSuppressed).ToList();
        var attributeOpen = attributeResult.Diagnostics.Where(diagnostic => !diagnostic.IsSuppressed).ToList();
        await Assert.That(pragmaOpen.Select(diagnostic => diagnostic.Id)).IsEquivalentTo([BfiCatalog.Bfi000, Buffer]);
        await Assert.That(Message(pragmaOpen.Single(diagnostic => diagnostic.Id == BfiCatalog.Bfi000))).Contains("disables " + Buffer + " with #pragma");
        await Assert.That(attributeOpen.Select(diagnostic => diagnostic.Id)).IsEquivalentTo([BfiCatalog.Bfi000]);
        await Assert.That(Message(attributeOpen[0])).Contains("suppresses " + Http);
    }

    [Test]
    public async Task AFilledOwnersPropertyAndAnHttpProjectOutsideTheProjectsAreConfigurationErrors()
    {
        var owners = AnalyzerHarness.Scope(Buffer, """ "owners": ["Fixture.Raw"] """);
        var projects = Scope((BoundedBufferAndArrayPoolRule.HttpBodyProjects, ["Fixture.Other"]));

        var ownersResult = await AnalyzerHarness.RunAsync(RawPool, owners);
        var projectsResult = await AnalyzerHarness.RunAsync(RawPool, projects);

        await Assert.That(ownersResult.Ids).IsEquivalentTo([BfiCatalog.Bfi000, Buffer, Buffer]);
        await Assert.That(ownersResult.Diagnostics.Select(Message))
            .Contains(message => message.Contains("does not read 'owners'; name each owner in the list of its clause", StringComparison.Ordinal));
        await Assert.That(projectsResult.Ids).IsEquivalentTo([BfiCatalog.Bfi000, Buffer, Buffer]);
        await Assert.That(projectsResult.Diagnostics.Select(Message))
            .Contains(message => message.Contains("lists 'Fixture.Other' in 'httpBodyProjects' but not in 'projects'", StringComparison.Ordinal));
    }

    /// <summary>
    /// The repository scope activates the rule for every project under <c>src/</c> and applies the wider body ban to
    /// exactly those projects, so a new product project fails here until both lists name it. The projects of the
    /// rule beyond <c>src/</c> are the tools, samples and benchmarks of Ring 3.
    /// </summary>
    [Test]
    public async Task TheRepositoryScopeCoversEveryProductProjectAndBansTheRawHttpBodyInEachOfThem()
    {
        var rule = RepositoryRule();
        var product = Directory.EnumerateFiles(Path.Combine(RepoRoot.Path, "src"), "*.csproj", SearchOption.AllDirectories)
            .Where(path => !path.Split(Path.DirectorySeparatorChar, Path.AltDirectorySeparatorChar).Any(part => part is "bin" or "obj" or "node_modules"))
            .Select(path => Path.GetFileNameWithoutExtension(path))
            .Order(StringComparer.Ordinal)
            .ToList();

        await Assert.That(rule.List(BoundedBufferAndArrayPoolRule.HttpBodyProjects).Order(StringComparer.Ordinal).ToList()).IsEquivalentTo(product);
        await Assert.That(product.Except(rule.Projects, StringComparer.Ordinal).ToList()).IsEmpty();
        await Assert.That(rule.Projects.Length).IsGreaterThan(product.Count);
        await Assert.That(rule.Owners).IsEmpty();
    }

    /// <summary>
    /// An owner in the scope file is a full type name, and a name that no source declares exempts nothing. The check
    /// finds the declaration of each owner in the shared sources or in the server, so a renamed primitive fails here
    /// and not as a wave of diagnostics in every project.
    /// </summary>
    [Test]
    public async Task EveryOwnerOfTheRepositoryScopeIsADeclaredType()
    {
        var rule = RepositoryRule();
        var sources = SharedOwnerRoots
            .SelectMany(root => Directory.EnumerateFiles(Path.Combine(RepoRoot.Path, root), "*.cs", SearchOption.AllDirectories))
            .Where(path => !path.Split(Path.DirectorySeparatorChar, Path.AltDirectorySeparatorChar).Any(part => part is "bin" or "obj"))
            .Select(File.ReadAllText)
            .ToList();
        var owners = BoundedBufferAndArrayPoolRule.ListNames
            .Where(name => name != BoundedBufferAndArrayPoolRule.HttpBodyProjects)
            .SelectMany(name => rule.List(name))
            .Distinct(StringComparer.Ordinal)
            .ToList();

        var undeclared = owners.Where(owner => !sources.Any(source => Declares(source, owner))).ToList();

        await Assert.That(owners.Count).IsGreaterThanOrEqualTo(10);
        await Assert.That(undeclared).IsEmpty();
        foreach (var name in BoundedBufferAndArrayPoolRule.ListNames)
        {
            await Assert.That(rule.List(name)).IsNotEmpty().Because(name);
        }
    }

    /// <summary>
    /// Under the real scope entry a product project gets both ids, a Ring 3 tool gets the buffer rule alone, a test
    /// project gets neither, and the real owner names exempt a type of that exact name.
    /// </summary>
    [Test]
    public async Task TheRepositoryScopeReportsBothIdsInAProductProjectAndTheBufferIdAloneInATool()
    {
        const string source = """
            namespace Bifrost.Buffers
            {
                using System.Buffers;

                internal struct PooledArrayLease<T>
                {
                    public static T[] Rent(int length) => ArrayPool<T>.Shared.Rent(length);
                }
            }

            namespace Bifrost.Probe
            {
                using System.Buffers;
                using System.Net.Http;
                using System.Threading.Tasks;

                internal static class Probe
                {
                    public static byte[] Take() => ArrayPool<byte>.Shared.Rent(16);

                    public static Task<string> TextAsync(HttpContent content) => content.ReadAsStringAsync();
                }
            }
            """;

        var product = await RunRealAsync(source, "Bifrost.Client");
        var tool = await RunRealAsync(source, "BifrostBench");
        var test = await RunRealAsync(source, "Bifrost.Tests");

        await Assert.That(product.CompilerErrors).IsEmpty();
        await Assert.That(product.Ids).IsEquivalentTo([Buffer, Http]);
        await Assert.That(tool.Ids).IsEquivalentTo([Buffer]);
        await Assert.That(test.Ids).IsEmpty();
    }

    [Test]
    public async Task AddStackExchangeRedisCacheAndSerializeToUtf8BytesDigestRoundTripsAndStaticTypeStringCachesAreRejected()
    {
        const string source = """
            namespace Microsoft.Extensions.DependencyInjection
            {
                using System;

                public interface IServiceCollection { }

                public static class StackExchangeRedisCacheServiceCollectionExtensions
                {
                    public static IServiceCollection AddStackExchangeRedisCache(
                        this IServiceCollection services,
                        Action<object> setupAction) => services;
                }
            }

            namespace Bifrost.Buffers
            {
                using System;

                internal static class Utf8Sha256
                {
                    public static string HexLower(ReadOnlySpan<byte> utf8) => utf8.Length.ToString();
                }
            }

            namespace Fixture
            {
                using System;
                using System.Collections.Concurrent;
                using System.Security.Cryptography;
                using System.Text.Json;
                using Bifrost.Buffers;
                using Microsoft.Extensions.DependencyInjection;

                public sealed class BrokenConsumer
                {
                    private static readonly ConcurrentDictionary<Type, string> BrokenTypeMap = new();
                    private static readonly ConcurrentDictionary<(Type Owner, string Name), int> BrokenTupleMap = new();
                    private static readonly ConcurrentDictionary<Guid, int> LegalInFlightGuidMap = new();
                    private readonly ConcurrentDictionary<string, int> legalInstanceMap = new();

                    public static IServiceCollection Wire(IServiceCollection services) =>
                        services.AddStackExchangeRedisCache(static _ => { });

                    public static string DirectJsonDigest(object value) =>
                        Utf8Sha256.HexLower(JsonSerializer.SerializeToUtf8Bytes(value));

                    public static string LocalJsonDigest(object value)
                    {
                        byte[] bytes = JsonSerializer.SerializeToUtf8Bytes(value);
                        return Utf8Sha256.HexLower(bytes);
                    }

                    public static byte[] LocalSha256Digest(object value)
                    {
                        var bytes = JsonSerializer.SerializeToUtf8Bytes(value);
                        return SHA256.HashData(bytes);
                    }

                    public static (byte[] Payload, string Digest) LegalPersistedAndHashed(object value)
                    {
                        byte[] raw = JsonSerializer.SerializeToUtf8Bytes(value);
                        return (raw, Utf8Sha256.HexLower(raw));
                    }

                    public int Touch() =>
                        BrokenTypeMap.Count + BrokenTupleMap.Count + LegalInFlightGuidMap.Count + this.legalInstanceMap.Count;
                }

                public static class DeclaredRegistryOwner
                {
                    private static readonly ConcurrentDictionary<string, int> AllowedRegistry = new();

                    public static int Count => AllowedRegistry.Count;
                }
            }
            """;

        var scope = HttpScope((BoundedBufferAndArrayPoolRule.StaticMapOwners, ["Fixture.DeclaredRegistryOwner"]));
        var result = await AnalyzerHarness.RunAsync(source, scope);

        await Assert.That(result.CompilerErrors).IsEmpty();
        await Assert.That(result.Ids).IsEquivalentTo([
            Buffer,
            Buffer,
            Buffer,
            Buffer,
            Buffer,
            Buffer,
        ]);
    }

    private static string Scope(params (string List, string[] Entries)[] lists) =>
        AnalyzerHarness.Scope(
            Buffer,
            "\"lists\": { " + string.Join(", ", lists.Select(list => "\"" + list.List + "\": [" + string.Join(", ", list.Entries.Select(entry => "\"" + entry + "\"")) + "]")) + " }");

    private static string HttpScope(params (string List, string[] Entries)[] lists) =>
        Scope([.. lists, (BoundedBufferAndArrayPoolRule.HttpBodyProjects, [AnalyzerHarness.Project])]);

    private static RuleScope RepositoryRule()
    {
        var problems = ScopeFile.TryParse(RepositoryScope.Text, knownProjects: null, out var scope);
        if (problems.Count != 0 || scope is null)
        {
            throw new InvalidOperationException("The repository scope file is invalid: " + string.Join("; ", problems));
        }

        return scope.Rules[Buffer];
    }

    private static async Task<FixtureResult> RunRealAsync(string source, string project)
    {
        var rules = JsonNode.Parse(RepositoryScope.Text)?["rules"] ?? throw new InvalidOperationException("The repository scope file has no rules.");
        var entry = rules[Buffer]?.DeepClone() ?? throw new InvalidOperationException("The repository scope file has no entry for the rule.");
        var scope = new JsonObject { ["rules"] = new JsonObject { [Buffer] = entry } }.ToJsonString();
        return await AnalyzerHarness.RunAsync(
            source,
            scope,
            exceptions: File.ReadAllText(RepoRoot.File(ExceptionFile.RelativePath)),
            sourcePath: "src/" + project + "/Probe.cs",
            assemblyName: project);
    }

    private static bool Declares(string source, string owner)
    {
        var dot = owner.LastIndexOf('.');
        var tick = owner.IndexOf('`', StringComparison.Ordinal);
        var space = owner[..dot];
        var name = tick < 0 ? owner[(dot + 1)..] : owner[(dot + 1)..tick];
        return source.Contains("namespace " + space + ";", StringComparison.Ordinal)
            && Regex.IsMatch(source, @"\b(class|struct|record)\s+" + Regex.Escape(name) + @"\b", RegexOptions.CultureInvariant, TimeSpan.FromSeconds(5));
    }

    private static async Task AssertReportedAsync(FixtureResult result, string source, params Expected[] expected)
    {
        var described = string.Join(" | ", result.Diagnostics.Select(diagnostic => diagnostic.Id + "@" + Line(diagnostic) + " " + Message(diagnostic)));
        var actual = result.Diagnostics.Select(diagnostic => diagnostic.Id + "@" + Line(diagnostic)).Order(StringComparer.Ordinal).ToList();
        var wanted = expected.Select(item => item.Id + "@" + LineOf(source, item.Marker)).Order(StringComparer.Ordinal).ToList();
        var unmatched = expected
            .Where(item => !result.Diagnostics.Any(diagnostic =>
                diagnostic.Id == item.Id
                && Line(diagnostic) == LineOf(source, item.Marker)
                && Message(diagnostic).Contains(item.Symbol, StringComparison.Ordinal)
                && Message(diagnostic).Contains(item.DropIn, StringComparison.Ordinal)))
            .Select(item => item.Marker)
            .ToList();

        await Assert.That(result.CompilerErrors).IsEmpty();
        await Assert.That(actual).IsEquivalentTo(wanted).Because(described);
        await Assert.That(unmatched).IsEmpty().Because(described);
    }

    private static string Message(Diagnostic diagnostic) => diagnostic.GetMessage(CultureInfo.InvariantCulture);

    private static int Line(Diagnostic diagnostic) => diagnostic.Location.GetLineSpan().StartLinePosition.Line + 1;

    private static int LineOf(string source, string marker)
    {
        var at = source.IndexOf(marker, StringComparison.Ordinal);
        if (at < 0)
        {
            throw new InvalidOperationException("The fixture does not hold the marker '" + marker + "'.");
        }

        return source.AsSpan(0, at).Count('\n') + 1;
    }

    /// <summary>One expected diagnostic of a fixture.</summary>
    /// <param name="Id">The diagnostic id.</param>
    /// <param name="Marker">Source text that is unique in the fixture and starts on the reported line.</param>
    /// <param name="Symbol">The part of the message that names the banned use and its place.</param>
    /// <param name="DropIn">The part of the message that names the drop-in.</param>
    private sealed record Expected(string Id, string Marker, string Symbol, string DropIn);
}
