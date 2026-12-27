"""Paired ABBA benchmark campaign for ConcurrentPriorityQueue (June vs Pre-Change Baseline vs Candidate).

Compiles clean Release binaries without BIFROST_TEST_HOOKS and executes palindromic ABBA blocks across:
1. Multi-thread throughput (UniformMixed5050, SplitProducerConsumer, NarrowKeyRange, Drain) for C in {0, 16}.
2. Single-thread Enqueue+Dequeue pair latency & 0 B/op allocation checks across populations {10, 1k, 100k, 1M}
   for (int, int), (string, long), (int, DispatchRank-like 16B struct), and (64B struct, long).
3. Specialized probes: Empty TryDequeue verification scan, TryDequeueBestObserved, IsEmpty, and Bounded(65536) 16/32T.
"""

from __future__ import annotations

import argparse
import csv
import json
import os
from pathlib import Path
import shutil
from statistics import median
import subprocess
import tempfile

JUNE_SHA = "d34535187b6724e851e5e4fee8bf48305b989f5f"
ROOT = Path(__file__).resolve().parents[2]
QUEUE_DIR = "src/Bifrost/Concurrency"
OLD_QUEUE_DIR = "contracts/Concurrency"

CSPROJ = """<Project Sdk="Microsoft.NET.Sdk">
  <PropertyGroup>
    <OutputType>Exe</OutputType>
    <TargetFramework>net10.0</TargetFramework>
    <ImplicitUsings>enable</ImplicitUsings>
    <Nullable>enable</Nullable>
    <AllowUnsafeBlocks>true</AllowUnsafeBlocks>
    <Optimize>true</Optimize>
    <TieredPGO>false</TieredPGO>
  </PropertyGroup>
</Project>
"""

BENCH_PROGRAM = r"""
using System.Diagnostics;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using Bifrost.Benchmarks.Concurrency;
using Bifrost.Concurrency;

string mode = args[0]; // "throughput" or "latency"
string direction = args.Length > 1 ? args[1] : "up";
double windowSec = args.Length > 2 ? double.Parse(args[2], System.Globalization.CultureInfo.InvariantCulture) : 1.0;

if (mode == "throughput")
{
    RunThroughput(direction, TimeSpan.FromSeconds(windowSec));
}
else if (mode == "latency")
{
    RunLatency(direction);
}
else if (mode == "probes")
{
    RunProbes(direction, TimeSpan.FromSeconds(windowSec));
}
else if (mode == "sota")
{
    RunSota(direction, TimeSpan.FromSeconds(windowSec));
}
else
{
    throw new ArgumentException($"Unknown mode: {mode}");
}

static void RunThroughput(string direction, TimeSpan window)
{
    var runner = new ThroughputRunner();
    (ThroughputWorkload Workload, int Buffer, int Threads)[] cases =
    [
        (ThroughputWorkload.UniformMixed5050, 0, 1),
        (ThroughputWorkload.UniformMixed5050, 0, 4),
        (ThroughputWorkload.UniformMixed5050, 0, 16),
        (ThroughputWorkload.UniformMixed5050, 0, 32),
        (ThroughputWorkload.UniformMixed5050, 16, 1),
        (ThroughputWorkload.UniformMixed5050, 16, 16),
        (ThroughputWorkload.UniformMixed5050, 16, 32),
        (ThroughputWorkload.SplitProducerConsumer, 0, 16),
        (ThroughputWorkload.SplitProducerConsumer, 0, 32),
        (ThroughputWorkload.NarrowKeyRange, 0, 16),
        (ThroughputWorkload.NarrowKeyRange, 0, 32),
        (ThroughputWorkload.NarrowKeyRange, 16, 32),
        (ThroughputWorkload.Drain, 0, 1),
        (ThroughputWorkload.Drain, 0, 16),
        (ThroughputWorkload.Drain, 0, 32),
        (ThroughputWorkload.Drain, 16, 32),
    ];

    if (direction == "down") Array.Reverse(cases);

    // Warmup
    _ = runner.Run(ThroughputTarget.MultiQueueRelaxed, ThroughputWorkload.UniformMixed5050, 4, TimeSpan.FromMilliseconds(150), stickiness: 1, bufferCapacity: 0);
    _ = runner.Run(ThroughputTarget.MultiQueueRelaxed, ThroughputWorkload.UniformMixed5050, 4, TimeSpan.FromMilliseconds(150), stickiness: 1, bufferCapacity: 16);

    foreach (var (wl, buf, threads) in cases)
    {
        var res = runner.Run(ThroughputTarget.MultiQueueRelaxed, wl, threads, window, stickiness: 1, bufferCapacity: buf);
        Console.WriteLine($"throughput,{wl}_C{buf}_T{threads},Mops,{res.OpsPerSecond / 1e6:F4},0");
    }
}

static void RunLatency(string direction)
{
    int[] pops = [10, 1_000, 100_000, 1_000_000];
    if (direction == "down") Array.Reverse(pops);

    string[] payloads = new string[4096];
    for (int i = 0; i < payloads.Length; i++) payloads[i] = $"item-{i}";

    foreach (int pop in pops)
    {
        MeasureIntPair(pop, 0, 1);
        MeasureIntPair(pop, 16, 1);
        MeasureIntPair(pop, 0, 4);
        MeasureRefPair(pop, 0, payloads);
        MeasureRefPair(pop, 16, payloads);
        if (pop is 1_000 or 100_000)
        {
            MeasureRankPair(pop, 0);
            MeasureRankPair(pop, 16);
            MeasureLargeStructPair(pop, 0);
            MeasureLargeStructPair(pop, 16);
        }
    }
}

static void MeasureIntPair(int pop, int buffer, int stickiness)
{
    var q = CreateBenchQueue<int, int>(buffer: buffer, stickiness: stickiness);
    var rng = new Random(42 + pop);
    for (int i = 0; i < pop; i++) q.Enqueue(i, rng.Next());

    int batchOps = pop >= 1_000_000 ? 8192 : 16384;
    for (int w = 0; w < 4; w++)
    {
        for (int i = 0; i < batchOps; i++)
        {
            q.Enqueue(i, (i * 2654435761u).GetHashCode());
            q.TryDequeue(out _, out _);
        }
    }

    double[] samples = new double[11];
    long allocBefore = GC.GetAllocatedBytesForCurrentThread();
    uint state = 0x12345678u;
    for (int b = 0; b < samples.Length; b++)
    {
        long t0 = Stopwatch.GetTimestamp();
        for (int i = 0; i < batchOps; i++)
        {
            state ^= state << 13;
            state ^= state >> 17;
            state ^= state << 5;
            q.Enqueue(i, (int)(state & 0x7FFFFFFFu));
            q.TryDequeue(out _, out _);
        }
        long t1 = Stopwatch.GetTimestamp();
        samples[b] = (t1 - t0) * 1e9 / Stopwatch.Frequency / batchOps;
    }
    long allocAfter = GC.GetAllocatedBytesForCurrentThread();
    Array.Sort(samples);
    double bytesPerPair = (double)(allocAfter - allocBefore) / (samples.Length * batchOps);
    Console.WriteLine($"latency,Int_Pop{pop}_C{buffer}_S{stickiness},ns,{samples[samples.Length / 2]:F3},{bytesPerPair}");
}

static void MeasureRefPair(int pop, int buffer, string[] payloads)
{
    var q = CreateBenchQueue<string, long>(buffer: buffer);
    var rng = new Random(99 + pop);
    for (int i = 0; i < pop; i++) q.Enqueue(payloads[i & 4095], rng.NextInt64(0, long.MaxValue));

    int batchOps = pop >= 1_000_000 ? 8192 : 16384;
    for (int w = 0; w < 4; w++)
    {
        for (int i = 0; i < batchOps; i++)
        {
            q.Enqueue(payloads[i & 4095], i * 2654435761L);
            q.TryDequeue(out _, out _);
        }
    }

    double[] samples = new double[11];
    long allocBefore = GC.GetAllocatedBytesForCurrentThread();
    ulong state = 0x9E3779B97F4A7C15UL;
    for (int b = 0; b < samples.Length; b++)
    {
        long t0 = Stopwatch.GetTimestamp();
        for (int i = 0; i < batchOps; i++)
        {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            q.Enqueue(payloads[i & 4095], (long)(state & 0x7FFFFFFFFFFFFFFFUL));
            q.TryDequeue(out _, out _);
        }
        long t1 = Stopwatch.GetTimestamp();
        samples[b] = (t1 - t0) * 1e9 / Stopwatch.Frequency / batchOps;
    }
    long allocAfter = GC.GetAllocatedBytesForCurrentThread();
    Array.Sort(samples);
    double bytesPerPair = (double)(allocAfter - allocBefore) / (samples.Length * batchOps);
    Console.WriteLine($"latency,Ref_Pop{pop}_C{buffer}_S1,ns,{samples[samples.Length / 2]:F3},{bytesPerPair}");
}

static void MeasureRankPair(int pop, int buffer)
{
    var q = CreateBenchQueue<int, Rank16>(buffer: buffer);
    var rng = new Random(77 + pop);
    for (int i = 0; i < pop; i++) q.Enqueue(i, new Rank16(rng.NextInt64(0, 1_000_000_000L), i));

    int batchOps = 16384;
    for (int w = 0; w < 4; w++)
    {
        for (int i = 0; i < batchOps; i++)
        {
            q.Enqueue(i, new Rank16(i * 17L, i));
            q.TryDequeue(out _, out _);
        }
    }

    double[] samples = new double[11];
    long allocBefore = GC.GetAllocatedBytesForCurrentThread();
    uint state = 0xCAFEBABEu;
    long seq = pop;
    for (int b = 0; b < samples.Length; b++)
    {
        long t0 = Stopwatch.GetTimestamp();
        for (int i = 0; i < batchOps; i++)
        {
            state ^= state << 13;
            state ^= state >> 17;
            state ^= state << 5;
            q.Enqueue(i, new Rank16(state & 0x3FFFFFFFu, ++seq));
            q.TryDequeue(out _, out _);
        }
        long t1 = Stopwatch.GetTimestamp();
        samples[b] = (t1 - t0) * 1e9 / Stopwatch.Frequency / batchOps;
    }
    long allocAfter = GC.GetAllocatedBytesForCurrentThread();
    Array.Sort(samples);
    double bytesPerPair = (double)(allocAfter - allocBefore) / (samples.Length * batchOps);
    Console.WriteLine($"latency,Rank16_Pop{pop}_C{buffer}_S1,ns,{samples[samples.Length / 2]:F3},{bytesPerPair}");
}

static void MeasureLargeStructPair(int pop, int buffer)
{
    var q = CreateBenchQueue<WorkPayload64, long>(buffer: buffer);
    var rng = new Random(123 + pop);
    var samplePayload = new WorkPayload64(1, 2, 3, 4, 5, 6, 7, 8);
    for (int i = 0; i < pop; i++) q.Enqueue(samplePayload, rng.NextInt64(0, long.MaxValue));

    int batchOps = 16384;
    for (int w = 0; w < 4; w++)
    {
        for (int i = 0; i < batchOps; i++)
        {
            q.Enqueue(samplePayload, i * 31L);
            q.TryDequeue(out _, out _);
        }
    }

    double[] samples = new double[11];
    long allocBefore = GC.GetAllocatedBytesForCurrentThread();
    ulong state = 0xABCDEF0123456789UL;
    for (int b = 0; b < samples.Length; b++)
    {
        long t0 = Stopwatch.GetTimestamp();
        for (int i = 0; i < batchOps; i++)
        {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            q.Enqueue(samplePayload, (long)(state & 0x7FFFFFFFFFFFFFFFUL));
            q.TryDequeue(out _, out _);
        }
        long t1 = Stopwatch.GetTimestamp();
        samples[b] = (t1 - t0) * 1e9 / Stopwatch.Frequency / batchOps;
    }
    long allocAfter = GC.GetAllocatedBytesForCurrentThread();
    Array.Sort(samples);
    double bytesPerPair = (double)(allocAfter - allocBefore) / (samples.Length * batchOps);
    Console.WriteLine($"latency,Payload64_Pop{pop}_C{buffer}_S1,ns,{samples[samples.Length / 2]:F3},{bytesPerPair}");
}

static void RunProbes(string direction, TimeSpan window)
{
    // 1. Empty TryDequeue verification scan latency
    {
        var q = new ConcurrentPriorityQueue<int, int>();
        for (int w = 0; w < 2000; w++) q.TryDequeue(out _, out _);
        int ops = 16384;
        double[] samples = new double[9];
        for (int b = 0; b < samples.Length; b++)
        {
            long t0 = Stopwatch.GetTimestamp();
            for (int i = 0; i < ops; i++) q.TryDequeue(out _, out _);
            long t1 = Stopwatch.GetTimestamp();
            samples[b] = (t1 - t0) * 1e9 / Stopwatch.Frequency / ops;
        }
        Array.Sort(samples);
        Console.WriteLine($"probe,EmptyTryDequeueScan,ns,{samples[samples.Length / 2]:F3},0");
    }

    // 2. Empty IsEmpty latency
    {
        var q = new ConcurrentPriorityQueue<int, int>();
        int acc = 0;
        for (int w = 0; w < 4000; w++) if (q.IsEmpty) acc++;
        int ops = 65536;
        double[] samples = new double[9];
        for (int b = 0; b < samples.Length; b++)
        {
            long t0 = Stopwatch.GetTimestamp();
            for (int i = 0; i < ops; i++) if (q.IsEmpty) acc++;
            long t1 = Stopwatch.GetTimestamp();
            samples[b] = (t1 - t0) * 1e9 / Stopwatch.Frequency / ops;
        }
        GC.KeepAlive(acc);
        Array.Sort(samples);
        Console.WriteLine($"probe,EmptyIsEmptyCheck,ns,{samples[samples.Length / 2]:F3},0");
    }

    // 3. BestObserved / DequeueMin pair latency (sparse pop=16 & dense pop=4096)
    foreach (int pop in new[] { 16, 4096 })
    {
        var q = new ConcurrentPriorityQueue<int, int>();
        var rng = new Random(555 + pop);
        for (int i = 0; i < pop; i++) q.Enqueue(i, rng.Next());
        for (int w = 0; w < 2000; w++) { q.Enqueue(w, w); BestObservedCompat.TryDequeueBest(q, out _, out _); }
        int ops = 8192;
        double[] samples = new double[9];
        uint state = 0x55AA55AAu;
        for (int b = 0; b < samples.Length; b++)
        {
            long t0 = Stopwatch.GetTimestamp();
            for (int i = 0; i < ops; i++)
            {
                state ^= state << 13; state ^= state >> 17; state ^= state << 5;
                q.Enqueue(i, (int)(state & 0x7FFFFFFFu));
                BestObservedCompat.TryDequeueBest(q, out _, out _);
            }
            long t1 = Stopwatch.GetTimestamp();
            samples[b] = (t1 - t0) * 1e9 / Stopwatch.Frequency / ops;
        }
        Array.Sort(samples);
        Console.WriteLine($"probe,BestObserved_Pop{pop},ns,{samples[samples.Length / 2]:F3},0");
    }

    // 4. Bounded queue 32-thread mixed throughput (Capacity = 131_072, prefill = 65_536)
    {
        var q = CreateBenchQueue<long, long>(buffer: 8, capacity: 131_072);
        var seedRng = new Random(777);
        for (int i = 0; i < 65_536; i++) q.TryEnqueue(i, seedRng.NextInt64(0, long.MaxValue));
        int threads = 32;
        using var barrier = new Barrier(threads + 1);
        long[] counts = new long[threads * 16];
        bool stop = false;
        Thread[] workers = new Thread[threads];
        for (int t = 0; t < threads; t++)
        {
            int idx = t;
            workers[t] = new Thread(() =>
            {
                ulong s = (ulong)(idx + 1) * 0x9E3779B97F4A7C15UL;
                barrier.SignalAndWait();
                long local = 0;
                while (!Volatile.Read(ref stop))
                {
                    s ^= s << 13; s ^= s >> 7; s ^= s << 17;
                    q.TryEnqueue((long)s, (long)(s & 0x7FFFFFFFFFFFFFFFUL));
                    q.TryDequeue(out _, out _);
                    local += 2;
                }
                counts[idx * 16] = local;
            }) { IsBackground = true };
            workers[t].Start();
        }
        var sw = Stopwatch.StartNew();
        barrier.SignalAndWait();
        Thread.Sleep(window);
        Volatile.Write(ref stop, true);
        foreach (var w in workers) w.Join();
        sw.Stop();
        long total = 0;
        for (int t = 0; t < threads; t++) total += counts[t * 16];
        Console.WriteLine($"probe,BoundedMixed_T32,Mops,{total / sw.Elapsed.TotalSeconds / 1e6:F4},0");
    }
}

static void RunSota(string direction, TimeSpan window)
{
    var samplePayload = new WorkPayload64(1, 2, 3, 4, 5, 6, 7, 8);
    var sampleRefItem = new RefWorkItem64("job-42", "pool-alpha", new object(), 3, 99, 1024, 1, 7);

    // 1. High-stripe arena & scalar/multi-word top reads (P1 + P2)
#if SUPPORTS_CREATE_OPTIONS
    {
        var q32 = CreateBenchQueue<int, int>(stripes: 1024, buffer: 16);
        MeasureConcurrentLoop("sota,Top32_Stripes1024_T32", 32, window,
            seed: idx => { for (int i = 0; i < 2048; i++) q32.Enqueue(i, (idx * 2048 + i) * 17); },
            body: (ref ulong s) =>
            {
                s ^= s << 13; s ^= s >> 7; s ^= s << 17;
                q32.Enqueue((int)s, (int)(s & 0x7FFFFFFFUL));
                q32.TryDequeue(out _, out _);
                return 2;
            });

        var q64 = CreateBenchQueue<long, long>(stripes: 1024, buffer: 16);
        MeasureConcurrentLoop("sota,Top64_Stripes1024_T32", 32, window,
            seed: idx => { for (int i = 0; i < 2048; i++) q64.Enqueue(i, (idx * 2048L + i) * 31L); },
            body: (ref ulong s) =>
            {
                s ^= s << 13; s ^= s >> 7; s ^= s << 17;
                q64.Enqueue((long)s, (long)(s & 0x7FFFFFFFFFFFFFFFUL));
                q64.TryDequeue(out _, out _);
                return 2;
            });
    }
#endif

    // 2. Deep-heap fat & reference-struct payloads + multi-word comparisons (P3 + P7)
    foreach (int buf in new[] { 0, 16 })
    {
        MeasureLargeStructPairCustom("sota", "Payload64_Pop1000000", 1_000_000, buf, samplePayload);
        MeasureRefStructPair("sota", "RefWorkItem64_Pop100000", 100_000, buf, sampleRefItem);
    }

    MeasureRank1MPair();

    {
        var qFat = CreateBenchQueue<WorkPayload64, long>(buffer: 0);
        MeasureConcurrentLoop("sota,Payload64_Mixed_C0_T32", 32, window,
            seed: idx => { for (int i = 0; i < 2048; i++) qFat.Enqueue(samplePayload, (idx * 2048L + i) * 19L); },
            body: (ref ulong s) =>
            {
                s ^= s << 13; s ^= s >> 7; s ^= s << 17;
                qFat.Enqueue(samplePayload, (long)(s & 0x7FFFFFFFFFFFFFFFUL));
                qFat.TryDequeue(out _, out _);
                return 2;
            });
    }

    // 3. Sparse boundary oscillation across 256 stripes (P4)
    {
        var qSparse = CreateBenchQueue<int, int>(buffer: 0);
        for (int i = 0; i < 48; i++) qSparse.Enqueue(i, i * 13);
        MeasureConcurrentLoop("sota,SparseOscillation_T32", 32, window,
            seed: _ => { },
            body: (ref ulong s) =>
            {
                s ^= s << 13; s ^= s >> 7; s ^= s << 17;
                qSparse.Enqueue((int)s, (int)(s & 0x7FFFFFFFu));
                qSparse.TryDequeue(out _, out _);
                return 2;
            });
    }

    // 4. Batch operations & oversubscribed stripes (P5)
    foreach (int threads in new[] { 1, 32 })
    {
        MeasureBatchThroughput(16, threads, window);
    }
    MeasureBatchThroughput(64, 32, window);

#if SUPPORTS_CREATE_OPTIONS
    {
        var qOver = CreateBenchQueue<long, long>(stripes: 8, buffer: 16);
        MeasureConcurrentLoop("sota,Oversubscribed_N8_C16_T32", 32, window,
            seed: idx => { for (int i = 0; i < 512; i++) qOver.Enqueue(i, (idx * 512L + i) * 23L); },
            body: (ref ulong s) =>
            {
                s ^= s << 13; s ^= s >> 7; s ^= s << 17;
                qOver.Enqueue((long)s, (long)(s & 0x7FFFFFFFFFFFFFFFUL));
                qOver.TryDequeue(out _, out _);
                return 2;
            });
    }

    // 5. Locality-biased routing (P6)
    {
        var qLoc = CreateBenchQueue<long, long>(stripes: 256, buffer: 16, locality: true);
        MeasureConcurrentLoop("sota,LocalityMixed_N256_C16_T32", 32, window,
            seed: idx => { for (int i = 0; i < 1024; i++) qLoc.Enqueue(i, (idx * 1024L + i) * 29L); },
            body: (ref ulong s) =>
            {
                s ^= s << 13; s ^= s >> 7; s ^= s << 17;
                qLoc.Enqueue((long)s, (long)(s & 0x7FFFFFFFFFFFFFFFUL));
                qLoc.TryDequeue(out _, out _);
                return 2;
            });
    }
#endif

    // 6. Dedicated WorkerSession 1T latency & 32T throughput (P8)
    MeasureWorkerSessionLatency();
    MeasureWorkerSessionThroughput(window);

    // 7. User domain struct with [NonThrowingComparable] (P9)
    MeasureDomainPriorityPair();
}

static void MeasureConcurrentLoop(string label, int threads, TimeSpan window, Action<int> seed, LoopStep body)
{
    for (int t = 0; t < threads; t++) seed(t);
    using var barrier = new Barrier(threads + 1);
    long[] counts = new long[threads * 16];
    bool stop = false;
    Thread[] workers = new Thread[threads];
    for (int t = 0; t < threads; t++)
    {
        int idx = t;
        workers[t] = new Thread(() =>
        {
            ulong s = (ulong)(idx + 1) * 0x9E3779B97F4A7C15UL;
            for (int w = 0; w < 512; w++) body(ref s);
            barrier.SignalAndWait();
            long local = 0;
            while (!Volatile.Read(ref stop))
            {
                local += body(ref s);
            }
            counts[idx * 16] = local;
        }) { IsBackground = true };
        workers[t].Start();
    }
    var sw = Stopwatch.StartNew();
    barrier.SignalAndWait();
    Thread.Sleep(window);
    Volatile.Write(ref stop, true);
    foreach (var w in workers) w.Join();
    sw.Stop();
    long total = 0;
    for (int t = 0; t < threads; t++) total += counts[t * 16];
    Console.WriteLine($"{label},Mops,{total / sw.Elapsed.TotalSeconds / 1e6:F4},0");
}

static void MeasureLargeStructPairCustom(string kind, string name, int pop, int buffer, WorkPayload64 samplePayload)
{
    var q = CreateBenchQueue<WorkPayload64, long>(buffer: buffer);
    var rng = new Random(123 + pop);
    for (int i = 0; i < pop; i++) q.Enqueue(samplePayload, rng.NextInt64(0, long.MaxValue));

    int batchOps = 8192;
    for (int w = 0; w < 3; w++)
    {
        for (int i = 0; i < batchOps; i++)
        {
            q.Enqueue(samplePayload, i * 31L);
            q.TryDequeue(out _, out _);
        }
    }

    double[] samples = new double[9];
    long allocBefore = GC.GetAllocatedBytesForCurrentThread();
    ulong state = 0xABCDEF0123456789UL;
    for (int b = 0; b < samples.Length; b++)
    {
        long t0 = Stopwatch.GetTimestamp();
        for (int i = 0; i < batchOps; i++)
        {
            state ^= state << 13; state ^= state >> 7; state ^= state << 17;
            q.Enqueue(samplePayload, (long)(state & 0x7FFFFFFFFFFFFFFFUL));
            q.TryDequeue(out _, out _);
        }
        long t1 = Stopwatch.GetTimestamp();
        samples[b] = (t1 - t0) * 1e9 / Stopwatch.Frequency / batchOps;
    }
    long allocAfter = GC.GetAllocatedBytesForCurrentThread();
    Array.Sort(samples);
    double bytesPerPair = (double)(allocAfter - allocBefore) / (samples.Length * batchOps);
    Console.WriteLine($"{kind},{name}_C{buffer},ns,{samples[samples.Length / 2]:F3},{bytesPerPair}");
}

static void MeasureRefStructPair(string kind, string name, int pop, int buffer, RefWorkItem64 sampleItem)
{
    var q = CreateBenchQueue<RefWorkItem64, long>(buffer: buffer);
    var rng = new Random(321 + pop);
    for (int i = 0; i < pop; i++) q.Enqueue(sampleItem, rng.NextInt64(0, long.MaxValue));

    int batchOps = 8192;
    for (int w = 0; w < 3; w++)
    {
        for (int i = 0; i < batchOps; i++)
        {
            q.Enqueue(sampleItem, i * 37L);
            q.TryDequeue(out _, out _);
        }
    }

    double[] samples = new double[9];
    long allocBefore = GC.GetAllocatedBytesForCurrentThread();
    ulong state = 0x13579BDF2468ACE0UL;
    for (int b = 0; b < samples.Length; b++)
    {
        long t0 = Stopwatch.GetTimestamp();
        for (int i = 0; i < batchOps; i++)
        {
            state ^= state << 13; state ^= state >> 7; state ^= state << 17;
            q.Enqueue(sampleItem, (long)(state & 0x7FFFFFFFFFFFFFFFUL));
            q.TryDequeue(out _, out _);
        }
        long t1 = Stopwatch.GetTimestamp();
        samples[b] = (t1 - t0) * 1e9 / Stopwatch.Frequency / batchOps;
    }
    long allocAfter = GC.GetAllocatedBytesForCurrentThread();
    Array.Sort(samples);
    double bytesPerPair = (double)(allocAfter - allocBefore) / (samples.Length * batchOps);
    Console.WriteLine($"{kind},{name}_C{buffer},ns,{samples[samples.Length / 2]:F3},{bytesPerPair}");
}

static void MeasureRank1MPair()
{
    var q = CreateBenchQueue<int, Rank16>(buffer: 0);
    var rng = new Random(888);
    for (int i = 0; i < 1_000_000; i++) q.Enqueue(i, new Rank16(rng.NextInt64(0, 1_000_000_000L), i));

    int batchOps = 8192;
    for (int w = 0; w < 3; w++)
    {
        for (int i = 0; i < batchOps; i++)
        {
            q.Enqueue(i, new Rank16(i * 17L, i));
            q.TryDequeue(out _, out _);
        }
    }

    double[] samples = new double[9];
    long allocBefore = GC.GetAllocatedBytesForCurrentThread();
    uint state = 0xCAFEBABEu;
    long seq = 1_000_000;
    for (int b = 0; b < samples.Length; b++)
    {
        long t0 = Stopwatch.GetTimestamp();
        for (int i = 0; i < batchOps; i++)
        {
            state ^= state << 13; state ^= state >> 17; state ^= state << 5;
            q.Enqueue(i, new Rank16(state & 0x3FFFFFFFu, ++seq));
            q.TryDequeue(out _, out _);
        }
        long t1 = Stopwatch.GetTimestamp();
        samples[b] = (t1 - t0) * 1e9 / Stopwatch.Frequency / batchOps;
    }
    long allocAfter = GC.GetAllocatedBytesForCurrentThread();
    Array.Sort(samples);
    double bytesPerPair = (double)(allocAfter - allocBefore) / (samples.Length * batchOps);
    Console.WriteLine($"sota,Rank16_Pop1000000_C0,ns,{samples[samples.Length / 2]:F3},{bytesPerPair}");
}

static void MeasureBatchThroughput(int k, int threads, TimeSpan window)
{
    var q = CreateBenchQueue<long, long>(buffer: 16);
    var seedRng = new Random(900 + k);
    for (int i = 0; i < 65_536; i++) q.Enqueue(i, seedRng.NextInt64(0, long.MaxValue));

    using var barrier = new Barrier(threads + 1);
    long[] counts = new long[threads * 16];
    bool stop = false;
    Thread[] workers = new Thread[threads];
    for (int t = 0; t < threads; t++)
    {
        int idx = t;
        workers[t] = new Thread(() =>
        {
            ulong s = (ulong)(idx + 1) * 0x9E3779B97F4A7C15UL;
            var inBuf = new (long Element, long Priority)[k];
            var outBuf = new (long Element, long Priority)[k];
            barrier.SignalAndWait();
            long local = 0;
            while (!Volatile.Read(ref stop))
            {
                for (int i = 0; i < k; i++)
                {
                    s ^= s << 13; s ^= s >> 7; s ^= s << 17;
                    long v = (long)(s & 0x7FFFFFFFFFFFFFFFUL);
                    inBuf[i] = (v, v);
                }
#if SUPPORTS_BATCH_RANGE
                q.EnqueueRange(inBuf);
                int popped = q.TryDequeueRange(outBuf);
                local += k + popped;
#else
                for (int i = 0; i < k; i++) q.Enqueue(inBuf[i].Element, inBuf[i].Priority);
                int popped = 0;
                for (int i = 0; i < k; i++)
                {
                    if (q.TryDequeue(out outBuf[i].Element, out outBuf[i].Priority)) popped++;
                }
                local += k + popped;
#endif
            }
            counts[idx * 16] = local;
        }) { IsBackground = true };
        workers[t].Start();
    }
    var sw = Stopwatch.StartNew();
    barrier.SignalAndWait();
    Thread.Sleep(window);
    Volatile.Write(ref stop, true);
    foreach (var w in workers) w.Join();
    sw.Stop();
    long total = 0;
    for (int t = 0; t < threads; t++) total += counts[t * 16];
    Console.WriteLine($"sota,BatchMixed_K{k}_T{threads},Mops,{total / sw.Elapsed.TotalSeconds / 1e6:F4},0");
}

static void MeasureWorkerSessionLatency()
{
    var q = CreateBenchQueue<int, int>(buffer: 16);
    var rng = new Random(404);
    for (int i = 0; i < 1_000; i++) q.Enqueue(i, rng.Next());
#if SUPPORTS_WORKER_SESSION
    var session = q.CreateSession();
#endif
    int batchOps = 16384;
    for (int w = 0; w < 4; w++)
    {
        for (int i = 0; i < batchOps; i++)
        {
#if SUPPORTS_WORKER_SESSION
            session.Enqueue(i, i * 17);
            session.TryDequeue(out _, out _);
#else
            q.Enqueue(i, i * 17);
            q.TryDequeue(out _, out _);
#endif
        }
    }
    double[] samples = new double[11];
    long allocBefore = GC.GetAllocatedBytesForCurrentThread();
    uint state = 0x12345678u;
    for (int b = 0; b < samples.Length; b++)
    {
        long t0 = Stopwatch.GetTimestamp();
        for (int i = 0; i < batchOps; i++)
        {
            state ^= state << 13; state ^= state >> 17; state ^= state << 5;
#if SUPPORTS_WORKER_SESSION
            session.Enqueue(i, (int)(state & 0x7FFFFFFFu));
            session.TryDequeue(out _, out _);
#else
            q.Enqueue(i, (int)(state & 0x7FFFFFFFu));
            q.TryDequeue(out _, out _);
#endif
        }
        long t1 = Stopwatch.GetTimestamp();
        samples[b] = (t1 - t0) * 1e9 / Stopwatch.Frequency / batchOps;
    }
    long allocAfter = GC.GetAllocatedBytesForCurrentThread();
    Array.Sort(samples);
    double bytesPerPair = (double)(allocAfter - allocBefore) / (samples.Length * batchOps);
    Console.WriteLine($"sota,WorkerSession_Pop1000_C16,ns,{samples[samples.Length / 2]:F3},{bytesPerPair}");
}

static void MeasureWorkerSessionThroughput(TimeSpan window)
{
    var q = CreateBenchQueue<int, int>(buffer: 16);
    var seedRng = new Random(505);
    for (int i = 0; i < 65_536; i++) q.Enqueue(i, seedRng.Next());
    int threads = 32;
    using var barrier = new Barrier(threads + 1);
    long[] counts = new long[threads * 16];
    bool stop = false;
    Thread[] workers = new Thread[threads];
    for (int t = 0; t < threads; t++)
    {
        int idx = t;
        workers[t] = new Thread(() =>
        {
            ulong s = (ulong)(idx + 1) * 0x9E3779B97F4A7C15UL;
#if SUPPORTS_WORKER_SESSION
            var session = q.CreateSession();
#endif
            barrier.SignalAndWait();
            long local = 0;
            while (!Volatile.Read(ref stop))
            {
                s ^= s << 13; s ^= s >> 7; s ^= s << 17;
#if SUPPORTS_WORKER_SESSION
                session.Enqueue((int)s, (int)(s & 0x7FFFFFFFu));
                session.TryDequeue(out _, out _);
#else
                q.Enqueue((int)s, (int)(s & 0x7FFFFFFFu));
                q.TryDequeue(out _, out _);
#endif
                local += 2;
            }
            counts[idx * 16] = local;
        }) { IsBackground = true };
        workers[t].Start();
    }
    var sw = Stopwatch.StartNew();
    barrier.SignalAndWait();
    Thread.Sleep(window);
    Volatile.Write(ref stop, true);
    foreach (var w in workers) w.Join();
    sw.Stop();
    long total = 0;
    for (int t = 0; t < threads; t++) total += counts[t * 16];
    Console.WriteLine($"sota,WorkerSession_Mixed_C16_T32,Mops,{total / sw.Elapsed.TotalSeconds / 1e6:F4},0");
}

static void MeasureDomainPriorityPair()
{
    var q = CreateBenchQueue<int, DomainPriority24>(buffer: 16);
    var rng = new Random(606);
    for (int i = 0; i < 100_000; i++) q.Enqueue(i, new DomainPriority24(rng.NextInt64(0, 1_000_000_000L), i & 7, i));

    int batchOps = 16384;
    for (int w = 0; w < 3; w++)
    {
        for (int i = 0; i < batchOps; i++)
        {
            q.Enqueue(i, new DomainPriority24(i * 19L, i & 7, i));
            q.TryDequeue(out _, out _);
        }
    }

    double[] samples = new double[9];
    long allocBefore = GC.GetAllocatedBytesForCurrentThread();
    uint state = 0xDEADBEEFu;
    int seq = 100_000;
    for (int b = 0; b < samples.Length; b++)
    {
        long t0 = Stopwatch.GetTimestamp();
        for (int i = 0; i < batchOps; i++)
        {
            state ^= state << 13; state ^= state >> 17; state ^= state << 5;
            q.Enqueue(i, new DomainPriority24(state & 0x3FFFFFFFu, (int)(state & 7u), ++seq));
            q.TryDequeue(out _, out _);
        }
        long t1 = Stopwatch.GetTimestamp();
        samples[b] = (t1 - t0) * 1e9 / Stopwatch.Frequency / batchOps;
    }
    long allocAfter = GC.GetAllocatedBytesForCurrentThread();
    Array.Sort(samples);
    double bytesPerPair = (double)(allocAfter - allocBefore) / (samples.Length * batchOps);
    Console.WriteLine($"sota,DomainPriority24_Pop100000_C16,ns,{samples[samples.Length / 2]:F3},{bytesPerPair}");
}

static ConcurrentPriorityQueue<T, P> CreateBenchQueue<T, P>(
    int buffer = 0,
    int stickiness = 1,
    int capacity = -1,
    int? stripes = null,
    bool locality = false)
{
#if SUPPORTS_REDESIGNED_OPTIONS
    return ConcurrentPriorityQueue<T, P>.Create(new()
    {
        Capacity = capacity > 0 ? capacity : null,
        Stickiness = stickiness,
        BufferCapacity = buffer,
        StripeCount = stripes,
        LocalityMode = locality ? PriorityQueueLocalityMode.Enabled : PriorityQueueLocalityMode.Disabled,
    });
#elif SUPPORTS_CREATE_OPTIONS
    return ConcurrentPriorityQueue<T, P>.Create(new()
    {
        Capacity = capacity,
        Stickiness = stickiness,
        BufferCapacity = buffer,
        SubQueueCount = stripes,
#if SUPPORTS_LOCALITY_BIAS
        LocalityBias = locality,
#endif
    });
#else
    return new ConcurrentPriorityQueue<T, P>(boundedCapacity: capacity, stickiness: stickiness, bufferCapacity: buffer);
#endif
}

delegate long LoopStep(ref ulong rngState);

public readonly record struct Rank16(long VirtualTime, long Sequence) : IComparable<Rank16>
#if SUPPORTS_TRUSTED_NONTHROWING
    , ITrustedNonThrowingComparable
#endif
{
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public int CompareTo(Rank16 other)
    {
        int c = VirtualTime.CompareTo(other.VirtualTime);
        return c != 0 ? c : Sequence.CompareTo(other.Sequence);
    }
}

#if SUPPORTS_NONTHROWING_ATTR
[NonThrowingComparable]
#endif
public readonly record struct DomainPriority24(long Deadline, int Tier, int Sequence) : IComparable<DomainPriority24>
{
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public int CompareTo(DomainPriority24 other)
    {
        int c = Deadline.CompareTo(other.Deadline);
        if (c != 0) return c;
        c = Tier.CompareTo(other.Tier);
        return c != 0 ? c : Sequence.CompareTo(other.Sequence);
    }
}

[StructLayout(LayoutKind.Sequential)]
public readonly record struct WorkPayload64(long A, long B, long C, long D, long E, long F, long G, long H);

[StructLayout(LayoutKind.Sequential)]
public readonly record struct RefWorkItem64(string Id, string Pool, object Grant, long Shard, long Epoch, long Lease, long Attempt, long Flags);
"""

COMPAT_JUNE = """
using Bifrost.Concurrency;
internal static class BestObservedCompat
{
    public static bool TryDequeueBest<T, P>(ConcurrentPriorityQueue<T, P> q, out T? e, out P? p)
        => q.TryDequeueMin(out e, out p);
}
"""

COMPAT_MODERN = """
using Bifrost.Concurrency;
internal static class BestObservedCompat
{
    public static bool TryDequeueBest<T, P>(ConcurrentPriorityQueue<T, P> q, out T? e, out P? p)
        => q.TryDequeueBestObserved(out e, out p);
}
"""


def git_show(repo: Path, rev: str, rel_path: str) -> bytes:
    return subprocess.check_output(["git", "-C", str(repo), "show", f"{rev}:{rel_path}"])


def git_ls(repo: Path, rev: str, rel_dir: str) -> list[str]:
    out = subprocess.check_output(["git", "-C", str(repo), "ls-tree", "--name-only", f"{rev}:{rel_dir}"], text=True)
    return [line.strip() for line in out.splitlines() if line.strip().endswith(".cs")]


def queue_dir_at(repo: Path, rev: str) -> str:
    """Return the queue source folder of a commit, which was contracts/Concurrency before the move."""
    probe = subprocess.run(["git", "-C", str(repo), "cat-file", "-e", f"{rev}:{QUEUE_DIR}"], capture_output=True)
    return QUEUE_DIR if probe.returncode == 0 else OLD_QUEUE_DIR


def detect_defines(folder: Path) -> str:
    combined = "\n".join(p.read_text(errors="ignore") for p in folder.glob("*.cs"))
    flags: list[str] = []
    if "ITrustedNonThrowingComparable" in combined:
        flags.append("SUPPORTS_TRUSTED_NONTHROWING")
    if "ConcurrentPriorityQueueOptions" in combined:
        flags.append("SUPPORTS_CREATE_OPTIONS")
    if "StripeCount" in combined and "PriorityQueueLocalityMode" in combined:
        flags.append("SUPPORTS_REDESIGNED_OPTIONS")
    if "EnqueueRange(" in combined and "TryDequeueRange(" in combined:
        flags.append("SUPPORTS_BATCH_RANGE")
    if "CreateSession(" in combined:
        flags.append("SUPPORTS_WORKER_SESSION")
    if "LocalityBias" in combined:
        flags.append("SUPPORTS_LOCALITY_BIAS")
    if "class NonThrowingComparableAttribute" in combined:
        flags.append("SUPPORTS_NONTHROWING_ATTR")
    if not flags:
        return ""
    joined = ";".join(flags)
    return f"<DefineConstants>$(DefineConstants);{joined}</DefineConstants>"


def prepare_variant(folder: Path, legacy: Path, spec: str, dotnet: str) -> Path:
    """spec is 'june', 'worktree', 'git:<sha>', or 'dir:<path>'."""
    folder.mkdir(parents=True, exist_ok=True)
    for name in ["IThroughputQueue", "ThroughputModel", "ThroughputRunner"]:
        src = git_show(legacy, JUNE_SHA, f"src/Bifrost.Benchmarks/Concurrency/{name}.cs")
        if spec != "june" and name == "IThroughputQueue":
            src = src.replace(b"_queue.TryDequeueMin(out _, out _)", b"_queue.TryDequeueBestObserved(out _, out _)")
        (folder / f"{name}.cs").write_bytes(src)

    if spec == "june":
        for fname in git_ls(legacy, JUNE_SHA, "src/Bifrost.Concurrency"):
            (folder / fname).write_bytes(git_show(legacy, JUNE_SHA, f"src/Bifrost.Concurrency/{fname}"))
        (folder / "BestObservedCompat.cs").write_text(COMPAT_JUNE)
    elif spec == "worktree":
        for src_file in (ROOT / QUEUE_DIR).glob("*.cs"):
            shutil.copyfile(src_file, folder / src_file.name)
        (folder / "LockingPriorityQueue.cs").write_bytes(
            git_show(legacy, JUNE_SHA, "src/Bifrost.Concurrency/LockingPriorityQueue.cs")
        )
        (folder / "BestObservedCompat.cs").write_text(COMPAT_MODERN)
    elif spec.startswith("dir:"):
        src_dir = Path(spec.split(":", 1)[1])
        for src_file in src_dir.glob("*.cs"):
            shutil.copyfile(src_file, folder / src_file.name)
        (folder / "LockingPriorityQueue.cs").write_bytes(
            git_show(legacy, JUNE_SHA, "src/Bifrost.Concurrency/LockingPriorityQueue.cs")
        )
        (folder / "BestObservedCompat.cs").write_text(COMPAT_MODERN)
    elif spec.startswith("git:"):
        sha = spec.split(":", 1)[1]
        queue_dir = queue_dir_at(ROOT, sha)
        for fname in git_ls(ROOT, sha, queue_dir):
            content = git_show(ROOT, sha, f"{queue_dir}/{fname}")
            (folder / fname).write_bytes(content)
        (folder / "LockingPriorityQueue.cs").write_bytes(
            git_show(legacy, JUNE_SHA, "src/Bifrost.Concurrency/LockingPriorityQueue.cs")
        )
        (folder / "BestObservedCompat.cs").write_text(COMPAT_MODERN)
    else:
        raise ValueError(f"Unknown variant spec: {spec}")

    defines = detect_defines(folder)
    csproj = CSPROJ.replace("</PropertyGroup>", f"  {defines}\n  </PropertyGroup>") if defines else CSPROJ
    (folder / "Bench.csproj").write_text(csproj)
    (folder / "Program.cs").write_text(BENCH_PROGRAM)
    subprocess.run([dotnet, "build", "-c", "Release", "-p:NuGetAudit=false", "--nologo", "-v", "q"], cwd=folder, check=True)
    return folder / "bin/Release/net10.0/Bench.dll"


def run_abba(
    variants: dict[str, Path],
    order_names: list[str],
    blocks: int,
    suites: list[str],
    window_sec: float,
    proc_count: int,
    dotnet: str,
) -> list[dict]:
    rows: list[dict] = []
    forward = list(order_names)
    reverse = list(reversed(order_names))
    schedule = forward + reverse  # Palindromic ABBA / ABCCBA per block

    for suite in suites:
        base_env = os.environ.copy()
        base_env["LANG"] = "C"
        base_env["DOTNET_PROCESSOR_COUNT"] = str(proc_count)
        if suite in ("latency", "probes", "sota"):
            base_env["DOTNET_TieredCompilation"] = "0"
        else:
            base_env.pop("DOTNET_TieredCompilation", None)

        for block in range(1, blocks + 1):
            direction = "down" if (block % 2 == 0) else "up"
            for slot, vname in enumerate(schedule):
                cmd = [dotnet, str(variants[vname]), suite, direction, str(window_sec)]
                out = subprocess.check_output(cmd, env=base_env, text=True)
                for line in out.strip().splitlines():
                    kind, metric_id, unit, val_s, alloc_s = line.split(",")
                    rows.append(
                        {
                            "block": block,
                            "slot": slot,
                            "variant": vname,
                            "kind": kind,
                            "metric": metric_id,
                            "unit": unit,
                            "value": float(val_s),
                            "allocated": float(alloc_s),
                        }
                    )
    return rows


def summarize(rows: list[dict], ref_name: str, cand_name: str) -> dict:
    grouped: dict[tuple[str, str, str], dict[str, list[float]]] = {}
    max_alloc: dict[tuple[str, str], float] = {}
    for r in rows:
        key = (r["kind"], r["metric"], r["unit"])
        grouped.setdefault(key, {}).setdefault(r["variant"], []).append(r["value"])
        akey = (r["metric"], r["variant"])
        max_alloc[akey] = max(max_alloc.get(akey, 0), r["allocated"])

    summary = {}
    print(f"\n{'Kind':10} {'Metric':30} {'Unit':5} {ref_name:>11} {cand_name:>11} {'Delta':>9} {'Alloc':>6}")
    print("-" * 90)
    for (kind, metric, unit), by_var in grouped.items():
        if ref_name not in by_var or cand_name not in by_var:
            continue
        ref_med = median(by_var[ref_name])
        cand_med = median(by_var[cand_name])
        if unit == "Mops":
            pct = ((cand_med / ref_med) - 1.0) * 100.0
        else:
            # Lower ns is faster -> positive speedup shown as negative latency delta
            pct = ((cand_med / ref_med) - 1.0) * 100.0
        alloc = max_alloc.get((metric, cand_name), 0)
        print(f"{kind:10} {metric:30} {unit:5} {ref_med:11.3f} {cand_med:11.3f} {pct:+8.2f}% {alloc:5.4g}B")
        summary[f"{kind}:{metric}"] = {
            "unit": unit,
            ref_name: ref_med,
            cand_name: cand_med,
            "delta_pct": pct,
            "cand_alloc_bytes": alloc,
        }
    return summary


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--legacy", type=Path, default=Path("/home/reedsalus/Documents/code/lvlup-sw/bifrost"))
    ap.add_argument("--dotnet", default="dotnet")
    ap.add_argument("--variants", nargs="+", default=["baseline=git:HEAD", "candidate=worktree"])
    ap.add_argument("--suites", nargs="+", default=["throughput", "latency", "probes"])
    ap.add_argument("--blocks", type=int, default=2)
    ap.add_argument("--window", type=float, default=1.0)
    ap.add_argument("--proc-count", type=int, default=64)
    ap.add_argument("--output", type=Path, required=True)
    ap.add_argument("--ref", default="baseline")
    ap.add_argument("--cand", default="candidate")
    args = ap.parse_args()

    parsed_variants = [v.split("=", 1) for v in args.variants]
    with tempfile.TemporaryDirectory() as tmp:
        tmp_root = Path(tmp)
        dlls: dict[str, Path] = {}
        for name, spec in parsed_variants:
            dlls[name] = prepare_variant(tmp_root / name, args.legacy, spec, args.dotnet)

        rows = run_abba(
            dlls,
            [name for name, _ in parsed_variants],
            args.blocks,
            args.suites,
            args.window,
            args.proc_count,
            args.dotnet,
        )

    args.output.parent.mkdir(parents=True, exist_ok=True)
    with args.output.open("w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=["block", "slot", "variant", "kind", "metric", "unit", "value", "allocated"])
        w.writeheader()
        w.writerows(rows)

    summary = summarize(rows, args.ref, args.cand)
    args.output.with_suffix(".json").write_text(json.dumps(summary, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
