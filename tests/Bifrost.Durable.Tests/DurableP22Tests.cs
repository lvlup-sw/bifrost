using System.Buffers;
using System.Collections.Immutable;
using System.Diagnostics;
using System.Security.Cryptography;
using System.Text;

using Bifrost.Durable.Workflow.Recovery;
using Bifrost.Durable.Workflow.Supervisor;
using Bifrost.Durable.Workflow.Supervisor.Runner;

namespace Bifrost.Durable.Tests;

public sealed class DurableP22Tests
{
    [Test]
    public async Task SuspendedProcessLauncher_SupportsPreExecSuspensionMatchesRuntimeContract()
    {
#if NET11_0_OR_GREATER
        bool expected = OperatingSystem.IsWindows() || OperatingSystem.IsMacOS();
        await Assert.That(SuspendedProcessLauncher.SupportsPreExecSuspension).IsEqualTo(expected);
#else
        await Assert.That(SuspendedProcessLauncher.SupportsPreExecSuspension).IsFalse();
#endif
    }

    /// <summary>
    /// Starts a missing binary, a short child and a child whose attach hook fails. The failing child sleeps 1200 seconds, longer than every
    /// scaled exit wait (at most 1000 seconds), so only the launcher's cleanup can end it in time.
    /// </summary>
    /// <returns>A task that completes after the checks.</returns>
    [Test]
    public async Task SuspendedProcessLauncher_TryStart_HandlesMissingExecutableAndHookLifecycle()
    {
        var missing = new ProcessStartInfo("/nonexistent/bifrost-p22-missing-binary")
        {
            UseShellExecute = false,
        };
        bool startedMissing = SuspendedProcessLauncher.TryStart(missing, null, out var missingProcess);
        await Assert.That(startedMissing).IsFalse();
        await Assert.That(missingProcess).IsNull();

        if (!File.Exists("/bin/sh"))
        {
            return;
        }

        int hookedPid = 0;
        int hookCalls = 0;
        var okStart = new ProcessStartInfo("/bin/sh", ["-c", "printf 'ok-p22'"])
        {
            UseShellExecute = false,
            RedirectStandardOutput = true,
        };

        bool started = SuspendedProcessLauncher.TryStart(
            okStart,
            proc =>
            {
                hookCalls++;
                hookedPid = proc.Id;
            },
            out var process);

        await Assert.That(started).IsTrue();
        await Assert.That(process).IsNotNull();
        using (process!)
        {
            await Assert.That(hookCalls).IsEqualTo(1);
            await Assert.That(hookedPid).IsEqualTo(process.Id);
            string output = await process.StandardOutput.ReadToEndAsync();
            await process.WaitForExitAsync();
            await Assert.That(process.ExitCode).IsEqualTo(0);
            await Assert.That(output).IsEqualTo("ok-p22");
        }

        var failingStart = new ProcessStartInfo("/bin/sh", ["-c", "sleep 1200"])
        {
            UseShellExecute = false,
        };
        int failedPid = 0;
        await Assert.ThrowsAsync<InvalidOperationException>(() =>
        {
            SuspendedProcessLauncher.TryStart(
                failingStart,
                started =>
                {
                    failedPid = started.Id;
                    throw new InvalidOperationException("simulated cgroup/job attach failure");
                },
                out _);
            return Task.CompletedTask;
        });

        await Assert.That(failedPid).IsNotEqualTo(0);
        try
        {
            await Assert.That(await HasExitedAsync(failedPid)).IsTrue();
        }
        finally
        {
            KillIfRunning(failedPid);
        }
    }

    private static void KillIfRunning(int pid)
    {
        try
        {
            using var survivor = Process.GetProcessById(pid);
            survivor.Kill(entireProcessTree: true);
        }
        catch (ArgumentException)
        {
        }
        catch (InvalidOperationException)
        {
        }
    }

    private static async Task<bool> HasExitedAsync(int pid)
    {
        Process candidate;
        try
        {
            candidate = Process.GetProcessById(pid);
        }
        catch (ArgumentException)
        {
            return true;
        }

        using (candidate)
        {
            using var timeout = new CancellationTokenSource(TestTiming.Deadline(TimeSpan.FromSeconds(10)));
            try
            {
                await candidate.WaitForExitAsync(timeout.Token);
                return true;
            }
            catch (OperationCanceledException)
            {
                return false;
            }
        }
    }

    [Test]
    public async Task RecoveryControllerObserver_InvokesBeforeResumeHookAndReadsResponse()
    {
        if (!File.Exists("/bin/sh"))
        {
            return;
        }

        int observedPid = 0;
        var observer = new RecoveryControllerObserver(
            "/bin/sh",
            ["-c", "cat"],
            TimeSpan.FromSeconds(5),
            proc => observedPid = proc.Id);

        byte[] input = Encoding.UTF8.GetBytes("{\"probe\":\"p22\"}");
        byte[]? response = await observer.ObserveAsync("probe", input, 4096, CancellationToken.None);

        await Assert.That(observedPid).IsGreaterThan(0);
        await Assert.That(response).IsNotNull();
        await Assert.That(response!.AsSpan().SequenceEqual(input)).IsTrue();
    }

    [Test]
    public async Task ZeroCopyStreams_ReadOnlySequence_ReadsMultiSegmentEquivalentlyAcrossTfms()
    {
        byte[] seg1 = Enumerable.Range(0, 4096).Select(i => (byte)(i % 251)).ToArray();
        byte[] seg2 = Enumerable.Range(4096, 5120).Select(i => (byte)(i % 251)).ToArray();
        byte[] seg3 = Enumerable.Range(9216, 3072).Select(i => (byte)(i % 251)).ToArray();
        ReadOnlySequence<byte> sequence = BuildMultiSegmentSequence(seg1, seg2, seg3);

        await using var stream = ZeroCopyStreams.OpenReadOnlySequence(sequence);
#if NET11_0_OR_GREATER
        await Assert.That(stream is ReadOnlySequenceStream).IsTrue();
        await Assert.That(stream.CanSeek).IsFalse();
#endif
        await Assert.That(stream.CanRead).IsTrue();
        await Assert.That(stream.CanWrite).IsFalse();

        var actual = new byte[sequence.Length];
        await stream.ReadExactlyAsync(actual);
        byte[] expected = [.. seg1, .. seg2, .. seg3];
        await Assert.That(actual.AsSpan().SequenceEqual(expected)).IsTrue();
    }

    [Test]
    public async Task ZeroCopyStreams_WritableBuffer_WritesBytesAndEnforcesFixedCapacity()
    {
        var backing = new byte[16];
        await using var stream = ZeroCopyStreams.OpenWritableBuffer(backing.AsMemory());
#if NET11_0_OR_GREATER
        await Assert.That(stream is WritableMemoryStream).IsTrue();
#endif
        byte[] first = Encoding.UTF8.GetBytes("hello-");
        byte[] second = Encoding.UTF8.GetBytes("net11!");
        await stream.WriteAsync(first);
        await stream.WriteAsync(second);

        await Assert.That(stream.Position).IsEqualTo(first.Length + second.Length);
        await Assert.That(Encoding.UTF8.GetString(backing, 0, (int)stream.Position)).IsEqualTo("hello-net11!");

        await Assert.ThrowsAsync<NotSupportedException>(async () =>
        {
            await stream.WriteAsync(new byte[32]);
        });
    }

#if NET11_0_OR_GREATER
    [Test]
    public async Task RecoveryArtifactRead_FromSequence_VerifiesMultiSegmentArtifactViaRecoveryInventoryVerifier()
    {
        byte[] part1 = Encoding.UTF8.GetBytes("segment-one-");
        byte[] part2 = Encoding.UTF8.GetBytes("segment-two-");
        byte[] part3 = Encoding.UTF8.GetBytes("segment-three");
        byte[] combined = [.. part1, .. part2, .. part3];
        string sha256 = Convert.ToHexStringLower(SHA256.HashData(combined));

        var reference = new RecoveryReference(
            "orders",
            RecoveryReferenceKind.WorkerExecutable,
            "loc-1",
            "v1",
            combined.Length,
            sha256,
            "key-v1");
        var position = new RecoveryPosition("7398472037850231724", 2, "1/0000001a");
        var recordedAt = new DateTimeOffset(2026, 12, 1, 12, 0, 0, TimeSpan.Zero);
        var proposed = new RecoveryInventory("backup-v1", new string('a', 64), position, "pt-1", recordedAt, [reference]);
        var isolated = new IsolatedRecoveryInventory(proposed.BackupId, proposed.BackupManifestSha256, position, position, proposed.NamedPoint, proposed.References);

        ReadOnlySequence<byte> sequence = BuildMultiSegmentSequence(part1, part2, part3);
        var reader = new SequenceArtifactReader(sequence);
        var verifier = new RecoveryInventoryVerifier(reader);

        ImmutableArray<RecoveryVerificationFailure> failures = await verifier.VerifyAsync(proposed, isolated);
        await Assert.That(failures).IsEmpty();
        await Assert.That(reader.OpenedStreamType).IsEqualTo(typeof(ReadOnlySequenceStream));
    }

    private sealed class SequenceArtifactReader(ReadOnlySequence<byte> sequence) : IRecoveryArtifactReader
    {
        public Type? OpenedStreamType { get; private set; }

        public ValueTask<RecoveryArtifactRead> OpenVerifiedVersionAsync(RecoveryReference reference, CancellationToken cancellationToken)
        {
            var available = RecoveryArtifactRead.FromSequence(sequence);
            this.OpenedStreamType = available.Content.GetType();
            return ValueTask.FromResult<RecoveryArtifactRead>(available);
        }
    }
#endif

    private static ReadOnlySequence<byte> BuildMultiSegmentSequence(params byte[][] chunks)
    {
        var first = new ByteSegment(chunks[0]);
        ByteSegment last = first;
        for (int i = 1; i < chunks.Length; i++)
        {
            last = last.Append(chunks[i]);
        }

        return new ReadOnlySequence<byte>(first, 0, last, last.Memory.Length);
    }

    private sealed class ByteSegment : ReadOnlySequenceSegment<byte>
    {
        public ByteSegment(ReadOnlyMemory<byte> memory)
        {
            this.Memory = memory;
        }

        public ByteSegment Append(ReadOnlyMemory<byte> memory)
        {
            var next = new ByteSegment(memory)
            {
                RunningIndex = this.RunningIndex + this.Memory.Length,
            };
            this.Next = next;
            return next;
        }
    }
}
