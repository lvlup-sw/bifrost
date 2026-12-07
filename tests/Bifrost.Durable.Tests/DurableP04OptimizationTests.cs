using System.Security.Cryptography;
using System.Text;
using System.Text.Json;
using Bifrost.Durable.Workflow;
using Bifrost.Durable.Workflow.Recovery;
using Bifrost.Durable.Workflow.Supervisor;
using Bifrost.Durable.Workflow.Supervisor.Runner;
using Bifrost.Execution.Continuation;
using Bifrost.Services;
using Bifrost.Services.Compilation;

namespace Bifrost.Durable.Tests;

public sealed class DurableP04OptimizationTests
{
    [Test]
    public async Task WorkflowEmissionReceipt_Key_MatchesLegacySha256Framing()
    {
        var run = new WorkflowRunIdentity("tenant-α", "scope-β", 3, new VersionedKey("billing", 2), new string('a', 64))
        {
            ActivationId = new string('c', 64),
        };
        const long revision = 42;
        const string end = "completed-完了";

        Guid actual = WorkflowEmissionReceipt.Key(run, revision, end);
        string identity = FormattableString.Invariant($"bifrost:end:v1:{WorkflowRunDocument.Key(run):N}:{run.ActivationId}:{revision}:{end}");
        Guid expected = new(SHA256.HashData(Encoding.UTF8.GetBytes(identity)).AsSpan(0, 16));

        await Assert.That(actual).IsEqualTo(expected);
    }

    [Test]
    public async Task PinnedWorkerIsolationDeployments_LoadAsync_ValidatesPooledReadAndRejectsMismatchOrOversize()
    {
        var dir = Directory.CreateTempSubdirectory("bifrost-p04-deployments-");
        try
        {
            string activationId = new string('1', 64);
            string artifactDigest = new string('2', 64);
            string handlerDigest = new string('3', 64);
            string inputDigest = new string('4', 64);
            string resultDigest = new string('5', 64);
            string image = $"registry.invalid/worker@sha256:{new string('6', 64)}";

            var payload = new
            {
                contract = "bifrost-worker-deployments/v1",
                bindings = new[]
                {
                    new
                    {
                        tenant = "tenant-1",
                        activation_id = activationId,
                        executable = new
                        {
                            job = new { name = "invoice", version = 1 },
                            handler = "worker.run",
                            artifact_digest = artifactDigest,
                            handler_digest = handlerDigest,
                            input_reader_digest = inputDigest,
                            result_reader_digest = resultDigest,
                        },
                        image,
                        worker_identity = "worker-id-1",
                    },
                },
            };

            byte[] manifestBytes = JsonSerializer.SerializeToUtf8Bytes(payload);
            string expectedHash = Convert.ToHexStringLower(SHA256.HashData(manifestBytes));
            string path = Path.Combine(dir.FullName, "deployments.json");
            await File.WriteAllBytesAsync(path, manifestBytes);

            var loaded = await PinnedWorkerIsolationDeployments.LoadAsync(path, expectedHash);
            var request = new IsolatedWorkerRequest(
                Guid.NewGuid(),
                new DispatchAddress("tenant-1", "scope-1", 1, Guid.NewGuid()),
                Guid.NewGuid(),
                activationId,
                new ActivatedJobExecutable(new VersionedKey("invoice", 1), "worker.run", artifactDigest, handlerDigest, inputDigest, resultDigest),
                "in",
                "out",
                JsonDocument.Parse("{}").RootElement,
                DateTimeOffset.UtcNow.AddMinutes(5),
                100);

            var resolved = loaded.Resolve(request);
            await Assert.That(resolved).IsNotNull();
            await Assert.That(resolved!.Image).IsEqualTo(image);
            await Assert.That(resolved.WorkerIdentity).IsEqualTo("worker-id-1");

            // Wrong hash is rejected.
            await Assert.ThrowsAsync<InvalidDataException>(() => PinnedWorkerIsolationDeployments.LoadAsync(path, new string('f', 64)));

            // Oversize manifest (> 4 MiB) is rejected without loading unboundedly.
            string oversizePath = Path.Combine(dir.FullName, "oversize.json");
            await File.WriteAllBytesAsync(oversizePath, new byte[(4 * 1024 * 1024) + 128]);
            await Assert.ThrowsAsync<InvalidDataException>(() => PinnedWorkerIsolationDeployments.LoadAsync(oversizePath, expectedHash));
        }
        finally
        {
            dir.Delete(recursive: true);
        }
    }

    [Test]
    public async Task RecoveryControllerObserver_ReadsChunkedOutputAndEnforcesMaximumResponseBytes()
    {
        if (!File.Exists("/bin/sh"))
        {
            return;
        }

        var dir = Directory.CreateTempSubdirectory("bifrost-p04-observer-");
        try
        {
            string payloadPath = Path.Combine(dir.FullName, "payload.bin");
            byte[] payload = Enumerable.Range(0, 20_000).Select(i => (byte)(i % 251)).ToArray();
            await File.WriteAllBytesAsync(payloadPath, payload);

            var observer = new RecoveryControllerObserver("/bin/sh", ["-c", $"cat '{payloadPath}'"], TimeSpan.FromSeconds(5));
            byte[]? observed = await observer.ObserveAsync("probe", [], 32 * 1024, CancellationToken.None);
            await Assert.That(observed).IsNotNull();
            await Assert.That(observed!.AsSpan().SequenceEqual(payload)).IsTrue();

            byte[]? truncated = await observer.ObserveAsync("probe", [], 4096, CancellationToken.None);
            await Assert.That(truncated).IsNull();
        }
        finally
        {
            dir.Delete(recursive: true);
        }
    }

    [Test]
    public async Task DurableCompletionBatch_ConstructsWithLockAndValidatesMaxBatchSize()
    {
        var batch = new DurableCompletionBatch(new DurableCompletionBatchOptions { MaxBatchSize = 8 });
        await Assert.That(batch.MaxBatchSize).IsEqualTo(8);
        await Assert.ThrowsAsync<ArgumentOutOfRangeException>(() =>
        {
            _ = new DurableCompletionBatch(new DurableCompletionBatchOptions { MaxBatchSize = 0 });
            return Task.CompletedTask;
        });
    }
}
