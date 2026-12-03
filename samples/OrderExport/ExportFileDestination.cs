using System.Text;

using Strategos.Durable.Workflow.Effects;
using Strategos.Execution.Continuation;
using Strategos.Services;

namespace Strategos.Samples.OrderExport;

internal sealed class ExportFileDestination(string root, string account, Func<CancellationToken, Task>? afterWrite = null)
{
    internal WorkflowEffectDestination Identity { get; } = new("order-export-files", new OperationKey(account).Value, "conditional-files-v1");

    internal WorkflowEffectProtection Protection(string tenant) => new(tenant, this.Identity, TimeSpan.Zero, new FileEvidence());

    internal string PathFor(string relative) => LocalExportWorker.FilePath(root, relative);

    internal async Task<ExportFileReceipt?> ReadAsync(string relative, CancellationToken ct)
    {
        try
        {
            var bytes = await File.ReadAllBytesAsync(this.PathFor(relative), ct);
            return new(relative, bytes.LongLength, LocalExportWorker.Digest(bytes));
        }
        catch (Exception error) when (error is FileNotFoundException or DirectoryNotFoundException)
        {
            return null;
        }
    }

    internal async Task<bool> CreateAsync(string relative, byte[] bytes, CancellationToken ct)
    {
        bool created = await LocalExportWorker.StoreImmutableAsync(this.PathFor(relative), bytes, ct);
        if (afterWrite is not null)
        {
            await afterWrite(ct);
        }

        return created;
    }

    internal static string RelativePath(DispatchAddress address, string item) =>
        FormattableString.Invariant(
            $"{new OperationKey(address.Tenant).Value}/{new OperationKey(address.Scope).Value}/{address.Generation}/{new OperationKey(item).Value}.csv");

    private sealed class FileEvidence : IWorkflowEffectEvidenceVerifier
    {
        public bool Accepts(WorkflowEffectCase effect, WorkflowEffectObservation observation) =>
            effect.Intent is { } intent && observation is WorkflowEffectObservation.Applied applied &&
            applied.Receipt.StartsWith(RelativePath(effect.Address, intent.Key.ItemKey) + "\n", StringComparison.Ordinal) &&
            LocalExportWorker.Digest(Encoding.UTF8.GetBytes(applied.Receipt)) == intent.PayloadDigest;
    }
}

internal sealed record ExportFileReceipt(string RelativePath, long Length, string Sha256)
{
    internal string Proof => FormattableString.Invariant($"{this.RelativePath}\n{this.Length}\n{this.Sha256}");

    internal string Fingerprint => LocalExportWorker.Digest(Encoding.UTF8.GetBytes(this.Proof));
}
