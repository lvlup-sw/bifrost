using Bifrost.Client;
using Bifrost.Contracts;

using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;

using Wolverine.EntityFrameworkCore;

namespace Strategos.Wolverine;

public static partial class ApprovedInvoiceProducer
{
    /// <summary>Restarts checks for adopted work awaiting an outcome.</summary>
    /// <remarks>The sequential queue uses the persisted check number to discard duplicates.</remarks>
    internal static async Task ResumeAdoptedChecksAsync(IServiceProvider services, CancellationToken ct)
    {
        await using var scope = services.CreateAsyncScope();
        var outbox = scope.ServiceProvider.GetRequiredService<IDbContextOutbox<ProducerStore>>();
        var store = outbox.DbContext;
        var pending = await store.ApprovedInvoices
            .Where(invoice => invoice.Phase == ApprovedInvoicePhase.Waiting && invoice.WorkId != null
                && store.ApprovedInvoiceAdoptions.Any(adoption => adoption.InvocationId == invoice.InvocationId))
            .Select(invoice => new CheckApprovedInvoice(invoice.InvocationId, invoice.CheckNumber))
            .ToListAsync(ct).ConfigureAwait(false);

        foreach (var check in pending)
        {
            await outbox.SendAsync(check).ConfigureAwait(false);
        }

        if (pending.Count > 0)
        {
            await outbox.SaveChangesAndFlushMessagesAsync(ct).ConfigureAwait(false);
        }
    }

    /// <summary>Adopts a verified replacement for an invoice under review.</summary>
    /// <remarks>If polling advances the invoice, retry from a fresh read of the invoice and its lineage.</remarks>
    public static async Task AdoptRerunAsync(IServiceProvider services, Guid invocationId, Guid childWorkId, CancellationToken ct)
    {
        ArgumentOutOfRangeException.ThrowIfEqual(invocationId, Guid.Empty);
        ArgumentOutOfRangeException.ThrowIfEqual(childWorkId, Guid.Empty);

        for (int retriesRemaining = 3; ; retriesRemaining--)
        {
            ct.ThrowIfCancellationRequested();
            try
            {
                await AdoptRerunOnceAsync(services, invocationId, childWorkId, ct).ConfigureAwait(false);
                return;
            }
            catch (DbUpdateConcurrencyException) when (retriesRemaining > 0)
            {
            }
        }
    }

    private static async Task AdoptRerunOnceAsync(
        IServiceProvider services, Guid invocationId, Guid childWorkId, CancellationToken ct)
    {
        await using var scope = services.CreateAsyncScope();
        var outbox = scope.ServiceProvider.GetRequiredService<IDbContextOutbox<ProducerStore>>();
        var store = outbox.DbContext;
        string key = invocationId.ToString("N");
        var invoice = await store.ApprovedInvoices.FindAsync([key], ct);
        var adoption = await store.ApprovedInvoiceAdoptions.FindAsync([key], ct);
        if (invoice?.WorkId is not { } currentId || !Guid.TryParseExact(currentId, "N", out Guid parentWorkId))
        {
            throw new InvalidOperationException("The invoice has no retained work receipt to continue.");
        }

        var prior = adoption is null ? null : WireJson.Deserialize<ReceiptV1>(adoption.ReplacementReceipt);
        if (prior?.WorkId == childWorkId.ToString("N") && prior.WorkId == currentId)
        {
            return;
        }

        if (invoice.Phase != ApprovedInvoicePhase.Review || childWorkId == parentWorkId ||
            prior is not null && prior.WorkId != currentId)
        {
            throw new InvalidOperationException("The rerun must continue the invoice currently under review.");
        }

        var request = WireJson.Deserialize<JobRequestV1>(invoice.Request);
        var client = scope.ServiceProvider.GetRequiredService<BifrostClient>();
        var original = adoption is null
            ? (await client.FindStatusAsync(request, ct))?.Receipt
            : WireJson.Deserialize<ReceiptV1>(adoption.OriginalReceipt);
        if (original is null || adoption is null && original.WorkId != currentId ||
            !Guid.TryParseExact(original.WorkId, "N", out Guid rootWorkId))
        {
            throw new InvalidOperationException("The original invoice receipt could not be verified.");
        }

        var child = (await client.FindStatusByWorkIdAsync(request.Job, childWorkId, ct))?.Receipt;
        var lineage = scope.ServiceProvider.GetRequiredService<BifrostWorkRerunLineageClient>();
        if (child is null || child.TenantId != original.TenantId || child.Generation != original.Generation ||
            child.AdmissionDeadline != original.AdmissionDeadline || child.InvocationId == original.InvocationId ||
            await lineage.FindRerunLineageAsync(request.Job, childWorkId, ct) is not { } relation ||
            relation.ParentWorkId != parentWorkId || relation.RootWorkId != rootWorkId)
        {
            throw new InvalidOperationException("The issued child's receipt and ancestry could not be verified.");
        }

        byte[] replacementReceipt = WireJson.Serialize(child);
        if (adoption is null)
        {
            store.ApprovedInvoiceAdoptions.Add(new(key, WireJson.Serialize(original), replacementReceipt));
        }
        else
        {
            adoption.ReplacementReceipt = replacementReceipt;
        }

        invoice.WorkId = child.WorkId;
        invoice.Phase = ApprovedInvoicePhase.Waiting;
        invoice.Revision = 0;
        invoice.CheckNumber = checked(invoice.CheckNumber + 1);
        await outbox.SendAsync(new CheckApprovedInvoice(key, invoice.CheckNumber));
        await outbox.SaveChangesAndFlushMessagesAsync(ct);
    }
}

public sealed record ApprovedInvoiceAdoption(string InvocationId, byte[] OriginalReceipt, byte[] ReplacementReceipt)
{
    public byte[] ReplacementReceipt { get; set; } = ReplacementReceipt;
}
