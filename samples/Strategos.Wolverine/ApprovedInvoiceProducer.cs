using System.Net;

using Bifrost.Client;
using Bifrost.Contracts;

using Microsoft.Extensions.DependencyInjection;

using Wolverine;
using Wolverine.Attributes;
using Wolverine.EntityFrameworkCore;
using Wolverine.Persistence;

namespace Strategos.Wolverine;

public static partial class ApprovedInvoiceProducer
{
    public static async Task EnqueueAsync(IServiceProvider services, JobRequestV1 request, CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(request);
        if (request.Job is not { Job: "send-invoice", Version: 1 })
        {
            throw new ArgumentException("An approved invoice needs an issued send-invoice version 1 visit.", nameof(request));
        }

        await using var scope = services.CreateAsyncScope();
        var outbox = scope.ServiceProvider.GetRequiredService<IDbContextOutbox<ProducerStore>>();
        byte[] body = WireJson.Serialize(request);
        var existing = await outbox.DbContext.ApprovedInvoices.FindAsync([request.InvocationId], ct);
        if (existing is not null)
        {
            if (!existing.Request.AsSpan().SequenceEqual(body))
            {
                throw new InvalidOperationException("The invoice visit already owns a different immutable request.");
            }

            return;
        }

        outbox.DbContext.ApprovedInvoices.Add(new(request.InvocationId, body));
        await outbox.SendAsync(new DeliverApprovedInvoice(request.InvocationId));
        await outbox.SaveChangesAndFlushMessagesAsync(ct);
    }
}

public sealed record DeliverApprovedInvoice(string InvocationId);

public sealed record CheckApprovedInvoice(string InvocationId, long CheckNumber);

public enum ApprovedInvoicePhase
{
    AwaitingReceipt,
    Waiting,
    Review,
    Sent,
    Cancelled,
}

public sealed record ApprovedInvoice(string InvocationId, byte[] Request)
{
    public string? WorkId { get; set; }

    public long Revision { get; set; }

    public long CheckNumber { get; set; }

    public ApprovedInvoicePhase Phase { get; set; }
}

public sealed class ApprovedInvoiceHandler
{
    [Transactional(Mode = TransactionMiddlewareMode.Lightweight)]
    public static async Task Handle(DeliverApprovedInvoice delivery, ProducerStore store, IMessageBus bus,
        BifrostClient client, CancellationToken ct)
    {
        var invoice = await store.ApprovedInvoices.FindAsync([delivery.InvocationId], ct);
        if (invoice is not { WorkId: null, Phase: ApprovedInvoicePhase.AwaitingReceipt })
        {
            return;
        }

        var request = WireJson.Deserialize<JobRequestV1>(invoice.Request);
        ReceiptV1 receipt;
        try
        {
            receipt = await client.SubmitAsync(request, ct);
        }
        catch (HttpRequestException error) when (error.StatusCode is HttpStatusCode.Gone or HttpStatusCode.Conflict
            or HttpStatusCode.BadRequest or HttpStatusCode.UnprocessableEntity or HttpStatusCode.Forbidden)
        {
            invoice.Phase = ApprovedInvoicePhase.Review;
            return;
        }

        invoice.WorkId = receipt.WorkId;
        invoice.Phase = ApprovedInvoicePhase.Waiting;
        await ScheduleCheckAsync(invoice, bus);
    }

    [Transactional(Mode = TransactionMiddlewareMode.Lightweight)]
    public static async Task Handle(CheckApprovedInvoice check, ProducerStore store, IMessageBus bus,
        BifrostClient client, CancellationToken ct)
    {
        var invoice = await store.ApprovedInvoices.FindAsync([check.InvocationId], ct);
        if (invoice is not { WorkId: { } workId, Phase: ApprovedInvoicePhase.Waiting or ApprovedInvoicePhase.Review }
            || invoice.CheckNumber != check.CheckNumber)
        {
            return;
        }

        var request = WireJson.Deserialize<JobRequestV1>(invoice.Request);
        var adoption = await store.ApprovedInvoiceAdoptions.FindAsync([invoice.InvocationId], ct);
        var replacement = adoption is null ? null : WireJson.Deserialize<ReceiptV1>(adoption.ReplacementReceipt);
        JobStatusV1? status;
        try
        {
            status = replacement is null
                ? await client.FindStatusAsync(request, ct)
                : await client.FindStatusByWorkIdAsync(request.Job, Guid.ParseExact(replacement.WorkId, "N"), ct);
        }
        catch (OperationCanceledException error) when (!ct.IsCancellationRequested)
        {
            throw new HttpRequestException("The invoice status read timed out.", error, HttpStatusCode.RequestTimeout);
        }

        invoice.CheckNumber = checked(invoice.CheckNumber + 1);
        if (status is null || status.Receipt.WorkId != workId || replacement is not null && status.Receipt != replacement)
        {
            invoice.Phase = ApprovedInvoicePhase.Review;
            return;
        }

        if (status.Revision >= invoice.Revision)
        {
            invoice.Revision = status.Revision;
            invoice.Phase = status.State switch
            {
                JobStateV1.Succeeded => ApprovedInvoicePhase.Sent,
                JobStateV1.Cancelled => ApprovedInvoicePhase.Cancelled,
                JobStateV1.Failed or JobStateV1.ReviewRequired or JobStateV1.Superseded => ApprovedInvoicePhase.Review,
                _ => ApprovedInvoicePhase.Waiting,
            };
        }

        if (invoice.Phase is ApprovedInvoicePhase.Waiting or ApprovedInvoicePhase.Review)
        {
            await ScheduleCheckAsync(invoice, bus);
        }
    }

    private static Task ScheduleCheckAsync(ApprovedInvoice invoice, IMessageBus bus) =>
        bus.ScheduleAsync(new CheckApprovedInvoice(invoice.InvocationId, invoice.CheckNumber), TimeSpan.FromSeconds(1)).AsTask();
}
