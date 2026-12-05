using Microsoft.EntityFrameworkCore;

namespace Strategos.EntityFrameworkCore;

internal sealed record IndexDocument(Guid OperationId, string TenantId, int DocumentId);

internal sealed record IndexResult(bool Applied, Guid ContextId);

internal sealed class EfIndexHandler(AppDbContext db)
{
    internal async ValueTask<IndexResult> HandleAsync(
        string tenant, IndexDocument work, CancellationToken cancellationToken)
    {
        if (tenant != work.TenantId)
        {
            throw new InvalidOperationException("The work item does not belong to the admitted tenant.");
        }

        var document = await db.Documents.SingleAsync(item => item.Id == work.DocumentId && item.TenantId == tenant,
            cancellationToken);
        var prior = await db.IndexOperations.FindAsync([work.OperationId], cancellationToken);
        if (prior is not null)
        {
            if (prior.DocumentId != document.Id)
            {
                throw new InvalidOperationException("The operation already belongs to a different document.");
            }

            return new(false, db.ContextId.InstanceId);
        }

        document.WordCount = CountWords(document.Body);
        document.IndexRuns++;
        db.IndexOperations.Add(new IndexOperation { OperationId = work.OperationId, DocumentId = document.Id });
        await db.SaveChangesAsync(cancellationToken);
        return new(true, db.ContextId.InstanceId);
    }

    internal static int CountWords(string body) => body.Split(' ', StringSplitOptions.RemoveEmptyEntries).Length;
}
