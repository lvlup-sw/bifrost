using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;

using Strategos.Execution;
using Strategos.Services;

namespace Strategos.EntityFrameworkCore;

internal static class IndexSweep
{
    internal static async Task<IReadOnlyList<Submission>> SubmitAsync(
        IServiceScopeFactory scopes, LocalDispatcher dispatcher, TypedJob<IndexDocument, IndexResult> job,
        CancellationToken cancellationToken = default)
    {
        List<IndexDocument> pending;
        await using (var scope = scopes.CreateAsyncScope())
        {
            var db = scope.ServiceProvider.GetRequiredService<AppDbContext>();
            var documents = await db.Documents.Where(document => document.WordCount == null).OrderBy(document => document.Id)
                .Select(document => new { document.Id, document.TenantId }).ToListAsync(cancellationToken);
            pending = documents.Select(document => new IndexDocument(Guid.NewGuid(), document.TenantId, document.Id)).ToList();
        }

        var accepted = new List<Submission>();
        foreach (var work in pending)
        {
            var result = Dispatch(dispatcher, job, work, cancellationToken);
            if (result.Ticket is { } ticket)
            {
                accepted.Add(new(work, ticket));
            }
            else
            {
                await Console.Error.WriteLineAsync($"document {work.DocumentId}: queue rejected work ({result.Outcome})");
            }
        }

        return accepted;
    }

    internal static LocalAdmission<IndexResult> Dispatch(
        LocalDispatcher dispatcher, TypedJob<IndexDocument, IndexResult> job, IndexDocument work,
        CancellationToken cancellationToken = default) =>
        dispatcher.TryDispatch(job, new(work.TenantId, Guid.NewGuid(), new(work.OperationId.ToString("N")),
            DateTimeOffset.UtcNow.AddMinutes(1), work), cancellationToken);

    internal sealed record Submission(IndexDocument Work, LocalDispatchTicket<IndexResult> Ticket);
}
