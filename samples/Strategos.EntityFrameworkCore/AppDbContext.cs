using Microsoft.EntityFrameworkCore;

namespace Strategos.EntityFrameworkCore;

internal sealed class Document
{
    public int Id { get; set; }

    public required string TenantId { get; set; }

    public required string Title { get; set; }

    public required string Body { get; set; }

    public int? WordCount { get; set; }

    public int IndexRuns { get; set; }
}

internal sealed class IndexOperation
{
    public Guid OperationId { get; set; }

    public int DocumentId { get; set; }
}

internal sealed class AppDbContext(DbContextOptions<AppDbContext> options) : DbContext(options)
{
    public DbSet<Document> Documents => this.Set<Document>();

    public DbSet<IndexOperation> IndexOperations => this.Set<IndexOperation>();

    protected override void OnModelCreating(ModelBuilder modelBuilder) =>
        modelBuilder.Entity<IndexOperation>().HasKey(operation => operation.OperationId);
}
