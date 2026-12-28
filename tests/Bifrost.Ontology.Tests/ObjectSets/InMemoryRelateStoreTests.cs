using Bifrost.Ontology.Builder;
using Bifrost.Ontology.Identity;
using Bifrost.Ontology.ObjectSets;
using TUnit.Assertions.Enums;

namespace Bifrost.Ontology.Tests.ObjectSets;

// ---------------------------------------------------------------------------
// Test domain types for the relate-store (DR-2)
// ---------------------------------------------------------------------------

public sealed record RelateNode(string Id);

/// <summary>A type with no declared key. It can be stored and queried, but no relation can name it.</summary>
public sealed record RelateNote(string Text);

// DR-4 (Task 17): a reified association linking two RelateNode endpoints with
// its own key + edge attribute, for the attributed-relate seam.
public sealed record RelateAssociation(string Id, RelateNode From, RelateNode To, string Label);

public sealed class RelateTestOntology : DomainOntology
{
    public override string DomainName => "relate";

    protected override void Define(IOntologyBuilder builder)
    {
        builder.Object<RelateNode>(obj =>
        {
            obj.Key(n => n.Id);
            obj.HasMany<RelateNode>("links_to");
        });
        builder.Object<RelateNote>(obj => obj.Property(n => n.Text));

        builder.Association<RelateAssociation>("RelateAssociation", a =>
        {
            a.Key(r => r.Id);
            a.Between(r => r.From).And(r => r.To);
            a.Property(r => r.Label).Required();
        });
    }
}

public class InMemoryRelateStoreTests
{
    private static OntologyGraph BuildGraph()
    {
        var graphBuilder = new OntologyGraphBuilder();
        graphBuilder.AddDomain<RelateTestOntology>();
        return graphBuilder.Build();
    }

    private static InMemoryObjectSetProvider SeededProvider(params string[] ids)
    {
        var provider = new InMemoryObjectSetProvider(BuildGraph());
        foreach (var id in ids)
        {
            provider.Seed(new RelateNode(id), id, nameof(RelateNode));
        }

        return provider;
    }

    [Test]
    public async Task StoreAsync_TypeWithoutAKey_StoresEachObjectAndRefusesARelation()
    {
        var provider = SeededProvider("a");
        provider.Seed(new RelateNote("one"), "one", nameof(RelateNote));
        await provider.StoreAsync(nameof(RelateNote), new RelateNote("two"));
        await provider.StoreBatchAsync(nameof(RelateNote), new[] { new RelateNote("three") });

        var stored = await provider.ExecuteAsync<RelateNote>(new RootExpression(typeof(RelateNote), nameof(RelateNote)));

        await Assert.That(stored.Items.Select(static note => note.Text)).IsEquivalentTo(["one", "two", "three"]);
        await Assert.That(() => ((IObjectSetWriter)provider).RelateAsync(new RelateRequest { SourceDescriptor = nameof(RelateNode), SourceId = "a", LinkName = "links_to", TargetDescriptor = nameof(RelateNote), TargetId = "one" }))
            .Throws<MissingIdAccessorException>();
    }

    // -----------------------------------------------------------------------
    // Task 5
    // -----------------------------------------------------------------------

    // Arrange
    //
    // Act
    //
    // Assert
    [Test]
    public async Task RelateAsync_TwoInstances_CreatesRow()
    {
        var provider = SeededProvider("a", "b");
        IObjectSetWriter writer = provider;

        await writer.RelateAsync(new RelateRequest { SourceDescriptor = nameof(RelateNode), SourceId = "a", LinkName = "links_to", TargetDescriptor = nameof(RelateNode), TargetId = "b" });
        var rows = provider.GetRelations(nameof(RelateNode), "a", "links_to");

        await Assert.That(rows).HasCount().EqualTo(1);
        await Assert.That(rows[0].TargetDescriptor).IsEqualTo(nameof(RelateNode));
        await Assert.That(rows[0].TargetId).IsEqualTo("b");
        await Assert.That(rows[0].AssociationObjectId).IsNull();
    }

    // Arrange
    //
    // Act
    //
    // Assert
    [Test]
    public async Task UnrelateAsync_ExistingRow_RemovesIt()
    {
        var provider = SeededProvider("a", "b");
        IObjectSetWriter writer = provider;
        await writer.RelateAsync(new RelateRequest { SourceDescriptor = nameof(RelateNode), SourceId = "a", LinkName = "links_to", TargetDescriptor = nameof(RelateNode), TargetId = "b" });

        await writer.UnrelateAsync(new RelateRequest { SourceDescriptor = nameof(RelateNode), SourceId = "a", LinkName = "links_to", TargetDescriptor = nameof(RelateNode), TargetId = "b" });
        var rows = provider.GetRelations(nameof(RelateNode), "a", "links_to");

        await Assert.That(rows).IsEmpty();
    }

    // -----------------------------------------------------------------------
    // Task 6
    // -----------------------------------------------------------------------

    // Arrange
    //
    // Act — relate the same (src, link, tgt) twice
    //
    // Assert — only one row exists
    [Test]
    public async Task RelateAsync_DuplicateTriple_IsIdempotent()
    {
        var provider = SeededProvider("a", "b");
        IObjectSetWriter writer = provider;

        await writer.RelateAsync(new RelateRequest { SourceDescriptor = nameof(RelateNode), SourceId = "a", LinkName = "links_to", TargetDescriptor = nameof(RelateNode), TargetId = "b" });
        await writer.RelateAsync(new RelateRequest { SourceDescriptor = nameof(RelateNode), SourceId = "a", LinkName = "links_to", TargetDescriptor = nameof(RelateNode), TargetId = "b" });
        var rows = provider.GetRelations(nameof(RelateNode), "a", "links_to");

        await Assert.That(rows).HasCount().EqualTo(1);
        await Assert.That(rows[0].TargetId).IsEqualTo("b");
    }

    // Arrange
    //
    // Act & Assert — unrelating an absent row does not throw
    [Test]
    public async Task UnrelateAsync_MissingRow_IsNoOp()
    {
        var provider = SeededProvider("a", "b");
        IObjectSetWriter writer = provider;

        await writer.UnrelateAsync(new RelateRequest { SourceDescriptor = nameof(RelateNode), SourceId = "a", LinkName = "links_to", TargetDescriptor = nameof(RelateNode), TargetId = "b" });
        var rows = provider.GetRelations(nameof(RelateNode), "a", "links_to");

        await Assert.That(rows).IsEmpty();
    }

    // -----------------------------------------------------------------------
    // Task 7 — deterministic ordinal-by-id read order (INV-7 / replay)
    // -----------------------------------------------------------------------

    // Arrange — seed targets and relate them in a deliberately non-sorted order
    //
    // Act
    //
    // Assert — read order is ordinal by TargetId, regardless of insert order
    [Test]
    public async Task Relations_ReadOrder_IsOrdinalByTargetId()
    {
        var provider = SeededProvider("src", "delta", "alpha", "charlie", "bravo");
        IObjectSetWriter writer = provider;

        await writer.RelateAsync(new RelateRequest { SourceDescriptor = nameof(RelateNode), SourceId = "src", LinkName = "links_to", TargetDescriptor = nameof(RelateNode), TargetId = "delta" });
        await writer.RelateAsync(new RelateRequest { SourceDescriptor = nameof(RelateNode), SourceId = "src", LinkName = "links_to", TargetDescriptor = nameof(RelateNode), TargetId = "alpha" });
        await writer.RelateAsync(new RelateRequest { SourceDescriptor = nameof(RelateNode), SourceId = "src", LinkName = "links_to", TargetDescriptor = nameof(RelateNode), TargetId = "charlie" });
        await writer.RelateAsync(new RelateRequest { SourceDescriptor = nameof(RelateNode), SourceId = "src", LinkName = "links_to", TargetDescriptor = nameof(RelateNode), TargetId = "bravo" });

        var rows = provider.GetRelations(nameof(RelateNode), "src", "links_to");

        var targetIds = rows.Select(r => r.TargetId).ToList();
        await Assert.That(targetIds)
            .IsEquivalentTo(new[] { "alpha", "bravo", "charlie", "delta" }, CollectionOrdering.Matching);
    }

    // -----------------------------------------------------------------------
    // Task 8 (DR-8) — eager endpoint validation
    // -----------------------------------------------------------------------

    // Arrange — only the source is stored; the target id has no stored instance
    //
    // Act & Assert — eager validation throws a typed error
    //
    // Assert — no dangling row was created
    [Test]
    public async Task RelateAsync_NonExistentEndpoint_ThrowsTypedError()
    {
        var provider = SeededProvider("a");
        IObjectSetWriter writer = provider;

        await Assert.That(async () =>
                await writer.RelateAsync(new RelateRequest { SourceDescriptor = nameof(RelateNode), SourceId = "a", LinkName = "links_to", TargetDescriptor = nameof(RelateNode), TargetId = "ghost" }))
            .Throws<RelationEndpointNotFoundException>();

        var rows = provider.GetRelations(nameof(RelateNode), "a", "links_to");
        await Assert.That(rows).IsEmpty();
    }

    // -----------------------------------------------------------------------
    // Task 9 (DR-8) — self-loop policy
    // -----------------------------------------------------------------------

    // Arrange — default "links_to" link has AllowsSelfLoop = false
    //
    // Act & Assert — relating an instance to itself is rejected
    //
    // Assert — no row was created
    [Test]
    public async Task RelateAsync_SelfLoop_WhenDisallowed_ThrowsTypedError()
    {
        var provider = SeededProvider("a");
        IObjectSetWriter writer = provider;

        await Assert.That(async () =>
                await writer.RelateAsync(new RelateRequest { SourceDescriptor = nameof(RelateNode), SourceId = "a", LinkName = "links_to", TargetDescriptor = nameof(RelateNode), TargetId = "a" }))
            .Throws<SelfLoopNotAllowedException>();

        var rows = provider.GetRelations(nameof(RelateNode), "a", "links_to");
        await Assert.That(rows).IsEmpty();
    }

    // Arrange — rewrite the "links_to" link to allow self-loops
    //
    // Act
    //
    // Assert — the self-loop row exists
    [Test]
    public async Task RelateAsync_SelfLoop_WhenAllowed_CreatesRow()
    {
        var provider = SelfLoopAllowedProvider("a");
        IObjectSetWriter writer = provider;

        await writer.RelateAsync(new RelateRequest { SourceDescriptor = nameof(RelateNode), SourceId = "a", LinkName = "links_to", TargetDescriptor = nameof(RelateNode), TargetId = "a" });

        var rows = provider.GetRelations(nameof(RelateNode), "a", "links_to");
        await Assert.That(rows).HasCount().EqualTo(1);
        await Assert.That(rows[0].TargetId).IsEqualTo("a");
    }

    // -----------------------------------------------------------------------
    // Task 17 (DR-4) — attributed relate stores the association object and a
    // row referencing it via AssociationObjectId.
    // -----------------------------------------------------------------------

    // Arrange — both endpoints stored; the association object carries its own id.
    //
    // Act — attributed relate stores the association AND writes a row that points at it.
    //
    // Assert — the row references the association object's projected id.
    //
    // Assert — the association object itself was stored under its descriptor.
    [Test]
    public async Task RelateWithAssociation_StoresObjectAndRowReferencingIt()
    {
        var provider = SeededProvider("a", "b");
        IObjectSetWriter writer = provider;
        var association = new RelateAssociation("emp-1", new RelateNode("a"), new RelateNode("b"), "manages");

        await writer.RelateAsync(
            new RelateRequest { SourceDescriptor = nameof(RelateNode), SourceId = "a", LinkName = "links_to", TargetDescriptor = nameof(RelateNode), TargetId = "b" },
            "RelateAssociation",
            association);

        var rows = provider.GetRelations(nameof(RelateNode), "a", "links_to");
        await Assert.That(rows).HasCount().EqualTo(1);
        await Assert.That(rows[0].TargetDescriptor).IsEqualTo(nameof(RelateNode));
        await Assert.That(rows[0].TargetId).IsEqualTo("b");
        await Assert.That(rows[0].AssociationObjectId).IsEqualTo("emp-1");

        var stored = await provider.ExecuteAsync<RelateAssociation>(
            new RootExpression(typeof(RelateAssociation), "RelateAssociation"));
        await Assert.That(stored.Items).HasCount().EqualTo(1);
        await Assert.That(stored.Items[0].Id).IsEqualTo("emp-1");
    }

    // -----------------------------------------------------------------------
    // FIX-C (DR-4) — attributed relate is idempotent for the association OBJECT,
    // not just the row. Repeating the same attributed triple must store exactly
    // one association object (the object store must be deduped on the same key as
    // the row), so a later unrelate that removes one row + one object cannot leave
    // a stale duplicate behind.
    // -----------------------------------------------------------------------

    // Arrange — both endpoints stored; the same attributed triple is related twice.
    //
    // Act — relate the SAME attributed (src, link, tgt, association) twice.
    //
    // Assert — exactly one row.
    //
    // Assert — exactly one association object stored (not two).
    [Test]
    public async Task RelateAsync_AttributedDuplicate_StoresSingleObjectAndRow()
    {
        var provider = SeededProvider("a", "b");
        IObjectSetWriter writer = provider;
        var association = new RelateAssociation("emp-1", new RelateNode("a"), new RelateNode("b"), "manages");

        await writer.RelateAsync(
            new RelateRequest { SourceDescriptor = nameof(RelateNode), SourceId = "a", LinkName = "links_to", TargetDescriptor = nameof(RelateNode), TargetId = "b" },
            "RelateAssociation",
            association);
        await writer.RelateAsync(
            new RelateRequest { SourceDescriptor = nameof(RelateNode), SourceId = "a", LinkName = "links_to", TargetDescriptor = nameof(RelateNode), TargetId = "b" },
            "RelateAssociation",
            association);

        var rows = provider.GetRelations(nameof(RelateNode), "a", "links_to");
        await Assert.That(rows).HasCount().EqualTo(1);
        await Assert.That(rows[0].AssociationObjectId).IsEqualTo("emp-1");

        var stored = await provider.ExecuteAsync<RelateAssociation>(
            new RootExpression(typeof(RelateAssociation), "RelateAssociation"));
        await Assert.That(stored.Items).HasCount().EqualTo(1);
        await Assert.That(stored.Items[0].Id).IsEqualTo("emp-1");
    }

    // -----------------------------------------------------------------------
    // F-HIGH-1 (DR-4) — write/remove key symmetry + orphaned-association cleanup.
    //
    // The relate-store write key is (TargetDescriptor, TargetId, AssociationObjectId).
    // Unrelate must remove on the SAME key: a plain unrelate removes ONLY the plain
    // row (association id == null); an attributed unrelate removes the single row
    // for its association id AND deletes the now-orphaned association object so it
    // is no longer queryable or traversable.
    // -----------------------------------------------------------------------

    // Arrange — relate plain x->y AND attributed x->y over the same endpoints.
    //
    // Act — plain unrelate removes ONLY the plain row.
    //
    // Assert — the attributed row survives intact.
    //
    // Assert — the association object is still queryable and traversable.
    [Test]
    public async Task UnrelateAsync_Plain_LeavesAttributedRowAndObject()
    {
        var provider = SeededProvider("a", "b");
        IObjectSetWriter writer = provider;
        var association = new RelateAssociation("emp-1", new RelateNode("a"), new RelateNode("b"), "manages");

        await writer.RelateAsync(new RelateRequest { SourceDescriptor = nameof(RelateNode), SourceId = "a", LinkName = "links_to", TargetDescriptor = nameof(RelateNode), TargetId = "b" });
        await writer.RelateAsync(
            new RelateRequest { SourceDescriptor = nameof(RelateNode), SourceId = "a", LinkName = "links_to", TargetDescriptor = nameof(RelateNode), TargetId = "b" },
            "RelateAssociation",
            association);

        await writer.UnrelateAsync(new RelateRequest { SourceDescriptor = nameof(RelateNode), SourceId = "a", LinkName = "links_to", TargetDescriptor = nameof(RelateNode), TargetId = "b" });

        var rows = provider.GetRelations(nameof(RelateNode), "a", "links_to");
        await Assert.That(rows).HasCount().EqualTo(1);
        await Assert.That(rows[0].AssociationObjectId).IsEqualTo("emp-1");

        var stored = await provider.ExecuteAsync<RelateAssociation>(
            new RootExpression(typeof(RelateAssociation), "RelateAssociation"));
        await Assert.That(stored.Items).HasCount().EqualTo(1);
        await Assert.That(stored.Items[0].Id).IsEqualTo("emp-1");
    }

    // Arrange — a single attributed relate.
    //
    // Act — attributed unrelate removes the row AND the orphaned association object.
    //
    // Assert — no row remains.
    //
    // Assert — the association object is no longer queryable.
    [Test]
    public async Task UnrelateAsync_Attributed_RemovesRowAndAssociationObject()
    {
        var provider = SeededProvider("a", "b");
        IObjectSetWriter writer = provider;
        var association = new RelateAssociation("emp-1", new RelateNode("a"), new RelateNode("b"), "manages");

        await writer.RelateAsync(
            new RelateRequest { SourceDescriptor = nameof(RelateNode), SourceId = "a", LinkName = "links_to", TargetDescriptor = nameof(RelateNode), TargetId = "b" },
            "RelateAssociation",
            association);

        await writer.UnrelateAsync(
            new RelateRequest { SourceDescriptor = nameof(RelateNode), SourceId = "a", LinkName = "links_to", TargetDescriptor = nameof(RelateNode), TargetId = "b" },
            new RelationAssociation { Descriptor = "RelateAssociation", Id = "emp-1" });

        var rows = provider.GetRelations(nameof(RelateNode), "a", "links_to");
        await Assert.That(rows).IsEmpty();

        var stored = await provider.ExecuteAsync<RelateAssociation>(
            new RootExpression(typeof(RelateAssociation), "RelateAssociation"));
        await Assert.That(stored.Items).IsEmpty();
    }

    // Arrange — a plain row + two attributed rows (distinct association ids)
    // over the same endpoint pair.
    //
    // Act — attributed-unrelate of emp-1 removes ONLY that row + its object.
    //
    // Assert — the plain row and the emp-2 attributed row survive.
    //
    // Assert — emp-2 survives as a stored object, emp-1 is gone.
    [Test]
    public async Task UnrelateAsync_Attributed_LeavesPlainAndSiblingAttributed()
    {
        var provider = SeededProvider("a", "b");
        IObjectSetWriter writer = provider;
        var first = new RelateAssociation("emp-1", new RelateNode("a"), new RelateNode("b"), "manages");
        var second = new RelateAssociation("emp-2", new RelateNode("a"), new RelateNode("b"), "mentors");

        await writer.RelateAsync(new RelateRequest { SourceDescriptor = nameof(RelateNode), SourceId = "a", LinkName = "links_to", TargetDescriptor = nameof(RelateNode), TargetId = "b" });
        await writer.RelateAsync(
            new RelateRequest { SourceDescriptor = nameof(RelateNode), SourceId = "a", LinkName = "links_to", TargetDescriptor = nameof(RelateNode), TargetId = "b" },
            "RelateAssociation",
            first);
        await writer.RelateAsync(
            new RelateRequest { SourceDescriptor = nameof(RelateNode), SourceId = "a", LinkName = "links_to", TargetDescriptor = nameof(RelateNode), TargetId = "b" },
            "RelateAssociation",
            second);

        await writer.UnrelateAsync(
            new RelateRequest { SourceDescriptor = nameof(RelateNode), SourceId = "a", LinkName = "links_to", TargetDescriptor = nameof(RelateNode), TargetId = "b" },
            new RelationAssociation { Descriptor = "RelateAssociation", Id = "emp-1" });

        var rows = provider.GetRelations(nameof(RelateNode), "a", "links_to");
        await Assert.That(rows).HasCount().EqualTo(2);
        var associationIds = rows.Select(r => r.AssociationObjectId).ToList();
        await Assert.That(associationIds).Contains((string?)null);
        await Assert.That(associationIds).Contains("emp-2");
        await Assert.That(associationIds).DoesNotContain("emp-1");

        var stored = await provider.ExecuteAsync<RelateAssociation>(
            new RootExpression(typeof(RelateAssociation), "RelateAssociation"));
        var storedIds = stored.Items.Select(r => r.Id).ToList();
        await Assert.That(storedIds).IsEquivalentTo(new[] { "emp-2" });
    }

    // -----------------------------------------------------------------------
    // FIX-D (DR-4) — attributed unrelate cleanup is CONDITIONAL on the row
    // removal actually matching. An unrelate naming a wrong (src, link, tgt)
    // tuple removes no row, so it must NOT delete the stored association object
    // (which would dangle the surviving correct row). The correct-tuple path
    // still removes both row and object.
    // -----------------------------------------------------------------------

    // Arrange — a single attributed relate a->b with association emp-1.
    //
    // Act — unrelate names the WRONG target ("c"): no row matches that triple.
    //
    // Assert — the correct row survives intact (no row was removed).
    //
    // Assert — the association object is NOT deleted (no dangling reference):
    // the surviving row still resolves to a stored object.
    [Test]
    public async Task UnrelateAsync_AttributedWrongTuple_DoesNotDeleteAssociationObject()
    {
        var provider = SeededProvider("a", "b", "c");
        IObjectSetWriter writer = provider;
        var association = new RelateAssociation("emp-1", new RelateNode("a"), new RelateNode("b"), "manages");

        await writer.RelateAsync(
            new RelateRequest { SourceDescriptor = nameof(RelateNode), SourceId = "a", LinkName = "links_to", TargetDescriptor = nameof(RelateNode), TargetId = "b" },
            "RelateAssociation",
            association);

        await writer.UnrelateAsync(
            new RelateRequest { SourceDescriptor = nameof(RelateNode), SourceId = "a", LinkName = "links_to", TargetDescriptor = nameof(RelateNode), TargetId = "c" },
            new RelationAssociation { Descriptor = "RelateAssociation", Id = "emp-1" });

        var rows = provider.GetRelations(nameof(RelateNode), "a", "links_to");
        await Assert.That(rows).HasCount().EqualTo(1);
        await Assert.That(rows[0].TargetId).IsEqualTo("b");
        await Assert.That(rows[0].AssociationObjectId).IsEqualTo("emp-1");

        var stored = await provider.ExecuteAsync<RelateAssociation>(
            new RootExpression(typeof(RelateAssociation), "RelateAssociation"));
        await Assert.That(stored.Items).HasCount().EqualTo(1);
        await Assert.That(stored.Items[0].Id).IsEqualTo("emp-1");
    }

    // Arrange — a single attributed relate a->b with association emp-1.
    //
    // Act — unrelate names the CORRECT triple.
    //
    // Assert — the row is gone.
    //
    // Assert — and so is the now-orphaned association object.
    [Test]
    public async Task UnrelateAsync_AttributedCorrectTuple_RemovesBothRowAndObject()
    {
        var provider = SeededProvider("a", "b");
        IObjectSetWriter writer = provider;
        var association = new RelateAssociation("emp-1", new RelateNode("a"), new RelateNode("b"), "manages");

        await writer.RelateAsync(
            new RelateRequest { SourceDescriptor = nameof(RelateNode), SourceId = "a", LinkName = "links_to", TargetDescriptor = nameof(RelateNode), TargetId = "b" },
            "RelateAssociation",
            association);

        await writer.UnrelateAsync(
            new RelateRequest { SourceDescriptor = nameof(RelateNode), SourceId = "a", LinkName = "links_to", TargetDescriptor = nameof(RelateNode), TargetId = "b" },
            new RelationAssociation { Descriptor = "RelateAssociation", Id = "emp-1" });

        var rows = provider.GetRelations(nameof(RelateNode), "a", "links_to");
        await Assert.That(rows).IsEmpty();

        var stored = await provider.ExecuteAsync<RelateAssociation>(
            new RootExpression(typeof(RelateAssociation), "RelateAssociation"));
        await Assert.That(stored.Items).IsEmpty();
    }

    // -----------------------------------------------------------------------
    // F-MED-4 — cancellation is observed at entry of every relate-store write,
    // matching StoreBatchAsync / StreamAsync.
    // -----------------------------------------------------------------------

    // No row was written under the canceled call.
    [Test]
    public async Task RelateAsync_Plain_CanceledToken_Throws()
    {
        var provider = SeededProvider("a", "b");
        IObjectSetWriter writer = provider;
        using var cts = new CancellationTokenSource();
        await cts.CancelAsync();

        await Assert.That(async () =>
                await writer.RelateAsync(new RelateRequest { SourceDescriptor = nameof(RelateNode), SourceId = "a", LinkName = "links_to", TargetDescriptor = nameof(RelateNode), TargetId = "b" }, cts.Token))
            .Throws<OperationCanceledException>();

        var rows = provider.GetRelations(nameof(RelateNode), "a", "links_to");
        await Assert.That(rows).IsEmpty();
    }

    // Neither the row nor the association object was written.
    [Test]
    public async Task RelateAsync_Attributed_CanceledToken_Throws()
    {
        var provider = SeededProvider("a", "b");
        IObjectSetWriter writer = provider;
        var association = new RelateAssociation("emp-1", new RelateNode("a"), new RelateNode("b"), "manages");
        using var cts = new CancellationTokenSource();
        await cts.CancelAsync();

        await Assert.That(async () =>
                await writer.RelateAsync(
                    new RelateRequest { SourceDescriptor = nameof(RelateNode), SourceId = "a", LinkName = "links_to", TargetDescriptor = nameof(RelateNode), TargetId = "b" },
                    "RelateAssociation",
                    association,
                    cts.Token))
            .Throws<OperationCanceledException>();

        var rows = provider.GetRelations(nameof(RelateNode), "a", "links_to");
        await Assert.That(rows).IsEmpty();
        var stored = await provider.ExecuteAsync<RelateAssociation>(
            new RootExpression(typeof(RelateAssociation), "RelateAssociation"));
        await Assert.That(stored.Items).IsEmpty();
    }

    // The row survives the canceled unrelate.
    [Test]
    public async Task UnrelateAsync_Plain_CanceledToken_Throws()
    {
        var provider = SeededProvider("a", "b");
        IObjectSetWriter writer = provider;
        await writer.RelateAsync(new RelateRequest { SourceDescriptor = nameof(RelateNode), SourceId = "a", LinkName = "links_to", TargetDescriptor = nameof(RelateNode), TargetId = "b" });
        using var cts = new CancellationTokenSource();
        await cts.CancelAsync();

        await Assert.That(async () =>
                await writer.UnrelateAsync(new RelateRequest { SourceDescriptor = nameof(RelateNode), SourceId = "a", LinkName = "links_to", TargetDescriptor = nameof(RelateNode), TargetId = "b" }, cts.Token))
            .Throws<OperationCanceledException>();

        var rows = provider.GetRelations(nameof(RelateNode), "a", "links_to");
        await Assert.That(rows).HasCount().EqualTo(1);
    }

    // The row and the association object both survive the canceled unrelate.
    [Test]
    public async Task UnrelateAsync_Attributed_CanceledToken_Throws()
    {
        var provider = SeededProvider("a", "b");
        IObjectSetWriter writer = provider;
        await writer.RelateAsync(
            new RelateRequest { SourceDescriptor = nameof(RelateNode), SourceId = "a", LinkName = "links_to", TargetDescriptor = nameof(RelateNode), TargetId = "b" },
            "RelateAssociation",
            new RelateAssociation("emp-1", new RelateNode("a"), new RelateNode("b"), "manages"));
        using var cts = new CancellationTokenSource();
        await cts.CancelAsync();

        await Assert.That(async () =>
                await writer.UnrelateAsync(
                    new RelateRequest { SourceDescriptor = nameof(RelateNode), SourceId = "a", LinkName = "links_to", TargetDescriptor = nameof(RelateNode), TargetId = "b" },
                    new RelationAssociation { Descriptor = "RelateAssociation", Id = "emp-1" },
                    cts.Token))
            .Throws<OperationCanceledException>();

        var rows = provider.GetRelations(nameof(RelateNode), "a", "links_to");
        await Assert.That(rows).HasCount().EqualTo(1);
        var stored = await provider.ExecuteAsync<RelateAssociation>(
            new RootExpression(typeof(RelateAssociation), "RelateAssociation"));
        await Assert.That(stored.Items).HasCount().EqualTo(1);
    }

    private static InMemoryObjectSetProvider SelfLoopAllowedProvider(params string[] ids)
    {
        var baseGraph = BuildGraph();
        var rewritten = baseGraph.ObjectTypes
            .Select(ot => ot with
            {
                Links = ot.Links
                    .Select(l => l with { AllowsSelfLoop = true })
                    .ToList(),
            })
            .ToList();

        var graph = new OntologyGraph(
            domains: baseGraph.Domains,
            objectTypes: rewritten,
            interfaces: baseGraph.Interfaces,
            crossDomainLinks: baseGraph.CrossDomainLinks,
            workflowChains: baseGraph.WorkflowChains);

        var provider = new InMemoryObjectSetProvider(graph);
        foreach (var id in ids)
        {
            provider.Seed(new RelateNode(id), id, nameof(RelateNode));
        }

        return provider;
    }

    /// <summary>
    /// Verifies that the record forms refuse a null relation or association.
    /// </summary>
    [Test]
    public async Task RecordForms_NullRequest_ThrowArgumentNull()
    {
        var writer = new InMemoryObjectSetProvider();
        var relation = new RelateRequest { SourceDescriptor = "A", SourceId = "a", LinkName = "links_to", TargetDescriptor = "B", TargetId = "b" };

        var relate = await Assert.ThrowsAsync<ArgumentNullException>(async () => await writer.RelateAsync(null!));
        await Assert.That(relate!.ParamName).IsEqualTo("relation");
        var unrelate = await Assert.ThrowsAsync<ArgumentNullException>(async () => await writer.UnrelateAsync(relation, (RelationAssociation)null!));
        await Assert.That(unrelate!.ParamName).IsEqualTo("association");
    }
}
