using Bifrost.Ontology.Builder;
using Bifrost.Ontology.Descriptors;
using Bifrost.Ontology.ObjectSets;

namespace Bifrost.Ontology.Tests;

public sealed class OntologyP22Tests
{
    public enum OrderStatus
    {
        Draft,
        Approved,
    }

    public sealed record P22Order(string Id, OrderStatus Status);

    public sealed record P22Customer(string Id);

    private sealed class P22OrderDomain : DomainOntology
    {
        public override string DomainName => "p22";

        protected override void Define(IOntologyBuilder builder)
        {
            builder.Object<P22Order>(obj =>
            {
                obj.Key(o => o.Id);
                obj.Property(o => o.Status).Required();
                obj.Lifecycle<OrderStatus>(o => o.Status, lc =>
                {
                    lc.State(OrderStatus.Draft).Initial();
                    lc.State(OrderStatus.Approved).Terminal();
                    lc.Transition(OrderStatus.Draft, OrderStatus.Approved, "approve");
                });
                obj.Action("approve").Description("Approves order");
                obj.Action("inspect")
                    .ValidFromState(OrderStatus.Draft)
                    .ValidFromState(OrderStatus.Approved);
                obj.HasMany<P22Customer>("customers");
            });

            builder.Object<P22Customer>(obj =>
            {
                obj.Key(c => c.Id);
            });
        }
    }

    [Test]
    public async Task ObjectTypeBuilder_ValidFromStates_PreservesExistingAndProjectedLifecycleTransitions()
    {
        var graphBuilder = new OntologyGraphBuilder();
        graphBuilder.AddDomain<P22OrderDomain>();
        var graph = graphBuilder.Build();

        var orderType = graph.GetObjectType("p22", nameof(P22Order));
        await Assert.That(orderType).IsNotNull();
        await Assert.That(orderType!.Lifecycle).IsNotNull();
        await Assert.That(orderType.Lifecycle!.Transitions.Count).IsEqualTo(3);

        var actual = orderType.Lifecycle.Transitions
            .Select(t => (t.FromState, t.ToState, t.TriggerActionName ?? string.Empty))
            .ToArray();
        await Assert.That(actual).IsEquivalentTo(new[]
        {
            ("Draft", "Approved", "approve"),
            ("Draft", "Draft", "inspect"),
            ("Approved", "Approved", "inspect"),
        });
    }

    [Test]
    public async Task OntologyBuilder_ApplyDelta_AddPropertyAndLink_PreserveExistingAndAppendedDescriptors()
    {
        IOntologyBuilder builder = new OntologyBuilder("Trading");
        var initialProp = new PropertyDescriptor("Symbol", typeof(string), IsRequired: true);
        var initialLink = new LinkDescriptor("Account", "Account", LinkCardinality.OneToOne);
        var orderDescriptor = new ObjectTypeDescriptor("Order", typeof(string), "Trading")
        {
            Source = DescriptorSource.Ingested,
            SourceId = "src-1",
            Properties = [initialProp],
            Links = [initialLink],
        };

        var ts = new DateTimeOffset(2026, 12, 1, 0, 0, 0, TimeSpan.Zero);
        builder.ApplyDelta(new OntologyDelta.AddObjectType(orderDescriptor) { SourceId = "src-1", Timestamp = ts });

        var addedProp = new PropertyDescriptor("Quantity", typeof(int), IsRequired: true);
        builder.ApplyDelta(new OntologyDelta.AddProperty("Trading", "Order", addedProp) { SourceId = "src-1", Timestamp = ts });

        var addedLink = new LinkDescriptor("Venue", "Venue", LinkCardinality.OneToMany);
        builder.ApplyDelta(new OntologyDelta.AddLink("Trading", "Order", addedLink) { SourceId = "src-1", Timestamp = ts });

        var built = ((OntologyBuilder)builder).ObjectTypes.Single();
        await Assert.That(built.Properties.Select(p => p.Name)).IsEquivalentTo(["Symbol", "Quantity"]);
        await Assert.That(built.Links.Select(l => l.Name)).IsEquivalentTo(["Account", "Venue"]);
    }

    [Test]
    public async Task InMemoryObjectSetProvider_TraverseLink_DeduplicatesSmallRelationSetInOrder()
    {
        var graphBuilder = new OntologyGraphBuilder();
        graphBuilder.AddDomain<P22OrderDomain>();
        var graph = graphBuilder.Build();

        var provider = new InMemoryObjectSetProvider(graph);
        IObjectSetWriter writer = provider;
        provider.Seed(new P22Order("ord-1", OrderStatus.Draft), "ord-1", nameof(P22Order));
        provider.Seed(new P22Customer("cust-1"), "cust-1", nameof(P22Customer));
        provider.Seed(new P22Customer("cust-2"), "cust-2", nameof(P22Customer));
        provider.Seed(new P22Customer("cust-3"), "cust-3", nameof(P22Customer));

        await writer.RelateAsync(new RelateRequest { SourceDescriptor = nameof(P22Order), SourceId = "ord-1", LinkName = "customers", TargetDescriptor = nameof(P22Customer), TargetId = "cust-2" });
        await writer.RelateAsync(new RelateRequest { SourceDescriptor = nameof(P22Order), SourceId = "ord-1", LinkName = "customers", TargetDescriptor = nameof(P22Customer), TargetId = "cust-1" });
        await writer.RelateAsync(new RelateRequest { SourceDescriptor = nameof(P22Order), SourceId = "ord-1", LinkName = "customers", TargetDescriptor = nameof(P22Customer), TargetId = "cust-2" });
        await writer.RelateAsync(new RelateRequest { SourceDescriptor = nameof(P22Order), SourceId = "ord-1", LinkName = "customers", TargetDescriptor = nameof(P22Customer), TargetId = "cust-3" });
        await writer.RelateAsync(new RelateRequest { SourceDescriptor = nameof(P22Order), SourceId = "ord-1", LinkName = "customers", TargetDescriptor = nameof(P22Customer), TargetId = "cust-1" });

        var expr = new TraverseLinkExpression(
            new RootExpression(typeof(P22Order), nameof(P22Order)),
            "customers",
            typeof(P22Customer),
            nameof(P22Customer));

        var result = await provider.ExecuteAsync<P22Customer>(expr);
        await Assert.That(result.Items.Select(c => c.Id)).IsEquivalentTo(["cust-2", "cust-1", "cust-3"]);
    }

    [Test]
    public async Task ActionCalculus_CdclLongWatchesAndWrittenMask_RemainSoundAcrossLabeledLoops()
    {
        var subject = new ActionSubject("p22", "Ledger");
        var lattice = new AuthorityLattice([], []);
        var props = Enumerable.Range(0, 70)
            .Select(i => new PredicatePropertyReference($"P{i}", PredicateScalarKind.Integer))
            .ToArray();

        var preDisjunction = ActionPredicate.Any(
            ActionPredicate.Property(props[0], PredicateComparisonOperator.Equal, PredicateLiteral.Integer(1)),
            ActionPredicate.Property(props[1], PredicateComparisonOperator.Equal, PredicateLiteral.Integer(1)),
            ActionPredicate.Property(props[2], PredicateComparisonOperator.Equal, PredicateLiteral.Integer(1)),
            ActionPredicate.Property(props[68], PredicateComparisonOperator.Equal, PredicateLiteral.Integer(1)));

        var a1 = new ActionDescriptor(subject, "step1", "step1")
        {
            Preconditions = [new ActionPrecondition(preDisjunction, "pre1")],
            Ensures =
            [
                new ActionGuarantee(ActionPredicate.Property(props[0], PredicateComparisonOperator.Equal, PredicateLiteral.Integer(0))),
                new ActionGuarantee(ActionPredicate.Property(props[1], PredicateComparisonOperator.Equal, PredicateLiteral.Integer(1))),
                new ActionGuarantee(ActionPredicate.Property(props[68], PredicateComparisonOperator.Equal, PredicateLiteral.Integer(2))),
            ],
            TouchedResources = [ActionResource.Property("P0"), ActionResource.Property("P1"), ActionResource.Property("P68")],
        };
        var a2 = new ActionDescriptor(subject, "step2", "step2")
        {
            Preconditions =
            [
                new ActionPrecondition(ActionPredicate.Property(props[68], PredicateComparisonOperator.Equal, PredicateLiteral.Integer(2)), "pre2a"),
                new ActionPrecondition(ActionPredicate.Property(props[1], PredicateComparisonOperator.Equal, PredicateLiteral.Integer(1)), "pre2b"),
                new ActionPrecondition(preDisjunction, "pre2c"),
            ],
            Ensures =
            [
                new ActionGuarantee(ActionPredicate.Property(props[1], PredicateComparisonOperator.Equal, PredicateLiteral.Integer(1))),
            ],
            TouchedResources = [ActionResource.Property("P1")],
        };

        var analysis = ActionCalculus.AnalyzeSequential(lattice, [a1, a2], CancellationToken.None);
        await Assert.That(analysis.Status).IsEqualTo(ActionCompositionAnalysisStatus.Proven);
    }
}
