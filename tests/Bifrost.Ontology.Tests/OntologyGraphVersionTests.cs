using System.Security.Cryptography;
using System.Text;
using System.Text.RegularExpressions;
using Bifrost.Ontology.Builder;
using Bifrost.Ontology.Descriptors;
using Bifrost.Ontology.Internal;

namespace Bifrost.Ontology.Tests;

public class OntologyGraphVersionTests
{
    private static readonly Regex LowercaseHex64 = new("^[0-9a-f]{64}$", RegexOptions.Compiled);

    // ------------------------------------------------------------------
    // Helpers — construct OntologyGraph instances directly via the
    // internal constructor so tests can isolate single structural deltas
    // without going through the full DSL pipeline.
    // ------------------------------------------------------------------

    private static OntologyGraph Graph(
        IReadOnlyList<DomainDescriptor>? domains = null,
        IReadOnlyList<ObjectTypeDescriptor>? objectTypes = null,
        IReadOnlyList<InterfaceDescriptor>? interfaces = null,
        IReadOnlyList<ResolvedCrossDomainLink>? crossDomainLinks = null,
        IReadOnlyList<WorkflowChain>? workflowChains = null,
        IReadOnlyList<string>? warnings = null)
    {
        return new OntologyGraph(
            domains ?? [],
            objectTypes ?? [],
            interfaces ?? [],
            crossDomainLinks ?? [],
            workflowChains ?? [],
            objectTypeNamesByType: null,
            warnings: warnings);
    }

    private static DomainDescriptor Domain(string name, params ObjectTypeDescriptor[] objectTypes) =>
        new(name) { ObjectTypes = objectTypes };

    private static ObjectTypeDescriptor ObjectType(
        string name,
        string domain,
        Type? clrType = null,
        PropertyDescriptor[]? properties = null,
        ActionDescriptor[]? actions = null,
        LinkDescriptor[]? links = null,
        EventDescriptor[]? events = null,
        InterfaceDescriptor[]? implementedInterfaces = null,
        LifecycleDescriptor? lifecycle = null,
        string? parentTypeName = null)
    {
        return new ObjectTypeDescriptor(name, clrType ?? typeof(object), domain)
        {
            Properties = properties ?? [],
            Actions = actions ?? [],
            Links = links ?? [],
            Events = events ?? [],
            ImplementedInterfaces = implementedInterfaces ?? [],
            Lifecycle = lifecycle,
            ParentTypeName = parentTypeName,
        };
    }

    [Test]
    public async Task Version_OnEmptyGraph_ReturnsLowercaseSha256Hex()
    {
        var graph = new OntologyGraphBuilder().Build();

        await Assert.That(graph.Version).IsNotNull();
        await Assert.That(graph.Version.Length).IsEqualTo(64);
        await Assert.That(LowercaseHex64.IsMatch(graph.Version)).IsTrue();
    }

    // Wire-format note: the "sha256:" prefix is added at the MCP _meta-emission
    // boundary (Track B's ResponseMeta factory), NOT on the property itself.
    // OntologyGraph.Version is bare hex.
    [Test]
    public async Task Version_OnEmptyGraph_DoesNotIncludeSha256Prefix()
    {
        var graph = new OntologyGraphBuilder().Build();

        await Assert.That(graph.Version.StartsWith("sha256:")).IsFalse();
    }

    [Test]
    public async Task Version_BuiltTwice_ReturnsSameHash()
    {
        var graphA = new OntologyGraphBuilder().Build();
        var graphB = new OntologyGraphBuilder().Build();

        await Assert.That(graphA.Version).IsEqualTo(graphB.Version);
    }

    [Test]
    public async Task Version_AuthorityCollectionsPreserveStructuralBoundaries()
    {
        var graphA = Graph(domains:
        [
            new DomainDescriptor("d")
            {
                AuthorityAxes =
                [
                    new AuthorityAxisDescriptor("a", ["b", "c"]),
                    new AuthorityAxisDescriptor("d", ["e"]),
                ],
            },
        ]);
        var graphB = Graph(domains:
        [
            new DomainDescriptor("d")
            {
                AuthorityAxes =
                [
                    new AuthorityAxisDescriptor("a", ["b"]),
                    new AuthorityAxisDescriptor("c", ["d", "e"]),
                ],
            },
        ]);

        await Assert.That(graphA.Version).IsNotEqualTo(graphB.Version);
    }

    // ------------------------------------------------------------------
    // A2: hasher must be sensitive to ObjectType structural changes.
    // ------------------------------------------------------------------

    [Test]
    public async Task Version_AddingObjectType_ChangesHash()
    {
        var graphA = Graph(domains: [Domain("d")]);

        var t = ObjectType("T", "d");
        var graphB = Graph(domains: [Domain("d", t)], objectTypes: [t]);

        await Assert.That(graphA.Version).IsNotEqualTo(graphB.Version);
    }

    [Test]
    public async Task Version_AddingProperty_ChangesHash()
    {
        var tA = ObjectType("T", "d");
        var graphA = Graph(domains: [Domain("d", tA)], objectTypes: [tA]);

        var tB = ObjectType("T", "d", properties:
        [
            new PropertyDescriptor("X", typeof(string)),
        ]);
        var graphB = Graph(domains: [Domain("d", tB)], objectTypes: [tB]);

        await Assert.That(graphA.Version).IsNotEqualTo(graphB.Version);
    }

    [Test]
    public async Task Version_RenamingAction_ChangesHash()
    {
        var tA = ObjectType("T", "d", actions:
        [
            new ActionDescriptor(new ActionSubject("d", "T"), "DoIt", "desc"),
        ]);
        var graphA = Graph(domains: [Domain("d", tA)], objectTypes: [tA]);

        var tB = ObjectType("T", "d", actions:
        [
            new ActionDescriptor(new ActionSubject("d", "T"), "DoItRenamed", "desc"),
        ]);
        var graphB = Graph(domains: [Domain("d", tB)], objectTypes: [tB]);

        await Assert.That(graphA.Version).IsNotEqualTo(graphB.Version);
    }

    [Test]
    public async Task Version_AddingLink_ChangesHash()
    {
        var tA = ObjectType("T", "d");
        var graphA = Graph(domains: [Domain("d", tA)], objectTypes: [tA]);

        var tB = ObjectType("T", "d", links:
        [
            new LinkDescriptor("ToOther", "Other", LinkCardinality.OneToMany),
        ]);
        var graphB = Graph(domains: [Domain("d", tB)], objectTypes: [tB]);

        await Assert.That(graphA.Version).IsNotEqualTo(graphB.Version);
    }

    [Test]
    public async Task Version_AddingEvent_ChangesHash()
    {
        var tA = ObjectType("T", "d");
        var graphA = Graph(domains: [Domain("d", tA)], objectTypes: [tA]);

        var tB = ObjectType("T", "d", events:
        [
            new EventDescriptor(typeof(int), "evt"),
        ]);
        var graphB = Graph(domains: [Domain("d", tB)], objectTypes: [tB]);

        await Assert.That(graphA.Version).IsNotEqualTo(graphB.Version);
    }

    [Test]
    public async Task Version_LifecycleStateAddition_ChangesHash()
    {
        var lcA = new LifecycleDescriptor
        {
            PropertyName = "Status",
            StateEnumTypeName = "S",
            States =
            [
                new LifecycleStateDescriptor { Name = "Open", IsInitial = true },
            ],
            Transitions = [],
        };
        var lcB = new LifecycleDescriptor
        {
            PropertyName = "Status",
            StateEnumTypeName = "S",
            States =
            [
                new LifecycleStateDescriptor { Name = "Open", IsInitial = true },
                new LifecycleStateDescriptor { Name = "Closed", IsTerminal = true },
            ],
            Transitions = [],
        };

        var tA = ObjectType("T", "d", lifecycle: lcA);
        var tB = ObjectType("T", "d", lifecycle: lcB);

        var graphA = Graph(domains: [Domain("d", tA)], objectTypes: [tA]);
        var graphB = Graph(domains: [Domain("d", tB)], objectTypes: [tB]);

        await Assert.That(graphA.Version).IsNotEqualTo(graphB.Version);
    }

    [Test]
    public async Task Version_ImplementedInterface_ChangesHash()
    {
        var iface = new InterfaceDescriptor("ISearchable", typeof(IDisposable));

        var tA = ObjectType("T", "d");
        var tB = ObjectType("T", "d", implementedInterfaces: [iface]);

        var graphA = Graph(domains: [Domain("d", tA)], objectTypes: [tA]);
        var graphB = Graph(domains: [Domain("d", tB)], objectTypes: [tB], interfaces: [iface]);

        await Assert.That(graphA.Version).IsNotEqualTo(graphB.Version);
    }

    // ------------------------------------------------------------------
    // MEDIUM-4: hasher must be sensitive to additional structural fields
    // (KeyProperty, ObjectKind, action dispatch routing, interface action
    // declarations, interface mappings) — design §4.1.
    // ------------------------------------------------------------------

    // Renaming the key property is a primary-key / dispatch-routing change
    // that must bust schema caches, even though property shape is unchanged.
    [Test]
    public async Task Version_RenamingKeyProperty_ChangesHash()
    {
        var tA = new ObjectTypeDescriptor("T", typeof(object), "d")
        {
            KeyProperty = new PropertyDescriptor("Id", typeof(string)),
            Properties = [new PropertyDescriptor("Id", typeof(string))],
        };
        var tB = new ObjectTypeDescriptor("T", typeof(object), "d")
        {
            KeyProperty = new PropertyDescriptor("Key", typeof(string)),
            Properties = [new PropertyDescriptor("Key", typeof(string))],
        };

        var graphA = Graph(domains: [Domain("d", tA)], objectTypes: [tA]);
        var graphB = Graph(domains: [Domain("d", tB)], objectTypes: [tB]);

        await Assert.That(graphA.Version).IsNotEqualTo(graphB.Version);
    }

    // ObjectKind (Entity vs Process) is a semantic shape designation that
    // changes how consumers reason about the type.
    [Test]
    public async Task Version_ChangingObjectKind_ChangesHash()
    {
        var tA = new ObjectTypeDescriptor("T", typeof(object), "d") { Kind = ObjectKind.Entity };
        var tB = new ObjectTypeDescriptor("T", typeof(object), "d") { Kind = ObjectKind.Process };

        var graphA = Graph(domains: [Domain("d", tA)], objectTypes: [tA]);
        var graphB = Graph(domains: [Domain("d", tB)], objectTypes: [tB]);

        await Assert.That(graphA.Version).IsNotEqualTo(graphB.Version);
    }

    // Rebinding an action's workflow reference changes dispatch routing
    // even though the action's surface (Name/Accepts/Returns) is identical.
    [Test]
    public async Task Version_RebindingActionWorkflow_ChangesHash()
    {
        var tA = ObjectType("T", "d", actions:
        [
            new ActionDescriptor(new ActionSubject("d", "T"), "DoIt", "desc")
            {
                BindingType = ActionBindingType.Workflow,
                BoundWorkflow = new WorkflowBindingReference("WorkflowA"),
            },
        ]);
        var tB = ObjectType("T", "d", actions:
        [
            new ActionDescriptor(new ActionSubject("d", "T"), "DoIt", "desc")
            {
                BindingType = ActionBindingType.Workflow,
                BoundWorkflow = new WorkflowBindingReference("WorkflowB"),
            },
        ]);

        var graphA = Graph(domains: [Domain("d", tA)], objectTypes: [tA]);
        var graphB = Graph(domains: [Domain("d", tB)], objectTypes: [tB]);

        await Assert.That(graphA.Version).IsNotEqualTo(graphB.Version);
    }

    // Provenance: independently executed this exact fixture against base revision
    // 45c86a63a9437abd920240b4dc95b235c0f72d37 with the legacy
    // BoundWorkflowName = "WorkflowA" initializer. Its public Graph.Version was
    // 17f5...4a00, so this is a before/after compatibility oracle rather than a
    // constant captured from the new typed serializer.
    [Test]
    public async Task Version_WorkflowBindingReference_PreservesSerializedHash()
    {
        var objectType = ObjectType("T", "d", actions:
        [
            new ActionDescriptor(new ActionSubject("d", "T"), "DoIt", "desc")
            {
                BindingType = ActionBindingType.Workflow,
                BoundWorkflow = new WorkflowBindingReference("WorkflowA"),
            },
        ]);
        var graph = Graph(domains: [Domain("d", objectType)], objectTypes: [objectType]);

        await Assert.That(graph.Version)
            .IsEqualTo("17f5da54ed8eeb9aa31e2796c6f5dce69d07cbf36d6c289564f8a5f641fc4a00");
    }

    // Rebinding BoundToolName / BoundToolMethod is also dispatch routing.
    [Test]
    public async Task Version_RebindingActionTool_ChangesHash()
    {
        var tA = ObjectType("T", "d", actions:
        [
            new ActionDescriptor(new ActionSubject("d", "T"), "DoIt", "desc")
            {
                BindingType = ActionBindingType.Tool,
                BoundToolName = "ToolA",
                BoundToolMethod = "Method1",
            },
        ]);
        var tB = ObjectType("T", "d", actions:
        [
            new ActionDescriptor(new ActionSubject("d", "T"), "DoIt", "desc")
            {
                BindingType = ActionBindingType.Tool,
                BoundToolName = "ToolB",
                BoundToolMethod = "Method1",
            },
        ]);

        var graphA = Graph(domains: [Domain("d", tA)], objectTypes: [tA]);
        var graphB = Graph(domains: [Domain("d", tB)], objectTypes: [tB]);

        await Assert.That(graphA.Version).IsNotEqualTo(graphB.Version);
    }

    // Interface actions are part of the schema agents reason about; adding
    // one must bust caches that exist for structural invalidation.
    [Test]
    public async Task Version_AddingInterfaceAction_ChangesHash()
    {
        var ifaceA = new InterfaceDescriptor("ISearchable", typeof(IDisposable));
        var ifaceB = new InterfaceDescriptor("ISearchable", typeof(IDisposable))
        {
            Actions =
            [
                new InterfaceActionDescriptor { Name = "Search" },
            ],
        };

        var graphA = Graph(domains: [Domain("d")], interfaces: [ifaceA]);
        var graphB = Graph(domains: [Domain("d")], interfaces: [ifaceB]);

        await Assert.That(graphA.Version).IsNotEqualTo(graphB.Version);
    }

    // InterfaceActionDescriptor.AcceptsTypeName is part of the action's
    // structural shape — changing it changes the contract.
    [Test]
    public async Task Version_ChangingInterfaceActionAcceptsType_ChangesHash()
    {
        var ifaceA = new InterfaceDescriptor("ISearchable", typeof(IDisposable))
        {
            Actions =
            [
                new InterfaceActionDescriptor { Name = "Search", AcceptsTypeName = "QueryA" },
            ],
        };
        var ifaceB = new InterfaceDescriptor("ISearchable", typeof(IDisposable))
        {
            Actions =
            [
                new InterfaceActionDescriptor { Name = "Search", AcceptsTypeName = "QueryB" },
            ],
        };

        var graphA = Graph(domains: [Domain("d")], interfaces: [ifaceA]);
        var graphB = Graph(domains: [Domain("d")], interfaces: [ifaceB]);

        await Assert.That(graphA.Version).IsNotEqualTo(graphB.Version);
    }

    // InterfacePropertyMappings are user-authored Via() bindings — rebinding
    // an interface property to a different local property is a dispatch
    // change, even though the type's local properties are unchanged.
    [Test]
    public async Task Version_ChangingInterfacePropertyMapping_ChangesHash()
    {
        var iface = new InterfaceDescriptor("ISearchable", typeof(IDisposable));
        var tA = new ObjectTypeDescriptor("T", typeof(object), "d")
        {
            ImplementedInterfaces = [iface],
            InterfacePropertyMappings =
            [
                new InterfacePropertyMapping("LocalA", "InterfaceProp", "ISearchable"),
            ],
        };
        var tB = new ObjectTypeDescriptor("T", typeof(object), "d")
        {
            ImplementedInterfaces = [iface],
            InterfacePropertyMappings =
            [
                new InterfacePropertyMapping("LocalB", "InterfaceProp", "ISearchable"),
            ],
        };

        var graphA = Graph(domains: [Domain("d", tA)], objectTypes: [tA], interfaces: [iface]);
        var graphB = Graph(domains: [Domain("d", tB)], objectTypes: [tB], interfaces: [iface]);

        await Assert.That(graphA.Version).IsNotEqualTo(graphB.Version);
    }

    // InterfaceActionMappings record which concrete action implements each
    // interface action. Source-of-truth user input; rebinding changes
    // dispatch.
    [Test]
    public async Task Version_ChangingInterfaceActionMapping_ChangesHash()
    {
        var iface = new InterfaceDescriptor("ISearchable", typeof(IDisposable));
        var tA = new ObjectTypeDescriptor("T", typeof(object), "d")
        {
            ImplementedInterfaces = [iface],
            InterfaceActionMappings =
            [
                new InterfaceActionMapping
                {
                    InterfaceActionName = "Search",
                    ConcreteActionName = "SearchAlpha",
                },
            ],
        };
        var tB = new ObjectTypeDescriptor("T", typeof(object), "d")
        {
            ImplementedInterfaces = [iface],
            InterfaceActionMappings =
            [
                new InterfaceActionMapping
                {
                    InterfaceActionName = "Search",
                    ConcreteActionName = "SearchBeta",
                },
            ],
        };

        var graphA = Graph(domains: [Domain("d", tA)], objectTypes: [tA], interfaces: [iface]);
        var graphB = Graph(domains: [Domain("d", tB)], objectTypes: [tB], interfaces: [iface]);

        await Assert.That(graphA.Version).IsNotEqualTo(graphB.Version);
    }

    // ------------------------------------------------------------------
    // A3: hasher must be sensitive to graph-level Interfaces,
    // CrossDomainLinks, and WorkflowChains.
    // ------------------------------------------------------------------

    [Test]
    public async Task Version_AddingInterface_ChangesHash()
    {
        var graphA = Graph(domains: [Domain("d")]);

        var iface = new InterfaceDescriptor("ISearchable", typeof(IDisposable));
        var graphB = Graph(domains: [Domain("d")], interfaces: [iface]);

        await Assert.That(graphA.Version).IsNotEqualTo(graphB.Version);
    }

    [Test]
    public async Task Version_AddingCrossDomainLink_ChangesHash()
    {
        var src = ObjectType("Src", "a");
        var tgt = ObjectType("Tgt", "b");
        var graphA = Graph(
            domains: [Domain("a", src), Domain("b", tgt)],
            objectTypes: [src, tgt]);

        var xdl = new ResolvedCrossDomainLink(
            "Link",
            "a",
            src,
            "b",
            tgt,
            LinkCardinality.OneToMany);
        var graphB = Graph(
            domains: [Domain("a", src), Domain("b", tgt)],
            objectTypes: [src, tgt],
            crossDomainLinks: [xdl]);

        await Assert.That(graphA.Version).IsNotEqualTo(graphB.Version);
    }

    [Test]
    public async Task Version_AddingWorkflowChain_ChangesHash()
    {
        var consumed = ObjectType("In", "d", clrType: typeof(int));
        var produced = ObjectType("Out", "d", clrType: typeof(string));
        var graphA = Graph(
            domains: [Domain("d", consumed, produced)],
            objectTypes: [consumed, produced]);

        var chain = new WorkflowChain("WF", consumed, produced);
        var graphB = Graph(
            domains: [Domain("d", consumed, produced)],
            objectTypes: [consumed, produced],
            workflowChains: [chain]);

        await Assert.That(graphA.Version).IsNotEqualTo(graphB.Version);
    }

    // ------------------------------------------------------------------
    // A4: hasher must be INSENSITIVE to free-form Description text and
    // to OntologyGraph.Warnings — design §4.1. Documentation churn must
    // not bust caches that exist for structural invalidation.
    // ------------------------------------------------------------------

    [Test]
    public async Task Version_ChangingActionDescription_DoesNotChangeHash()
    {
        var tA = ObjectType("T", "d", actions:
        [
            new ActionDescriptor(new ActionSubject("d", "T"), "DoIt", "Original description"),
        ]);
        var tB = ObjectType("T", "d", actions:
        [
            new ActionDescriptor(new ActionSubject("d", "T"), "DoIt", "Completely different prose"),
        ]);

        var graphA = Graph(domains: [Domain("d", tA)], objectTypes: [tA]);
        var graphB = Graph(domains: [Domain("d", tB)], objectTypes: [tB]);

        await Assert.That(graphA.Version).IsEqualTo(graphB.Version);
    }

    [Test]
    public async Task Version_ChangingActionSubject_ChangesHash()
    {
        var tA = ObjectType("T", "d", actions:
        [
            new ActionDescriptor(new ActionSubject("d", "T"), "DoIt", "desc"),
        ]);
        var tB = ObjectType("T", "d", actions:
        [
            new ActionDescriptor(new ActionSubject("other", "T"), "DoIt", "desc"),
        ]);

        var graphA = Graph(domains: [Domain("d", tA)], objectTypes: [tA]);
        var graphB = Graph(domains: [Domain("d", tB)], objectTypes: [tB]);

        await Assert.That(graphA.Version).IsNotEqualTo(graphB.Version);
    }

    [Test]
    public async Task Version_ChangingTypedRequirementOrGuarantee_ChangesHash()
    {
        var one = IntegerPredicate("Count", 1);
        var two = IntegerPredicate("Count", 2);
        var requirementA = ObjectType("T", "d", actions:
        [
            new ActionDescriptor(new ActionSubject("d", "T"), "DoIt", "desc")
            {
                Preconditions = [new ActionPrecondition(one, "presentation")],
            },
        ]);
        var requirementB = ObjectType("T", "d", actions:
        [
            new ActionDescriptor(new ActionSubject("d", "T"), "DoIt", "desc")
            {
                Preconditions = [new ActionPrecondition(two, "presentation")],
            },
        ]);
        var guarantee = ObjectType("T", "d", actions:
        [
            new ActionDescriptor(new ActionSubject("d", "T"), "DoIt", "desc")
            {
                Preconditions = [new ActionPrecondition(one, "presentation")],
                Ensures = [new ActionGuarantee(one)],
            },
        ]);

        var graphA = Graph(domains: [Domain("d", requirementA)], objectTypes: [requirementA]);
        var graphB = Graph(domains: [Domain("d", requirementB)], objectTypes: [requirementB]);
        var graphC = Graph(domains: [Domain("d", guarantee)], objectTypes: [guarantee]);

        await Assert.That(graphA.Version).IsNotEqualTo(graphB.Version);
        await Assert.That(graphA.Version).IsNotEqualTo(graphC.Version);
    }

    [Test]
    public async Task Version_PredicateDescriptionsAndRegistrationOrder_DoNotChangeHash()
    {
        var one = IntegerPredicate("Count", 1);
        var link = ActionPredicate.LinkExists("owner");
        var tA = ObjectType("T", "d", actions:
        [
            new ActionDescriptor(new ActionSubject("d", "T"), "DoIt", "desc")
            {
                Preconditions =
                [
                    new ActionPrecondition(one, "first prose"),
                    new ActionPrecondition(link, "second prose", ConstraintStrength.Soft),
                ],
                Ensures =
                [
                    new ActionGuarantee(one, "first guarantee prose"),
                    new ActionGuarantee(link, "second guarantee prose"),
                ],
            },
        ]);
        var tB = ObjectType("T", "d", actions:
        [
            new ActionDescriptor(new ActionSubject("d", "T"), "DoIt", "desc")
            {
                Preconditions =
                [
                    new ActionPrecondition(link, "changed prose", ConstraintStrength.Soft),
                    new ActionPrecondition(one, "also changed"),
                ],
                Ensures =
                [
                    new ActionGuarantee(link, "changed guarantee prose"),
                    new ActionGuarantee(one, null),
                ],
            },
        ]);

        var graphA = Graph(domains: [Domain("d", tA)], objectTypes: [tA]);
        var graphB = Graph(domains: [Domain("d", tB)], objectTypes: [tB]);

        await Assert.That(graphA.Version).IsEqualTo(graphB.Version);
    }

    [Test]
    public async Task Version_CustomSemanticInputsParticipateButDescriptionsDoNot()
    {
        var customA = ActionPredicate.Custom(
            "policy.v1",
            [PredicateLiteral.String("alpha")],
            [ActionResource.Property("Status")]);
        var customB = ActionPredicate.Custom(
            "policy.v1",
            [PredicateLiteral.String("beta")],
            [ActionResource.Property("Status")]);
        var customWithDifferentKey = ActionPredicate.Custom(
            "policy.v2",
            [PredicateLiteral.String("alpha")],
            [ActionResource.Property("Status")]);
        var customWithDifferentReadSet = ActionPredicate.Custom(
            "policy.v1",
            [PredicateLiteral.String("alpha")],
            [ActionResource.Link("Status")]);
        var tA = ObjectType("T", "d", actions:
        [
            new ActionDescriptor(new ActionSubject("d", "T"), "DoIt", "desc")
            {
                Preconditions = [new ActionPrecondition(customA, "first description")],
            },
        ]);
        var tAWithNewProse = ObjectType("T", "d", actions:
        [
            new ActionDescriptor(new ActionSubject("d", "T"), "DoIt", "desc")
            {
                Preconditions = [new ActionPrecondition(customA, "changed description")],
            },
        ]);
        var tB = ObjectType("T", "d", actions:
        [
            new ActionDescriptor(new ActionSubject("d", "T"), "DoIt", "desc")
            {
                Preconditions = [new ActionPrecondition(customB, "first description")],
            },
        ]);
        var tWithDifferentKey = ObjectType("T", "d", actions:
        [
            new ActionDescriptor(new ActionSubject("d", "T"), "DoIt", "desc")
            {
                Preconditions = [new ActionPrecondition(customWithDifferentKey, "first description")],
            },
        ]);
        var tWithDifferentReadSet = ObjectType("T", "d", actions:
        [
            new ActionDescriptor(new ActionSubject("d", "T"), "DoIt", "desc")
            {
                Preconditions = [new ActionPrecondition(customWithDifferentReadSet, "first description")],
            },
        ]);

        var graphA = Graph(domains: [Domain("d", tA)], objectTypes: [tA]);
        var graphAWithNewProse = Graph(
            domains: [Domain("d", tAWithNewProse)],
            objectTypes: [tAWithNewProse]);
        var graphB = Graph(domains: [Domain("d", tB)], objectTypes: [tB]);
        var graphWithDifferentKey = Graph(
            domains: [Domain("d", tWithDifferentKey)],
            objectTypes: [tWithDifferentKey]);
        var graphWithDifferentReadSet = Graph(
            domains: [Domain("d", tWithDifferentReadSet)],
            objectTypes: [tWithDifferentReadSet]);

        await Assert.That(graphA.Version).IsEqualTo(graphAWithNewProse.Version);
        await Assert.That(graphA.Version).IsNotEqualTo(graphB.Version);
        await Assert.That(graphA.Version).IsNotEqualTo(graphWithDifferentKey.Version);
        await Assert.That(graphA.Version).IsNotEqualTo(graphWithDifferentReadSet.Version);
    }

    [Test]
    public async Task Version_ChangingLinkDescription_DoesNotChangeHash()
    {
        var tA = ObjectType("T", "d", links:
        [
            new LinkDescriptor("ToOther", "Other", LinkCardinality.OneToMany)
            {
                Description = "Original",
            },
        ]);
        var tB = ObjectType("T", "d", links:
        [
            new LinkDescriptor("ToOther", "Other", LinkCardinality.OneToMany)
            {
                Description = "Different",
            },
        ]);

        var graphA = Graph(domains: [Domain("d", tA)], objectTypes: [tA]);
        var graphB = Graph(domains: [Domain("d", tB)], objectTypes: [tB]);

        await Assert.That(graphA.Version).IsEqualTo(graphB.Version);
    }

    // InterfaceActionDescriptor.Description is free-form documentation,
    // matching the broader exclusion of Description fields from the hash.
    [Test]
    public async Task Version_ChangingInterfaceActionDescription_DoesNotChangeHash()
    {
        var ifaceA = new InterfaceDescriptor("ISearchable", typeof(IDisposable))
        {
            Actions =
            [
                new InterfaceActionDescriptor { Name = "Search", Description = "Original prose" },
            ],
        };
        var ifaceB = new InterfaceDescriptor("ISearchable", typeof(IDisposable))
        {
            Actions =
            [
                new InterfaceActionDescriptor { Name = "Search", Description = "Different prose" },
            ],
        };

        var graphA = Graph(domains: [Domain("d")], interfaces: [ifaceA]);
        var graphB = Graph(domains: [Domain("d")], interfaces: [ifaceB]);

        await Assert.That(graphA.Version).IsEqualTo(graphB.Version);
    }

    // Graphs with identical structural shape but different Warnings lists.
    // Warnings are advisory diagnostic output; they must not influence the
    // structural cache key.
    [Test]
    public async Task Version_DifferingWarnings_DoesNotChangeHash()
    {
        var graphA = Graph(domains: [Domain("d")], warnings: []);
        var graphB = Graph(domains: [Domain("d")], warnings: ["orphan interface"]);

        await Assert.That(graphA.Version).IsEqualTo(graphB.Version);
    }

    // ------------------------------------------------------------------
    // A5: reference fixture pins a known hash so any future drift in
    // OntologyGraphHasher serialization shape (field order, framing,
    // included fields) becomes a visible failure in CI.
    // ------------------------------------------------------------------

    // Pinned hash for the reference fixture. If this changes, the
    // OntologyGraphHasher serialization shape has drifted — review the diff
    // before updating.
    //
    // Regeneration: when intentionally adding or removing a field from the hash,
    // run this test once with the old constant, capture the new hash from the
    // assertion failure message, and replace the constant. Confirm the diff
    // matches the intended hasher change before committing.
    //
    // Last regenerated for typed action calculus (#168): action subjects,
    // normalized typed requirements/guarantees, and explicit collection framing
    // now participate in graph identity while presentation prose stays excluded.
    private const string ReferenceFixtureVersion =
        "004643e0888a8eebaf686df5c019d21c0c834b24720d495186442b4a6c1e6494";

    [Test]
    public async Task Version_ReferenceFixture_MatchesPinnedConstant()
    {
        var graph = BuildReferenceFixture();

        await Assert.That(graph.Version).IsEqualTo(ReferenceFixtureVersion);
    }

    // ------------------------------------------------------------------
    // Permutation invariance — pins the canonicalization-via-sort guarantee
    // across all four contribution surfaces: domain order, ObjectType order
    // within a domain, CrossDomainLink order, and WorkflowChain order.
    //
    // CodeRabbit PR #49 nit: ensures shuffled registration order produces
    // the same hash, which depends on the tie-breaker chain in
    // OntologyGraphHasher being a *total* order over structural fields.
    // Without complete tie-breakers, two equivalent collections can sort
    // differently when their primary keys collide.
    // ------------------------------------------------------------------

    [Test]
    public async Task Version_ShuffledRegistrationOrder_DoesNotChangeHash()
    {
        var graphA = BuildPermutationFixture(shuffled: false);
        var graphB = BuildPermutationFixture(shuffled: true);

        await Assert.That(graphA.Version).IsEqualTo(graphB.Version);
    }

    // Two domains, each with two object types. Two cross-domain links share
    // the same SourceDomain (forcing the tie-breaker on TargetDomain /
    // TargetObjectType / Cardinality to be exercised). Two workflow chains
    // share the same WorkflowName (forcing the tie-breaker on
    // ConsumedType.ClrType.FullName / ProducedType.ClrType.FullName).
    //
    // Two CDLs sharing SourceDomain = "domA" and SourceObjectType = alphaA.
    // Their primary key (SourceDomain, SourceObjectType.Name, Name) DIFFERS
    // by Name, but we deliberately also vary TargetDomain/TargetObjectType
    // so the tie-breaker chain is the only thing that fully orders them
    // when consumers register the same logical link with permutations.
    //
    // Two workflow chains sharing WorkflowName = "Pipeline". Without the
    // tie-breaker on ConsumedType / ProducedType, swapping their order
    // would not be canonicalized.
    private static OntologyGraph BuildPermutationFixture(bool shuffled)
    {
        var alphaA = new ObjectTypeDescriptor("Alpha", typeof(int), "domA");
        var betaA = new ObjectTypeDescriptor("Beta", typeof(long), "domA");
        var gammaB = new ObjectTypeDescriptor("Gamma", typeof(string), "domB");
        var deltaB = new ObjectTypeDescriptor("Delta", typeof(double), "domB");

        var domA = new DomainDescriptor("domA")
        {
            ObjectTypes = shuffled ? [betaA, alphaA] : [alphaA, betaA],
        };
        var domB = new DomainDescriptor("domB")
        {
            ObjectTypes = shuffled ? [deltaB, gammaB] : [gammaB, deltaB],
        };

        var xdl1 = new ResolvedCrossDomainLink(
            "linkOne", "domA", alphaA, "domB", gammaB, LinkCardinality.OneToOne);
        var xdl2 = new ResolvedCrossDomainLink(
            "linkTwo", "domA", alphaA, "domB", deltaB, LinkCardinality.OneToMany);

        var wf1 = new WorkflowChain("Pipeline", alphaA, gammaB);
        var wf2 = new WorkflowChain("Pipeline", betaA, deltaB);

        var domains = shuffled ? new[] { domB, domA } : new[] { domA, domB };
        var objectTypes = shuffled
            ? new[] { deltaB, gammaB, betaA, alphaA }
            : new[] { alphaA, betaA, gammaB, deltaB };
        var crossDomainLinks = shuffled ? new[] { xdl2, xdl1 } : new[] { xdl1, xdl2 };
        var workflowChains = shuffled ? new[] { wf2, wf1 } : new[] { wf1, wf2 };

        return new OntologyGraph(
            domains,
            objectTypes,
            interfaces: [],
            crossDomainLinks: crossDomainLinks,
            workflowChains: workflowChains);
    }

    // ------------------------------------------------------------------
    // ComputeVersion null-graph guard — defensive guard at the entry point.
    // CodeRabbit PR #49 nit: ArgumentNullException.ThrowIfNull(graph).
    // ------------------------------------------------------------------

    [Test]
    public async Task ComputeVersion_NullGraph_Throws()
    {
        await Assert.That(() => OntologyGraphHasher.ComputeVersion(null!))
            .Throws<ArgumentNullException>();
    }

    // Two domains, one ObjectType with a property + an action + a link,
    // one cross-domain link, one workflow chain. Small enough that the
    // pinned constant is easy to recompute by hand if needed; large
    // enough to exercise every section of the hasher.
    private static OntologyGraph BuildReferenceFixture()
    {
        var orderType = new ObjectTypeDescriptor("Order", typeof(int), "trading")
        {
            Properties =
            [
                new PropertyDescriptor("Id", typeof(string), IsRequired: true),
            ],
            Actions =
            [
                new ActionDescriptor(
                    new ActionSubject("trading", "Order"),
                    "Submit",
                    "submit the order"),
            ],
            Links =
            [
                new LinkDescriptor("ForInstrument", "Instrument", LinkCardinality.OneToOne),
            ],
        };
        var instrumentType = new ObjectTypeDescriptor("Instrument", typeof(string), "market-data");

        var domains = new[]
        {
            new DomainDescriptor("trading") { ObjectTypes = [orderType] },
            new DomainDescriptor("market-data") { ObjectTypes = [instrumentType] },
        };

        var xdl = new ResolvedCrossDomainLink(
            "OrderToInstrument",
            "trading",
            orderType,
            "market-data",
            instrumentType,
            LinkCardinality.OneToOne);

        var chain = new WorkflowChain("OrderFlow", orderType, instrumentType);

        return new OntologyGraph(
            domains,
            [orderType, instrumentType],
            interfaces: [],
            crossDomainLinks: [xdl],
            workflowChains: [chain]);
    }

    [Test]
    public async Task ComputeVersion_StreamingMatchesLegacyBinaryWriterFraming()
    {
        string longAscii = new string('x', 900);
        string longUtf8 = string.Concat(Enumerable.Repeat("領域-日本語-🚀-αβγ-", 60));

        var iface = new InterfaceDescriptor(
            "IAuditable_領域",
            typeof(object),
            [
                new PropertyDescriptor("TraceId", typeof(string)),
                new PropertyDescriptor("Embedding", typeof(float[])) { Kind = PropertyKind.Vector, VectorDimensions = 128 },
            ])
        {
            Actions =
            [
                new InterfaceActionDescriptor { Name = "Audit_監査", Description = "Audit description", AcceptsTypeName = "RequestDto", ReturnsTypeName = "ResponseDto" },
            ],
        };

        var symbolOnlySource = new ObjectTypeDescriptor
        {
            Name = "IngestedEntity_" + longUtf8,
            DomainName = "polyglot-領域",
            SymbolKey = "scip-typescript npm pkg 1.0 IngestedEntity#" + longAscii,
        };

        var symbolOnlyTarget = new ObjectTypeDescriptor
        {
            Name = "TargetEntity",
            DomainName = "polyglot-領域",
            SymbolKey = "scip-python pypi pkg 2.0 TargetEntity#",
        };

        var richType = new ObjectTypeDescriptor("Invoice_請求書", typeof(int), "billing-領域")
        {
            ParentTypeName = "BaseDoc_" + longAscii,
            Kind = ObjectKind.Process,
            KeyProperty = new PropertyDescriptor("InvoiceKey", typeof(string), IsRequired: true),
            Properties =
            [
                new PropertyDescriptor("InvoiceKey", typeof(string), IsRequired: true),
                new PropertyDescriptor("LongMemo_" + longUtf8, typeof(string), IsRequired: false),
                new PropertyDescriptor("SummaryVec", typeof(float[])) { Kind = PropertyKind.Vector, VectorDimensions = 256 },
            ],
            Actions =
            [
                new ActionDescriptor(
                    new ActionSubject("billing-領域", "Invoice_請求書"),
                    "Approve_承認",
                    "prose ignored")
                {
                    AcceptsType = typeof(string),
                    ReturnsType = typeof(bool),
                    BindingType = ActionBindingType.Tool,
                    BoundToolName = "tool-" + longAscii,
                    BoundToolMethod = "approve",
                    IsReadOnly = false,
                    Idempotent = true,
                    RequiresConfirmation = true,
                    RequiredAuthority = "finance.approver",
                    CompensatingActionName = "Revert",
                    AllowedClients = ["cli", "mcp-🚀"],
                    TouchedResources = [ActionResource.Property("Status")],
                    Preconditions = [new ActionPrecondition(IntegerPredicate("Amount", 10), "ignored", ConstraintStrength.Hard)],
                    Ensures = [new ActionGuarantee(IntegerPredicate("Approved", 1), "ignored")],
                    Postconditions = [new ActionPostcondition { Kind = PostconditionKind.ModifiesProperty, PropertyName = "Status" }],
                },
            ],
            Links =
            [
                new LinkDescriptor("LineItems", "LineItem", LinkCardinality.OneToMany),
            ],
            Events =
            [
                new EventDescriptor(typeof(InvalidOperationException), "ignored")
                {
                    Severity = EventSeverity.Warning,
                    MaterializedLinks = ["LineItems"],
                    UpdatedProperties = ["Status"],
                },
            ],
            Lifecycle = new LifecycleDescriptor
            {
                PropertyName = "Status",
                StateEnumTypeName = "InvoiceStatus",
                States =
                [
                    new LifecycleStateDescriptor { Name = "Draft", IsInitial = true, IsTerminal = false },
                    new LifecycleStateDescriptor { Name = "Settled_完了", IsInitial = false, IsTerminal = true },
                ],
                Transitions =
                [
                    new LifecycleTransitionDescriptor { FromState = "Draft", ToState = "Settled_完了", TriggerActionName = "Approve_承認" },
                ],
            },
            ImplementedInterfaces = [iface],
            InterfacePropertyMappings =
            [
                new InterfacePropertyMapping("InvoiceKey", "TraceId", "IAuditable_領域"),
            ],
            InterfaceActionMappings =
            [
                new InterfaceActionMapping { InterfaceActionName = "Audit_監査", ConcreteActionName = "Approve_承認" },
            ],
        };

        var billingDomain = new DomainDescriptor("billing-領域")
        {
            ObjectTypes = [richType],
            AuthorityAxes = [new AuthorityAxisDescriptor("scope", ["read", "write", "admin_" + longAscii])],
            Authorities =
            [
                new AuthorityDescriptor("finance.approver")
                {
                    Coordinates = System.Collections.Immutable.ImmutableDictionary.CreateRange(
                        [new KeyValuePair<string, string>("scope", "write")]),
                    ExplicitImplications = ["finance.reader"],
                },
            ],
        };

        var polyglotDomain = new DomainDescriptor("polyglot-領域")
        {
            ObjectTypes = [symbolOnlySource, symbolOnlyTarget],
        };

        var graph = new OntologyGraph(
            [billingDomain, polyglotDomain],
            [richType, symbolOnlySource, symbolOnlyTarget],
            [iface],
            [new ResolvedCrossDomainLink("Cross_連携", "billing-領域", richType, "polyglot-領域", symbolOnlyTarget, LinkCardinality.OneToMany)],
            [new WorkflowChain("Flow_" + longUtf8, symbolOnlySource, symbolOnlyTarget)]);

        string actual = OntologyGraphHasher.ComputeVersion(graph);
        string expected = ComputeLegacyBinaryWriterHash(graph);

        await Assert.That(actual).IsEqualTo(expected);
    }

    private static string ComputeLegacyBinaryWriterHash(OntologyGraph graph)
    {
        using var ms = new MemoryStream();
        using (var writer = new BinaryWriter(ms, Encoding.UTF8, leaveOpen: true))
        {
            writer.Write("DOMAINS|");
            foreach (var name in graph.Domains.Select(d => d.DomainName).OrderBy(n => n, StringComparer.Ordinal))
            {
                WriteLegacyString(writer, name);
            }

            writer.Write("|END_DOMAINS");

            writer.Write("AUTHORITIES|");
            var domains = graph.Domains.OrderBy(domain => domain.DomainName, StringComparer.Ordinal).ToArray();
            writer.Write(domains.Length);
            foreach (var domain in domains)
            {
                WriteLegacyString(writer, domain.DomainName);
                var axes = domain.AuthorityAxes.OrderBy(axis => axis.Name, StringComparer.Ordinal).ToArray();
                writer.Write(axes.Length);
                foreach (var axis in axes)
                {
                    WriteLegacyString(writer, axis.Name);
                    writer.Write(axis.Levels.Length);
                    foreach (var level in axis.Levels)
                    {
                        WriteLegacyString(writer, level);
                    }
                }

                var authorities = domain.Authorities.OrderBy(authority => authority.Name, StringComparer.Ordinal).ToArray();
                writer.Write(authorities.Length);
                foreach (var authority in authorities)
                {
                    WriteLegacyString(writer, authority.Name);
                    var coordinates = authority.Coordinates.OrderBy(coordinate => coordinate.Key, StringComparer.Ordinal).ToArray();
                    writer.Write(coordinates.Length);
                    foreach (var coordinate in coordinates)
                    {
                        WriteLegacyString(writer, coordinate.Key);
                        WriteLegacyString(writer, coordinate.Value);
                    }

                    var implications = authority.ExplicitImplications.Order(StringComparer.Ordinal).ToArray();
                    writer.Write(implications.Length);
                    foreach (var implied in implications)
                    {
                        WriteLegacyString(writer, implied);
                    }
                }
            }

            writer.Write("|END_AUTHORITIES");

            writer.Write("OBJECT_TYPES|");
            foreach (var ot in graph.ObjectTypes.OrderBy(ot => ot.DomainName, StringComparer.Ordinal).ThenBy(ot => ot.Name, StringComparer.Ordinal))
            {
                writer.Write("OT|");
                WriteLegacyString(writer, ot.DomainName);
                WriteLegacyString(writer, ot.Name);
                WriteLegacyString(writer, ot.ParentTypeName ?? string.Empty);
                writer.Write((byte)ot.Kind);
                WriteLegacyString(writer, ot.KeyProperty?.Name ?? string.Empty);

                writer.Write("|PROPS|");
                foreach (var p in ot.Properties.OrderBy(p => p.Name, StringComparer.Ordinal))
                {
                    writer.Write("P|");
                    WriteLegacyString(writer, p.Name);
                    WriteLegacyString(writer, p.Kind.ToString());
                    WriteLegacyString(writer, p.PropertyType.FullName ?? string.Empty);
                    writer.Write(p.IsRequired);
                    writer.Write(p.VectorDimensions ?? 0);
                }

                writer.Write("|ACTIONS|");
                foreach (var a in ot.Actions.OrderBy(a => a.Name, StringComparer.Ordinal))
                {
                    writer.Write("A|");
                    WriteLegacyString(writer, a.Subject.DomainName);
                    WriteLegacyString(writer, a.Subject.ObjectTypeName);
                    WriteLegacyString(writer, a.Name);
                    WriteLegacyString(writer, a.AcceptsType?.FullName ?? string.Empty);
                    WriteLegacyString(writer, a.ReturnsType?.FullName ?? string.Empty);
                    WriteLegacyString(writer, a.BindingType.ToString());
                    WriteLegacyString(writer, a.BoundWorkflow?.WorkflowId ?? string.Empty);
                    WriteLegacyString(writer, a.BoundToolName ?? string.Empty);
                    WriteLegacyString(writer, a.BoundToolMethod ?? string.Empty);
                    writer.Write(a.IsReadOnly);
                    writer.Write(a.Idempotent);
                    writer.Write(a.RequiresConfirmation);
                    WriteLegacyString(writer, a.RequiredAuthority ?? string.Empty);
                    WriteLegacyString(writer, a.CompensatingActionName ?? string.Empty);

                    writer.Write("|CLIENTS|");
                    var clients = a.AllowedClients.Order(StringComparer.Ordinal).ToArray();
                    writer.Write(clients.Length);
                    foreach (var client in clients)
                    {
                        WriteLegacyString(writer, client);
                    }

                    writer.Write("|TOUCHES|");
                    var touchedResources = a.TouchedResources.OrderBy(resource => resource.Kind).ThenBy(resource => resource.Name, StringComparer.Ordinal).ToArray();
                    writer.Write(touchedResources.Length);
                    foreach (var resource in touchedResources)
                    {
                        WriteLegacyString(writer, resource.Kind.ToString());
                        WriteLegacyString(writer, resource.Name);
                    }

                    writer.Write("|PRE|");
                    var preconditions = a.Preconditions.OrderBy(precondition => precondition.Strength).ThenBy(precondition => precondition.Predicate.CanonicalToken, StringComparer.Ordinal).ToArray();
                    writer.Write(preconditions.Length);
                    foreach (var precondition in preconditions)
                    {
                        WriteLegacyString(writer, precondition.Predicate.CanonicalToken);
                        WriteLegacyString(writer, precondition.Strength.ToString());
                    }

                    writer.Write("|ENSURES|");
                    var guarantees = a.Ensures.OrderBy(guarantee => guarantee.Predicate.CanonicalToken, StringComparer.Ordinal).ToArray();
                    writer.Write(guarantees.Length);
                    foreach (var guarantee in guarantees)
                    {
                        WriteLegacyString(writer, guarantee.Predicate.CanonicalToken);
                    }

                    writer.Write("|POST|");
                    var postconditions = a.Postconditions
                        .OrderBy(x => x.Kind.ToString(), StringComparer.Ordinal)
                        .ThenBy(x => x.PropertyName ?? string.Empty, StringComparer.Ordinal)
                        .ThenBy(x => x.LinkName ?? string.Empty, StringComparer.Ordinal)
                        .ThenBy(x => x.EventTypeName ?? string.Empty, StringComparer.Ordinal)
                        .ThenBy(x => x.TargetTypeName ?? string.Empty, StringComparer.Ordinal)
                        .ToArray();
                    writer.Write(postconditions.Length);
                    foreach (var pc in postconditions)
                    {
                        WriteLegacyString(writer, pc.Kind.ToString());
                        WriteLegacyString(writer, pc.PropertyName ?? string.Empty);
                        WriteLegacyString(writer, pc.LinkName ?? string.Empty);
                        WriteLegacyString(writer, pc.EventTypeName ?? string.Empty);
                        WriteLegacyString(writer, pc.TargetTypeName ?? string.Empty);
                    }
                }

                writer.Write("|LINKS|");
                foreach (var l in ot.Links.OrderBy(l => l.Name, StringComparer.Ordinal))
                {
                    writer.Write("L|");
                    WriteLegacyString(writer, l.Name);
                    WriteLegacyString(writer, l.TargetTypeName);
                    WriteLegacyString(writer, l.Cardinality.ToString());
                }

                writer.Write("|EVENTS|");
                foreach (var e in ot.Events.OrderBy(e => e.EventType.FullName ?? string.Empty, StringComparer.Ordinal))
                {
                    writer.Write("E|");
                    WriteLegacyString(writer, e.EventType.FullName ?? string.Empty);
                    WriteLegacyString(writer, e.Severity.ToString());
                    writer.Write("|ML|");
                    foreach (var ml in e.MaterializedLinks.OrderBy(x => x, StringComparer.Ordinal))
                    {
                        WriteLegacyString(writer, ml);
                    }

                    writer.Write("|UP|");
                    foreach (var up in e.UpdatedProperties.OrderBy(x => x, StringComparer.Ordinal))
                    {
                        WriteLegacyString(writer, up);
                    }
                }

                writer.Write("|LIFECYCLE|");
                if (ot.Lifecycle is { } lc)
                {
                    writer.Write("LC|");
                    WriteLegacyString(writer, lc.PropertyName);
                    WriteLegacyString(writer, lc.StateEnumTypeName);
                    writer.Write("|STATES|");
                    foreach (var s in lc.States.OrderBy(s => s.Name, StringComparer.Ordinal))
                    {
                        WriteLegacyString(writer, s.Name);
                        writer.Write(s.IsInitial);
                        writer.Write(s.IsTerminal);
                    }

                    writer.Write("|TRANS|");
                    foreach (var t in lc.Transitions
                                          .OrderBy(t => t.FromState, StringComparer.Ordinal)
                                          .ThenBy(t => t.ToState, StringComparer.Ordinal)
                                          .ThenBy(t => t.TriggerActionName ?? string.Empty, StringComparer.Ordinal)
                                          .ThenBy(t => t.TriggerEventTypeName ?? string.Empty, StringComparer.Ordinal))
                    {
                        WriteLegacyString(writer, t.FromState);
                        WriteLegacyString(writer, t.ToState);
                        WriteLegacyString(writer, t.TriggerActionName ?? string.Empty);
                        WriteLegacyString(writer, t.TriggerEventTypeName ?? string.Empty);
                    }
                }

                writer.Write("|IFACES|");
                foreach (var i in ot.ImplementedInterfaces.OrderBy(i => i.Name, StringComparer.Ordinal))
                {
                    WriteLegacyString(writer, i.Name);
                }

                writer.Write("|IPM|");
                foreach (var m in ot.InterfacePropertyMappings
                                      .OrderBy(m => m.InterfaceName, StringComparer.Ordinal)
                                      .ThenBy(m => m.TargetPropertyName, StringComparer.Ordinal)
                                      .ThenBy(m => m.SourcePropertyName, StringComparer.Ordinal))
                {
                    WriteLegacyString(writer, m.InterfaceName);
                    WriteLegacyString(writer, m.TargetPropertyName);
                    WriteLegacyString(writer, m.SourcePropertyName);
                }

                writer.Write("|IAM|");
                foreach (var m in ot.InterfaceActionMappings
                                      .OrderBy(m => m.InterfaceActionName, StringComparer.Ordinal)
                                      .ThenBy(m => m.ConcreteActionName, StringComparer.Ordinal))
                {
                    WriteLegacyString(writer, m.InterfaceActionName);
                    WriteLegacyString(writer, m.ConcreteActionName);
                }

                writer.Write("|END_OT");
            }

            writer.Write("|END_OBJECT_TYPES");

            writer.Write("INTERFACES|");
            foreach (var i in graph.Interfaces.OrderBy(i => i.Name, StringComparer.Ordinal))
            {
                writer.Write("I|");
                WriteLegacyString(writer, i.Name);
                writer.Write("|PROPS|");
                foreach (var p in i.Properties.OrderBy(p => p.Name, StringComparer.Ordinal))
                {
                    WriteLegacyString(writer, p.Name);
                    WriteLegacyString(writer, p.Kind.ToString());
                    WriteLegacyString(writer, p.PropertyType.FullName ?? string.Empty);
                }

                writer.Write("|IACTIONS|");
                foreach (var a in i.Actions.OrderBy(a => a.Name, StringComparer.Ordinal))
                {
                    WriteLegacyString(writer, a.Name);
                    WriteLegacyString(writer, a.AcceptsTypeName ?? string.Empty);
                    WriteLegacyString(writer, a.ReturnsTypeName ?? string.Empty);
                }
            }

            writer.Write("|END_INTERFACES");

            writer.Write("XDL|");
            foreach (var x in graph.CrossDomainLinks
                                  .OrderBy(x => x.SourceDomain, StringComparer.Ordinal)
                                  .ThenBy(x => x.SourceObjectType.Name, StringComparer.Ordinal)
                                  .ThenBy(x => x.Name, StringComparer.Ordinal)
                                  .ThenBy(x => x.TargetDomain, StringComparer.Ordinal)
                                  .ThenBy(x => x.TargetObjectType.Name, StringComparer.Ordinal)
                                  .ThenBy(x => x.Cardinality.ToString(), StringComparer.Ordinal))
            {
                writer.Write("X|");
                WriteLegacyString(writer, x.SourceDomain);
                WriteLegacyString(writer, x.SourceObjectType.Name);
                WriteLegacyString(writer, x.Name);
                WriteLegacyString(writer, x.TargetDomain);
                WriteLegacyString(writer, x.TargetObjectType.Name);
                WriteLegacyString(writer, x.Cardinality.ToString());
            }

            writer.Write("|END_XDL");

            writer.Write("WF|");
            foreach (var w in graph.WorkflowChains
                                  .OrderBy(w => w.WorkflowName, StringComparer.Ordinal)
                                  .ThenBy(w => w.ConsumedType.ClrType?.FullName ?? w.ConsumedType.SymbolKey ?? w.ConsumedType.Name, StringComparer.Ordinal)
                                  .ThenBy(w => w.ProducedType.ClrType?.FullName ?? w.ProducedType.SymbolKey ?? w.ProducedType.Name, StringComparer.Ordinal))
            {
                writer.Write("W|");
                WriteLegacyString(writer, w.WorkflowName);
                WriteLegacyString(writer, w.ConsumedType.ClrType?.FullName ?? w.ConsumedType.SymbolKey ?? w.ConsumedType.Name);
                WriteLegacyString(writer, w.ProducedType.ClrType?.FullName ?? w.ProducedType.SymbolKey ?? w.ProducedType.Name);
            }

            writer.Write("|END_WF");
        }

        return Convert.ToHexStringLower(SHA256.HashData(ms.ToArray()));

        static void WriteLegacyString(BinaryWriter writer, string value)
        {
            var bytes = Encoding.UTF8.GetBytes(value);
            writer.Write(bytes.Length);
            writer.Write(bytes);
        }
    }

    private static ActionPredicate IntegerPredicate(string name, int value) =>
        ActionPredicate.Property(
            new PredicatePropertyReference(name, PredicateScalarKind.Integer),
            PredicateComparisonOperator.Equal,
            PredicateLiteral.Integer(value));
}
