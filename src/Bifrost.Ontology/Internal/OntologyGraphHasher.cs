using System.Buffers.Binary;
using System.Text;
using Bifrost.Buffers;
using Bifrost.Ontology.Descriptors;

namespace Bifrost.Ontology.Internal;

/// <summary>
/// Computes a deterministic SHA-256 hash over the structural fields of an
/// <see cref="OntologyGraph"/>. The hash is exposed via <see cref="OntologyGraph.Version"/>
/// and surfaced (with a "sha256:" prefix added at the wire-emission boundary)
/// as the <c>_meta.ontologyVersion</c> field on MCP tool responses so consumers
/// can invalidate cached schema views on mismatch.
/// </summary>
[Bifrost.Conventions.ResourcePrimitive]
internal static class OntologyGraphHasher
{
    private const int InitialScratchBytes = 2048;
    private const int StackAllocTagByteLimit = 512;

    // What is hashed (per design 2026-04-19-mcp-surface-conformance.md §4.1):
    //   - Domain names (sorted).
    //   - For each ObjectType (sorted by domain, name): Name, DomainName,
    //     ParentTypeName, Kind (ObjectKind enum), KeyProperty name,
    //     Properties (Name/Kind/PropertyType/IsRequired/VectorDimensions),
    //     Actions (Name/AcceptsType/ReturnsType/BindingType/BoundWorkflow.WorkflowId/
    //     BoundToolName/BoundToolMethod/Preconditions/Postconditions),
    //     Links (Name/TargetTypeName/Cardinality),
    //     Events (EventType/Severity/MaterializedLinks/UpdatedProperties),
    //     Lifecycle (PropertyName/StateEnumTypeName/States/Transitions),
    //     ImplementedInterfaces (Name only — full interface definition lives
    //     in the graph-level Interfaces section), InterfacePropertyMappings
    //     (Source/Target/InterfaceName), InterfaceActionMappings
    //     (InterfaceActionName/ConcreteActionName).
    //   - For each Interface (sorted by name): Name, Properties, Actions
    //     (Name/AcceptsTypeName/ReturnsTypeName).
    //   - CrossDomainLinks (Source/Target/Cardinality).
    //   - WorkflowChains (Name/Consumed/Produced).
    //
    // What is deliberately NOT hashed (rationale):
    //   - Free-form Description text on actions, links, properties, lifecycle
    //     states/transitions, events, cross-domain links, and interface actions —
    //     documentation churn must NOT bust structural caches that exist to
    //     invalidate when the schema agents reason about actually changes shape.
    //   - OntologyGraph.Warnings — advisory, non-structural.
    //   - OntologyGraph.ObjectTypeNamesByType — derived index from ObjectTypes;
    //     mutating it without mutating the underlying ObjectTypes is impossible.
    //   - PropertyDescriptor.IsComputed / DerivedFrom / TransitiveDerivedFrom —
    //     captured implicitly via PropertyKind (Computed) and the derivation
    //     chain is reconstructable from Properties.
    //   - ExternalLinkExtensionPoints.MatchedLinkNames — derived during build.
    // Action predicate/guarantee descriptions and canonical display strings are
    // deliberately excluded. Their normalized canonical tokens are the semantic
    // identity; presentation-only prose must not invalidate structural caches.
    public static string ComputeVersion(OntologyGraph graph)
    {
        ArgumentNullException.ThrowIfNull(graph);

        Span<byte> scratch = stackalloc byte[InitialScratchBytes];
        var buffer = new ValueByteBuffer(scratch);
        try
        {
            WriteStableHeader(ref buffer, graph);
            WriteAuthorities(ref buffer, graph);
            WriteObjectTypes(ref buffer, graph);
            WriteInterfaces(ref buffer, graph);
            WriteCrossDomainLinks(ref buffer, graph);
            WriteWorkflowChains(ref buffer, graph);

            return Utf8Sha256.HexLower(buffer.WrittenSpan);
        }
        finally
        {
            buffer.Dispose();
        }
    }

    private static void WriteAuthorities(ref ValueByteBuffer buffer, OntologyGraph graph)
    {
        WriteTag(ref buffer, "AUTHORITIES|");
        var domains = graph.Domains.OrderBy(domain => domain.DomainName, StringComparer.Ordinal).ToArray();
        WriteInt32(ref buffer, domains.Length);
        foreach (var domain in domains)
        {
            WriteDomainAuthorities(ref buffer, domain);
        }

        WriteTag(ref buffer, "|END_AUTHORITIES");
    }

    private static void WriteDomainAuthorities(ref ValueByteBuffer buffer, DomainDescriptor domain)
    {
        WriteString(ref buffer, domain.DomainName);
        var axes = domain.AuthorityAxes.OrderBy(axis => axis.Name, StringComparer.Ordinal).ToArray();
        WriteInt32(ref buffer, axes.Length);
        foreach (var axis in axes)
        {
            WriteString(ref buffer, axis.Name);
            WriteInt32(ref buffer, axis.Levels.Length);
            foreach (var level in axis.Levels)
            {
                WriteString(ref buffer, level);
            }
        }

        var authorities = domain.Authorities.OrderBy(
            authority => authority.Name,
            StringComparer.Ordinal).ToArray();
        WriteInt32(ref buffer, authorities.Length);
        foreach (var authority in authorities)
        {
            WriteAuthority(ref buffer, authority);
        }
    }

    private static void WriteAuthority(ref ValueByteBuffer buffer, AuthorityDescriptor authority)
    {
        WriteString(ref buffer, authority.Name);
        var coordinates = authority.Coordinates.OrderBy(
            coordinate => coordinate.Key,
            StringComparer.Ordinal).ToArray();
        WriteInt32(ref buffer, coordinates.Length);
        foreach (var coordinate in coordinates)
        {
            WriteString(ref buffer, coordinate.Key);
            WriteString(ref buffer, coordinate.Value);
        }

        var implications = authority.ExplicitImplications.Order(StringComparer.Ordinal).ToArray();
        WriteInt32(ref buffer, implications.Length);
        foreach (var implied in implications)
        {
            WriteString(ref buffer, implied);
        }
    }

    private static void WriteStableHeader(ref ValueByteBuffer buffer, OntologyGraph graph)
    {
        WriteTag(ref buffer, "DOMAINS|");
        var domainNames = graph.Domains.Select(d => d.DomainName).OrderBy(n => n, StringComparer.Ordinal);
        foreach (var name in domainNames)
        {
            WriteString(ref buffer, name);
        }

        WriteTag(ref buffer, "|END_DOMAINS");
    }

    private static void WriteObjectTypes(ref ValueByteBuffer buffer, OntologyGraph graph)
    {
        WriteTag(ref buffer, "OBJECT_TYPES|");
        var sorted = graph.ObjectTypes
            .OrderBy(ot => ot.DomainName, StringComparer.Ordinal)
            .ThenBy(ot => ot.Name, StringComparer.Ordinal);
        foreach (var ot in sorted)
        {
            WriteObjectType(ref buffer, ot);
        }

        WriteTag(ref buffer, "|END_OBJECT_TYPES");
    }

    // Kind is structural: an Entity-vs-Process designation changes how
    // consumers reason about the type, even with identical shape.
    //
    // Key property name (or empty if absent). Renaming the key property
    // is a dispatch-routing change, not a documentation change.
    //
    // InterfacePropertyMappings record how a type's local properties satisfy
    // each declared interface (Via() bindings). They are user-authored, not
    // derived from other fields — rebinding interface property X from local
    // property A to local property B is a structural change to dispatch.
    //
    // InterfaceActionMappings record how a type's concrete actions satisfy
    // each declared interface action. Source-of-truth user input; rebinding
    // changes which concrete action the interface call routes to.
    private static void WriteObjectType(ref ValueByteBuffer buffer, ObjectTypeDescriptor ot)
    {
        WriteTag(ref buffer, "OT|");
        WriteString(ref buffer, ot.DomainName);
        WriteString(ref buffer, ot.Name);
        WriteString(ref buffer, ot.ParentTypeName ?? string.Empty);

        WriteByte(ref buffer, (byte)ot.Kind);

        WriteString(ref buffer, ot.KeyProperty?.Name ?? string.Empty);

        WriteTag(ref buffer, "|PROPS|");
        foreach (var p in ot.Properties.OrderBy(p => p.Name, StringComparer.Ordinal))
        {
            WriteProperty(ref buffer, p);
        }

        WriteTag(ref buffer, "|ACTIONS|");
        foreach (var a in ot.Actions.OrderBy(a => a.Name, StringComparer.Ordinal))
        {
            WriteAction(ref buffer, a);
        }

        WriteTag(ref buffer, "|LINKS|");
        foreach (var l in ot.Links.OrderBy(l => l.Name, StringComparer.Ordinal))
        {
            WriteLink(ref buffer, l);
        }

        WriteTag(ref buffer, "|EVENTS|");
        foreach (var e in ot.Events.OrderBy(e => e.EventType.FullName ?? string.Empty, StringComparer.Ordinal))
        {
            WriteEvent(ref buffer, e);
        }

        WriteTag(ref buffer, "|LIFECYCLE|");
        if (ot.Lifecycle is not null)
        {
            WriteLifecycle(ref buffer, ot.Lifecycle);
        }

        WriteTag(ref buffer, "|IFACES|");
        foreach (var i in ot.ImplementedInterfaces.OrderBy(i => i.Name, StringComparer.Ordinal))
        {
            WriteString(ref buffer, i.Name);
        }

        WriteTag(ref buffer, "|IPM|");
        foreach (var m in ot.InterfacePropertyMappings
                              .OrderBy(m => m.InterfaceName, StringComparer.Ordinal)
                              .ThenBy(m => m.TargetPropertyName, StringComparer.Ordinal)
                              .ThenBy(m => m.SourcePropertyName, StringComparer.Ordinal))
        {
            WriteString(ref buffer, m.InterfaceName);
            WriteString(ref buffer, m.TargetPropertyName);
            WriteString(ref buffer, m.SourcePropertyName);
        }

        WriteTag(ref buffer, "|IAM|");
        foreach (var m in ot.InterfaceActionMappings
                              .OrderBy(m => m.InterfaceActionName, StringComparer.Ordinal)
                              .ThenBy(m => m.ConcreteActionName, StringComparer.Ordinal))
        {
            WriteString(ref buffer, m.InterfaceActionName);
            WriteString(ref buffer, m.ConcreteActionName);
        }

        WriteTag(ref buffer, "|END_OT");
    }

    // PropertyDescriptor exposes IsRequired (not IsNullable); record IsRequired
    // for structural sensitivity per design §4.1.
    private static void WriteProperty(ref ValueByteBuffer buffer, PropertyDescriptor p)
    {
        WriteTag(ref buffer, "P|");
        WriteString(ref buffer, p.Name);
        WriteString(ref buffer, p.Kind.ToString());
        WriteString(ref buffer, p.PropertyType.FullName ?? string.Empty);

        WriteBool(ref buffer, p.IsRequired);
        WriteInt32(ref buffer, p.VectorDimensions ?? 0);
    }

    // Action dispatch routing: rebinding from one workflow/tool to another
    // is a structural behavior change for cache invalidation, even if the
    // surface shape (Name/Accepts/Returns) is unchanged.
    private static void WriteAction(ref ValueByteBuffer buffer, ActionDescriptor a)
    {
        WriteTag(ref buffer, "A|");
        WriteString(ref buffer, a.Subject.DomainName);
        WriteString(ref buffer, a.Subject.ObjectTypeName);
        WriteString(ref buffer, a.Name);
        WriteString(ref buffer, a.AcceptsType?.FullName ?? string.Empty);
        WriteString(ref buffer, a.ReturnsType?.FullName ?? string.Empty);
        WriteString(ref buffer, a.BindingType.ToString());

        WriteString(ref buffer, a.BoundWorkflow?.WorkflowId ?? string.Empty);
        WriteString(ref buffer, a.BoundToolName ?? string.Empty);
        WriteString(ref buffer, a.BoundToolMethod ?? string.Empty);
        WriteBool(ref buffer, a.IsReadOnly);
        WriteBool(ref buffer, a.Idempotent);
        WriteBool(ref buffer, a.RequiresConfirmation);
        WriteString(ref buffer, a.RequiredAuthority ?? string.Empty);
        WriteString(ref buffer, a.CompensatingActionName ?? string.Empty);

        WriteTag(ref buffer, "|CLIENTS|");
        var clients = a.AllowedClients.Order(StringComparer.Ordinal).ToArray();
        WriteInt32(ref buffer, clients.Length);
        foreach (var client in clients)
        {
            WriteString(ref buffer, client);
        }

        WriteTag(ref buffer, "|TOUCHES|");
        var touchedResources = a.TouchedResources
            .OrderBy(resource => resource.Kind)
            .ThenBy(resource => resource.Name, StringComparer.Ordinal)
            .ToArray();
        WriteInt32(ref buffer, touchedResources.Length);
        foreach (var resource in touchedResources)
        {
            WriteString(ref buffer, resource.Kind.ToString());
            WriteString(ref buffer, resource.Name);
        }

        WriteTag(ref buffer, "|PRE|");
        var preconditions = a.Preconditions
            .OrderBy(precondition => precondition.Strength)
            .ThenBy(precondition => precondition.Predicate.CanonicalToken, StringComparer.Ordinal)
            .ToArray();
        WriteInt32(ref buffer, preconditions.Length);
        foreach (var precondition in preconditions)
        {
            WriteString(ref buffer, precondition.Predicate.CanonicalToken);
            WriteString(ref buffer, precondition.Strength.ToString());
        }

        WriteTag(ref buffer, "|ENSURES|");
        var guarantees = a.Ensures
            .OrderBy(guarantee => guarantee.Predicate.CanonicalToken, StringComparer.Ordinal)
            .ToArray();
        WriteInt32(ref buffer, guarantees.Length);
        foreach (var guarantee in guarantees)
        {
            WriteString(ref buffer, guarantee.Predicate.CanonicalToken);
        }

        WriteTag(ref buffer, "|POST|");
        var postconditions = a.Postconditions
            .OrderBy(x => x.Kind.ToString(), StringComparer.Ordinal)
            .ThenBy(x => x.PropertyName ?? string.Empty, StringComparer.Ordinal)
            .ThenBy(x => x.LinkName ?? string.Empty, StringComparer.Ordinal)
            .ThenBy(x => x.EventTypeName ?? string.Empty, StringComparer.Ordinal)
            .ThenBy(x => x.TargetTypeName ?? string.Empty, StringComparer.Ordinal)
            .ToArray();
        WriteInt32(ref buffer, postconditions.Length);
        foreach (var pc in postconditions)
        {
            WriteString(ref buffer, pc.Kind.ToString());
            WriteString(ref buffer, pc.PropertyName ?? string.Empty);
            WriteString(ref buffer, pc.LinkName ?? string.Empty);
            WriteString(ref buffer, pc.EventTypeName ?? string.Empty);
            WriteString(ref buffer, pc.TargetTypeName ?? string.Empty);
        }
    }

    private static void WriteLink(ref ValueByteBuffer buffer, LinkDescriptor l)
    {
        WriteTag(ref buffer, "L|");
        WriteString(ref buffer, l.Name);
        WriteString(ref buffer, l.TargetTypeName);
        WriteString(ref buffer, l.Cardinality.ToString());
    }

    private static void WriteEvent(ref ValueByteBuffer buffer, EventDescriptor e)
    {
        WriteTag(ref buffer, "E|");
        WriteString(ref buffer, e.EventType.FullName ?? string.Empty);
        WriteString(ref buffer, e.Severity.ToString());
        WriteTag(ref buffer, "|ML|");
        foreach (var ml in e.MaterializedLinks.OrderBy(x => x, StringComparer.Ordinal))
        {
            WriteString(ref buffer, ml);
        }

        WriteTag(ref buffer, "|UP|");
        foreach (var up in e.UpdatedProperties.OrderBy(x => x, StringComparer.Ordinal))
        {
            WriteString(ref buffer, up);
        }
    }

    private static void WriteLifecycle(ref ValueByteBuffer buffer, LifecycleDescriptor lc)
    {
        WriteTag(ref buffer, "LC|");
        WriteString(ref buffer, lc.PropertyName);
        WriteString(ref buffer, lc.StateEnumTypeName);

        WriteTag(ref buffer, "|STATES|");
        foreach (var s in lc.States.OrderBy(s => s.Name, StringComparer.Ordinal))
        {
            WriteString(ref buffer, s.Name);
            WriteBool(ref buffer, s.IsInitial);
            WriteBool(ref buffer, s.IsTerminal);
        }

        WriteTag(ref buffer, "|TRANS|");
        foreach (var t in lc.Transitions
                              .OrderBy(t => t.FromState, StringComparer.Ordinal)
                              .ThenBy(t => t.ToState, StringComparer.Ordinal)
                              .ThenBy(t => t.TriggerActionName ?? string.Empty, StringComparer.Ordinal)
                              .ThenBy(t => t.TriggerEventTypeName ?? string.Empty, StringComparer.Ordinal))
        {
            WriteString(ref buffer, t.FromState);
            WriteString(ref buffer, t.ToState);
            WriteString(ref buffer, t.TriggerActionName ?? string.Empty);
            WriteString(ref buffer, t.TriggerEventTypeName ?? string.Empty);
        }
    }

    // Interfaces can declare actions (InterfaceActionDescriptor); these
    // are part of the schema agents reason about and must influence the
    // hash. Free-form Description on each action is excluded.
    private static void WriteInterfaces(ref ValueByteBuffer buffer, OntologyGraph graph)
    {
        WriteTag(ref buffer, "INTERFACES|");
        foreach (var i in graph.Interfaces.OrderBy(i => i.Name, StringComparer.Ordinal))
        {
            WriteTag(ref buffer, "I|");
            WriteString(ref buffer, i.Name);
            WriteTag(ref buffer, "|PROPS|");
            foreach (var p in i.Properties.OrderBy(p => p.Name, StringComparer.Ordinal))
            {
                WriteString(ref buffer, p.Name);
                WriteString(ref buffer, p.Kind.ToString());
                WriteString(ref buffer, p.PropertyType.FullName ?? string.Empty);
            }

            WriteTag(ref buffer, "|IACTIONS|");
            foreach (var a in i.Actions.OrderBy(a => a.Name, StringComparer.Ordinal))
            {
                WriteString(ref buffer, a.Name);
                WriteString(ref buffer, a.AcceptsTypeName ?? string.Empty);
                WriteString(ref buffer, a.ReturnsTypeName ?? string.Empty);
            }
        }

        WriteTag(ref buffer, "|END_INTERFACES");
    }

    // Tie-breaker chain covers every structurally-significant field of
    // ResolvedCrossDomainLink so that two collections with the same logical
    // content always sort identically regardless of registration order.
    // CodeRabbit PR #49 Major: an incomplete sort key falls back to input
    // order for ties, which is not a stable canonicalization across builders.
    private static void WriteCrossDomainLinks(ref ValueByteBuffer buffer, OntologyGraph graph)
    {
        WriteTag(ref buffer, "XDL|");
        foreach (var x in graph.CrossDomainLinks
                              .OrderBy(x => x.SourceDomain, StringComparer.Ordinal)
                              .ThenBy(x => x.SourceObjectType.Name, StringComparer.Ordinal)
                              .ThenBy(x => x.Name, StringComparer.Ordinal)
                              .ThenBy(x => x.TargetDomain, StringComparer.Ordinal)
                              .ThenBy(x => x.TargetObjectType.Name, StringComparer.Ordinal)
                              .ThenBy(x => x.Cardinality.ToString(), StringComparer.Ordinal))
        {
            WriteTag(ref buffer, "X|");
            WriteString(ref buffer, x.SourceDomain);
            WriteString(ref buffer, x.SourceObjectType.Name);
            WriteString(ref buffer, x.Name);
            WriteString(ref buffer, x.TargetDomain);
            WriteString(ref buffer, x.TargetObjectType.Name);
            WriteString(ref buffer, x.Cardinality.ToString());
        }

        WriteTag(ref buffer, "|END_XDL");
    }

    // Tie-breaker chain covers every structurally-significant field of
    // WorkflowChain (WorkflowName / ConsumedType / ProducedType) so chains
    // sharing a workflow name still sort deterministically. CodeRabbit
    // PR #49 Major: WorkflowName uniqueness is not enforced by the
    // descriptor, so the tie-breaker is required for canonicalization.
    private static void WriteWorkflowChains(ref ValueByteBuffer buffer, OntologyGraph graph)
    {
        WriteTag(ref buffer, "WF|");
        foreach (var w in graph.WorkflowChains
                              .OrderBy(w => w.WorkflowName, StringComparer.Ordinal)
                              .ThenBy(w => w.ConsumedType.ClrType?.FullName ?? w.ConsumedType.SymbolKey ?? w.ConsumedType.Name, StringComparer.Ordinal)
                              .ThenBy(w => w.ProducedType.ClrType?.FullName ?? w.ProducedType.SymbolKey ?? w.ProducedType.Name, StringComparer.Ordinal))
        {
            WriteTag(ref buffer, "W|");
            WriteString(ref buffer, w.WorkflowName);
            WriteString(ref buffer, w.ConsumedType.ClrType?.FullName ?? w.ConsumedType.SymbolKey ?? w.ConsumedType.Name);
            WriteString(ref buffer, w.ProducedType.ClrType?.FullName ?? w.ProducedType.SymbolKey ?? w.ProducedType.Name);
        }

        WriteTag(ref buffer, "|END_WF");
    }

    private static Span<byte> ReserveTail(ref ValueByteBuffer buffer, int maxAdditionalBytes)
    {
        int offset = buffer.Length;
        buffer.EnsureCapacity(offset + maxAdditionalBytes);
        return buffer.RawSpan.Slice(offset, maxAdditionalBytes);
    }

    // Matches BinaryWriter.Write(string): 7-bit encoded UTF-8 byte length followed by UTF-8 bytes.
    private static void WriteTag(ref ValueByteBuffer buffer, ReadOnlySpan<char> tag)
    {
        int maxByteCount = Encoding.UTF8.GetMaxByteCount(tag.Length);
        if (maxByteCount <= StackAllocTagByteLimit)
        {
            Span<byte> utf8 = stackalloc byte[StackAllocTagByteLimit];
            int byteCount = Encoding.UTF8.GetBytes(tag, utf8);
            Span<byte> dest = ReserveTail(ref buffer, 5 + byteCount);
            int prefixBytes = Write7BitEncodedInt(dest, byteCount);
            utf8[..byteCount].CopyTo(dest[prefixBytes..]);
            buffer.Advance(prefixBytes + byteCount);
            return;
        }

        int exactByteCount = Encoding.UTF8.GetByteCount(tag);
        Span<byte> exactDest = ReserveTail(ref buffer, 5 + exactByteCount);
        int exactPrefixBytes = Write7BitEncodedInt(exactDest, exactByteCount);
        int written = Encoding.UTF8.GetBytes(tag, exactDest.Slice(exactPrefixBytes, exactByteCount));
        buffer.Advance(exactPrefixBytes + written);
    }

    // Length-prefixed UTF-8 framing (4-byte little-endian Int32 + UTF-8 bytes)
    // prevents accidental cross-field collisions where adjacent fields could
    // otherwise concatenate to the same byte sequence under different splits.
    private static void WriteString(ref ValueByteBuffer buffer, string s)
    {
        int maxByteCount = Encoding.UTF8.GetMaxByteCount(s.Length);
        Span<byte> dest = ReserveTail(ref buffer, 4 + maxByteCount);
        int byteCount = Encoding.UTF8.GetBytes(s, dest[4..]);
        BinaryPrimitives.WriteInt32LittleEndian(dest, byteCount);
        buffer.Advance(4 + byteCount);
    }

    private static void WriteInt32(ref ValueByteBuffer buffer, int value)
    {
        Span<byte> dest = ReserveTail(ref buffer, sizeof(int));
        BinaryPrimitives.WriteInt32LittleEndian(dest, value);
        buffer.Advance(sizeof(int));
    }

    private static void WriteByte(ref ValueByteBuffer buffer, byte value)
    {
        Span<byte> dest = ReserveTail(ref buffer, 1);
        dest[0] = value;
        buffer.Advance(1);
    }

    private static void WriteBool(ref ValueByteBuffer buffer, bool value) =>
        WriteByte(ref buffer, value ? (byte)1 : (byte)0);

    private static int Write7BitEncodedInt(Span<byte> destination, int value)
    {
        uint remaining = (uint)value;
        int index = 0;
        while (remaining > 0x7Fu)
        {
            destination[index++] = (byte)(remaining | ~0x7Fu);
            remaining >>= 7;
        }

        destination[index++] = (byte)remaining;
        return index;
    }
}
