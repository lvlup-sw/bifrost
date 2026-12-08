using System.Buffers;
using System.Buffers.Binary;
using System.Security.Cryptography;
using System.Text;
using Bifrost.Ontology.Descriptors;

namespace Bifrost.Ontology.Internal;

/// <summary>
/// Computes a deterministic SHA-256 hash over the structural fields of an
/// <see cref="OntologyGraph"/>. The hash is exposed via <see cref="OntologyGraph.Version"/>
/// and surfaced (with a "sha256:" prefix added at the wire-emission boundary)
/// as the <c>_meta.ontologyVersion</c> field on MCP tool responses so consumers
/// can invalidate cached schema views on mismatch.
/// </summary>
internal static class OntologyGraphHasher
{
    private const int StackAllocByteLimit = 512;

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

        using var hasher = IncrementalHash.CreateHash(HashAlgorithmName.SHA256);
        WriteStableHeader(hasher, graph);
        WriteAuthorities(hasher, graph);
        WriteObjectTypes(hasher, graph);
        WriteInterfaces(hasher, graph);
        WriteCrossDomainLinks(hasher, graph);
        WriteWorkflowChains(hasher, graph);

        Span<byte> hash = stackalloc byte[SHA256.HashSizeInBytes];
        hasher.GetHashAndReset(hash);
        return Convert.ToHexStringLower(hash);
    }

    private static void WriteAuthorities(IncrementalHash hasher, OntologyGraph graph)
    {
        WriteTag(hasher, "AUTHORITIES|");
        var domains = graph.Domains.OrderBy(domain => domain.DomainName, StringComparer.Ordinal).ToArray();
        WriteInt32(hasher, domains.Length);
        foreach (var domain in domains)
        {
            WriteString(hasher, domain.DomainName);
            var axes = domain.AuthorityAxes.OrderBy(axis => axis.Name, StringComparer.Ordinal).ToArray();
            WriteInt32(hasher, axes.Length);
            foreach (var axis in axes)
            {
                WriteString(hasher, axis.Name);
                WriteInt32(hasher, axis.Levels.Length);
                foreach (var level in axis.Levels)
                {
                    WriteString(hasher, level);
                }
            }

            var authorities = domain.Authorities.OrderBy(
                authority => authority.Name,
                StringComparer.Ordinal).ToArray();
            WriteInt32(hasher, authorities.Length);
            foreach (var authority in authorities)
            {
                WriteString(hasher, authority.Name);
                var coordinates = authority.Coordinates.OrderBy(
                    coordinate => coordinate.Key,
                    StringComparer.Ordinal).ToArray();
                WriteInt32(hasher, coordinates.Length);
                foreach (var coordinate in coordinates)
                {
                    WriteString(hasher, coordinate.Key);
                    WriteString(hasher, coordinate.Value);
                }

                var implications = authority.ExplicitImplications.Order(StringComparer.Ordinal).ToArray();
                WriteInt32(hasher, implications.Length);
                foreach (var implied in implications)
                {
                    WriteString(hasher, implied);
                }
            }
        }

        WriteTag(hasher, "|END_AUTHORITIES");
    }

    private static void WriteStableHeader(IncrementalHash hasher, OntologyGraph graph)
    {
        WriteTag(hasher, "DOMAINS|");
        var domainNames = graph.Domains.Select(d => d.DomainName).OrderBy(n => n, StringComparer.Ordinal);
        foreach (var name in domainNames)
        {
            WriteString(hasher, name);
        }

        WriteTag(hasher, "|END_DOMAINS");
    }

    private static void WriteObjectTypes(IncrementalHash hasher, OntologyGraph graph)
    {
        WriteTag(hasher, "OBJECT_TYPES|");
        var sorted = graph.ObjectTypes
            .OrderBy(ot => ot.DomainName, StringComparer.Ordinal)
            .ThenBy(ot => ot.Name, StringComparer.Ordinal);
        foreach (var ot in sorted)
        {
            WriteObjectType(hasher, ot);
        }

        WriteTag(hasher, "|END_OBJECT_TYPES");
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
    private static void WriteObjectType(IncrementalHash hasher, ObjectTypeDescriptor ot)
    {
        WriteTag(hasher, "OT|");
        WriteString(hasher, ot.DomainName);
        WriteString(hasher, ot.Name);
        WriteString(hasher, ot.ParentTypeName ?? string.Empty);

        WriteByte(hasher, (byte)ot.Kind);

        WriteString(hasher, ot.KeyProperty?.Name ?? string.Empty);

        WriteTag(hasher, "|PROPS|");
        foreach (var p in ot.Properties.OrderBy(p => p.Name, StringComparer.Ordinal))
        {
            WriteProperty(hasher, p);
        }

        WriteTag(hasher, "|ACTIONS|");
        foreach (var a in ot.Actions.OrderBy(a => a.Name, StringComparer.Ordinal))
        {
            WriteAction(hasher, a);
        }

        WriteTag(hasher, "|LINKS|");
        foreach (var l in ot.Links.OrderBy(l => l.Name, StringComparer.Ordinal))
        {
            WriteLink(hasher, l);
        }

        WriteTag(hasher, "|EVENTS|");
        foreach (var e in ot.Events.OrderBy(e => e.EventType.FullName ?? string.Empty, StringComparer.Ordinal))
        {
            WriteEvent(hasher, e);
        }

        WriteTag(hasher, "|LIFECYCLE|");
        if (ot.Lifecycle is not null)
        {
            WriteLifecycle(hasher, ot.Lifecycle);
        }

        WriteTag(hasher, "|IFACES|");
        foreach (var i in ot.ImplementedInterfaces.OrderBy(i => i.Name, StringComparer.Ordinal))
        {
            WriteString(hasher, i.Name);
        }

        WriteTag(hasher, "|IPM|");
        foreach (var m in ot.InterfacePropertyMappings
                              .OrderBy(m => m.InterfaceName, StringComparer.Ordinal)
                              .ThenBy(m => m.TargetPropertyName, StringComparer.Ordinal)
                              .ThenBy(m => m.SourcePropertyName, StringComparer.Ordinal))
        {
            WriteString(hasher, m.InterfaceName);
            WriteString(hasher, m.TargetPropertyName);
            WriteString(hasher, m.SourcePropertyName);
        }

        WriteTag(hasher, "|IAM|");
        foreach (var m in ot.InterfaceActionMappings
                              .OrderBy(m => m.InterfaceActionName, StringComparer.Ordinal)
                              .ThenBy(m => m.ConcreteActionName, StringComparer.Ordinal))
        {
            WriteString(hasher, m.InterfaceActionName);
            WriteString(hasher, m.ConcreteActionName);
        }

        WriteTag(hasher, "|END_OT");
    }

    // PropertyDescriptor exposes IsRequired (not IsNullable); record IsRequired
    // for structural sensitivity per design §4.1.
    private static void WriteProperty(IncrementalHash hasher, PropertyDescriptor p)
    {
        WriteTag(hasher, "P|");
        WriteString(hasher, p.Name);
        WriteString(hasher, p.Kind.ToString());
        WriteString(hasher, p.PropertyType.FullName ?? string.Empty);

        WriteBool(hasher, p.IsRequired);
        WriteInt32(hasher, p.VectorDimensions ?? 0);
    }

    // Action dispatch routing: rebinding from one workflow/tool to another
    // is a structural behavior change for cache invalidation, even if the
    // surface shape (Name/Accepts/Returns) is unchanged.
    private static void WriteAction(IncrementalHash hasher, ActionDescriptor a)
    {
        WriteTag(hasher, "A|");
        WriteString(hasher, a.Subject.DomainName);
        WriteString(hasher, a.Subject.ObjectTypeName);
        WriteString(hasher, a.Name);
        WriteString(hasher, a.AcceptsType?.FullName ?? string.Empty);
        WriteString(hasher, a.ReturnsType?.FullName ?? string.Empty);
        WriteString(hasher, a.BindingType.ToString());

        WriteString(hasher, a.BoundWorkflow?.WorkflowId ?? string.Empty);
        WriteString(hasher, a.BoundToolName ?? string.Empty);
        WriteString(hasher, a.BoundToolMethod ?? string.Empty);
        WriteBool(hasher, a.IsReadOnly);
        WriteBool(hasher, a.Idempotent);
        WriteBool(hasher, a.RequiresConfirmation);
        WriteString(hasher, a.RequiredAuthority ?? string.Empty);
        WriteString(hasher, a.CompensatingActionName ?? string.Empty);

        WriteTag(hasher, "|CLIENTS|");
        var clients = a.AllowedClients.Order(StringComparer.Ordinal).ToArray();
        WriteInt32(hasher, clients.Length);
        foreach (var client in clients)
        {
            WriteString(hasher, client);
        }

        WriteTag(hasher, "|TOUCHES|");
        var touchedResources = a.TouchedResources
            .OrderBy(resource => resource.Kind)
            .ThenBy(resource => resource.Name, StringComparer.Ordinal)
            .ToArray();
        WriteInt32(hasher, touchedResources.Length);
        foreach (var resource in touchedResources)
        {
            WriteString(hasher, resource.Kind.ToString());
            WriteString(hasher, resource.Name);
        }

        WriteTag(hasher, "|PRE|");
        var preconditions = a.Preconditions
            .OrderBy(precondition => precondition.Strength)
            .ThenBy(precondition => precondition.Predicate.CanonicalToken, StringComparer.Ordinal)
            .ToArray();
        WriteInt32(hasher, preconditions.Length);
        foreach (var precondition in preconditions)
        {
            WriteString(hasher, precondition.Predicate.CanonicalToken);
            WriteString(hasher, precondition.Strength.ToString());
        }

        WriteTag(hasher, "|ENSURES|");
        var guarantees = a.Ensures
            .OrderBy(guarantee => guarantee.Predicate.CanonicalToken, StringComparer.Ordinal)
            .ToArray();
        WriteInt32(hasher, guarantees.Length);
        foreach (var guarantee in guarantees)
        {
            WriteString(hasher, guarantee.Predicate.CanonicalToken);
        }

        WriteTag(hasher, "|POST|");
        var postconditions = a.Postconditions
            .OrderBy(x => x.Kind.ToString(), StringComparer.Ordinal)
            .ThenBy(x => x.PropertyName ?? string.Empty, StringComparer.Ordinal)
            .ThenBy(x => x.LinkName ?? string.Empty, StringComparer.Ordinal)
            .ThenBy(x => x.EventTypeName ?? string.Empty, StringComparer.Ordinal)
            .ThenBy(x => x.TargetTypeName ?? string.Empty, StringComparer.Ordinal)
            .ToArray();
        WriteInt32(hasher, postconditions.Length);
        foreach (var pc in postconditions)
        {
            WriteString(hasher, pc.Kind.ToString());
            WriteString(hasher, pc.PropertyName ?? string.Empty);
            WriteString(hasher, pc.LinkName ?? string.Empty);
            WriteString(hasher, pc.EventTypeName ?? string.Empty);
            WriteString(hasher, pc.TargetTypeName ?? string.Empty);
        }
    }

    private static void WriteLink(IncrementalHash hasher, LinkDescriptor l)
    {
        WriteTag(hasher, "L|");
        WriteString(hasher, l.Name);
        WriteString(hasher, l.TargetTypeName);
        WriteString(hasher, l.Cardinality.ToString());
    }

    private static void WriteEvent(IncrementalHash hasher, EventDescriptor e)
    {
        WriteTag(hasher, "E|");
        WriteString(hasher, e.EventType.FullName ?? string.Empty);
        WriteString(hasher, e.Severity.ToString());
        WriteTag(hasher, "|ML|");
        foreach (var ml in e.MaterializedLinks.OrderBy(x => x, StringComparer.Ordinal))
        {
            WriteString(hasher, ml);
        }

        WriteTag(hasher, "|UP|");
        foreach (var up in e.UpdatedProperties.OrderBy(x => x, StringComparer.Ordinal))
        {
            WriteString(hasher, up);
        }
    }

    private static void WriteLifecycle(IncrementalHash hasher, LifecycleDescriptor lc)
    {
        WriteTag(hasher, "LC|");
        WriteString(hasher, lc.PropertyName);
        WriteString(hasher, lc.StateEnumTypeName);

        WriteTag(hasher, "|STATES|");
        foreach (var s in lc.States.OrderBy(s => s.Name, StringComparer.Ordinal))
        {
            WriteString(hasher, s.Name);
            WriteBool(hasher, s.IsInitial);
            WriteBool(hasher, s.IsTerminal);
        }

        WriteTag(hasher, "|TRANS|");
        foreach (var t in lc.Transitions
                              .OrderBy(t => t.FromState, StringComparer.Ordinal)
                              .ThenBy(t => t.ToState, StringComparer.Ordinal)
                              .ThenBy(t => t.TriggerActionName ?? string.Empty, StringComparer.Ordinal)
                              .ThenBy(t => t.TriggerEventTypeName ?? string.Empty, StringComparer.Ordinal))
        {
            WriteString(hasher, t.FromState);
            WriteString(hasher, t.ToState);
            WriteString(hasher, t.TriggerActionName ?? string.Empty);
            WriteString(hasher, t.TriggerEventTypeName ?? string.Empty);
        }
    }

    // Interfaces can declare actions (InterfaceActionDescriptor); these
    // are part of the schema agents reason about and must influence the
    // hash. Free-form Description on each action is excluded.
    private static void WriteInterfaces(IncrementalHash hasher, OntologyGraph graph)
    {
        WriteTag(hasher, "INTERFACES|");
        foreach (var i in graph.Interfaces.OrderBy(i => i.Name, StringComparer.Ordinal))
        {
            WriteTag(hasher, "I|");
            WriteString(hasher, i.Name);
            WriteTag(hasher, "|PROPS|");
            foreach (var p in i.Properties.OrderBy(p => p.Name, StringComparer.Ordinal))
            {
                WriteString(hasher, p.Name);
                WriteString(hasher, p.Kind.ToString());
                WriteString(hasher, p.PropertyType.FullName ?? string.Empty);
            }

            WriteTag(hasher, "|IACTIONS|");
            foreach (var a in i.Actions.OrderBy(a => a.Name, StringComparer.Ordinal))
            {
                WriteString(hasher, a.Name);
                WriteString(hasher, a.AcceptsTypeName ?? string.Empty);
                WriteString(hasher, a.ReturnsTypeName ?? string.Empty);
            }
        }

        WriteTag(hasher, "|END_INTERFACES");
    }

    // Tie-breaker chain covers every structurally-significant field of
    // ResolvedCrossDomainLink so that two collections with the same logical
    // content always sort identically regardless of registration order.
    // CodeRabbit PR #49 Major: an incomplete sort key falls back to input
    // order for ties, which is not a stable canonicalization across builders.
    private static void WriteCrossDomainLinks(IncrementalHash hasher, OntologyGraph graph)
    {
        WriteTag(hasher, "XDL|");
        foreach (var x in graph.CrossDomainLinks
                              .OrderBy(x => x.SourceDomain, StringComparer.Ordinal)
                              .ThenBy(x => x.SourceObjectType.Name, StringComparer.Ordinal)
                              .ThenBy(x => x.Name, StringComparer.Ordinal)
                              .ThenBy(x => x.TargetDomain, StringComparer.Ordinal)
                              .ThenBy(x => x.TargetObjectType.Name, StringComparer.Ordinal)
                              .ThenBy(x => x.Cardinality.ToString(), StringComparer.Ordinal))
        {
            WriteTag(hasher, "X|");
            WriteString(hasher, x.SourceDomain);
            WriteString(hasher, x.SourceObjectType.Name);
            WriteString(hasher, x.Name);
            WriteString(hasher, x.TargetDomain);
            WriteString(hasher, x.TargetObjectType.Name);
            WriteString(hasher, x.Cardinality.ToString());
        }

        WriteTag(hasher, "|END_XDL");
    }

    // Tie-breaker chain covers every structurally-significant field of
    // WorkflowChain (WorkflowName / ConsumedType / ProducedType) so chains
    // sharing a workflow name still sort deterministically. CodeRabbit
    // PR #49 Major: WorkflowName uniqueness is not enforced by the
    // descriptor, so the tie-breaker is required for canonicalization.
    private static void WriteWorkflowChains(IncrementalHash hasher, OntologyGraph graph)
    {
        WriteTag(hasher, "WF|");
        foreach (var w in graph.WorkflowChains
                              .OrderBy(w => w.WorkflowName, StringComparer.Ordinal)
                              .ThenBy(w => w.ConsumedType.ClrType?.FullName ?? w.ConsumedType.SymbolKey ?? w.ConsumedType.Name, StringComparer.Ordinal)
                              .ThenBy(w => w.ProducedType.ClrType?.FullName ?? w.ProducedType.SymbolKey ?? w.ProducedType.Name, StringComparer.Ordinal))
        {
            WriteTag(hasher, "W|");
            WriteString(hasher, w.WorkflowName);
            WriteString(hasher, w.ConsumedType.ClrType?.FullName ?? w.ConsumedType.SymbolKey ?? w.ConsumedType.Name);
            WriteString(hasher, w.ProducedType.ClrType?.FullName ?? w.ProducedType.SymbolKey ?? w.ProducedType.Name);
        }

        WriteTag(hasher, "|END_WF");
    }

    // Matches BinaryWriter.Write(string): 7-bit encoded UTF-8 byte length followed by UTF-8 bytes.
    private static void WriteTag(IncrementalHash hasher, ReadOnlySpan<char> tag)
    {
        int maxByteCount = Encoding.UTF8.GetMaxByteCount(tag.Length);
        if (maxByteCount <= StackAllocByteLimit)
        {
            Span<byte> utf8 = stackalloc byte[StackAllocByteLimit];
            int byteCount = Encoding.UTF8.GetBytes(tag, utf8);
            Span<byte> prefix = stackalloc byte[5];
            int prefixBytes = Write7BitEncodedInt(prefix, byteCount);
            hasher.AppendData(prefix[..prefixBytes]);
            hasher.AppendData(utf8[..byteCount]);
            return;
        }

        int exactByteCount = Encoding.UTF8.GetByteCount(tag);
        byte[] rented = ArrayPool<byte>.Shared.Rent(5 + exactByteCount);
        try
        {
            int prefixBytes = Write7BitEncodedInt(rented, exactByteCount);
            int written = Encoding.UTF8.GetBytes(tag, rented.AsSpan(prefixBytes, exactByteCount));
            hasher.AppendData(rented.AsSpan(0, prefixBytes + written));
        }
        finally
        {
            ArrayPool<byte>.Shared.Return(rented);
        }
    }

    // Length-prefixed UTF-8 framing (4-byte little-endian Int32 + UTF-8 bytes)
    // prevents accidental cross-field collisions where adjacent fields could
    // otherwise concatenate to the same byte sequence under different splits.
    private static void WriteString(IncrementalHash hasher, string s)
    {
        int maxByteCount = Encoding.UTF8.GetMaxByteCount(s.Length);
        if (maxByteCount <= StackAllocByteLimit)
        {
            Span<byte> buffer = stackalloc byte[4 + StackAllocByteLimit];
            int byteCount = Encoding.UTF8.GetBytes(s, buffer[4..]);
            BinaryPrimitives.WriteInt32LittleEndian(buffer, byteCount);
            hasher.AppendData(buffer[..(4 + byteCount)]);
            return;
        }

        int exactByteCount = Encoding.UTF8.GetByteCount(s);
        if (exactByteCount <= StackAllocByteLimit)
        {
            Span<byte> buffer = stackalloc byte[4 + StackAllocByteLimit];
            int byteCount = Encoding.UTF8.GetBytes(s, buffer[4..]);
            BinaryPrimitives.WriteInt32LittleEndian(buffer, byteCount);
            hasher.AppendData(buffer[..(4 + byteCount)]);
            return;
        }

        byte[] rented = ArrayPool<byte>.Shared.Rent(4 + exactByteCount);
        try
        {
            BinaryPrimitives.WriteInt32LittleEndian(rented, exactByteCount);
            int written = Encoding.UTF8.GetBytes(s, rented.AsSpan(4, exactByteCount));
            hasher.AppendData(rented.AsSpan(0, 4 + written));
        }
        finally
        {
            ArrayPool<byte>.Shared.Return(rented);
        }
    }

    private static void WriteInt32(IncrementalHash hasher, int value)
    {
        Span<byte> buffer = stackalloc byte[sizeof(int)];
        BinaryPrimitives.WriteInt32LittleEndian(buffer, value);
        hasher.AppendData(buffer);
    }

    private static void WriteByte(IncrementalHash hasher, byte value)
    {
        Span<byte> buffer = [value];
        hasher.AppendData(buffer);
    }

    private static void WriteBool(IncrementalHash hasher, bool value)
    {
        Span<byte> buffer = [value ? (byte)1 : (byte)0];
        hasher.AppendData(buffer);
    }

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
