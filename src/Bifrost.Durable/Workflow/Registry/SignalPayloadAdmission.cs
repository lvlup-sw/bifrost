// =============================================================================
// <copyright file="SignalPayloadAdmission.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Text;
using System.Text.Json;
using Bifrost.Conventions;
using Bifrost.Execution.Portable;
using Bifrost.Services.Compilation;
using static Bifrost.Durable.Workflow.Kernel.WorkflowKernel;

namespace Bifrost.Durable.Workflow.Registry;

/// <summary>
/// A schema adapter document (<c>ServiceSchemaAdapterV4</c>): it moves a payload from a source schema to a target
/// schema. Its digest is the SHA-256 of its exact canonical bytes, and its expression reads one input, <c>payload</c>.
/// </summary>
internal sealed class SchemaAdapterDocument
{
    private static readonly JsonDocumentOptions Strict = new() { AllowDuplicateProperties = false };

    private readonly PortableProgram program;
    private readonly PortableCounters counters = new();

    private SchemaAdapterDocument(ProgramDigest digest, string sourceId, string sourceDigest, string targetId, string targetDigest, PortableProgram program)
    {
        this.Digest = digest;
        this.SourceId = sourceId;
        this.SourceDigest = sourceDigest;
        this.TargetId = targetId;
        this.TargetDigest = targetDigest;
        this.program = program;
    }

    /// <summary>Gets the digest of the document.</summary>
    internal ProgramDigest Digest { get; }

    /// <summary>Gets the id of the source schema.</summary>
    internal string SourceId { get; }

    /// <summary>Gets the digest of the source schema.</summary>
    internal string SourceDigest { get; }

    /// <summary>Gets the id of the target schema.</summary>
    internal string TargetId { get; }

    /// <summary>Gets the digest of the target schema.</summary>
    internal string TargetDigest { get; }

    /// <summary>
    /// Reads an adapter document. The bytes must be the canonical form, so that the digest names one document. The
    /// closed contract of the document is checked, and, when <paramref name="shapes"/> knows the two schemas, the type
    /// of the expression too.
    /// </summary>
    /// <param name="document">The exact UTF-8 bytes.</param>
    /// <param name="shapes">Gives the shape of a pinned schema by its digest, or null.</param>
    /// <param name="adapter">The adapter when the document is valid.</param>
    /// <param name="fault">The reason when the document is not valid.</param>
    /// <returns>True when the document is valid.</returns>
    internal static bool TryRead(byte[] document, Func<string, string?>? shapes, out SchemaAdapterDocument? adapter, out string? fault)
    {
        ArgumentNullException.ThrowIfNull(document);
        adapter = null;
        if (!CanonicalGraphJson.IsCanonical(document))
        {
            fault = "The adapter document is not in its RFC 8785 canonical form.";
            return false;
        }

        string text = Encoding.UTF8.GetString(document);
        if (PortableServiceReader.CheckSchemaAdapter(text, shapes) is { } diagnostic)
        {
            fault = $"{diagnostic.Code} at '{diagnostic.Path}': {diagnostic.Message}";
            return false;
        }

        using var parsed = JsonDocument.Parse(document, Strict);
        var root = parsed.RootElement;
        var source = root.GetProperty("source");
        var target = root.GetProperty("target");
        PortableProgram program;
        try
        {
            program = PortableProgram.Compile("adapter", root.GetProperty("expression"), ["payload"], [null], null);
        }
        catch (PortablePlanException exception)
        {
            fault = exception.Message;
            return false;
        }

        adapter = new SchemaAdapterDocument(
            ProgramDigest.Of(document),
            source.GetProperty("id").GetString()!,
            source.GetProperty("digest").GetString()!,
            target.GetProperty("id").GetString()!,
            target.GetProperty("digest").GetString()!,
            program);
        fault = null;
        return true;
    }

    /// <summary>
    /// Gives the RFC 8785 canonical bytes of an adapter document that a caller sent, so that its digest names one
    /// document. The bytes are not checked against the contract here: <see cref="TryRead"/> does that.
    /// </summary>
    /// <param name="utf8">The UTF-8 JSON that the caller sent.</param>
    /// <returns>The canonical bytes, or null when the text is not JSON that has a canonical form.</returns>
    internal static byte[]? Canonicalize(ReadOnlySpan<byte> utf8) =>
        CanonicalGraphJson.TryCanonicalize(utf8, out var canonical, out _) ? canonical : null;

    /// <summary>Moves a payload from the source schema to the target schema.</summary>
    /// <param name="payload">The payload in the source schema.</param>
    /// <returns>The payload in the target schema, as UTF-8 JSON.</returns>
    /// <exception cref="PortableEvaluationException">The expression gives no value for this payload.</exception>
    internal byte[] Apply(JsonElement payload)
    {
        using var frame = new PortableFrameLease(PortableFrame.Rent(this.counters, payload));
        return Encoding.UTF8.GetBytes(frame.Value.Evaluate(this.program).GetRawText());
    }

    [MustScopeResource]
    [ResourcePrimitive]
    private readonly struct PortableFrameLease(PortableFrame frame) : IDisposable
    {
        public PortableFrame Value => frame;

        public void Dispose() => frame.Return();
    }
}

/// <summary>
/// The decision on the payload of a signal for a run of a published program (DR-5, DR-9). A closed type: decide with
/// <see cref="Match{T}"/> (U-19).
/// </summary>
internal abstract class SignalPayloadVerdict
{
    private SignalPayloadVerdict()
    {
    }

    /// <summary>Calls the function of the case. Each case has one function, and none is optional.</summary>
    /// <typeparam name="T">The type of the answer.</typeparam>
    /// <returns>The answer of the function of the case.</returns>
    internal T Match<T>(Func<string, ProgramDigest?, T> accepted, Func<PortableInputFault, T> refused, Func<PortableInputFault, T> discard) =>
        this.Match((accepted, refused, discard),
            static (state, payload, adapter) => state.accepted(payload, adapter),
            static (state, fault) => state.refused(fault),
            static (state, fault) => state.discard(fault));

    /// <summary>Passes explicit state to the selected case without allocating a closure.</summary>
    internal abstract T Match<TState, T>(TState state, Func<TState, string, ProgramDigest?, T> accepted,
        Func<TState, PortableInputFault, T> refused, Func<TState, PortableInputFault, T> discard);

    /// <summary>
    /// Gives the wait input of the verdict. An accepted payload is a signal that records the adapter that it used. A
    /// discard is the discard of the buffered signal, which keeps its row as the receipt. A refusal gives no input:
    /// nothing is stored, and the run keeps waiting.
    /// </summary>
    /// <param name="run">The run.</param>
    /// <param name="delivery">The delivery id of the signal.</param>
    /// <param name="signalName">The name of the signal.</param>
    /// <param name="fingerprint">The fingerprint of the name and the payload as the sender sent them.</param>
    /// <param name="payloadSchema">The schema of the payload in the pinned program.</param>
    /// <param name="actor">The actor, or null.</param>
    /// <returns>The input, or null for a refusal.</returns>
    internal WaitInput? ToInput(RunKey run, SignalDeliveryId delivery, string signalName, SignalFingerprint fingerprint, string payloadSchema, string? actor) =>
        this.Match((run, delivery, signalName, fingerprint, payloadSchema, actor),
            static (state, payload, adapter) => WaitInput.Signal(state.run, state.delivery, state.signalName, payload,
                state.fingerprint, expectedGeneration: null, state.payloadSchema, state.actor, adapter?.Value),
            static (_, _) => (WaitInput?)null,
            static (state, _) => WaitInput.DiscardSignal(state.run, state.delivery));

    /// <summary>The payload fits the schema of the run, directly or through an adapter.</summary>
    internal sealed class Accepted(string payloadJson, ProgramDigest? adapter) : SignalPayloadVerdict
    {
        internal override T Match<TState, T>(TState state, Func<TState, string, ProgramDigest?, T> accepted,
            Func<TState, PortableInputFault, T> refused, Func<TState, PortableInputFault, T> discard) =>
            accepted(state, payloadJson, adapter);
    }

    /// <summary>A signal at delivery that fits neither the schema nor an adapter. It is refused and nothing is stored.</summary>
    internal sealed class Refused(PortableInputFault fault) : SignalPayloadVerdict
    {
        internal override T Match<TState, T>(TState state, Func<TState, string, ProgramDigest?, T> accepted,
            Func<TState, PortableInputFault, T> refused, Func<TState, PortableInputFault, T> discard) =>
            refused(state, fault);
    }

    /// <summary>A buffered signal that fits neither the schema nor an adapter. It is discarded with a receipt.</summary>
    internal sealed class Discard(PortableInputFault fault) : SignalPayloadVerdict
    {
        internal override T Match<TState, T>(TState state, Func<TState, string, ProgramDigest?, T> accepted,
            Func<TState, PortableInputFault, T> refused, Func<TState, PortableInputFault, T> discard) =>
            discard(state, fault);
    }
}

/// <summary>
/// Decides whether the payload of a signal fits the run of a published program (DR-5). The payload is checked once
/// against the pinned schema of the signal. When it does not fit and the sender named another schema, the adapter of
/// the tenant from that schema to the pinned one is applied, and its result is checked again. The decision runs on the
/// host, with no transaction open.
/// </summary>
internal static class SignalPayloadAdmission
{
    /// <summary>Decides on one payload.</summary>
    /// <param name="program">The compiled functions of the pinned program.</param>
    /// <param name="payloadSchema">The id of the payload schema that the program pins for the signal.</param>
    /// <param name="payloadSchemaDigest">The digest of that schema. An adapter applies only when its target is this digest.</param>
    /// <param name="payload">The UTF-8 bytes of the payload as the sender sent them.</param>
    /// <param name="adapter">The adapter from the schema of the sender to the pinned schema, or null when the tenant has none.</param>
    /// <param name="buffered">True for a signal that the store already holds. Its refusal is a discard with a receipt.</param>
    /// <returns>The closed verdict.</returns>
    internal static SignalPayloadVerdict Decide(PortableFunctions program, string payloadSchema, string payloadSchemaDigest, byte[] payload, SchemaAdapterDocument? adapter, bool buffered)
    {
        ArgumentNullException.ThrowIfNull(program);
        ArgumentException.ThrowIfNullOrEmpty(payloadSchema);
        ArgumentNullException.ThrowIfNull(payload);
        PortableInputFault? fault = program.CheckInput(payloadSchema, payload);
        if (fault is null)
        {
            return new SignalPayloadVerdict.Accepted(Encoding.UTF8.GetString(payload), null);
        }

        if (adapter is not null && string.Equals(adapter.TargetId, payloadSchema, StringComparison.Ordinal)
            && string.Equals(adapter.TargetDigest, payloadSchemaDigest, StringComparison.Ordinal)
            && PortableInputCheck.Check(payload, null) is null)
        {
            byte[]? adapted = null;
            try
            {
                using var source = JsonDocument.Parse(payload);
                adapted = adapter.Apply(source.RootElement);
            }
            catch (PortableEvaluationException)
            {
                adapted = null;
            }

            if (adapted is not null && program.CheckInput(payloadSchema, adapted) is null)
            {
                return new SignalPayloadVerdict.Accepted(Encoding.UTF8.GetString(adapted), adapter.Digest);
            }
        }

        return buffered ? new SignalPayloadVerdict.Discard(fault) : new SignalPayloadVerdict.Refused(fault);
    }
}
