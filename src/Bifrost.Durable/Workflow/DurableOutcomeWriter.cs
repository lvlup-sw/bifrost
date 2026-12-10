using System.Buffers;
using System.Diagnostics.CodeAnalysis;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using System.Security.Cryptography;
using System.Text;
using System.Text.Json;

using Bifrost.Durable.Allocation;
using Bifrost.Durable.Workflow.Effects;
using Bifrost.Durable.Workflow.Recovery;
using Bifrost.Execution;
using Bifrost.Execution.Continuation;

namespace Bifrost.Durable.Workflow;

/// <summary>Checks a result with the schema reader pinned by an activation.</summary>
public interface IDurableResultReader
{
    /// <summary>Checks the JSON result against the exact registered schema and reader digest.</summary>
    /// <remarks>This check is deterministic and must not perform external I/O.</remarks>
    bool Accepts(string schema, string readerDigest, JsonElement result);
}

/// <summary>Application data to commit as a successful job result.</summary>
public sealed record DurableTypedResult(string Schema, JsonElement Value);

/// <summary>Commits a lease or operator outcome and its revision notification together.</summary>
public sealed partial class DurableOutcomeWriter(
    WorkflowTransactions transactions,
    PostgresAllocator allocator,
    IDurableResultReader readers,
    WorkflowActivationCatalog? activations)
{
    private readonly DurableDispatcher dispatcher = new(transactions, allocator);
    private DurableCoordinator? fusedCoordinator;

    /// <summary>Creates a writer for a host without an activation catalog.</summary>
    public DurableOutcomeWriter(WorkflowTransactions transactions, PostgresAllocator allocator, IDurableResultReader readers)
        : this(transactions, allocator, readers, null)
    {
    }

    /// <summary>Records an outcome from the active worker lease.</summary>
    public Task<OutcomeResult> CompleteAsync(
        DispatchAddress address, Guid workId, Guid leaseId, AllocationOutcome outcome, DurableTypedResult? result = null,
        CancellationToken cancellationToken = default)
    {
        ArgumentOutOfRangeException.ThrowIfEqual(leaseId, Guid.Empty);
        return this.WriteAsync(address, workId, outcome, result,
            (context, activeGeneration, staged, cancellationToken) => allocator.CompleteLockedScopeAsync(
                context.Transaction, address, activeGeneration, workId, leaseId, staged, cancellationToken),
            cancellationToken, batchLeaseCompletion: true, fastLeaseId: leaseId);
    }

    internal Task<OutcomeResult> CompleteClaimedVisitAsync(
        ClaimedStepVisit claimed, AllocationOutcome outcome, DurableTypedResult? result,
        CancellationToken cancellationToken)
    {
        var claim = claimed.Claim;
        ArgumentOutOfRangeException.ThrowIfEqual(claim.LeaseId, Guid.Empty);
        return this.WriteAsync(claim.Address, claim.WorkId, outcome, result,
            (context, activeGeneration, staged, cancellationToken) => allocator.CompleteLockedScopeAsync(
                context.Transaction, claim.Address, activeGeneration, claim.WorkId, claim.LeaseId, staged, cancellationToken),
            cancellationToken, batchLeaseCompletion: true, fastLeaseId: claim.LeaseId, preloadedVisit: claimed.Document);
    }

    internal Task<OutcomeResult> CompleteWithEffectAsync(
        DispatchAddress address, Guid workId, Guid leaseId, DurableTypedResult result, WorkflowEffectIntent effect,
        CancellationToken cancellationToken) =>
        this.WriteAsync(address, workId, new AllocationOutcome(AllocationOutcomeKind.Succeeded), result,
            (context, activeGeneration, staged, cancellationToken) => allocator.CompleteLockedScopeAsync(
                context.Transaction, address, activeGeneration, workId, leaseId, staged, cancellationToken),
            cancellationToken, effect);

    internal Task<OutcomeResult> CompleteInferenceAsync(
        InferenceCompletion inference, CancellationToken cancellationToken, WorkflowEffectIntent? effect = null)
    {
        var admission = inference.Admission;
        return this.WriteAsync(admission.Address, admission.WorkId, new(AllocationOutcomeKind.Succeeded),
            new(admission.ResultSchema, inference.Candidate.Output),
            (context, activeGeneration, staged, cancellationToken) => allocator.CompleteLockedScopeAsync(
                context.Transaction, admission.Address, activeGeneration, admission.WorkId, admission.LeaseId, staged, cancellationToken),
            cancellationToken, effect, inference);
    }

    /// <summary>Records a revision-checked decision from an authorized operator.</summary>
    public Task<OutcomeResult> DecideAsync(
        DispatchAddress address, Guid workId, AllocationDecision decision, DurableTypedResult? result = null,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(decision);
        return this.WriteAsync(address, workId, decision.Outcome, result,
            (context, activeGeneration, staged, cancellationToken) => allocator.DecideLockedScopeAsync(
                context.Transaction, address, activeGeneration, workId, decision with { Outcome = staged }, cancellationToken),
            cancellationToken);
    }

    internal Task<OutcomeResult> DecideInTransactionAsync(
        WorkflowTransactionContext context, DispatchAddress address, Guid workId, AllocationDecision decision,
        DurableTypedResult? result, CancellationToken cancellationToken) =>
        this.WriteInTransactionAsync(context, address, workId, decision.Outcome, result,
            (current, activeGeneration, staged, cancellationToken) => allocator.DecideLockedScopeAsync(
                current.Transaction, address, activeGeneration, workId, decision with { Outcome = staged }, cancellationToken),
            cancellationToken);

    internal static string Digest(string value)
    {
        ArgumentNullException.ThrowIfNull(value);
        int maxBytes = Encoding.UTF8.GetMaxByteCount(value.Length);
        Span<byte> hash = stackalloc byte[SHA256.HashSizeInBytes];
        if (maxBytes <= 1024)
        {
            Span<byte> utf8 = stackalloc byte[maxBytes];
            int written = Encoding.UTF8.GetBytes(value, utf8);
            SHA256.HashData(utf8[..written], hash);
            return Convert.ToHexStringLower(hash);
        }

        byte[] rented = ArrayPool<byte>.Shared.Rent(maxBytes);
        try
        {
            int written = Encoding.UTF8.GetBytes(value, rented);
            SHA256.HashData(rented.AsSpan(0, written), hash);
            return Convert.ToHexStringLower(hash);
        }
        finally
        {
            ArrayPool<byte>.Shared.Return(rented);
        }
    }

    internal static void EnsureUniqueJsonProperties(ReadOnlySpan<byte> utf8, ReadOnlyMemory<byte> rentedMemory = default)
    {
        Span<int> scopeStarts = stackalloc int[64];
        Span<(int Offset, int Length)> props = stackalloc (int Offset, int Length)[256];
        int depth = 0;
        int propCount = 0;
        bool anyToken = false;

        var reader = new Utf8JsonReader(
            utf8,
            new JsonReaderOptions
            {
                CommentHandling = JsonCommentHandling.Disallow,
                AllowTrailingCommas = false,
                MaxDepth = 64,
            });

        while (reader.Read())
        {
            anyToken = true;
            switch (reader.TokenType)
            {
                case JsonTokenType.StartObject:
                    if (depth >= scopeStarts.Length)
                    {
                        FallbackParseCheck(utf8, rentedMemory);
                        return;
                    }

                    scopeStarts[depth++] = propCount;
                    break;

                case JsonTokenType.EndObject:
                    propCount = scopeStarts[--depth];
                    break;

                case JsonTokenType.PropertyName:
                    if (reader.ValueIsEscaped || propCount >= props.Length)
                    {
                        FallbackParseCheck(utf8, rentedMemory);
                        return;
                    }

                    int offset = (int)reader.TokenStartIndex + 1;
                    ReadOnlySpan<byte> current = reader.ValueSpan;
                    int len = current.Length;
                    int scopeStart = scopeStarts[depth - 1];
                    for (int i = scopeStart; i < propCount; i++)
                    {
                        var prev = props[i];
                        if (prev.Length == len && utf8.Slice(prev.Offset, prev.Length).SequenceEqual(current))
                        {
                            ThrowDuplicateJsonProperty();
                        }
                    }

                    props[propCount++] = (offset, len);
                    break;
            }
        }

        if (!anyToken)
        {
            FallbackParseCheck(utf8, rentedMemory);
        }
    }

    private Task<OutcomeResult> WriteAsync(
        DispatchAddress address, Guid workId, AllocationOutcome outcome, DurableTypedResult? result,
        Func<WorkflowTransactionContext, long, AllocationOutcome, CancellationToken, Task<OutcomeResult>> write,
        CancellationToken cancellationToken, WorkflowEffectIntent? effect = null, InferenceCompletion? inference = null,
        bool batchLeaseCompletion = false, Guid? fastLeaseId = null, WorkflowVisitDocument? preloadedVisit = null)
    {
        ArgumentNullException.ThrowIfNull(address);
        ArgumentNullException.ThrowIfNull(outcome);
        ArgumentOutOfRangeException.ThrowIfEqual(workId, Guid.Empty);

        Task<OutcomeResult> Stage(WorkflowTransactionContext context, CancellationToken cancellationToken) =>
            this.WriteInTransactionAsync(context, address, workId, outcome, result, write, cancellationToken, effect, inference);

        if (batchLeaseCompletion && transactions.CompletionBatch is { } batch)
        {
            FastBatchLeaseCompletion? fastCompletion = fastLeaseId is { } validLease && effect is null && inference is null
                ? new FastBatchLeaseCompletion(this, address, workId, validLease, outcome, result, Stage, preloadedVisit)
                : null;
            return DurableExecutionTelemetry.ObserveOutcomeAsync(
                () => batch.SubmitAsync(transactions, address, Stage, cancellationToken, fastCompletion));
        }

        return DurableExecutionTelemetry.ObserveOutcomeAsync(() => transactions.ExecuteScopedAsync(
            ExecutionTransaction.Outcome, address.InvocationId, null, new RecoveryScope(address.Tenant, address.Scope),
            Stage,
            cancellationToken));
    }

    private async Task<OutcomeResult> WriteInTransactionAsync(
        WorkflowTransactionContext context, DispatchAddress address, Guid workId, AllocationOutcome outcome,
        DurableTypedResult? result, Func<WorkflowTransactionContext, long, AllocationOutcome, CancellationToken, Task<OutcomeResult>> write,
        CancellationToken cancellationToken, WorkflowEffectIntent? effect = null, InferenceCompletion? inference = null)
    {
        var observed = await allocator.ObserveVisitAsync(context.Transaction, address.Tenant, address.Scope, address.InvocationId, cancellationToken);
        if (observed is null || observed.VisitGeneration != address.Generation || observed.WorkId != workId)
        {
            return new OutcomeResult(OutcomeStatus.UnknownWork);
        }

        var document = await context.Documents.LoadAsync<WorkflowVisitDocument>(address.InvocationId, cancellationToken);
        if (document is not null)
        {
            document = WorkflowActivationStore.ReconcileVisit(document, observed);
        }

        if (document?.Visit.Intent.Address != address || document.Visit.WorkId != workId)
        {
            return new OutcomeResult(OutcomeStatus.UnknownWork);
        }

        var intent = document.Visit.Intent;
        if (outcome.Kind == AllocationOutcomeKind.Succeeded && inference is null &&
            await this.RequiresInferenceAsync(context, document, cancellationToken))
        {
            return new(OutcomeStatus.Conflict);
        }

        WorkerInferenceProvenance? provenance = null;
        if (inference is not null)
        {
            provenance = await inference.VerifyAsync(context, intent, cancellationToken);
            if (provenance is null)
            {
                if (inference.Admission.IsolatedLaunchId is null)
                {
                    return new(OutcomeStatus.Conflict);
                }

                outcome = new(AllocationOutcomeKind.ReviewRequired, Reason: "Isolated inference provenance did not match its admission.");
                result = null;
                effect = null;
            }
        }

        bool hasResult = this.ValidateAndDigestResult(intent, outcome, result, out string? resultDigest);
        var staged = outcome with { ResultReference = resultDigest };
        long activeGeneration = observed.ActiveGeneration;
        var committed = effect is null
            ? await write(context, activeGeneration, staged, cancellationToken)
            : await CompleteEffectOutcomeAsync(context, address, activeGeneration, workId, staged, effect, write, cancellationToken);
        if (committed.Receipt?.Outcome.Kind != AllocationOutcomeKind.Succeeded)
        {
            hasResult = false;
        }

        if (committed.Receipt is not { } receipt)
        {
            return committed;
        }

        if (provenance is not null && receipt.Outcome.Kind == AllocationOutcomeKind.Succeeded)
        {
            string evidenceId = WorkflowResultDocument.Key(workId, receipt.Revision);
            var artifact = inference?.Artifact;
            var launchId = inference?.Admission.IsolatedLaunchId;
            string proofDigest = Digest(artifact is null
                ? JsonSerializer.Serialize(provenance, DurableDefaultJsonContext.Default.WorkerInferenceProvenance)
                : JsonSerializer.Serialize(
                    new InferenceProofPayload(provenance, artifact, launchId),
                    DurableDefaultJsonContext.Default.InferenceProofPayload));
            if (committed.Status == OutcomeStatus.Duplicate)
            {
                var existing = await context.Documents.LoadAsync<WorkflowInferenceEvidenceDocument>(evidenceId, cancellationToken);
                return existing?.Address == address && existing.ActivationId == intent.Run.ActivationId &&
                    existing.Executable == intent.Executable && existing.Digest == proofDigest
                    ? committed
                    : new(OutcomeStatus.Conflict);
            }

            if (committed.Status == OutcomeStatus.Applied)
            {
                context.Documents.Insert(new WorkflowInferenceEvidenceDocument(
                    evidenceId, address, intent.Run.ActivationId!, intent.Executable!, proofDigest, provenance)
                {
                    Artifact = artifact,
                    IsolatedLaunchId = launchId,
                });
                await context.ObserveWriteAsync("workflow-inference-evidence", cancellationToken);
            }
        }

        if (committed.Status != OutcomeStatus.Applied)
        {
            return committed;
        }

        if (hasResult && result is not null)
        {
            context.Documents.Insert(new WorkflowResultDocument(
                WorkflowResultDocument.Key(workId, receipt.Revision), address, intent.Run.ActivationId!,
                intent.ResultSchema, receipt.Outcome.ResultReference!, string.Empty)
            {
                Payload = result.Value.Clone(),
            });
            await context.ObserveWriteAsync("workflow-result", cancellationToken);
        }

        if (committed.Status == OutcomeStatus.Applied && observed.CurrentOutcome is null && observed.ActiveGeneration == address.Generation && transactions.CapacityWakes is { } wakes)
        {
            await wakes.NotifyAsync(context, document, workId, this.dispatcher, allocator, transactions.RefillSlot, cancellationToken);
        }

        if (document.Origin is not null)
        {
            var phase = receipt.Outcome.Kind == AllocationOutcomeKind.ReviewRequired ? DispatchPhase.AwaitingReview : DispatchPhase.Completed;
            context.Documents.Store(document with { Visit = document.Visit with { Phase = phase, LastOutcomeRevision = receipt.Revision } });
            return committed;
        }

        var notice = new OutcomeNotification(address, workId, receipt.Revision);
        if (transactions.CanFuseWithObserver &&
            transactions.EagerBridge?.CanFuseContinuation(intent.Run) == true &&
            this.TryGetFusedCoordinator() is { } coordinator)
        {
            var verifiedOutcome = BuildVerifiedOutcome(notice, receipt, intent.ResultSchema, result);
            List<PendingDirectSuccessor>? singleCollector = transactions.FastPathEnabled && observed.CurrentOutcome is null
                ? []
                : null;
            context.BatchDirectLeaseCollector = singleCollector;
            try
            {
                await coordinator.ResumeInOutcomeTransactionAsync(
                    context,
                    document,
                    activeGeneration,
                    notice,
                    receipt,
                    verifiedOutcome,
                    cancellationToken);
            }
            finally
            {
                context.BatchDirectLeaseCollector = null;
            }

            if (singleCollector is { Count: > 0 })
            {
                var freed = new Dictionary<(string Pool, string Tenant), int>
                {
                    [(document.Route.Pool, address.Tenant)] = 1,
                };
                await coordinator.FlushDirectLeaseBatchAsync(context, singleCollector, freed, cancellationToken);
            }

            return committed;
        }

        await context.SendTracedAsync(new DurableOutcomeMessage(notice));
        await context.ObserveWriteAsync("outcome-notice", cancellationToken);
        if (transactions.FastPathEnabled && transactions.EagerBridge?.CanEagerResume(intent.Run) == true)
        {
            context.StageEagerOutcomeResume(notice);
        }

        return committed;
    }

    private async ValueTask<bool> RequiresInferenceAsync(
        WorkflowTransactionContext context, WorkflowVisitDocument visit, CancellationToken cancellationToken)
    {
        var intent = visit.Visit.Intent;
        if (visit.Origin is { } origin)
        {
            return InferenceCompletion.RequiresEvidence(origin.ActivationManifest, intent.Job);
        }

        if (intent.Run.ActivationId is not { } activationId)
        {
            return false;
        }

        if (activations?.Find(activationId) is { } active)
        {
            return InferenceCompletion.RequiresEvidence(active.Manifest, intent.Job);
        }

        var saved = await context.Documents.LoadAsync<WorkflowRunDocument>(
            WorkflowRunDocument.Key(intent.Run), cancellationToken);
        if (saved?.Run != intent.Run)
        {
            return true;
        }

        string? manifestJson = await WorkflowActivationStore.ReadManifestJsonAsync(
            context.Documents,
            saved,
            activations,
            cancellationToken);
        return manifestJson is null || InferenceCompletion.RequiresEvidence(manifestJson, intent.Job);
    }

    private static async Task<OutcomeResult> CompleteEffectOutcomeAsync(
        WorkflowTransactionContext context, DispatchAddress address, long activeGeneration, Guid workId, AllocationOutcome outcome,
        WorkflowEffectIntent effect, Func<WorkflowTransactionContext, long, AllocationOutcome, CancellationToken, Task<OutcomeResult>> write,
        CancellationToken cancellationToken)
    {
        const string savepoint = "outcome_effect_evidence";
        await context.Transaction.SaveAsync(savepoint, cancellationToken);
        var staged = await write(context, activeGeneration, outcome, cancellationToken);
        if (staged.Receipt is not { } receipt || staged.Status is not (OutcomeStatus.Applied or OutcomeStatus.Duplicate))
        {
            return staged;
        }

        if (await WorkflowEffectJournal.BindSuccessfulOutcomeAsync(
            context, new(address, workId, receipt.Revision), effect, staged.Status, cancellationToken))
        {
            return staged;
        }

        await context.Transaction.RollbackAsync(savepoint, cancellationToken);
        return staged.Status == OutcomeStatus.Duplicate
            ? new OutcomeResult(OutcomeStatus.Conflict)
            : await write(context, activeGeneration, new(AllocationOutcomeKind.ReviewRequired,
                Reason: "The activation's selected effect does not have an exact applied journal event."), cancellationToken);
    }

    private string? ValidateResult(DispatchIntent intent, AllocationOutcome outcome, DurableTypedResult? result) =>
        this.ValidateAndDigestResult(intent, outcome, result, out _) ? result!.Value.GetRawText() : null;

    private bool ValidateAndDigestResult(
        DispatchIntent intent,
        AllocationOutcome outcome,
        DurableTypedResult? result,
        out string? computedDigest)
    {
        computedDigest = null;
        if (outcome.Kind != AllocationOutcomeKind.Succeeded)
        {
            return result is not null || outcome.ResultReference is not null
                ? throw new ArgumentException("Only success can carry a typed result.", nameof(result))
                : false;
        }

        if (result is null || result.Value.ValueKind == JsonValueKind.Undefined ||
            result.Schema != intent.ResultSchema || intent.Run.ActivationId is null ||
            intent.Executable is not { } executable)
        {
            throw new ArgumentException("Success requires the activation's typed result.", nameof(result));
        }

        ReadOnlySpan<byte> rawUtf8 = JsonMarshal.GetRawUtf8Value(result.Value);
        if (rawUtf8.IndexOf((byte)'/') >= 0)
        {
            EnsureUniqueJsonProperties(rawUtf8, rentedMemory: default);
        }
        else
        {
            EnsureUniqueElementProperties(result.Value, depth: 1);
        }

        _ = StrictUtf8.GetCharCount(rawUtf8);
        string canonicalDigest = CanonicalJsonDigest.ComputeHex(result.Value);
        if (outcome.ResultReference is not null)
        {
            string rawDigest = CanonicalJsonDigest.ComputeRawUtf8Hex(rawUtf8);
            if (outcome.ResultReference != canonicalDigest && outcome.ResultReference != rawDigest)
            {
                throw new ArgumentException("The result does not match the activation's pinned result contract.", nameof(result));
            }

            computedDigest = outcome.ResultReference;
        }
        else
        {
            computedDigest = canonicalDigest;
        }

        if (!readers.Accepts(result.Schema, executable.ResultReaderDigest, result.Value))
        {
            throw new ArgumentException("The result does not match the activation's pinned result contract.", nameof(result));
        }

        return true;
    }

    private static readonly UTF8Encoding StrictUtf8 = new(encoderShouldEmitUTF8Identifier: false, throwOnInvalidBytes: true);

    internal static void EnsureUniqueElementProperties(JsonElement element, int depth = 1)
    {
        if (depth > 64)
        {
            ThrowMaxDepthExceeded();
        }

        switch (element.ValueKind)
        {
            case JsonValueKind.Object:
                ValidateObjectProperties(element, depth);
                break;
            case JsonValueKind.Array:
                EnsureNoTrailingComma(JsonMarshal.GetRawUtf8Value(element));
                foreach (var item in element.EnumerateArray())
                {
                    if (item.ValueKind is JsonValueKind.Object or JsonValueKind.Array)
                    {
                        EnsureUniqueElementProperties(item, depth + 1);
                    }
                }

                break;
        }
    }

    private static void EnsureNoTrailingComma(ReadOnlySpan<byte> containerUtf8)
    {
        int idx = containerUtf8.Length - 2;
        while (idx >= 0 && containerUtf8[idx] is (byte)' ' or (byte)'\t' or (byte)'\r' or (byte)'\n')
        {
            idx--;
        }

        if (idx >= 0 && containerUtf8[idx] == (byte)',')
        {
            ThrowTrailingComma();
        }
    }

    private static void ValidateObjectProperties(JsonElement obj, int depth)
    {
        ReadOnlySpan<byte> objUtf8 = JsonMarshal.GetRawUtf8Value(obj);
        EnsureNoTrailingComma(objUtf8);
        Span<(int Offset, int Length)> seen = stackalloc (int Offset, int Length)[64];
        int count = 0;
        ref byte objBase = ref MemoryMarshal.GetReference(objUtf8);

        foreach (var prop in obj.EnumerateObject())
        {
            ReadOnlySpan<byte> nameUtf8 = JsonMarshal.GetRawUtf8PropertyName(prop);
            int len = nameUtf8.Length;
            if (count >= seen.Length || nameUtf8.IndexOf((byte)'\\') >= 0)
            {
                ValidateObjectPropertiesWithSet(obj, depth);
                return;
            }

            nint rel = len == 0 ? 0 : Unsafe.ByteOffset(ref objBase, ref MemoryMarshal.GetReference(nameUtf8));
            if (len > 0 && (nuint)rel > (nuint)(objUtf8.Length - len))
            {
                ValidateObjectPropertiesWithSet(obj, depth);
                return;
            }

            int offset = (int)rel;
            for (int i = 0; i < count; i++)
            {
                var prev = seen[i];
                if (prev.Length == len && (len == 0 || objUtf8.Slice(prev.Offset, len).SequenceEqual(nameUtf8)))
                {
                    ThrowDuplicateJsonProperty();
                }
            }

            seen[count++] = (offset, len);
        }

        foreach (var prop in obj.EnumerateObject())
        {
            var val = prop.Value;
            if (val.ValueKind is JsonValueKind.Object or JsonValueKind.Array)
            {
                EnsureUniqueElementProperties(val, depth + 1);
            }
        }
    }

    private static void ValidateObjectPropertiesWithSet(JsonElement obj, int depth)
    {
        var names = new HashSet<string>(StringComparer.Ordinal);
        foreach (var prop in obj.EnumerateObject())
        {
            if (!names.Add(prop.Name))
            {
                ThrowDuplicateJsonProperty();
            }

            var val = prop.Value;
            if (val.ValueKind is JsonValueKind.Object or JsonValueKind.Array)
            {
                EnsureUniqueElementProperties(val, depth + 1);
            }
        }
    }

    private static void FallbackParseCheck(ReadOnlySpan<byte> utf8, ReadOnlyMemory<byte> rentedMemory)
    {
        ReadOnlyMemory<byte> mem = rentedMemory.IsEmpty ? utf8.ToArray() : rentedMemory;
        using var checkedJson = JsonDocument.Parse(mem, new JsonDocumentOptions { AllowDuplicateProperties = false });
    }

    [DoesNotReturn]
    private static void ThrowDuplicateJsonProperty() =>
        throw new JsonException("Duplicate JSON object property names are not permitted.");

    [DoesNotReturn]
    private static void ThrowTrailingComma() =>
        throw new JsonException("Trailing commas are not permitted in RFC 8259 JSON.");

    [DoesNotReturn]
    private static void ThrowMaxDepthExceeded() =>
        throw new JsonException("The JSON value exceeds the maximum allowed depth of 64.");
}
