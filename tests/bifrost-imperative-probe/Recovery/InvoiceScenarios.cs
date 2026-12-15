extern alias invoiceprobe;

using System.Collections.Immutable;
using System.Text;
using System.Text.Encodings.Web;
using System.Text.Json;
using System.Text.Json.Serialization;
using System.Text.Unicode;
using Bifrost.Durable.Allocation;
using Bifrost.Durable.Workflow;
using Bifrost.Durable.Workflow.Effects;
using Bifrost.Durable.Workflow.Supervisor;
using Bifrost.Execution.Continuation;
using Bifrost.ImperativeProbe;
using Bifrost.Services;
using Microsoft.Extensions.DependencyInjection;
using Method = invoiceprobe::Bifrost.ImperativeProbe;
using Probe = Bifrost.ImperativeProbe.ExecutionFixtures;

namespace Bifrost.Durable.Tests;

public sealed partial class WorkflowCoordinatorTests
{
    private const int ReceiptCap = 512;
    private const int CheckpointCap = 2048;

    /// <summary>Measure compact UTF-8 at the worker and checkpoint boundaries, before PostgreSQL normalizes JSONB.</summary>
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task ImperativeSizeBoundariesUseTheRealResultAndContinuationTransactions(bool imperative)
    {
        var graph = imperative ? Method.Billing.CompiledService : Billing.CompiledService;
        var codec = new SizeCodec(imperative);
        await using var fixture = await Fixture.StartAsync(service: graph, effects: true, exactEvidence: true,
            customBindings: codec.Invoke,
            configureHost: options => options.Services.AddSingleton<IDurableResultReader>(codec));
        var measurements = new List<object>();
        var rejected = new List<object>();
        foreach (var (receiptSize, stateSize, multibyte) in new[]
        {
            (0, 0, false),
            (ReceiptCap - 1, 0, false),
            (ReceiptCap, 0, false),
            (ReceiptCap, 0, true),
            (0, CheckpointCap - 1, false),
            (0, CheckpointCap, false),
            (0, CheckpointCap, true),
            (0, CheckpointCap + 1, false),
            (0, CheckpointCap + 1, true),
        })
        {
            var receipt = codec.ReceiptAt(receiptSize, multibyte && receiptSize > 0);
            var initial = codec.InitialFor(receipt, stateSize, multibyte && stateSize > 0);
            var payload = codec.Encode(receipt);
            var expected = initial with { Status = "reminded", Receipt = receipt };
            var state = codec.Encode(expected);
            if (receiptSize != 0) await Assert.That(payload.Length).IsEqualTo(receiptSize);
            if (stateSize != 0) await Assert.That(state.Length).IsEqualTo(stateSize);
            if (multibyte)
            {
                var bytes = receiptSize > 0 ? payload : state;
                await Assert.That(Encoding.UTF8.GetString(bytes).Length).IsLessThan(bytes.Length);
            }

            var run = fixture.NewRun(Probe.Tenant) with { Workflow = new("reminder", 1) };
            await fixture.Coordinator.StartAsync(run, Probe.Json(initial),
                WorkflowActivationInputs.Capture(Probe.Start, Probe.Json(Probe.Deadline)));
            var sleeping = (await fixture.ReadRunAsync(run))!;
            var ticket = (await ReadSleepAsync(fixture, sleeping.CursorId!.Value))!;
            await StoreDocumentAsync(fixture, ticket with { WakeAt = ticket.OpenedAt.AddMinutes(-1) });
            var intent = (await fixture.Coordinator.CompleteSleepAsync(new(sleeping.Run, ticket.Id, ticket.WakeToken))).NextIntent!;
            var work = (await fixture.Dispatcher.AdmitAsync(new(intent.Address))).Receipt!.WorkId;
            var lease = (await fixture.ClaimAsync(run.Tenant, work))!;
            var claim = new SupervisedClaim(intent.Address, work, lease.LeaseId);
            var applied = await ApplyExactEffectAsync(fixture, claim, intent.InvocationId, "apply");
            var before = (await fixture.ReadRunAsync(run))!;
            var notice = new OutcomeNotification(intent.Address, work, 1);

            async Task UnchangedAsync(bool recorded, string? reason = null, int bytes = 0)
            {
                var actual = (await fixture.ReadRunAsync(run))!;
                await Assert.That(actual.Revision).IsEqualTo(before.Revision);
                await Assert.That(actual.CurrentInvocation).IsEqualTo(intent.InvocationId);
                await Assert.That(actual.CursorId).IsEqualTo(before.CursorId);
                await Assert.That(JsonElement.DeepEquals(actual.State, before.State)).IsTrue();
                await Assert.That((await fixture.ReadVisitAsync(intent.InvocationId))!.Visit.LastOutcomeRevision).IsEqualTo(0L);
                await Assert.That(await fixture.CountIntentsAsync(run)).IsEqualTo(1L);
                var effect = (await fixture.Effects.ListVisitAsync(intent.Address)).Single();
                await Assert.That(effect.Id).IsEqualTo(applied.Id);
                await Assert.That(effect.Revision).IsEqualTo(applied.Revision);
                await Assert.That(effect.Observation).IsEqualTo(applied.Observation);
                var outcome = await fixture.FindOutcomeAsync(run.Tenant, work, 1);
                await Assert.That(outcome is not null).IsEqualTo(recorded);
                await Assert.That(await fixture.ReadExactEffectAsync(notice)).IsEqualTo(recorded ? applied.Id.ToString("N") : null);
                using var session = fixture.Documents.QuerySession();
                var result = await session.LoadAsync<WorkflowResultDocument>(WorkflowResultDocument.Key(work, 1));
                await Assert.That(result is not null).IsEqualTo(recorded);
                if (recorded)
                {
                    await Assert.That(JsonElement.DeepEquals(result!.ReadValue(), JsonElement.Parse(payload))).IsTrue();
                }

                if (reason is not null)
                {
                    rejected.Add(new
                    {
                        Boundary = recorded ? "checkpoint" : "receipt", Reason = reason, Bytes = bytes,
                        Before = before.Revision, After = actual.Revision, EffectBefore = applied.Revision,
                        EffectAfter = effect.Revision, HasResult = result is not null,
                    });
                }
            }

            async Task<OutcomeResult> CompleteAsync(byte[] bytes)
            {
                var element = bytes.Length == 0 ? default : JsonSerializer.Deserialize<JsonElement>(bytes);
                return await fixture.Writer.CompleteWithEffectAsync(intent.Address, work, lease.LeaseId,
                    new(intent.ResultSchema, element), applied.Intent!, CancellationToken.None);
            }

            if (receiptSize == 0 && stateSize == 0)
            {
                await Assert.ThrowsAsync<ArgumentException>(() => CompleteAsync([]));
                await UnchangedAsync(false, "missing");
                foreach (var (reason, invalid) in new[]
                {
                    ("truncated", payload[..^1]),
                    ("missing-version", """{"messageId":"a"}"""u8.ToArray()),
                    ("wrong-version", codec.Encode(new Receipt("a", 2))),
                    ("empty-id", codec.Encode(new Receipt(string.Empty))),
                    ("over", codec.Encode(codec.ReceiptAt(ReceiptCap + 1, false))),
                    ("over-utf8", codec.Encode(codec.ReceiptAt(ReceiptCap + 1, true))),
                })
                {
                    if (reason.StartsWith("over", StringComparison.Ordinal))
                    {
                        await Assert.That(invalid.Length).IsEqualTo(ReceiptCap + 1);
                    }

                    await Assert.ThrowsAsync<JsonException>(() => CompleteAsync(invalid));
                    await UnchangedAsync(false, reason, invalid.Length);
                }
            }

            var saved = await CompleteAsync(payload);
            await Assert.That(saved.Status).IsEqualTo(OutcomeStatus.Applied);
            await Assert.That(saved.Receipt!.Revision).IsEqualTo(notice.Revision);
            await UnchangedAsync(recorded: true);
            if (receiptSize == 0 && stateSize == 0)
            {
                foreach (var (reason, corrupt) in new[]
                {
                    ("missing", Array.Empty<byte>()),
                    ("truncated", state[..^1]),
                    ("missing-receipt", codec.Encode(expected with { Receipt = null })),
                    ("wrong-version", codec.Encode(expected with { Receipt = receipt with { Version = 2 } })),
                })
                {
                    codec.CorruptCheckpoint = corrupt;
                    await Assert.ThrowsAsync<JsonException>(() => fixture.Coordinator.ResumeAsync(notice));
                    await Assert.That(codec.CheckpointSize).IsEqualTo(corrupt.Length);
                    await UnchangedAsync(true, reason, corrupt.Length);
                }

                codec.CorruptCheckpoint = null;
            }

            if (stateSize > CheckpointCap)
            {
                await Assert.ThrowsAsync<JsonException>(() => fixture.Coordinator.ResumeAsync(notice));
                await UnchangedAsync(true, multibyte ? "over-utf8" : "over", codec.CheckpointSize);
            }
            else
            {
                var resumed = await fixture.Coordinator.ResumeAsync(notice);
                await Assert.That(resumed.Disposition).IsEqualTo(ContinuationDisposition.Selected);
                var waiting = (await fixture.ReadRunAsync(run))!;
                await Assert.That(waiting.Revision).IsGreaterThan(before.Revision);
                await Assert.That(waiting.NextNode).IsEqualTo("payment");
                await Assert.That(waiting.State.Deserialize(Probe.Metadata<Invoice>())).IsEqualTo(expected);
                await Assert.That((await fixture.Effects.ListVisitAsync(intent.Address)).Single().Id).IsEqualTo(applied.Id);
            }

            await Assert.That(codec.CheckpointSize).IsEqualTo(state.Length);
            measurements.Add(new { Receipt = payload.Length, State = state.Length, Multibyte = multibyte, Accepted = stateSize <= CheckpointCap });
        }

        await Assert.That(rejected.Count).IsEqualTo(13);
        TraceComparison.Save("InvoiceSizes." + (imperative ? "method" : "control"),
            JsonSerializer.Serialize(new { Measurements = measurements, Rejected = rejected }));
    }

    /// <summary>
    /// The fixture owns both budgets. Reject a bad worker result during completion and a bad
    /// generated state during continuation, before the respective transaction can commit.
    /// </summary>
    private sealed class SizeCodec : IDurableResultReader
    {
        private readonly bool imperative;
        private readonly IContinuationBindings bindings;
        private readonly JsonSerializerOptions json = new(JsonSerializerDefaults.Web)
        {
            Encoder = JavaScriptEncoder.Create(UnicodeRanges.BasicLatin, UnicodeRanges.Latin1Supplement),
            RespectRequiredConstructorParameters = true,
            UnmappedMemberHandling = JsonUnmappedMemberHandling.Disallow,
            AllowDuplicateProperties = false,
        };

        internal SizeCodec(bool imperative)
        {
            this.imperative = imperative;
            this.json.MakeReadOnly(populateMissingResolver: true);
            this.bindings = imperative ? new Method.BillingContinuationBindings(this.json) : new BillingContinuationBindings(this.json);
        }

        internal byte[]? CorruptCheckpoint { get; set; }

        internal int CheckpointSize { get; private set; }

        public bool Accepts(string schema, string readerDigest, JsonElement result)
        {
            if (schema != "reminder.receipt.v1" || readerDigest != Digest(Schema)) return false;
            if (Encoding.UTF8.GetByteCount(result.GetRawText()) > ReceiptCap)
            {
                throw new JsonException("The receipt exceeds the fixture cap.");
            }

            if (this.imperative)
            {
                Method.InvoiceBindings.Validate(result.Deserialize<Method.Receipt>(this.json));
            }
            else
            {
                InvoiceBindings.Validate(result.Deserialize<Receipt>(this.json));
            }

            return true;
        }

        internal JsonElement Invoke(BindingReference binding, ImmutableArray<JsonElement> args, WorkflowActivationContext context)
        {
            var value = this.bindings.Invoke(binding, args);
            if (binding.Id != "invoice.sent") return value;
            var bytes = this.CorruptCheckpoint ?? Encoding.UTF8.GetBytes(value.GetRawText());
            this.CheckpointSize = bytes.Length;
            if (bytes.Length > CheckpointCap)
            {
                throw new JsonException("The checkpoint exceeds the fixture cap.");
            }

            if (this.imperative)
            {
                Method.InvoiceBindings.Validate(JsonSerializer.Deserialize<Method.Invoice>(bytes, this.json)?.Receipt);
            }
            else
            {
                InvoiceBindings.Validate(JsonSerializer.Deserialize<Invoice>(bytes, this.json)?.Receipt);
            }

            return JsonSerializer.Deserialize<JsonElement>(bytes, this.json);
        }

        internal byte[] Encode<T>(T item) => JsonSerializer.SerializeToUtf8Bytes(item, this.json);

        internal Receipt ReceiptAt(int target, bool multibyte)
        {
            var seed = new Receipt(multibyte ? "é" : "a");
            return target == 0 ? seed : seed with { MessageId = seed.MessageId + new string('r', target - this.Encode(seed).Length) };
        }

        internal Invoice InitialFor(Receipt receipt, int target, bool multibyte)
        {
            var seed = Probe.Issued with { CollectionId = multibyte ? "é" : string.Empty };
            var length = this.Encode(seed with { Status = "reminded", Receipt = receipt }).Length;
            return target == 0 ? seed : seed with { CollectionId = seed.CollectionId + new string('s', target - length) };
        }
    }
}
