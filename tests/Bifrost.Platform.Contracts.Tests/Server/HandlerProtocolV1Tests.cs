// =============================================================================
// <copyright file="HandlerProtocolV1Tests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Text.Json;
using System.Text.Json.Nodes;

using Bifrost.Contracts.Generated;

namespace Bifrost.Contracts.Tests.Server;

/// <summary>
/// Conformance tests for the Bifrost Server v1 handler protocol (#479 / S3),
/// verifying C# record round-trips, JSON Schema validation, and emitted Zod validation
/// over canonical wire fixtures.
/// </summary>
[Property("Category", "Server")]
[NotInParallel("tsp-compile")]
public sealed class HandlerProtocolV1Tests
{
    private static string FixturePath => Path.Combine(
        RepoLayout.ContractsProjectDir,
        "fixtures",
        "handler-protocol-v1",
        "cases.json");

    /// <summary>
    /// Verifies that every v1 handler protocol wire fixture round-trips through the generated
    /// C# records using <see cref="ContractsJson.Options"/>.
    /// </summary>
    [Test]
    public async Task HandlerProtocolFixtures_RoundTripThroughGeneratedCSharpRecords()
    {
        using var document = JsonDocument.Parse(await File.ReadAllTextAsync(FixturePath));
        var root = document.RootElement;
        var options = ContractsJson.Options;

        var window = JsonSerializer.Deserialize<HandlerProtocolSupportWindowV1>(
            root.GetProperty("supportWindow").GetRawText(),
            options);
        await Assert.That(window).IsNotNull();
        await Assert.That(window!.ProtocolId).IsEqualTo("bifrost.handler.v1");
        await Assert.That(window.ProtocolVersion).IsEqualTo("1.0");
        await Assert.That(window.GuaranteedMinorReleaseOverlap).IsGreaterThanOrEqualTo(2);

        var envelope = JsonSerializer.Deserialize<StateEnvelopeV1>(
            root.GetProperty("stateEnvelope").GetRawText(),
            options);
        await Assert.That(envelope).IsNotNull();
        await Assert.That(envelope!.SchemaId).IsEqualTo("orders.checkout-state");
        await Assert.That(envelope.SchemaVersion).IsEqualTo(1);
        await Assert.That(envelope.Encoding).IsEqualTo("inline");
        await Assert.That(envelope.MaxInlineBytes).IsEqualTo(262144);

        var executeRequest = JsonSerializer.Deserialize<StepExecuteRequestV1>(
            root.GetProperty("stepExecuteRequest").GetRawText(),
            options);
        await Assert.That(executeRequest).IsNotNull();
        await Assert.That(executeRequest!.Attempt).IsEqualTo(2);
        await Assert.That(executeRequest.MemoSnapshot).IsNotNull();
        await Assert.That(executeRequest.MemoSnapshot!.Count).IsEqualTo(1);
        await Assert.That(executeRequest.ContinuationContext).IsNotNull();
        await Assert.That(executeRequest.ContinuationContext!.ExpectedRunRevision).IsEqualTo(1);

        var continueCommand = JsonSerializer.Deserialize<StepSessionContinueV1>(
            root.GetProperty("stepSessionContinue").GetRawText(),
            options);
        await Assert.That(continueCommand).IsNotNull();
        await Assert.That(continueCommand!.Kind).IsEqualTo("continue");
        await Assert.That(continueCommand.CurrentNode).IsEqualTo("ship-order");
        await Assert.That(continueCommand.ExpectedRunRevision).IsEqualTo(2);

        var frames = JsonSerializer.Deserialize<StepStreamFrameV1[]>(
            root.GetProperty("streamFrames").GetRawText(),
            options);
        await Assert.That(frames).IsNotNull();
        await Assert.That(frames!.Length).IsEqualTo(4);
        await Assert.That(frames[0]).IsTypeOf<StepHeartbeatFrameV1>();
        await Assert.That(frames[1]).IsTypeOf<StepMemoFrameV1>();
        await Assert.That(frames[2]).IsTypeOf<StepYieldFrameV1>();
        await Assert.That(frames[3]).IsTypeOf<StepCompletedFrameV1>();

        var completed = (StepCompletedFrameV1)frames[3];
        await Assert.That(completed.Outcome).IsEqualTo(StepAttemptOutcomeKindV1.Succeeded);
        await Assert.That(completed.InferenceEvidence).IsNotNull();
        await Assert.That(completed.InferenceEvidence!.ModelId).IsEqualTo("gpt-5.4-mini");
        await Assert.That(completed.SpeculativeContinuation).IsNotNull();
        await Assert.That(completed.SpeculativeContinuation!.NextNode).IsEqualTo("ship-order");

        var ndjsonOptions = new JsonSerializerOptions(options) { WriteIndented = false };
        foreach (var frame in frames)
        {
            string line = JsonSerializer.Serialize<StepStreamFrameV1>(frame, ndjsonOptions);
            await Assert.That(line.Contains('\n')).IsFalse();
            var roundTripped = JsonSerializer.Deserialize<StepStreamFrameV1>(line, ndjsonOptions);
            await Assert.That(roundTripped).IsNotNull();
            await Assert.That(roundTripped!.GetType()).IsEqualTo(frame.GetType());
        }

        var authReq = JsonSerializer.Deserialize<EffectAuthorizeRequestV1>(
            root.GetProperty("effectAuthorizeRequest").GetRawText(),
            options);
        var authRes = JsonSerializer.Deserialize<EffectAuthorizeResponseV1>(
            root.GetProperty("effectAuthorizeResponse").GetRawText(),
            options);
        var obsReq = JsonSerializer.Deserialize<EffectObserveRequestV1>(
            root.GetProperty("effectObserveRequest").GetRawText(),
            options);
        var obsRes = JsonSerializer.Deserialize<EffectObserveResponseV1>(
            root.GetProperty("effectObserveResponse").GetRawText(),
            options);
        await Assert.That(authReq).IsNotNull();
        await Assert.That(authRes!.Disposition).IsEqualTo(EffectPermitDispositionV1.Granted);
        await Assert.That(obsReq!.Outcome).IsEqualTo(EffectObservationDispositionV1.Applied);
        await Assert.That(obsRes!.Acknowledged).IsTrue();

        var bindReq = JsonSerializer.Deserialize<BindingEvaluateBatchRequestV1>(
            root.GetProperty("bindingEvaluateRequest").GetRawText(),
            options);
        var bindRes = JsonSerializer.Deserialize<BindingEvaluateBatchResponseV1>(
            root.GetProperty("bindingEvaluateResponse").GetRawText(),
            options);
        await Assert.That(bindReq!.Items.Count).IsEqualTo(1);
        await Assert.That(bindReq.Items[0].EvaluateKind).IsEqualTo(BindingEvaluateKindV1.SignalDelivered);
        await Assert.That(bindRes!.Results[0].Succeeded).IsTrue();

        var discovery = JsonSerializer.Deserialize<HandlerDiscoveryManifestV1>(
            root.GetProperty("discoveryManifest").GetRawText(),
            options);
        await Assert.That(discovery).IsNotNull();
        await Assert.That(discovery!.Bindings[0].JsonPointer).IsEqualTo("/customer/tier");
        await Assert.That(discovery.Upcasters[0].ToVersion).IsEqualTo(2);
        await Assert.That(discovery.Capabilities).IsNotNull();
        await Assert.That(discovery.Capabilities!).Contains("fused-step-session.v1");
        await Assert.That(discovery.WorkflowStarts).IsNotNull();
        await Assert.That(discovery.WorkflowStarts![0].EntryNode).IsEqualTo("charge");
    }

    /// <summary>
    /// Verifies that both JSON Schema (Ajv) and emitted Zod schemas accept the valid v1 handler
    /// protocol fixtures and reject oversized <c>StateEnvelopeV1</c> caps, invalid digests,
    /// unknown stream frame kinds, and malformed RFC 6901 JSON Pointers.
    /// </summary>
    [Test]
    public async Task HandlerProtocolFixtures_ValidateIdenticallyAcrossJsonSchemaAndZod()
    {
        var build = await Cli.RunAsync("npm", "run build:package", RepoLayout.ContractsProjectDir);
        await Assert.That(build.ExitCode).IsEqualTo(0).Because(build.Output);

        const string script = """
            import fs from "node:fs";
            import path from "node:path";
            import Ajv2020 from "ajv/dist/2020.js";
            import * as zodContracts from "./dist/index.js";

            const fixtures = JSON.parse(fs.readFileSync("./fixtures/handler-protocol-v1/cases.json", "utf8"));
            const schemaDir = "./schemas/json-schema";
            const ajv = new Ajv2020({ strict: false, allErrors: true });
            for (const file of fs.readdirSync(schemaDir).filter((f) => f.endsWith(".json"))) {
              ajv.addSchema(JSON.parse(fs.readFileSync(path.join(schemaDir, file), "utf8")), file);
            }

            const checks = [
              ["HandlerProtocolSupportWindowV1", fixtures.supportWindow],
              ["StateEnvelopeV1", fixtures.stateEnvelope],
              ["StepExecuteRequestV1", fixtures.stepExecuteRequest],
              ["StepSessionContinueV1", fixtures.stepSessionContinue],
              ["EffectAuthorizeRequestV1", fixtures.effectAuthorizeRequest],
              ["EffectAuthorizeResponseV1", fixtures.effectAuthorizeResponse],
              ["EffectObserveRequestV1", fixtures.effectObserveRequest],
              ["EffectObserveResponseV1", fixtures.effectObserveResponse],
              ["BindingEvaluateBatchRequestV1", fixtures.bindingEvaluateRequest],
              ["BindingEvaluateBatchResponseV1", fixtures.bindingEvaluateResponse],
              ["HandlerDiscoveryManifestV1", fixtures.discoveryManifest],
            ];

            for (const [schemaName, sample] of checks) {
              const validate = ajv.getSchema(`${schemaName}.json`);
              if (!validate || !validate(sample)) {
                throw new Error(`Ajv rejected valid ${schemaName}: ${JSON.stringify(validate?.errors)}`);
              }
              const zodSchema = zodContracts[`${schemaName}Schema`];
              if (!zodSchema) {
                throw new Error(`Missing Zod export ${schemaName}Schema`);
              }
              zodSchema.parse(sample);
            }

            const frameValidate = ajv.getSchema("StepStreamFrameV1.json");
            for (const frame of fixtures.streamFrames) {
              if (!frameValidate(frame)) {
                throw new Error(`Ajv rejected valid frame ${frame.kind}: ${JSON.stringify(frameValidate.errors)}`);
              }
              zodContracts.StepStreamFrameV1Schema.parse(frame);
            }

            const invalidOversizedState = { ...fixtures.stateEnvelope, maxInlineBytes: 262145 };
            if (ajv.getSchema("StateEnvelopeV1.json")(invalidOversizedState)) {
              throw new Error("Ajv accepted maxInlineBytes > 262144");
            }
            if (zodContracts.StateEnvelopeV1Schema.safeParse(invalidOversizedState).success) {
              throw new Error("Zod accepted maxInlineBytes > 262144");
            }

            const heartbeatFromNewerPeer = {
              ...fixtures.streamFrames.find(frame => frame.kind === "heartbeat"),
              progressPercent: 50,
            };
            if (!frameValidate(heartbeatFromNewerPeer)) {
              throw new Error(`Ajv rejected an unknown optional frame field: ${JSON.stringify(frameValidate.errors)}`);
            }
            zodContracts.StepStreamFrameV1Schema.parse(heartbeatFromNewerPeer);

            const envelopeFromNewerPeer = { ...fixtures.stateEnvelope, compressionHint: "zstd" };
            if (!ajv.getSchema("StateEnvelopeV1.json")(envelopeFromNewerPeer)) {
              throw new Error("Ajv rejected an unknown optional envelope field");
            }
            zodContracts.StateEnvelopeV1Schema.parse(envelopeFromNewerPeer);

            const invalidFrame = { kind: "unknown_frame" };
            if (frameValidate(invalidFrame) || zodContracts.StepStreamFrameV1Schema.safeParse(invalidFrame).success) {
              throw new Error("Accepted unknown StepStreamFrameV1 discriminator");
            }

            const invalidPointer = {
              ...fixtures.discoveryManifest.bindings[0],
              jsonPointer: "not-a-pointer",
            };
            if (ajv.getSchema("HandlerBindingDescriptorV1.json")(invalidPointer)
                || zodContracts.HandlerBindingDescriptorV1Schema.safeParse(invalidPointer).success) {
              throw new Error("Accepted invalid RFC 6901 JSON Pointer");
            }
            """;

        var tempScript = Path.Combine(RepoLayout.ContractsProjectDir, $".verify-handler-v1-{Guid.NewGuid():N}.mjs");
        try
        {
            await File.WriteAllTextAsync(tempScript, script);
            var verify = await Cli.RunAsync("node", Path.GetFileName(tempScript), RepoLayout.ContractsProjectDir);
            await Assert.That(verify.ExitCode).IsEqualTo(0).Because(verify.Output);
        }
        finally
        {
            if (File.Exists(tempScript))
            {
                File.Delete(tempScript);
            }
        }
    }

    /// <summary>
    /// Verifies that a v1 frame and envelope from a newer 1.x peer, carrying an optional
    /// field this reader does not know, still deserialize, while the protocol version
    /// constant stays enforced.
    /// </summary>
    [Test]
    public async Task HandlerProtocolV1_UnknownOptionalField_IsAcceptedAndVersionStaysEnforced()
    {
        var options = ContractsJson.Options;
        var heartbeat = JsonSerializer.Deserialize<StepStreamFrameV1>(
            """{"kind":"heartbeat","observedAtUtc":"2026-12-11T00:00:00Z","progressPercent":50}""",
            options);
        await Assert.That(heartbeat).IsTypeOf<StepHeartbeatFrameV1>();

        var fixtures = JsonNode.Parse(await File.ReadAllTextAsync(FixturePath))!;
        var newerEnvelope = fixtures["stateEnvelope"]!.DeepClone();
        newerEnvelope["compressionHint"] = "zstd";
        var envelope = newerEnvelope.Deserialize<StateEnvelopeV1>(options);
        await Assert.That(envelope).IsNotNull();

        var wrongVersion = fixtures["stepExecuteRequest"]!.DeepClone();
        wrongVersion["protocolVersion"] = "2.0";
        await Assert.That(() => wrongVersion.Deserialize<StepExecuteRequestV1>(options))
            .Throws<JsonException>();
    }

    /// <summary>
    /// Verifies that the evaluate-kind enum carries the supervised dispatch policy route that
    /// the server bindings design assigns to external-work and dependency bindings.
    /// </summary>
    [Test]
    public async Task BindingEvaluateKindV1_SupervisedDispatchPolicy_RoundTripsOnTheWire()
    {
        var json = JsonSerializer.Serialize(BindingEvaluateKindV1.SupervisedDispatchPolicy, ContractsJson.Options);
        await Assert.That(json).IsEqualTo("\"supervised_dispatch_policy\"");
        var parsed = JsonSerializer.Deserialize<BindingEvaluateKindV1>(json, ContractsJson.Options);
        await Assert.That(parsed).IsEqualTo(BindingEvaluateKindV1.SupervisedDispatchPolicy);
    }
}
