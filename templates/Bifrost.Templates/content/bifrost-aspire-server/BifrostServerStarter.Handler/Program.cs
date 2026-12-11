using System.Globalization;
using System.Security.Cryptography;
using System.Text;
using System.Text.Json;
using Bifrost.Contracts.Generated;
using Bifrost.Server.Sdk;
using BifrostServerStarter.Catalog;
using Microsoft.AspNetCore.Server.Kestrel.Core;

var builder = WebApplication.CreateBuilder(args);

if (string.IsNullOrWhiteSpace(builder.Configuration["Kestrel:Endpoints:Http2:Url"]))
{
    builder.WebHost.ConfigureKestrel(kestrel =>
    {
        kestrel.ListenAnyIP(8082, listen => listen.Protocols = HttpProtocols.Http2);
    });
}

string deploymentName = builder.Configuration["BIFROST_DEPLOYMENT_ID"] ?? "orders-v1";

builder.Services.AddBifrostHandlerSdk(
    options =>
    {
        options.DeploymentName = deploymentName;
    },
    registry =>
    {
        registry
            .AddPortableServiceJson(ServerOrderCatalog.CompiledService.PortableJson)
            .AddWorkflowEvaluator(
                ServerOrderCatalog.WorkflowName,
                1,
                ServerOrderCatalog.StateSchemaId,
                1,
                (item, _) =>
                {
                    if (item.EvaluateKind == BindingEvaluateKindV1.WorkflowStart)
                    {
                        return ValueTask.FromResult(new BindingEvaluateResultV1
                        {
                            ItemId = item.ItemId,
                            Succeeded = true,
                            Continuation = new SpeculativeContinuationV1
                            {
                                ExpectedRunRevision = 0,
                                NextState = item.CurrentState!,
                                NextNode = "fulfill",
                                LoopIterations = new Dictionary<string, int>(StringComparer.Ordinal),
                                NextDispatch = new StagedDispatchIntentV1
                                {
                                    JobName = ServerOrderCatalog.FulfillJobName,
                                    JobVersion = 1,
                                    Request = item.CurrentState!.Payload,
                                    RequestSchemaId = "orders.request",
                                    OperationKey = "op-fulfill",
                                    DeadlineUtc = DateTimeOffset.UtcNow.AddMinutes(5).ToString("O", CultureInfo.InvariantCulture),
                                },
                            },
                        });
                    }

                    if (item.EvaluateKind == BindingEvaluateKindV1.StepContinuation && item.Arguments is [var stepResult, ..])
                    {
                        JsonElement payload = JsonSerializer.SerializeToElement(stepResult);
                        return ValueTask.FromResult(new BindingEvaluateResultV1
                        {
                            ItemId = item.ItemId,
                            Succeeded = true,
                            Continuation = new SpeculativeContinuationV1
                            {
                                ExpectedRunRevision = item.ExpectedRunRevision ?? 0,
                                NextState = new StateEnvelopeV1
                                {
                                    SchemaId = ServerOrderCatalog.StateSchemaId,
                                    SchemaVersion = 1,
                                    Digest = "sha256:" + Convert.ToHexStringLower(SHA256.HashData(Encoding.UTF8.GetBytes(payload.GetRawText()))),
                                    Encoding = "inline",
                                    MaxInlineBytes = 262_144,
                                    Payload = payload,
                                },
                                NextNode = null,
                                LoopIterations = item.LoopIterations ?? new Dictionary<string, int>(StringComparer.Ordinal),
                            },
                        });
                    }

                    return ValueTask.FromResult(new BindingEvaluateResultV1 { ItemId = item.ItemId, Succeeded = false });
                })
            .AddJobHandler<ServerOrderRequest, ServerOrderState>(
                ServerOrderCatalog.FulfillJobName,
                1,
                async (ctx, req, ct) =>
                {
                    bool verified = await ctx.RunAsync(
                        "fraud-screen",
                        _ => ValueTask.FromResult(req.AmountCents <= 1_000_000),
                        cancellationToken: ct);
                    return new ServerOrderState(req.OrderId, req.AmountCents, verified);
                });
    });

var app = builder.Build();
app.MapBifrostHandlerSdk("/bifrost/v1");

await app.RunAsync();
