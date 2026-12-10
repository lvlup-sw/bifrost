using System.Globalization;
using System.Text.Json;
using Bifrost.Contracts.Generated;
using Bifrost.Server.Sdk;
using BifrostServerStarter.Catalog;

var builder = WebApplication.CreateBuilder(args);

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
