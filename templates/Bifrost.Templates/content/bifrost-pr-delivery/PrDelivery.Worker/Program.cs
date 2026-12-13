using Bifrost.Durable.Workflow.Supervisor.Runner;
using PrDelivery.Worker;

var requestPath = Environment.GetEnvironmentVariable(WorkerIsolationProtocol.RequestVariable) ?? WorkerIsolationProtocol.RequestPath;
var resultPath = Environment.GetEnvironmentVariable(WorkerIsolationProtocol.ResultVariable) ?? WorkerIsolationProtocol.ResultPath;
return await PatchWorker.RunAsync(requestPath, resultPath);
