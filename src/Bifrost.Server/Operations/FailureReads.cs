using System.Text.Json;

using Bifrost.Contracts.Generated;
using Bifrost.Durable.Workflow.Supervisor;

namespace Bifrost.Server;

public sealed partial class OperationsStore
{
    internal async Task<FailureDetailV1?> ReadFailureAsync(string tenant, Guid launchId, CancellationToken token)
    {
        await using var command = this.source.CreateCommand($"""
            SELECT data->>'WorkId', (data->>'Number')::int - coalesce((data->>'DeferredLaunches')::int,0),
                   (data->'Failure')::text
            FROM {this.schema}.mt_doc_workflowsupervisorlaunch
            WHERE id=$1 AND data->'Request'->'Address'->>'Tenant'=$2 AND data->>'Failure' IS NOT NULL
            """);
        command.Parameters.AddWithValue(launchId);
        command.Parameters.AddWithValue(tenant);
        await using var row = await command.ExecuteReaderAsync(token);
        if (!await row.ReadAsync(token)) return null;
        var failure = WorkerFailure.Validate(JsonSerializer.Deserialize<WorkerFailure>(row.GetString(2)), launchId);
        if (failure is null) return null;
        return new()
        {
            Version = failure.Version,
            LaunchId = launchId.ToString("D"),
            WorkId = row.GetString(0),
            Attempt = row.GetInt32(1),
            Code = failure.Code,
            Causes = failure.Causes.Select(Project).ToArray(),
            Secondary = failure.Secondary.Select(Project).ToArray(),
            Truncated = failure.Truncated,
        };

        static FailureCauseV1 Project(FailureCause cause) => new() { Type = cause.Type, Frames = cause.Frames };
    }
}
