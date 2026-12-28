using System.Text.Json;

using Bifrost.Contracts.Generated;
using Bifrost.Durable.Workflow.Supervisor;
using Bifrost.Postgres;

namespace Bifrost.Server;

public sealed partial class OperationsStore
{
    internal async Task<FailureDetailV1?> ReadFailureAsync(string tenant, Guid launchId, CancellationToken token)
    {
        await using var command = this.source.CreateCommand("""
            SELECT payload->>'WorkId', (payload->>'Number')::int - coalesce((payload->>'DeferredLaunches')::int,0),
                   (payload->'Failure')::text
            FROM bifrost_allocation.supervisor_launch
            WHERE service_schema=$3 AND launch_id=$1 AND tenant=$2 AND payload->>'Failure' IS NOT NULL
            """);
        PgParamBuilder.For(command.Parameters)
            .Uuid(launchId)
            .Text(tenant)
            .Text(this.service);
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
