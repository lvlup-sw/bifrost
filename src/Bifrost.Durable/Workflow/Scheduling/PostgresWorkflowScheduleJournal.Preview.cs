using System.Security.Claims;
using Bifrost.Services;
using Bifrost.Services.Scheduling;

namespace Bifrost.Durable.Workflow.Scheduling;

public sealed partial class PostgresWorkflowScheduleJournal
{
    internal async Task<(string? Error, DateTimeOffset? Next)> PreviewCronAsync(PostgresScheduleBindings bindings,
        ClaimsPrincipal actor, RuntimeCalendarCommand command, CancellationToken token)
    {
        var scope = Authorize(bindings, actor, command);
        var binding = bindings.RuntimeBinding(command.Template, scope.Key);
        if (command.Cadence is not { Kind: CadenceKind.Cron, Cron: { Length: > 0 and <= 256 } expression } ||
            command.Control != null || command.RunNow) return ("cron", null);
        var probe = binding.Schedule with { Cadence = CadenceDefinition.CronExpression("* * * * *"), TimeZone = command.TimeZone };
        if (!ScheduleOccurrenceCalculator.IsValid(probe)) return ("time zone", null);
        var fields = expression.Split(' ', StringSplitOptions.RemoveEmptyEntries);
        if (fields.Length != 5) return ("five cron fields", null);
        string[] names = ["minute", "hour", "day of month", "month", "day of week"];
        for (var i = 0; i < fields.Length; i++)
        {
            var parts = new[] { "*", "*", "*", "*", "*" };
            parts[i] = fields[i];
            if (!ScheduleOccurrenceCalculator.IsValid(probe with { Cadence = CadenceDefinition.CronExpression(string.Join(' ', parts)) }))
                return (names[i], null);
        }

        var current = await this.ReadScheduleAsync(scope, token);
        if (current is null ? command.Expected != null : current.Schedule.Runtime?.Template != command.Template ||
            command.Expected != new ScheduleVersion(current.Schedule.Definition.Generation, current.Revision) ||
            current.Lifecycle == ScheduleLifecycle.Removed) return ("schedule revision", null);
        var state = this.PrepareRuntime(scope, binding, bindings.GraphDigest, command, current, DateTimeOffset.UtcNow);
        return state.NextAt is null ? ("no future occurrence", null) : (null, state.NextAt);
    }
}
