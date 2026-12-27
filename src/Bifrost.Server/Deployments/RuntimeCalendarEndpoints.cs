using System.Buffers;
using System.Security.Claims;
using System.Text.Json;
using System.Text.Json.Serialization;

using Bifrost.Durable.Workflow.Scheduling;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Http;
using Microsoft.AspNetCore.Routing;
using Microsoft.Extensions.Configuration;

namespace Bifrost.Server;

/// <summary>Exposes only the host's approved dispatcher templates to authenticated actors.</summary>
public static class RuntimeCalendarEndpoints
{
    /// <summary>Maps calendar changes under the selected service. The authenticated identity supplies tenant and template grants.</summary>
    public static IEndpointConventionBuilder MapBifrostRuntimeCalendars(this IEndpointRouteBuilder endpoints,
        PostgresWorkflowScheduleJournal journal, PostgresScheduleBindings bindings)
    {
        ArgumentNullException.ThrowIfNull(endpoints);
        ArgumentNullException.ThrowIfNull(journal);
        ArgumentNullException.ThrowIfNull(bindings);
        return endpoints.MapOperatorRoute("/bifrost/calendars", async (HttpContext context) =>
        {
            if (context.User.Identity?.IsAuthenticated != true)
            {
                return Results.Unauthorized();
            }

            if (!context.Request.HasJsonContentType())
            {
                return Results.StatusCode(StatusCodes.Status415UnsupportedMediaType);
            }

            if (context.Request.ContentLength > 131072)
            {
                return Results.StatusCode(StatusCodes.Status413PayloadTooLarge);
            }

            try
            {
                var body = context.Request.BodyReader;
                var read = await body.ReadAtLeastAsync(131073, context.RequestAborted);
                RuntimeCalendarCommand? command;
                try
                {
                    if (read.Buffer.Length > 131072)
                    {
                        return Results.StatusCode(StatusCodes.Status413PayloadTooLarge);
                    }

                    command = JsonSerializer.Deserialize(read.Buffer.ToArray(), CalendarHttpJson.Default.RuntimeCalendarCommand);
                }
                finally
                {
                    body.AdvanceTo(read.Buffer.End);
                }

                if (command is null)
                {
                    return Results.BadRequest();
                }

                if (context.Request.Headers.Origin.Count != 0 &&
                    context.Request.Headers.Origin != $"{context.Request.Scheme}://{context.Request.Host}")
                    return Results.StatusCode(StatusCodes.Status403Forbidden);
                if (context.Request.Headers.TryGetValue("X-Bifrost-Calendar", out var action))
                {
                    if (action != "preview" && action != "save") return Results.BadRequest();
                    var (field, next) = await journal.PreviewCronAsync(bindings, context.User, command, context.RequestAborted);
                    if (field != null) return Results.Text(field, statusCode: StatusCodes.Status422UnprocessableEntity);
                    if (action == "preview") return Results.Text(next!.Value.ToString("O", System.Globalization.CultureInfo.InvariantCulture));
                }

                var receipt = await journal.ApplyCalendarAsync(bindings, context.User, command, DateTimeOffset.UtcNow, context.RequestAborted);
                return Results.Json(receipt, CalendarHttpJson.Default.CalendarReceipt);
            }
            catch (UnauthorizedAccessException)
            {
                return Results.StatusCode(StatusCodes.Status403Forbidden);
            }
            catch (Exception error) when (error is ArgumentException or JsonException or FormatException)
            {
                return Results.BadRequest();
            }
            catch (InvalidOperationException)
            {
                return Results.Conflict();
            }
        });
    }
}

/// <summary>Reads one complete JSON revision from an application settings section on each reload notification.</summary>
public sealed class RuntimeCalendarReload
{
    private readonly PostgresWorkflowScheduleJournal journal;
    private readonly PostgresScheduleBindings bindings;
    private readonly ClaimsPrincipal actor;
    private readonly IConfigurationSection section;

    /// <summary>Uses the host's trusted configuration identity, independent of the edited settings.</summary>
    public RuntimeCalendarReload(PostgresWorkflowScheduleJournal journal, PostgresScheduleBindings bindings,
        ClaimsPrincipal actor, IConfigurationSection section)
    {
        ArgumentNullException.ThrowIfNull(journal);
        ArgumentNullException.ThrowIfNull(bindings);
        ArgumentNullException.ThrowIfNull(actor);
        ArgumentNullException.ThrowIfNull(section);
        this.journal = journal;
        this.bindings = bindings;
        this.actor = actor;
        this.section = section;
    }

    /// <summary>Applies a snapshot atomically. A validation error leaves the prior definition active.</summary>
    public Task<CalendarReceipt> ReloadAsync(CancellationToken cancellationToken = default)
    {
        var snapshot = this.section.Value ?? throw new InvalidOperationException("Missing calendar configuration.");
        var command = JsonSerializer.Deserialize(snapshot, CalendarHttpJson.Default.RuntimeCalendarCommand)
            ?? throw new JsonException("A calendar command is required.");
        return this.journal.ApplyCalendarAsync(this.bindings, this.actor, command, DateTimeOffset.UtcNow, cancellationToken);
    }
}

[JsonSourceGenerationOptions(JsonSerializerDefaults.Web)]
[JsonSerializable(typeof(RuntimeCalendarCommand))]
[JsonSerializable(typeof(CalendarReceipt))]
internal sealed partial class CalendarHttpJson : JsonSerializerContext;
