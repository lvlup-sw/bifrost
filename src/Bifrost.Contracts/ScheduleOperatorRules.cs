namespace Bifrost.Contracts;

/// <summary>Validates the wire shape and bounds of a calendar operation before an actor grant is requested.</summary>
public static class ScheduleOperatorRules
{
    /// <summary>Checks that precisely the arguments required for this operation are present.</summary>
    public static bool IsValid(ScheduleOperatorRequestV1 command)
    {
        ArgumentNullException.ThrowIfNull(command);
        var action = command.Action;
        bool install = action is ScheduleOperatorActionV1.Register or ScheduleOperatorActionV1.Replace;
        bool guarded = action is ScheduleOperatorActionV1.Replace or ScheduleOperatorActionV1.Pause or ScheduleOperatorActionV1.Resume
            or ScheduleOperatorActionV1.Remove or ScheduleOperatorActionV1.Trigger;
        return command.SchemaVersion == 1 && Enum.IsDefined(action) && Identifier(command.Service) && Identifier(command.Tenant) && Identifier(command.Schedule) &&
            (install ? command.TargetGeneration is > 0 and <= 9007199254740991 : command.TargetGeneration is null) &&
            (guarded ? command.ExpectedGeneration is > 0 and <= 9007199254740991 && command.ExpectedRevision >= 0 : command.ExpectedGeneration is null && command.ExpectedRevision is null) &&
            (action != ScheduleOperatorActionV1.Replace || command.TargetGeneration > command.ExpectedGeneration) &&
            (action == ScheduleOperatorActionV1.Trigger ? Named(command.RequestId) : command.RequestId is null) &&
            (action == ScheduleOperatorActionV1.Occurrence ? Named(command.OccurrenceId) : command.OccurrenceId is null) &&
            HasValidPagination(command, action);
    }

    /// <summary>Validates an exact lookup or a bounded directory seek.</summary>
    public static bool IsValidDiscovery(ScheduleDiscoveryQueryV1 query)
    {
        ArgumentNullException.ThrowIfNull(query);
        return query.SchemaVersion == 1 && Identifier(query.Service) && Identifier(query.Tenant) &&
            (query.Name is not null ? Identifier(query.Name) && query.Cursor is null && query.Limit is null && query.AllTenants != true :
                query.Limit is not (< 1 or > 100) && (query.Cursor is null or { Length: > 0 and <= 2048 }));
    }

    private static bool HasValidPagination(ScheduleOperatorRequestV1 command, ScheduleOperatorActionV1 action) =>
        action switch
        {
            ScheduleOperatorActionV1.History =>
                command.After is not < 0
                && command.Limit is not (< 1 or > 100)
                && (command.After is not > 0 || command.HistoryId is not null)
                && (command.HistoryId is null || Guid.TryParseExact(command.HistoryId, "D", out _))
                && command.Status is null
                && command.Cursor is null,
            ScheduleOperatorActionV1.Occurrences =>
                command.After is null
                && command.HistoryId is null
                && command.Limit is not (< 1 or > 100)
                && (command.Status is null || Enum.IsDefined(command.Status.Value))
                && command.Cursor is null or { Length: > 0 and <= 1024 },
            _ =>
                command.After is null
                && command.HistoryId is null
                && command.Limit is null
                && command.Status is null
                && command.Cursor is null,
        };

    private static readonly System.Buffers.SearchValues<char> IdentifierChars =
        System.Buffers.SearchValues.Create("0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz._:-");

    private static bool Identifier(string? value) => value is { Length: > 0 and <= 128 } &&
        char.IsAsciiLetterOrDigit(value[0]) && value.AsSpan().IndexOfAnyExcept(IdentifierChars) < 0;

    private static bool Named(string? value) => value is { Length: > 0 and <= 512 } && !string.IsNullOrWhiteSpace(value) &&
        value.IndexOf('\0') < 0 && System.Text.Encoding.UTF8.GetByteCount(value) <= 512;
}
