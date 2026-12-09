// =============================================================================
// <copyright file="ScheduleOccurrenceCursor.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Buffers.Text;
using System.Globalization;
using System.Text;
using Bifrost.Services.Scheduling;

namespace Bifrost.AspNetCore;

/// <summary>Encodes the newest-first occurrence history position as an opaque wire cursor bound to its status filter.</summary>
internal static class ScheduleOccurrenceCursor
{
    // Version 1: "1|{status or -}|{nominal UTC ticks}|{occurrence id}", base64url without padding.
    internal static string Encode(WorkflowOccurrenceHistoryCursor cursor)
    {
        var status = cursor.Status is { } value ? ((int)value).ToString(CultureInfo.InvariantCulture) : "-";
        var text = string.Create(CultureInfo.InvariantCulture, $"1|{status}|{cursor.NominalAt.UtcTicks}|{cursor.OccurrenceId}");
        return Base64Url.EncodeToString(Encoding.UTF8.GetBytes(text));
    }

    internal static bool TryDecode(string value, ScheduleScope scope, WorkflowOccurrenceStatus? status, out WorkflowOccurrenceHistoryCursor? cursor)
    {
        cursor = null;
        byte[] bytes;
        try
        {
            bytes = Base64Url.DecodeFromChars(value);
        }
        catch (FormatException)
        {
            return false;
        }

        var parts = Encoding.UTF8.GetString(bytes).Split('|');
        var expected = status is { } filter ? ((int)filter).ToString(CultureInfo.InvariantCulture) : "-";
        if (parts.Length != 4 || parts[0] != "1" || parts[1] != expected ||
            !long.TryParse(parts[2], NumberStyles.None, CultureInfo.InvariantCulture, out long ticks) ||
            ticks > DateTimeOffset.MaxValue.UtcTicks || parts[3] is not { Length: 64 } id ||
            !id.All(c => char.IsAsciiDigit(c) || c is >= 'a' and <= 'f'))
        {
            return false;
        }

        var nominal = new DateTimeOffset(ticks, TimeSpan.Zero);
        if (nominal != ScheduleOccurrenceCalculator.CanonicalUtc(nominal))
        {
            return false;
        }

        cursor = new(scope, status, nominal, id) { Order = WorkflowOccurrenceHistoryOrder.NewestFirst };
        return true;
    }
}
