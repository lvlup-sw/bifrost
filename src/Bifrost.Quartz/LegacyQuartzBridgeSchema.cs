using System.Text;

namespace Strategos.Quartz;

internal static class LegacyQuartzBridgeSchema
{
    internal const string Supported = """
        SELECT count(*) = 5 AND count(*) FILTER (WHERE name IN
            ('001_Schedules.sql', '002_PayloadText.sql', '003_JobType.sql', '004_DeliveryReview.sql', '005_SchedulePool.sql')) = 5
        FROM bifrost_quartz.migration
        """;

    internal const string StateExpression = """
        CASE
            WHEN work_id = '00000000-0000-0000-0000-000000000000'::uuid
                OR generation = '00000000-0000-0000-0000-000000000000'::uuid THEN 0
            WHEN reviewed_at IS NOT NULL THEN
                CASE WHEN work_id IS NULL AND rejected AND btrim(reviewed_by) <> '' AND btrim(review_reason) <> '' THEN 4 ELSE 0 END
            WHEN reviewed_by IS NOT NULL OR review_reason IS NOT NULL THEN 0
            WHEN work_id IS NOT NULL AND NOT rejected THEN 3
            WHEN work_id IS NULL AND rejected THEN 2
            WHEN work_id IS NULL AND NOT rejected THEN 1
            ELSE 0
        END
        """;

    internal static void ValidateIdentity(string value, int maxBytes, string parameter)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(value, parameter);
        if (Encoding.UTF8.GetByteCount(value) > maxBytes || value.Contains('\0'))
        {
            throw new ArgumentException($"The value must have at most {maxBytes} UTF-8 bytes and no NUL.", parameter);
        }
    }
}
