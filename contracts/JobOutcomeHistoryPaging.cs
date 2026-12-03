namespace Bifrost.Contracts;

/// <summary>Bounds the public projection of committed outcome revisions.</summary>
public static class JobOutcomeHistoryPaging
{
    /// <summary>The default number of entries requested in a page.</summary>
    public const int DefaultLimit = 50;

    /// <summary>The maximum number of entries requested in a page.</summary>
    public const int MaximumLimit = 200;

    /// <summary>Checks the exclusive cursor and page size at the transport and store boundaries.</summary>
    public static bool IsValid(long after, int limit) =>
        after is >= 0 and <= 9_007_199_254_740_991 && limit is >= 1 and <= MaximumLimit;
}
