namespace Bifrost.Transport;

/// <summary>The longest admission window a single work search may cover.</summary>
/// <remarks>
/// Each page is an index range scan over the tenant's retained receipts in admission order, bounded by the page size and
/// the scan budget, so the window length does not change the cost of one page.
/// </remarks>
internal static class WorkSearchWindow
{
    internal static readonly TimeSpan Maximum = TimeSpan.FromDays(31);

    internal const string Description = "at most 31 days";
}
