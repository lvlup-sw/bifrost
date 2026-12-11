namespace Bifrost.Generators.Tests.Services;

/// <summary>
/// Adds the failure, cancellation and review reducers of the PR Assurance sample to the assurance test sources.
/// The emitting golden is the sample's own definition, so an emitting source must declare the same reducer edges.
/// </summary>
internal static class AssuranceReducers
{
    private static readonly (string State, string Success, string Reducers, string Failed, string Cancelled, string Review)[] Dispatches =
    [
        ("ReviewState", "Bindings.AttachReport", "ReviewReducers", "assurance.review-failed", "assurance.review-cancelled", "assurance.await-review"),
        ("RepairState", "Bindings.AttachPatch", "RepairReducers", "repair.patch-failed", "repair.patch-cancelled", "repair.await-review"),
    ];

    /// <summary>Adds the reducers to a source that declares its dispatches as route properties.</summary>
    public static string AddToRoutes(string source)
    {
        foreach (var dispatch in Dispatches)
        {
            var success = $"OnSuccess = {dispatch.Success},";
            source = Replace(source, success,
                $"{success} OnFailure = {dispatch.Reducers}.Failed, OnCancelled = {dispatch.Reducers}.Cancelled, " +
                $"OnReviewRequired = {dispatch.Reducers}.AwaitReview,");
        }

        return source + Declarations();
    }

    /// <summary>Adds the reducers to a source that declares its dispatches with the unified flow factory.</summary>
    public static string AddToUnified(string source)
    {
        foreach (var dispatch in Dispatches)
        {
            source = Replace(source, $"{dispatch.Success}),",
                $"{dispatch.Success}, onFailure: {dispatch.Reducers}.Failed, onCancelled: {dispatch.Reducers}.Cancelled, " +
                $"onReviewRequired: {dispatch.Reducers}.AwaitReview),");
        }

        return source + Declarations();
    }

    private static string Replace(string source, string before, string after)
    {
        var index = source.IndexOf(before, StringComparison.Ordinal);
        if (index < 0 || source.IndexOf(before, index + before.Length, StringComparison.Ordinal) >= 0)
        {
            throw new InvalidOperationException($"The assurance source must contain '{before}' exactly once.");
        }

        return source.Replace(before, after, StringComparison.Ordinal);
    }

    private static string Declarations() => string.Concat(Dispatches.Select(dispatch =>
        $"\ninternal static class {dispatch.Reducers} {{ " +
        $"[Bifrost.Services.Routes.Binding(\"{dispatch.Failed}\")] " +
        $"public static {dispatch.State} Failed({dispatch.State} state, DispatchFailure failure) => state; " +
        $"[Bifrost.Services.Routes.Binding(\"{dispatch.Cancelled}\")] " +
        $"public static {dispatch.State} Cancelled({dispatch.State} state, DispatchCancellation cancellation) => state; " +
        $"[Bifrost.Services.Routes.Binding(\"{dispatch.Review}\")] " +
        $"public static {dispatch.State} AwaitReview({dispatch.State} state, DispatchReviewRequired review) => state; }}"));
}
