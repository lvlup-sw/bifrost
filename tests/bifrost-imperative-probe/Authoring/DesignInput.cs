using System;
using Bifrost.Experimental;

// Supplied only as design input. The application never compiles this declaration.
internal static class DesignInput
{
    [DurableBody]
    private static async WorkflowTask<int> Declare(WorkflowContext context, int state)
    {
        await context.DelayAsync("grace", TimeSpan.FromDays(3));
        return context.Finish("settled", state);
    }
}
