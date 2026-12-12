using System.Reflection;
using System.Runtime.CompilerServices;
using Bifrost.Experimental;

internal static class GuardProbe
{
    private static int entered;
    private static int initialized;
    private static int arguments;

    internal static void Verify()
    {
        var method = typeof(Declaration).GetMethod("Declare", BindingFlags.Static | BindingFlags.NonPublic)!;
        Declaration.CallDirect();
        Check(Declaration.Capture());
        Check(() => method.Invoke(null, [new WorkflowContext(), Next()]));
        if (entered != 0 || arguments != 3 || initialized != 1)
        {
            throw new InvalidOperationException($"Unexpected effects {entered}, {arguments}, {initialized}.");
        }

        var machine = method.GetCustomAttribute<AsyncStateMachineAttribute>()!.StateMachineType;
        var move = machine.GetInterfaceMap(typeof(IAsyncStateMachine)).TargetMethods.Single(m => m.Name.EndsWith("MoveNext", StringComparison.Ordinal));
        Console.WriteLine($"Guarded 3 calls, entered={entered}, arguments={arguments}, static initializers={initialized}, " +
            $"entry IL={Size(method)}, MoveNext IL={Size(move)}, builder Start IL={Size(typeof(DeclarationBuilder<int>).GetMethod("Start")!)}");
    }

    private static int Size(MethodInfo method) => method.GetMethodBody()!.GetILAsByteArray()!.Length;

    private static int Next() => ++arguments;

    private static void Check(Action call)
    {
        try
        {
            call();
        }
        catch (Exception e) when ((e is TargetInvocationException ? e.InnerException : e) is
            InvalidOperationException { Message: "Invoke the compiled workflow through a Bifrost client." })
        {
            return;
        }

        throw new InvalidOperationException("Direct call returned.");
    }

    private static class Declaration
    {
        static Declaration() => initialized++;

        public static void CallDirect() => Check(() => _ = Declare(new(), Next()));

        public static Action Capture()
        {
            Func<WorkflowContext, int, WorkflowTask<int>> call = Declare;
            return () => _ = call(new(), Next());
        }

        [DurableBody]
        private static async WorkflowTask<int> Declare(WorkflowContext context, int state)
        {
            entered++;
            await context.DelayAsync("grace", TimeSpan.FromDays(3));
            return context.Finish("settled", state);
        }
    }
}
