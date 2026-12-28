namespace Bifrost.Services.Tests;

internal static class DispatchRace
{
    public static Task[] Start(int count, Action<int> work, CancellationToken cancellationToken)
    {
        Task LaunchAsync(int index) => Task.Run(() => work(index), cancellationToken);

        return Enumerable.Range(0, count).Select(LaunchAsync).ToArray();
    }

    public static Task[] Start(int count, Func<int, Task> work, CancellationToken cancellationToken)
    {
        Task LaunchAsync(int index) => Task.Run(() => work(index), cancellationToken);

        return Enumerable.Range(0, count).Select(LaunchAsync).ToArray();
    }

    public static Task[] StartDedicated(int count, Action<int> work, CancellationToken cancellationToken)
    {
        Task LaunchAsync(int index) =>
            Task.Factory.StartNew(() => work(index), cancellationToken, TaskCreationOptions.LongRunning, TaskScheduler.Default);

        return Enumerable.Range(0, count).Select(LaunchAsync).ToArray();
    }

    public static Task[] StartDedicated(int count, Func<int, Task> work, CancellationToken cancellationToken)
    {
        Task LaunchAsync(int index) =>
            Task.Factory.StartNew(() => work(index), cancellationToken, TaskCreationOptions.LongRunning, TaskScheduler.Default).Unwrap();

        return Enumerable.Range(0, count).Select(LaunchAsync).ToArray();
    }
}
