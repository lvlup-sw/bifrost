// -----------------------------------------------------------------------
// <copyright file="ControlledDelivery.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// -----------------------------------------------------------------------

namespace Bifrost.Testing;

/// <summary>A delivery that can be replayed with its original identity and body.</summary>
/// <typeparam name="T">Message body type.</typeparam>
/// <param name="Id">The identity assigned by the test transport.</param>
/// <param name="Body">The body to deliver.</param>
public readonly record struct TestDelivery<T>(long Id, T Body);

/// <summary>A test transport whose caller chooses which message to deliver next.</summary>
/// <typeparam name="T">Message body type.</typeparam>
/// <remarks>Use one driver to enqueue and pick deliveries. The driven handlers may run concurrently.</remarks>
public sealed class ControlledDelivery<T>
{
    private readonly List<TestDelivery<T>> pending = [];
    private long nextId;

    /// <summary>Gets the number of deliveries waiting for the test driver.</summary>
    public int Count => this.pending.Count;

    /// <summary>Enqueues a new message.</summary>
    /// <param name="body">The body to deliver.</param>
    /// <returns>The delivery identity and body for later replay.</returns>
    public TestDelivery<T> Send(T body)
    {
        var delivery = new TestDelivery<T>(checked(++this.nextId), body);
        this.pending.Add(delivery);
        return delivery;
    }

    /// <summary>Queues an existing message for another delivery.</summary>
    /// <param name="delivery">The original delivery.</param>
    public void Redeliver(TestDelivery<T> delivery) => this.pending.Add(delivery);

    /// <summary>Removes and returns the chosen delivery.</summary>
    /// <param name="index">Zero-based position in the pending queue.</param>
    /// <returns>The selected delivery.</returns>
    public TestDelivery<T> Take(int index = 0)
    {
        var delivery = this.pending[index];
        this.pending.RemoveAt(index);
        return delivery;
    }
}

/// <summary>Retains immutable driver inputs in transport order for a fresh local runner.</summary>
internal sealed class WorkflowInputs
{
    private readonly List<TestDelivery<Func<ValueTask<bool>>>> inputs = [];

    internal async ValueTask<bool> DeliverAsync(Func<ValueTask<bool>> input)
    {
        var resume = await input();
        this.inputs.Add(new(this.inputs.Count + 1, input));
        return resume;
    }

    internal ControlledDelivery<Func<ValueTask<bool>>> Replay()
    {
        var deliveries = new ControlledDelivery<Func<ValueTask<bool>>>();
        foreach (var input in this.inputs)
        {
            deliveries.Redeliver(input);
        }

        return deliveries;
    }
}
