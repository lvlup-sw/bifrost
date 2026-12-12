namespace Bifrost.Experimental;

/// <summary>Represents delivery or expiration. Value is defined only for a received signal.</summary>
public readonly record struct SignalResult<T>(bool Received, T Value);
