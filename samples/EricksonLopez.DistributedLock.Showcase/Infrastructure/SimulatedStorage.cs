// Copyright © Erickson Lopez. MIT License.
using System;
using System.Collections.Concurrent;

namespace EricksonLopez.DistributedLock.Showcase.Infrastructure;

public sealed class SimulatedStorage
{
    private readonly ConcurrentDictionary<string, decimal> _balances = new(StringComparer.Ordinal);
    private readonly ConcurrentDictionary<string, long> _highestFencingTokens = new(StringComparer.Ordinal);
    private readonly ConcurrentDictionary<string, object> _resourceGuards = new(StringComparer.Ordinal);

    public void SetBalance(string accountId, decimal initialAmount)
    {
        var guard = _resourceGuards.GetOrAdd(accountId, static _ => new object());
        lock (guard)
        {
            _balances[accountId] = initialAmount;
        }
    }

    public decimal GetBalance(string accountId)
    {
        var guard = _resourceGuards.GetOrAdd(accountId, static _ => new object());
        lock (guard)
        {
            return _balances.TryGetValue(accountId, out var balance) ? balance : 0m;
        }
    }

    /// <summary>
    /// Attempts to apply a write protected by a fencing token atomically with the token comparison.
    /// Rejects stale writes where the provided token is lower than or equal to the highest observed token.
    /// </summary>
    public bool TryWriteWithFencing(string resourceId, long fencingToken, Action writeAction)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(resourceId);
        ArgumentNullException.ThrowIfNull(writeAction);

        var guard = _resourceGuards.GetOrAdd(resourceId, static _ => new object());
        lock (guard)
        {
            var currentHighest = _highestFencingTokens.GetOrAdd(resourceId, 0L);
            if (fencingToken <= currentHighest)
            {
                // Stale write detected: another client acquired a newer lock in the meantime
                return false;
            }

            _highestFencingTokens[resourceId] = fencingToken;
            writeAction();
            return true;
        }
    }
}
