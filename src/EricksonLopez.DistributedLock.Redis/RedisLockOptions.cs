// Copyright © Erickson Lopez. MIT License.
using System;

namespace EricksonLopez.DistributedLock.Redis;

/// <summary>
/// Represents configuration options for <see cref="RedisDistributedLockProvider"/>.
/// </summary>
public sealed class RedisLockOptions
{
    private TimeSpan? _keepaliveCadence = TimeSpan.FromSeconds(10);
    private bool _keepaliveExplicitlyConfigured;

    /// <summary>
    /// Gets or sets the default lease duration for acquired locks.
    /// </summary>
    /// <value>
    /// A <see cref="TimeSpan"/> of at least 1 millisecond. The default value is 30 seconds.
    /// </value>
    public TimeSpan DefaultExpiry { get; set; } = TimeSpan.FromSeconds(30);

    /// <summary>
    /// Gets or sets the key prefix prepended to resource identifiers in Redis.
    /// </summary>
    /// <value>
    /// A non-<see langword="null"/> key prefix string. The default value is <c>"lock:"</c>.
    /// </value>
    public string KeyPrefix { get; set; } = "lock:";

    /// <summary>
    /// Gets or sets the cadence for renewing lock leases before expiration.
    /// </summary>
    /// <value>
    /// A <see cref="TimeSpan"/> strictly less than <see cref="DefaultExpiry"/> when positive, or <see langword="null"/> (or non-positive) to disable renewal. The default value is 10 seconds.
    /// </value>
    public TimeSpan? KeepaliveCadence
    {
        get => _keepaliveCadence;
        set
        {
            _keepaliveCadence = value;
            _keepaliveExplicitlyConfigured = true;
        }
    }

    /// <summary>
    /// Gets or sets the base polling interval when waiting for a lock with timeout.
    /// </summary>
    /// <value>
    /// A non-negative <see cref="TimeSpan"/>. The default value is 50 milliseconds.
    /// </value>
    public TimeSpan RetryInterval { get; set; } = TimeSpan.FromMilliseconds(50);

    /// <summary>
    /// Gets or sets the maximum polling interval ceiling during exponential backoff.
    /// </summary>
    /// <value>
    /// A strictly positive <see cref="TimeSpan"/>. The default value is 500 milliseconds.
    /// </value>
    public TimeSpan MaxRetryInterval { get; set; } = TimeSpan.FromMilliseconds(500);

    /// <summary>
    /// Gets or sets a value indicating whether random jitter is added to retry intervals.
    /// </summary>
    /// <value>
    /// <see langword="true"/> if jitter is enabled; otherwise, <see langword="false"/>. The default value is <see langword="true"/>.
    /// </value>
    public bool BackoffJitter { get; set; } = true;

    /// <summary>
    /// Validates the configured option invariants and throws if any setting is invalid.
    /// </summary>
    /// <exception cref="ArgumentNullException"><see cref="KeyPrefix"/> is <see langword="null"/>.</exception>
    /// <exception cref="ArgumentOutOfRangeException"><see cref="DefaultExpiry"/>, <see cref="RetryInterval"/>, <see cref="MaxRetryInterval"/>, or <see cref="KeepaliveCadence"/> is invalid.</exception>
    public void Validate()
    {
        if (KeyPrefix is null)
        {
            throw new ArgumentNullException(nameof(KeyPrefix), "KeyPrefix cannot be null.");
        }

        if (DefaultExpiry < TimeSpan.FromMilliseconds(1))
        {
            throw new ArgumentOutOfRangeException(nameof(DefaultExpiry), DefaultExpiry, "DefaultExpiry must be at least 1 millisecond.");
        }

        if (RetryInterval < TimeSpan.Zero)
        {
            throw new ArgumentOutOfRangeException(nameof(RetryInterval), RetryInterval, "RetryInterval cannot be negative.");
        }

        if (MaxRetryInterval <= TimeSpan.Zero)
        {
            throw new ArgumentOutOfRangeException(nameof(MaxRetryInterval), MaxRetryInterval, "MaxRetryInterval must be greater than TimeSpan.Zero.");
        }

        if (_keepaliveExplicitlyConfigured && _keepaliveCadence.HasValue && _keepaliveCadence.Value > TimeSpan.Zero && _keepaliveCadence.Value >= DefaultExpiry)
        {
            throw new ArgumentOutOfRangeException(nameof(KeepaliveCadence), _keepaliveCadence, "KeepaliveCadence must be strictly less than DefaultExpiry when enabled.");
        }
    }
}
