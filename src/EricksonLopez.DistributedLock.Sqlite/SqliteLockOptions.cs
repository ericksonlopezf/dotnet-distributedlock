// Copyright © Erickson Lopez. MIT License.
using System;

namespace EricksonLopez.DistributedLock.Sqlite;

/// <summary>
/// Represents configuration options for <see cref="SqliteDistributedLockProvider"/>.
/// </summary>
public sealed class SqliteLockOptions
{
    private TimeSpan? _keepaliveCadence = TimeSpan.FromSeconds(20);
    private bool _keepaliveExplicitlyConfigured;

    /// <summary>
    /// Gets or sets the command timeout in seconds for lock queries.
    /// </summary>
    /// <value>
    /// A non-negative integer in seconds (<c>0</c> disables the command timeout). The default value is <c>30</c>.
    /// </value>
    public int CommandTimeoutSeconds { get; set; } = 30;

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
    /// Gets or sets the lock lease time-to-live duration.
    /// Locks exceeding this duration without renewal or release are considered orphaned and eligible for reclamation.
    /// </summary>
    /// <value>
    /// A <see cref="TimeSpan"/> of at least 1 millisecond. The default value is 60 seconds.
    /// </value>
    public TimeSpan LockTtl { get; set; } = TimeSpan.FromSeconds(60);

    /// <summary>
    /// Gets or sets the cadence for background renewal of the lock lease.
    /// When <see langword="null"/>, defaults to one-third of <see cref="LockTtl"/>.
    /// </summary>
    /// <value>
    /// A <see cref="TimeSpan"/> strictly less than <see cref="LockTtl"/> when positive, or <see langword="null"/> (or non-positive) to use the default or disable renewal. The default value is 20 seconds.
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
    /// Validates the configured option invariants and throws if any setting is out of range.
    /// </summary>
    /// <exception cref="ArgumentOutOfRangeException">Any timeout, TTL, retry interval, or keepalive cadence is invalid.</exception>
    public void Validate()
    {
        if (CommandTimeoutSeconds < 0)
        {
            throw new ArgumentOutOfRangeException(nameof(CommandTimeoutSeconds), CommandTimeoutSeconds, "CommandTimeoutSeconds cannot be negative.");
        }

        if (LockTtl < TimeSpan.FromMilliseconds(1))
        {
            throw new ArgumentOutOfRangeException(nameof(LockTtl), LockTtl, "LockTtl must be at least 1 millisecond.");
        }

        if (RetryInterval < TimeSpan.Zero)
        {
            throw new ArgumentOutOfRangeException(nameof(RetryInterval), RetryInterval, "RetryInterval cannot be negative.");
        }

        if (MaxRetryInterval <= TimeSpan.Zero)
        {
            throw new ArgumentOutOfRangeException(nameof(MaxRetryInterval), MaxRetryInterval, "MaxRetryInterval must be greater than TimeSpan.Zero.");
        }

        if (_keepaliveExplicitlyConfigured && _keepaliveCadence.HasValue && _keepaliveCadence.Value > TimeSpan.Zero && _keepaliveCadence.Value >= LockTtl)
        {
            throw new ArgumentOutOfRangeException(nameof(KeepaliveCadence), _keepaliveCadence, "KeepaliveCadence must be strictly less than LockTtl when enabled.");
        }
    }
}
