// Copyright © Erickson Lopez. MIT License.
using System;

namespace EricksonLopez.DistributedLock.SqlServer;

/// <summary>
/// Represents configuration options for <see cref="SqlServerDistributedLockProvider"/>.
/// </summary>
public sealed class SqlServerLockOptions
{
    /// <summary>
    /// Gets or sets the command timeout in seconds for advisory lock queries.
    /// </summary>
    /// <value>
    /// A non-negative integer in seconds (<c>0</c> disables the command timeout). The default value is <c>30</c>.
    /// </value>
    public int CommandTimeoutSeconds { get; set; } = 30;

    /// <summary>
    /// Gets or sets the cadence for sending keepalive heartbeat queries over held session connections.
    /// </summary>
    /// <value>
    /// A <see cref="TimeSpan"/> interval, or <see langword="null"/> (or non-positive) to disable heartbeats. The default value is 10 seconds.
    /// </value>
    public TimeSpan? KeepaliveCadence { get; set; } = TimeSpan.FromSeconds(10);

    /// <summary>
    /// Gets or sets a value indicating whether resource keys should be normalized to uppercase invariant
    /// prior to lock acquisition to guarantee deterministic matching under case-insensitive (CI) database collations
    /// across both raw keys (&lt;= 255 characters) and SHA-256 hashed keys (&gt; 255 characters).
    /// </summary>
    /// <value>
    /// <see langword="true"/> to normalize keys to uppercase invariant; otherwise, <see langword="false"/>. The default value is <see langword="false"/>.
    /// </value>
    public bool NormalizeCase { get; set; }

    /// <summary>
    /// Gets or sets the base polling interval when waiting for a lock with timeout.
    /// </summary>
    /// <value>
    /// A strictly positive <see cref="TimeSpan"/>. The default value is 50 milliseconds.
    /// </value>
    /// <remarks>
    /// Retained for backward compatibility. This property is unused because SQL Server natively coordinates lock waiting inside SQLOS via <c>@LockTimeout</c>.
    /// </remarks>
    public TimeSpan RetryInterval { get; set; } = TimeSpan.FromMilliseconds(50);

    /// <summary>
    /// Gets or sets a value indicating whether random jitter is added to retry intervals.
    /// </summary>
    /// <value>
    /// <see langword="true"/> if jitter is enabled; otherwise, <see langword="false"/>. The default value is <see langword="true"/>.
    /// </value>
    /// <remarks>
    /// Retained for backward compatibility. This property is unused because SQL Server natively coordinates lock waiting inside SQLOS via <c>@LockTimeout</c>.
    /// </remarks>
    public bool BackoffJitter { get; set; } = true;

    /// <summary>
    /// Validates the configured option invariants and throws if any setting is out of range.
    /// </summary>
    /// <exception cref="ArgumentOutOfRangeException"><see cref="CommandTimeoutSeconds"/> is negative or <see cref="RetryInterval"/> is non-positive.</exception>
    public void Validate()
    {
        if (CommandTimeoutSeconds < 0)
        {
            throw new ArgumentOutOfRangeException(nameof(CommandTimeoutSeconds), CommandTimeoutSeconds, "CommandTimeoutSeconds cannot be negative.");
        }

        if (RetryInterval <= TimeSpan.Zero)
        {
            throw new ArgumentOutOfRangeException(nameof(RetryInterval), RetryInterval, "RetryInterval must be greater than TimeSpan.Zero.");
        }
    }
}
