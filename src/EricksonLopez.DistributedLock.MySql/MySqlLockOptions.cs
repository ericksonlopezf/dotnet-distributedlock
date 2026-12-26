// Copyright © Erickson Lopez. MIT License.
using System;

namespace EricksonLopez.DistributedLock.MySql;

/// <summary>
/// Specifies configuration options for the MySQL distributed lock provider.
/// </summary>
public sealed class MySqlLockOptions
{
    /// <summary>
    /// Gets or sets the command timeout in seconds for lock maintenance commands.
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
    /// Gets or sets a value indicating whether the connection's database catalog name should be prepended
    /// to the lock resource name to scope locks to the database in MySQL's global instance namespace.
    /// </summary>
    /// <value>
    /// <see langword="true"/> to prepend the database name; otherwise, <see langword="false"/>. The default value is <see langword="false"/>.
    /// </value>
    public bool ScopeToDatabase { get; set; }

    /// <summary>
    /// Gets or sets an explicit namespace or tenant prefix prepended to the lock resource name.
    /// </summary>
    /// <value>
    /// The prefix string, or <see langword="null"/> to omit an explicit scope prefix. The default value is <see langword="null"/>.
    /// </value>
    public string? DatabaseScope { get; set; }

    /// <summary>
    /// Gets or sets the acquisition timeout chunk in seconds for blocking acquisition calls (<c>AcquireHandleAsync</c>).
    /// Prevents indefinite server-side hangs across dropped network routes.
    /// </summary>
    /// <value>
    /// A strictly positive integer in seconds. The default value is <c>300</c> (5 minutes).
    /// </value>
    public int MaxAcquisitionTimeoutSeconds { get; set; } = 300;

    /// <summary>
    /// Gets or sets the base polling interval when waiting for a lock with timeout.
    /// </summary>
    /// <value>
    /// A strictly positive <see cref="TimeSpan"/>. The default value is 50 milliseconds.
    /// </value>
    /// <remarks>
    /// Retained for backward compatibility. This property is unused because MySQL natively coordinates lock waiting via <c>GET_LOCK(str, timeout)</c>.
    /// </remarks>
    public TimeSpan RetryInterval { get; set; } = TimeSpan.FromMilliseconds(50);

    /// <summary>
    /// Gets or sets a value indicating whether random jitter is added to retry intervals.
    /// </summary>
    /// <value>
    /// <see langword="true"/> if jitter is enabled; otherwise, <see langword="false"/>. The default value is <see langword="true"/>.
    /// </value>
    /// <remarks>
    /// Retained for backward compatibility. This property is unused because MySQL natively coordinates lock waiting via <c>GET_LOCK(str, timeout)</c>.
    /// </remarks>
    public bool BackoffJitter { get; set; } = true;

    /// <summary>
    /// Validates the configured option invariants and throws if any setting is out of range.
    /// </summary>
    /// <exception cref="ArgumentOutOfRangeException">Any timeout or interval setting is invalid.</exception>
    public void Validate()
    {
        if (CommandTimeoutSeconds < 0)
        {
            throw new ArgumentOutOfRangeException(nameof(CommandTimeoutSeconds), CommandTimeoutSeconds, "CommandTimeoutSeconds cannot be negative.");
        }

        if (MaxAcquisitionTimeoutSeconds <= 0)
        {
            throw new ArgumentOutOfRangeException(nameof(MaxAcquisitionTimeoutSeconds), MaxAcquisitionTimeoutSeconds, "MaxAcquisitionTimeoutSeconds must be greater than zero.");
        }

        if (RetryInterval <= TimeSpan.Zero)
        {
            throw new ArgumentOutOfRangeException(nameof(RetryInterval), RetryInterval, "RetryInterval must be greater than TimeSpan.Zero.");
        }
    }
}
