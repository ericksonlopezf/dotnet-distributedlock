// Copyright © Erickson Lopez. MIT License.
using System;

namespace EricksonLopez.DistributedLock.PostgreSql;

/// <summary>
/// Specifies configuration options for PostgreSQL distributed locks.
/// </summary>
public sealed class PostgresLockOptions
{
    /// <summary>
    /// Gets or sets the cadence for background keepalive ping operations on session-level locks.
    /// </summary>
    /// <remarks>
    /// Set to <see cref="TimeSpan.Zero"/> or negative to disable keepalive heartbeats. Defaults to 30 seconds.
    /// </remarks>
    public TimeSpan KeepaliveCadence { get; set; } = TimeSpan.FromSeconds(30);

    /// <summary>
    /// Gets or sets the initial interval to wait between polling attempts when acquiring locks under contention.
    /// </summary>
    /// <remarks>
    /// Defaults to 25 milliseconds. Must be strictly positive.
    /// </remarks>
    public TimeSpan InitialPollingInterval { get; set; } = TimeSpan.FromMilliseconds(25);

    /// <summary>
    /// Gets or sets the maximum interval ceiling for polling attempts during exponential backoff.
    /// </summary>
    /// <remarks>
    /// Defaults to 250 milliseconds. Must be greater than or equal to <see cref="InitialPollingInterval"/>.
    /// </remarks>
    public TimeSpan MaxPollingInterval { get; set; } = TimeSpan.FromMilliseconds(250);

    /// <summary>
    /// Gets or sets the jitter ratio applied to polling delays to prevent thundering herd contention.
    /// </summary>
    /// <remarks>
    /// Must be between 0.0 (no jitter) and 1.0 (full jitter). Defaults to 0.25 (25% jitter).
    /// </remarks>
    public double JitterRatio { get; set; } = 0.25;

    /// <summary>
    /// Gets or sets the command timeout in seconds for database advisory lock queries.
    /// </summary>
    /// <value>
    /// A non-negative integer in seconds, or <see langword="null"/> to use the provider default (<c>0</c> during blocking advisory lock queries). The default value is <see langword="null"/>.
    /// </value>
    public int? CommandTimeoutSeconds { get; set; }

    /// <summary>
    /// Validates the configured option invariants and throws if any setting is out of range.
    /// </summary>
    /// <exception cref="ArgumentOutOfRangeException">Any polling, jitter, or command-timeout option is invalid.</exception>
    public void Validate()
    {
        if (InitialPollingInterval <= TimeSpan.Zero)
        {
            throw new ArgumentOutOfRangeException(nameof(InitialPollingInterval), InitialPollingInterval, "InitialPollingInterval must be greater than TimeSpan.Zero.");
        }

        if (MaxPollingInterval < InitialPollingInterval)
        {
            throw new ArgumentOutOfRangeException(nameof(MaxPollingInterval), MaxPollingInterval, "MaxPollingInterval must be greater than or equal to InitialPollingInterval.");
        }

        if (double.IsNaN(JitterRatio) || JitterRatio < 0.0 || JitterRatio > 1.0)
        {
            throw new ArgumentOutOfRangeException(nameof(JitterRatio), JitterRatio, "JitterRatio must be between 0.0 and 1.0 inclusive.");
        }

        if (CommandTimeoutSeconds.HasValue && CommandTimeoutSeconds.Value < 0)
        {
            throw new ArgumentOutOfRangeException(nameof(CommandTimeoutSeconds), CommandTimeoutSeconds, "CommandTimeoutSeconds cannot be negative.");
        }
    }
}
