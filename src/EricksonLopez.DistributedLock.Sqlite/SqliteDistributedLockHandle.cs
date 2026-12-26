// Copyright © Erickson Lopez. MIT License.
using System;
using System.Data;
using System.Data.Common;
using System.Diagnostics;
using System.Globalization;
using System.Threading;
using System.Threading.Tasks;
using EricksonLopez.DistributedLock.Abstractions;
using Microsoft.Extensions.Logging;

namespace EricksonLopez.DistributedLock.Sqlite;

/// <summary>
/// Represents an acquired distributed lock backed by a SQLite database table.
/// </summary>
/// <remarks>
/// Releases the acquired SQLite lock record using atomic owner compare-and-delete and closes the underlying database connection upon disposal.
/// </remarks>
public sealed class SqliteDistributedLockHandle : IDistributedLockHandle
{
    private const string ProviderTag = "sqlite";

    private readonly DbConnection _connection;
    private readonly string _resourceId;
    private readonly long _lockId;
    private readonly string _ownerId;
    private readonly ILogger _logger;
    private readonly int _commandTimeoutSeconds;
    private readonly long? _fencingToken;
    private readonly TimeSpan _lockTtl;
    private readonly CancellationTokenSource _handleLostCts = new();
    private readonly CancellationTokenSource _disposalCts = new();
    private readonly long _holdStartTimestamp = Stopwatch.GetTimestamp();
    private readonly Task? _keepaliveTask;
    private int _isDisposed;

    /// <summary>
    /// Initializes a new instance of the <see cref="SqliteDistributedLockHandle"/> class.
    /// </summary>
    /// <param name="connection">The database connection dedicated to holding the lock.</param>
    /// <param name="resourceId">The unique identifier of the resource associated with the lock.</param>
    /// <param name="ownerId">The unique identifier representing the lock owner.</param>
    /// <param name="logger">The logger used to record diagnostic and telemetry information.</param>
    /// <param name="commandTimeoutSeconds">The command timeout in seconds for lock queries.</param>
    /// <param name="fencingToken">An optional monotonic fencing token associated with the lock.</param>
    /// <exception cref="ArgumentNullException"><paramref name="connection"/>, <paramref name="resourceId"/>, <paramref name="ownerId"/>, or <paramref name="logger"/> is <see langword="null"/>.</exception>
    public SqliteDistributedLockHandle(
        DbConnection connection,
        string resourceId,
        string ownerId,
        ILogger logger,
        int commandTimeoutSeconds = 30,
        long? fencingToken = null)
        : this(connection, resourceId, ownerId, logger, TimeSpan.FromSeconds(60), null, commandTimeoutSeconds, fencingToken)
    {
    }

    /// <summary>
    /// Initializes a new instance of the <see cref="SqliteDistributedLockHandle"/> class with lease TTL and keepalive cadence.
    /// </summary>
    /// <param name="connection">The database connection dedicated to holding the lock.</param>
    /// <param name="resourceId">The unique identifier of the resource associated with the lock.</param>
    /// <param name="ownerId">The unique identifier representing the lock owner.</param>
    /// <param name="logger">The logger used to record diagnostic and telemetry information.</param>
    /// <param name="lockTtl">The lease duration before the lock expires.</param>
    /// <param name="keepaliveCadence">The cadence for renewing the lock lease, or <see langword="null"/> to disable keepalive renewal.</param>
    /// <param name="commandTimeoutSeconds">The command timeout in seconds for lock queries.</param>
    /// <param name="fencingToken">An optional monotonic fencing token associated with the lock.</param>
    /// <exception cref="ArgumentNullException"><paramref name="connection"/>, <paramref name="resourceId"/>, <paramref name="ownerId"/>, or <paramref name="logger"/> is <see langword="null"/>.</exception>
    /// <exception cref="ArgumentOutOfRangeException"><paramref name="commandTimeoutSeconds"/> is negative or <paramref name="lockTtl"/> is non-positive.</exception>
    public SqliteDistributedLockHandle(
        DbConnection connection,
        string resourceId,
        string ownerId,
        ILogger logger,
        TimeSpan lockTtl,
        TimeSpan? keepaliveCadence = null,
        int commandTimeoutSeconds = 30,
        long? fencingToken = null)
    {
        _connection = connection ?? throw new ArgumentNullException(nameof(connection));
        _resourceId = resourceId ?? throw new ArgumentNullException(nameof(resourceId));
        _ownerId = ownerId ?? throw new ArgumentNullException(nameof(ownerId));
        _logger = logger ?? throw new ArgumentNullException(nameof(logger));
        ArgumentOutOfRangeException.ThrowIfNegative(commandTimeoutSeconds);
        if (lockTtl <= TimeSpan.Zero)
        {
            throw new ArgumentOutOfRangeException(nameof(lockTtl), lockTtl, "LockTtl must be greater than TimeSpan.Zero.");
        }

        _commandTimeoutSeconds = commandTimeoutSeconds;
        _fencingToken = fencingToken;
        _lockTtl = lockTtl;
        _lockId = DistributedLockExtensions.ComputeDeterministicLockId(resourceId);

        if (keepaliveCadence.HasValue && keepaliveCadence.Value > TimeSpan.Zero)
        {
            _keepaliveTask = Task.Run(() => RunRenewalLoopAsync(keepaliveCadence.Value, _disposalCts.Token));
        }
    }

    /// <inheritdoc />
    public string ResourceId => _resourceId;

    /// <inheritdoc />
    public long LockId => _lockId;

    /// <inheritdoc />
    public CancellationToken HandleLostToken => _handleLostCts.Token;

    /// <inheritdoc />
    public long? FencingToken => _fencingToken;

    private async Task RunRenewalLoopAsync(TimeSpan cadence, CancellationToken cancellationToken)
    {
        using var timer = new PeriodicTimer(cadence);
        try
        {
            while (await timer.WaitForNextTickAsync(cancellationToken).ConfigureAwait(false))
            {
                if (_connection.State != ConnectionState.Open)
                {
                    _logger.LogWarning("SQLite lock connection is no longer open for resource '{ResourceId}'. Triggering HandleLostToken.", _resourceId);
                    SafeCancelHandleLost();
                    DistributedLockMetrics.RecordLockLost(_resourceId, _lockId, ProviderTag);
                    break;
                }

                try
                {
                    var ttlSecondsFormatted = Math.Max(0.001, _lockTtl.TotalMilliseconds / 1000.0).ToString("F3", CultureInfo.InvariantCulture);
                    var updated = await SqliteDistributedLockProvider.ExecuteNonQueryWithBusyRetryAsync(
                        _connection,
                        transaction: null,
                        "UPDATE __distributed_locks SET expires_at = strftime('%Y-%m-%dT%H:%M:%fZ', 'now', 'subsec', '+' || @TtlSeconds || ' seconds') WHERE resource_id = @ResourceId AND owner_id = @OwnerId AND expires_at > strftime('%Y-%m-%dT%H:%M:%fZ', 'now', 'subsec');",
                        _commandTimeoutSeconds,
                        cmd =>
                        {
                            SqliteDistributedLockProvider.AddParameter(cmd, "@TtlSeconds", ttlSecondsFormatted);
                            SqliteDistributedLockProvider.AddParameter(cmd, "@ResourceId", _resourceId);
                            SqliteDistributedLockProvider.AddParameter(cmd, "@OwnerId", _ownerId);
                        },
                        cancellationToken).ConfigureAwait(false);
                    if (updated == 0)
                    {
                        _logger.LogWarning("SQLite lock renewal updated 0 rows for resource '{ResourceId}'. Lock was lost or preempted. Triggering HandleLostToken.", _resourceId);
                        SafeCancelHandleLost();
                        DistributedLockMetrics.RecordLockLost(_resourceId, _lockId, ProviderTag);
                        break;
                    }
                }
                catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
                {
                    throw;
                }
                catch (Exception ex)
                {
                    _logger.LogWarning(ex, "SQLite lock renewal query failed for resource '{ResourceId}'. Triggering HandleLostToken.", _resourceId);
                    SafeCancelHandleLost();
                    DistributedLockMetrics.RecordLockLost(_resourceId, _lockId, ProviderTag);
                    break;
                }
            }
        }
        catch (OperationCanceledException)
        {
            // Clean disposal
        }
    }

    private void SafeCancelHandleLost()
    {
        if (Interlocked.CompareExchange(ref _isDisposed, 0, 0) != 0)
        {
            return;
        }

        try
        {
            _handleLostCts.Cancel();
        }
        catch (ObjectDisposedException)
        {
            // CTS already disposed during teardown
        }
    }

    /// <summary>
    /// Asynchronously stops the keepalive monitor, removes the SQLite lock lease row owned by this handle, and disposes the dedicated connection.
    /// </summary>
    /// <remarks>
    /// Calling this method multiple times is safe and idempotent; subsequent calls complete immediately.
    /// </remarks>
    /// <returns>A <see cref="ValueTask"/> representing the asynchronous (or synchronously completed) lock release operation.</returns>
    public async ValueTask DisposeAsync()
    {
        if (Interlocked.Exchange(ref _isDisposed, 1) != 0)
        {
            return;
        }

        try
        {
            _disposalCts.Cancel();

            if (_keepaliveTask is not null)
            {
                try
                {
                    await _keepaliveTask.ConfigureAwait(false);
                }
                catch (Exception)
                {
                    // Ignore keepalive cancellation exceptions during disposal
                }
            }
        }
        finally
        {
            _disposalCts.Dispose();

            try
            {
                if (_connection.State == ConnectionState.Open)
                {
                    await SqliteDistributedLockProvider.ExecuteNonQueryWithBusyRetryAsync(
                        _connection,
                        transaction: null,
                        "DELETE FROM __distributed_locks WHERE resource_id = @ResourceId AND owner_id = @OwnerId;",
                        _commandTimeoutSeconds,
                        cmd =>
                        {
                            SqliteDistributedLockProvider.AddParameter(cmd, "@ResourceId", _resourceId);
                            SqliteDistributedLockProvider.AddParameter(cmd, "@OwnerId", _ownerId);
                        },
                        CancellationToken.None).ConfigureAwait(false);
                    if (_logger.IsEnabled(LogLevel.Debug))
                    {
                        _logger.LogDebug("Released SQLite lock for resource '{ResourceId}'.", _resourceId);
                    }
                }
            }
            catch (Exception ex)
            {
                _logger.LogWarning(ex, "Error releasing SQLite lock for resource '{ResourceId}'.", _resourceId);
            }
            finally
            {
                DistributedLockMetrics.RecordHoldDuration(_resourceId, DistributedLockMetrics.LockTypeSession, Stopwatch.GetElapsedTime(_holdStartTimestamp).TotalMilliseconds, ProviderTag);
                await _connection.DisposeAsync().ConfigureAwait(false);
            }
        }
    }
}
