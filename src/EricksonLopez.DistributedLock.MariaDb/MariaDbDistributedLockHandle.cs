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
using MySqlConnector;

namespace EricksonLopez.DistributedLock.MariaDb;

/// <summary>
/// Represents an active MariaDB user-level lock handle that releases the lock upon disposal.
/// </summary>
public sealed class MariaDbDistributedLockHandle : IDistributedLockHandle
{
    private const string ProviderTag = "mariadb";

    private readonly DbConnection _connection;
    private readonly string _lockResource;
    private readonly string _resourceId;
    private readonly long _lockId;
    private readonly ILogger _logger;
    private readonly int _commandTimeoutSeconds;
    private readonly CancellationTokenSource _handleLostCts = new();
    private readonly CancellationTokenSource _disposalCts = new();
    private readonly long _startTimestamp = Stopwatch.GetTimestamp();
    private readonly Task? _keepaliveTask;
    private int _isDisposed;

    /// <summary>
    /// Initializes a new instance of the <see cref="MariaDbDistributedLockHandle"/> class with the specified connection and lock parameters.
    /// </summary>
    /// <param name="connection">The underlying database connection holding the user-level lock.</param>
    /// <param name="lockResource">The database-level lock resource identifier.</param>
    /// <param name="resourceId">The logical resource identifier requested by the caller.</param>
    /// <param name="logger">The logger used for recording diagnostic and lifecycle events.</param>
    /// <param name="keepaliveCadence">The optional interval for heartbeat queries to detect dropped connections.</param>
    /// <param name="commandTimeoutSeconds">The command timeout in seconds for lock maintenance commands.</param>
    /// <exception cref="ArgumentNullException"><paramref name="connection"/>, <paramref name="lockResource"/>, <paramref name="resourceId"/>, or <paramref name="logger"/> is <see langword="null"/>.</exception>
    /// <exception cref="ArgumentOutOfRangeException"><paramref name="commandTimeoutSeconds"/> is negative.</exception>
    public MariaDbDistributedLockHandle(
        DbConnection connection,
        string lockResource,
        string resourceId,
        ILogger logger,
        TimeSpan? keepaliveCadence = null,
        int commandTimeoutSeconds = 30)
    {
        _connection = connection ?? throw new ArgumentNullException(nameof(connection));
        _lockResource = lockResource ?? throw new ArgumentNullException(nameof(lockResource));
        _resourceId = resourceId ?? throw new ArgumentNullException(nameof(resourceId));
        _logger = logger ?? throw new ArgumentNullException(nameof(logger));
        ArgumentOutOfRangeException.ThrowIfNegative(commandTimeoutSeconds);
        _commandTimeoutSeconds = commandTimeoutSeconds;
        _lockId = DistributedLockExtensions.ComputeDeterministicLockId(resourceId);

        if (keepaliveCadence.HasValue && keepaliveCadence.Value > TimeSpan.Zero)
        {
            _keepaliveTask = Task.Run(() => RunKeepaliveLoopAsync(keepaliveCadence.Value, _disposalCts.Token));
        }
    }

    /// <inheritdoc />
    public string ResourceId => _resourceId;

    /// <inheritdoc />
    public long LockId => _lockId;

    /// <inheritdoc />
    public CancellationToken HandleLostToken => _handleLostCts.Token;

    private async Task RunKeepaliveLoopAsync(TimeSpan cadence, CancellationToken cancellationToken)
    {
        using var timer = new PeriodicTimer(cadence);
        try
        {
            while (await timer.WaitForNextTickAsync(cancellationToken).ConfigureAwait(false))
            {
                if (_connection.State != ConnectionState.Open)
                {
                    _logger.LogWarning("MariaDB lock connection is no longer open for resource '{ResourceId}'. Triggering HandleLostToken.", _resourceId);
                    SafeCancelHandleLost();
                    DistributedLockMetrics.RecordLockLost(_resourceId, _lockId, ProviderTag);
                    break;
                }

                try
                {
                    await using var cmd = _connection.CreateCommand();
                    cmd.CommandText = "SELECT 1;";
                    cmd.CommandTimeout = _commandTimeoutSeconds;
                    await cmd.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false);
                }
                catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
                {
                    break;
                }
                catch (Exception ex)
                {
                    _logger.LogWarning(ex, "MariaDB lock keepalive failed for resource '{ResourceId}'. Triggering HandleLostToken.", _resourceId);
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
    /// Asynchronously stops the keepalive monitor, releases the MariaDB session lock (<c>RELEASE_LOCK</c>), and disposes the dedicated database connection.
    /// </summary>
    /// <remarks>
    /// Calling this method multiple times is safe and idempotent; subsequent calls complete immediately.
    /// If lock release fails, the connection pool is cleared before disposing the connection.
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

            var evictPool = false;
            try
            {
                if (_connection.State == ConnectionState.Open)
                {
                    await using var command = _connection.CreateCommand();
                    command.CommandText = "SELECT RELEASE_LOCK(@Resource);";
                    command.CommandTimeout = _commandTimeoutSeconds;

                    var p = command.CreateParameter();
                    p.ParameterName = "@Resource";
                    p.Value = _lockResource;
                    command.Parameters.Add(p);

                    var scalar = await command.ExecuteScalarAsync().ConfigureAwait(false);
                    if (scalar is not null && !Convert.IsDBNull(scalar) && Convert.ToInt32(scalar, CultureInfo.InvariantCulture) != 1)
                    {
                        _logger.LogWarning(
                            "MariaDB RELEASE_LOCK returned {ReleaseResult} for resource '{ResourceId}'; session no longer owned the lock.",
                            scalar, _resourceId);
                    }
                    else if (scalar is DBNull)
                    {
                        _logger.LogWarning(
                            "MariaDB RELEASE_LOCK returned NULL for resource '{ResourceId}'; lock did not exist.",
                            _resourceId);
                    }
                    else if (_logger.IsEnabled(LogLevel.Debug))
                    {
                        _logger.LogDebug("Released MariaDB lock for resource '{ResourceId}'.", _resourceId);
                    }
                }
            }
            catch (Exception ex)
            {
                evictPool = true;
                _logger.LogWarning(ex, "Error releasing MariaDB lock for resource '{ResourceId}'. Evicting pooled connection.", _resourceId);
            }
            finally
            {
                DistributedLockMetrics.RecordHoldDuration(_resourceId, DistributedLockMetrics.LockTypeSession, Stopwatch.GetElapsedTime(_startTimestamp).TotalMilliseconds, ProviderTag);

                if (evictPool && _connection is MySqlConnection mySqlConnection)
                {
                    await MySqlConnection.ClearPoolAsync(mySqlConnection).ConfigureAwait(false);
                }

                await _connection.DisposeAsync().ConfigureAwait(false);
            }
        }
    }
}
