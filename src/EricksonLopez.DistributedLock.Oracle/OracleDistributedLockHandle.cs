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
using Oracle.ManagedDataAccess.Client;

namespace EricksonLopez.DistributedLock.Oracle;

/// <summary>
/// Represents an active Oracle Database lock handle managed via <c>DBMS_LOCK</c> that releases the lock upon disposal.
/// </summary>
public sealed class OracleDistributedLockHandle : IDistributedLockHandle
{
    private const string ProviderTag = "oracle";

    private readonly DbConnection _connection;
    private readonly string _lockHandle;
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
    /// Initializes a new instance of the <see cref="OracleDistributedLockHandle"/> class with the specified connection and lock parameters.
    /// </summary>
    /// <param name="connection">The underlying database connection holding the DBMS_LOCK allocation.</param>
    /// <param name="lockHandle">The unique handle string allocated by <c>DBMS_LOCK.ALLOCATE_UNIQUE_AUTONOMOUS</c>.</param>
    /// <param name="resourceId">The logical resource identifier requested by the caller.</param>
    /// <param name="logger">The logger used for recording diagnostic and lifecycle events.</param>
    /// <param name="keepaliveCadence">The optional interval for heartbeat queries to detect dropped connections.</param>
    /// <param name="commandTimeoutSeconds">The command timeout in seconds for lock maintenance commands.</param>
    /// <exception cref="ArgumentNullException"><paramref name="connection"/>, <paramref name="lockHandle"/>, <paramref name="resourceId"/>, or <paramref name="logger"/> is <see langword="null"/>.</exception>
    /// <exception cref="ArgumentOutOfRangeException"><paramref name="commandTimeoutSeconds"/> is negative.</exception>
    public OracleDistributedLockHandle(
        DbConnection connection,
        string lockHandle,
        string resourceId,
        ILogger logger,
        TimeSpan? keepaliveCadence = null,
        int commandTimeoutSeconds = 30)
    {
        _connection = connection ?? throw new ArgumentNullException(nameof(connection));
        _lockHandle = lockHandle ?? throw new ArgumentNullException(nameof(lockHandle));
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
                    _logger.LogWarning("Oracle lock connection is no longer open for resource '{ResourceId}'. Triggering HandleLostToken.", _resourceId);
                    SafeCancelHandleLost();
                    DistributedLockMetrics.RecordLockLost(_resourceId, _lockId, ProviderTag);
                    break;
                }

                try
                {
                    await using var cmd = _connection.CreateCommand();
                    cmd.CommandText = "SELECT 1 FROM DUAL";
                    cmd.CommandTimeout = _commandTimeoutSeconds;
                    await cmd.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false);
                }
                catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
                {
                    break;
                }
                catch (Exception ex)
                {
                    _logger.LogWarning(ex, "Oracle lock keepalive failed for resource '{ResourceId}'. Triggering HandleLostToken.", _resourceId);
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
    /// Asynchronously stops the keepalive monitor, releases the Oracle lock (<c>DBMS_LOCK.RELEASE</c>), and disposes the dedicated database connection.
    /// </summary>
    /// <remarks>
    /// Calling this method multiple times is safe and idempotent; subsequent calls complete immediately.
    /// If lock release fails or returns certain error codes, the connection pool is cleared before disposing the connection.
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
                    command.CommandText = """
                        BEGIN
                            :Result := DBMS_LOCK.RELEASE(:LockHandle);
                        END;
                        """;
                    command.CommandTimeout = _commandTimeoutSeconds;
                    if (command is OracleCommand oracleCommand)
                    {
                        oracleCommand.BindByName = true;
                    }

                    var pResult = command.CreateParameter();
                    pResult.ParameterName = "Result";
                    pResult.DbType = DbType.Int32;
                    pResult.Direction = ParameterDirection.Output;
                    command.Parameters.Add(pResult);

                    var p = command.CreateParameter();
                    p.ParameterName = "LockHandle";
                    p.DbType = DbType.String;
                    p.Value = _lockHandle;
                    command.Parameters.Add(p);

                    await command.ExecuteNonQueryAsync().ConfigureAwait(false);

                    var returnCode = pResult.Value != null && !Convert.IsDBNull(pResult.Value)
                        ? Convert.ToInt32(pResult.Value, CultureInfo.InvariantCulture)
                        : 0;

                    if (returnCode != 0)
                    {
                        if (returnCode is 3 or 5)
                        {
                            evictPool = true;
                        }

                        _logger.LogWarning("DBMS_LOCK.RELEASE returned non-zero code {ReturnCode} for resource '{ResourceId}'.", returnCode, _resourceId);
                    }
                    else if (_logger.IsEnabled(LogLevel.Debug))
                    {
                        _logger.LogDebug("Released Oracle lock for resource '{ResourceId}'.", _resourceId);
                    }
                }
            }
            catch (Exception ex)
            {
                evictPool = true;
                _logger.LogWarning(ex, "Error releasing Oracle lock for resource '{ResourceId}'. Evicting pooled connection.", _resourceId);
            }
            finally
            {
                DistributedLockMetrics.RecordHoldDuration(_resourceId, DistributedLockMetrics.LockTypeSession, Stopwatch.GetElapsedTime(_startTimestamp).TotalMilliseconds, ProviderTag);

                if (evictPool && _connection is OracleConnection oracleConnection)
                {
                    OracleConnection.ClearPool(oracleConnection);
                }

                await _connection.DisposeAsync().ConfigureAwait(false);
            }
        }
    }
}
