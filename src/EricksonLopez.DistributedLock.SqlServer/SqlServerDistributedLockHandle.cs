// Copyright © Erickson Lopez. MIT License.
using System;
using System.Data;
using System.Data.Common;
using System.Diagnostics;
using System.Globalization;
using System.Threading;
using System.Threading.Tasks;
using EricksonLopez.DistributedLock.Abstractions;
using Microsoft.Data.SqlClient;
using Microsoft.Extensions.Logging;

namespace EricksonLopez.DistributedLock.SqlServer;

/// <summary>
/// Represents an acquired distributed lock backed by a Microsoft SQL Server application lock.
/// </summary>
/// <remarks>
/// Releases the acquired SQL Server application lock and closes the underlying database connection upon disposal.
/// </remarks>
public sealed class SqlServerDistributedLockHandle : IDistributedLockHandle
{
    private const string ProviderTag = "sqlserver";

    private readonly DbConnection _connection;
    private readonly string _lockResource;
    private readonly string _resourceId;
    private readonly long _lockId;
    private readonly string _lockOwner;
    private readonly ILogger _logger;
    private readonly int _commandTimeoutSeconds;
    private readonly CancellationTokenSource _handleLostCts = new();
    private readonly CancellationTokenSource _disposalCts = new();
    private readonly long _startTimestamp = Stopwatch.GetTimestamp();
    private readonly Task? _keepaliveTask;
    private int _isDisposed;

    /// <summary>
    /// Initializes a new instance of the <see cref="SqlServerDistributedLockHandle"/> class.
    /// </summary>
    /// <param name="connection">The database connection dedicated to holding the application lock.</param>
    /// <param name="lockResource">The formatted lock resource name used in SQL Server.</param>
    /// <param name="resourceId">The unique identifier of the resource associated with the lock.</param>
    /// <param name="lockOwner">The lock owner mode, typically <c>"Session"</c> or <c>"Transaction"</c>.</param>
    /// <param name="logger">The logger used to record diagnostic and telemetry information.</param>
    /// <param name="keepaliveCadence">The cadence for sending keepalive heartbeat queries, or <see langword="null"/> to disable keepalive.</param>
    /// <param name="commandTimeoutSeconds">The command timeout in seconds for lock queries.</param>
    /// <exception cref="ArgumentNullException"><paramref name="connection"/>, <paramref name="lockResource"/>, <paramref name="resourceId"/>, <paramref name="lockOwner"/>, or <paramref name="logger"/> is <see langword="null"/>.</exception>
    /// <exception cref="ArgumentOutOfRangeException"><paramref name="commandTimeoutSeconds"/> is negative.</exception>
    public SqlServerDistributedLockHandle(
        DbConnection connection,
        string lockResource,
        string resourceId,
        string lockOwner,
        ILogger logger,
        TimeSpan? keepaliveCadence = null,
        int commandTimeoutSeconds = 30)
    {
        _connection = connection ?? throw new ArgumentNullException(nameof(connection));
        _lockResource = lockResource ?? throw new ArgumentNullException(nameof(lockResource));
        _resourceId = resourceId ?? throw new ArgumentNullException(nameof(resourceId));
        _lockOwner = lockOwner ?? throw new ArgumentNullException(nameof(lockOwner));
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
                    _logger.LogWarning("SQL Server lock connection is no longer open for resource '{ResourceId}'. Triggering HandleLostToken.", _resourceId);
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
                    _logger.LogWarning(ex, "SQL Server lock keepalive failed for resource '{ResourceId}'. Triggering HandleLostToken.", _resourceId);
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
    /// Asynchronously stops the keepalive monitor, releases the SQL Server application lock (<c>sys.sp_releaseapplock</c>), and disposes the dedicated connection.
    /// </summary>
    /// <remarks>
    /// Calling this method multiple times is safe and idempotent; subsequent calls complete immediately.
    /// If releasing the application lock fails, the connection pool is cleared before disposing the connection.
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

            var releaseSucceeded = true;
            try
            {
                if (_connection.State == ConnectionState.Open)
                {
                    await using var command = _connection.CreateCommand();
                    command.CommandText = "EXEC @Result = sys.sp_releaseapplock @Resource = @Resource, @LockOwner = @LockOwner;";
                    command.CommandTimeout = _commandTimeoutSeconds;

                    var pResult = command.CreateParameter();
                    pResult.ParameterName = "@Result";
                    pResult.DbType = DbType.Int32;
                    pResult.Direction = ParameterDirection.Output;
                    command.Parameters.Add(pResult);

                    var pResource = command.CreateParameter();
                    pResource.ParameterName = "@Resource";
                    pResource.Value = _lockResource;
                    command.Parameters.Add(pResource);

                    var pOwner = command.CreateParameter();
                    pOwner.ParameterName = "@LockOwner";
                    pOwner.Value = _lockOwner;
                    command.Parameters.Add(pOwner);

                    await command.ExecuteNonQueryAsync().ConfigureAwait(false);
                    var returnCode = pResult.Value is null or DBNull
                        ? 0
                        : (pResult.Value is int c ? c : Convert.ToInt32(pResult.Value, CultureInfo.InvariantCulture));

                    if (returnCode < 0)
                    {
                        releaseSucceeded = false;
                        _logger.LogWarning(
                            "SQL Server sp_releaseapplock returned error code {ReturnCode} for resource '{ResourceId}'. Evicting pooled connection.",
                            returnCode, _resourceId);
                    }
                    else if (_logger.IsEnabled(LogLevel.Debug))
                    {
                        _logger.LogDebug("Released SQL Server application lock for resource '{ResourceId}'.", _resourceId);
                    }
                }
            }
            catch (Exception ex)
            {
                releaseSucceeded = false;
                _logger.LogWarning(ex, "Error releasing SQL Server application lock for resource '{ResourceId}'. Evicting pooled connection.", _resourceId);
            }
            finally
            {
                DistributedLockMetrics.RecordHoldDuration(_resourceId, DistributedLockMetrics.LockTypeSession, Stopwatch.GetElapsedTime(_startTimestamp).TotalMilliseconds, ProviderTag);

                if (!releaseSucceeded && _connection is SqlConnection sqlConnection)
                {
                    SqlConnection.ClearPool(sqlConnection);
                }

                await _connection.DisposeAsync().ConfigureAwait(false);
            }
        }
    }
}
