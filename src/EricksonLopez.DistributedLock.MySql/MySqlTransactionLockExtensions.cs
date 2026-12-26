// Copyright © Erickson Lopez. MIT License.
using System;
using System.Data;
using System.Data.Common;
using System.Diagnostics;
using System.Globalization;
using System.Threading;
using System.Threading.Tasks;
using EricksonLopez.DistributedLock.Abstractions;
using EricksonLopez.Result;
using Microsoft.Extensions.Logging;
using MySqlConnector;

namespace EricksonLopez.DistributedLock.MySql;

/// <summary>
/// Provides extension methods for acquiring MySQL user-level locks associated with active database transactions.
/// </summary>
/// <remarks>
/// MySQL <c>GET_LOCK</c> user locks are session-scoped rather than transaction-scoped inside the MySQL engine:
/// <c>COMMIT</c> and <c>ROLLBACK</c> do not automatically release <c>GET_LOCK</c>.
/// Callers must always dispose the returned <see cref="IDistributedLockHandle"/> (for example via <c>await using</c>),
/// which explicitly executes <c>SELECT RELEASE_LOCK(@Resource)</c> whether the transaction is still active, committed, or rolled back.
/// </remarks>
public static class MySqlTransactionLockExtensions
{
    /// <summary>
    /// Attempts to acquire an exclusive MySQL lock associated with the specified transaction immediately without waiting.
    /// </summary>
    /// <param name="transaction">The active database transaction whose underlying connection will hold the lock.</param>
    /// <param name="resourceId">The unique identifier of the resource to lock.</param>
    /// <param name="logger">The logger used for recording diagnostic and lifecycle events.</param>
    /// <param name="cancellationToken">A token that can be used to cancel the asynchronous operation.</param>
    /// <returns>A result containing an <see cref="IDistributedLockHandle"/> if acquired; otherwise, an acquisition failure.</returns>
    /// <exception cref="ArgumentNullException"><paramref name="transaction"/>, <paramref name="resourceId"/>, or <paramref name="logger"/> is <see langword="null"/>.</exception>
    /// <exception cref="ArgumentException"><paramref name="resourceId"/> is empty or contains only white space.</exception>
    /// <exception cref="ArgumentOutOfRangeException"><paramref name="resourceId"/> exceeds <see cref="DistributedLockExtensions.MaxResourceIdByteLength"/> UTF-8 bytes.</exception>
    /// <exception cref="InvalidOperationException"><paramref name="transaction"/> has a <see langword="null"/> connection.</exception>
    public static Task<Result<IDistributedLockHandle>> TryAcquireInTransactionAsync(
        this IDbTransaction transaction,
        string resourceId,
        ILogger logger,
        CancellationToken cancellationToken = default)
        => TryAcquireInTransactionAsync(transaction, resourceId, logger, options: null, cancellationToken);

    /// <summary>
    /// Attempts to acquire an exclusive MySQL lock associated with the specified transaction immediately using explicit <see cref="MySqlLockOptions"/>.
    /// </summary>
    /// <param name="transaction">The active database transaction whose underlying connection will hold the lock.</param>
    /// <param name="resourceId">The unique identifier of the resource to lock.</param>
    /// <param name="logger">The logger used for recording diagnostic and lifecycle events.</param>
    /// <param name="options">Optional lock options controlling database scoping and timeouts so session and transaction keys match.</param>
    /// <param name="cancellationToken">A token that can be used to cancel the asynchronous operation.</param>
    /// <returns>A result containing an <see cref="IDistributedLockHandle"/> if acquired; otherwise, an acquisition failure.</returns>
    /// <exception cref="ArgumentNullException"><paramref name="transaction"/>, <paramref name="resourceId"/>, or <paramref name="logger"/> is <see langword="null"/>.</exception>
    /// <exception cref="ArgumentException"><paramref name="resourceId"/> is empty or contains only white space.</exception>
    /// <exception cref="ArgumentOutOfRangeException"><paramref name="resourceId"/> exceeds <see cref="DistributedLockExtensions.MaxResourceIdByteLength"/> UTF-8 bytes, or <paramref name="options"/> contains invalid settings.</exception>
    /// <exception cref="InvalidOperationException"><paramref name="transaction"/> has a <see langword="null"/> connection.</exception>
    public static async Task<Result<IDistributedLockHandle>> TryAcquireInTransactionAsync(
        this IDbTransaction transaction,
        string resourceId,
        ILogger logger,
        MySqlLockOptions? options,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(transaction);
        DistributedLockExtensions.ValidateResourceId(resourceId);
        ArgumentNullException.ThrowIfNull(logger);
        options?.Validate();

        var connection = transaction.Connection ?? throw new InvalidOperationException("Transaction connection cannot be null.");

        if (cancellationToken.IsCancellationRequested)
        {
            DistributedLockMetrics.RecordAcquisition(resourceId, DistributedLockMetrics.LockTypeTransaction, DistributedLockMetrics.StatusCanceled, MySqlDistributedLockProvider.ProviderTag);
            return DistributedLockErrors.Canceled;
        }

        var lockResource = MySqlDistributedLockProvider.NormalizeResourceKey(
            MySqlDistributedLockProvider.GetScopedResourceId(resourceId, connection, options));
        var startTimestamp = Stopwatch.GetTimestamp();

        try
        {
            var acquired = await ExecuteTransactionGetLockChunkAsync(connection, transaction, lockResource, timeoutSeconds: 0, options, cancellationToken).ConfigureAwait(false);
            var elapsedMs = Stopwatch.GetElapsedTime(startTimestamp).TotalMilliseconds;

            if (acquired)
            {
                logger.LogInformation("Acquired MySQL lock in transaction context for resource '{ResourceId}'.", resourceId);
                DistributedLockMetrics.RecordAcquisition(resourceId, DistributedLockMetrics.LockTypeTransaction, DistributedLockMetrics.StatusAcquired, MySqlDistributedLockProvider.ProviderTag);
                DistributedLockMetrics.RecordWaitDuration(resourceId, DistributedLockMetrics.LockTypeTransaction, DistributedLockMetrics.StatusAcquired, elapsedMs, MySqlDistributedLockProvider.ProviderTag);
                return Result<IDistributedLockHandle>.Success(
                    new MySqlTransactionLockHandle(resourceId, connection, transaction, lockResource, logger, options?.CommandTimeoutSeconds ?? 30));
            }

            DistributedLockMetrics.RecordAcquisition(resourceId, DistributedLockMetrics.LockTypeTransaction, DistributedLockMetrics.StatusAlreadyHeld, MySqlDistributedLockProvider.ProviderTag);
            DistributedLockMetrics.RecordWaitDuration(resourceId, DistributedLockMetrics.LockTypeTransaction, DistributedLockMetrics.StatusAlreadyHeld, elapsedMs, MySqlDistributedLockProvider.ProviderTag);
            return DistributedLockErrors.LockAlreadyHeld;
        }
        catch (MySqlException ex) when (MySqlDistributedLockProvider.IsDeadlockException(ex))
        {
            logger.LogWarning(ex, "MySQL transaction lock request for resource '{ResourceId}' aborted as deadlock victim ({ErrorCode}).", resourceId, ex.Number);
            DistributedLockMetrics.RecordAcquisition(resourceId, DistributedLockMetrics.LockTypeTransaction, DistributedLockMetrics.StatusDeadlockVictim, MySqlDistributedLockProvider.ProviderTag);
            return DistributedLockErrors.DeadlockVictim;
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            DistributedLockMetrics.RecordAcquisition(resourceId, DistributedLockMetrics.LockTypeTransaction, DistributedLockMetrics.StatusCanceled, MySqlDistributedLockProvider.ProviderTag);
            return DistributedLockErrors.Canceled;
        }
    }

    /// <summary>
    /// Acquires an exclusive MySQL lock associated with the specified transaction, blocking until granted or canceled.
    /// </summary>
    /// <param name="transaction">The active database transaction whose underlying connection will hold the lock.</param>
    /// <param name="resourceId">The unique identifier of the resource to lock.</param>
    /// <param name="logger">The logger used for recording diagnostic and lifecycle events.</param>
    /// <param name="cancellationToken">A token that can be used to cancel the asynchronous operation.</param>
    /// <returns>A result containing an <see cref="IDistributedLockHandle"/> if acquired; otherwise, an acquisition failure.</returns>
    /// <exception cref="ArgumentNullException"><paramref name="transaction"/>, <paramref name="resourceId"/>, or <paramref name="logger"/> is <see langword="null"/>.</exception>
    /// <exception cref="ArgumentException"><paramref name="resourceId"/> is empty or contains only white space.</exception>
    /// <exception cref="ArgumentOutOfRangeException"><paramref name="resourceId"/> exceeds <see cref="DistributedLockExtensions.MaxResourceIdByteLength"/> UTF-8 bytes.</exception>
    /// <exception cref="InvalidOperationException"><paramref name="transaction"/> has a <see langword="null"/> connection.</exception>
    public static Task<Result<IDistributedLockHandle>> AcquireInTransactionAsync(
        this IDbTransaction transaction,
        string resourceId,
        ILogger logger,
        CancellationToken cancellationToken = default)
        => AcquireInTransactionAsync(transaction, resourceId, logger, options: null, cancellationToken);

    /// <summary>
    /// Acquires an exclusive MySQL lock associated with the specified transaction using explicit <see cref="MySqlLockOptions"/>, blocking until granted or canceled.
    /// </summary>
    /// <param name="transaction">The active database transaction whose underlying connection will hold the lock.</param>
    /// <param name="resourceId">The unique identifier of the resource to lock.</param>
    /// <param name="logger">The logger used for recording diagnostic and lifecycle events.</param>
    /// <param name="options">Optional lock options controlling database scoping and chunk timeouts.</param>
    /// <param name="cancellationToken">A token that can be used to cancel the asynchronous operation.</param>
    /// <returns>A result containing an <see cref="IDistributedLockHandle"/> if acquired; otherwise, an acquisition failure.</returns>
    /// <exception cref="ArgumentNullException"><paramref name="transaction"/>, <paramref name="resourceId"/>, or <paramref name="logger"/> is <see langword="null"/>.</exception>
    /// <exception cref="ArgumentException"><paramref name="resourceId"/> is empty or contains only white space.</exception>
    /// <exception cref="ArgumentOutOfRangeException"><paramref name="resourceId"/> exceeds <see cref="DistributedLockExtensions.MaxResourceIdByteLength"/> UTF-8 bytes, or <paramref name="options"/> contains invalid settings.</exception>
    /// <exception cref="InvalidOperationException"><paramref name="transaction"/> has a <see langword="null"/> connection.</exception>
    public static async Task<Result<IDistributedLockHandle>> AcquireInTransactionAsync(
        this IDbTransaction transaction,
        string resourceId,
        ILogger logger,
        MySqlLockOptions? options,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(transaction);
        DistributedLockExtensions.ValidateResourceId(resourceId);
        ArgumentNullException.ThrowIfNull(logger);
        options?.Validate();

        var connection = transaction.Connection ?? throw new InvalidOperationException("Transaction connection cannot be null.");

        if (cancellationToken.IsCancellationRequested)
        {
            DistributedLockMetrics.RecordAcquisition(resourceId, DistributedLockMetrics.LockTypeTransaction, DistributedLockMetrics.StatusCanceled, MySqlDistributedLockProvider.ProviderTag);
            return DistributedLockErrors.Canceled;
        }

        var lockResource = MySqlDistributedLockProvider.NormalizeResourceKey(
            MySqlDistributedLockProvider.GetScopedResourceId(resourceId, connection, options));
        var chunkSeconds = Math.Max(1, options?.MaxAcquisitionTimeoutSeconds ?? 300);
        var startTimestamp = Stopwatch.GetTimestamp();

        try
        {
            while (true)
            {
                var chunkStart = Stopwatch.GetTimestamp();
                var acquired = await ExecuteTransactionGetLockChunkAsync(connection, transaction, lockResource, chunkSeconds, options, cancellationToken).ConfigureAwait(false);
                var chunkElapsed = Stopwatch.GetElapsedTime(chunkStart);
                if (acquired)
                {
                    var elapsedMs = Stopwatch.GetElapsedTime(startTimestamp).TotalMilliseconds;
                    logger.LogInformation("Acquired blocking MySQL lock in transaction context for resource '{ResourceId}'.", resourceId);
                    DistributedLockMetrics.RecordAcquisition(resourceId, DistributedLockMetrics.LockTypeTransaction, DistributedLockMetrics.StatusAcquired, MySqlDistributedLockProvider.ProviderTag);
                    DistributedLockMetrics.RecordWaitDuration(resourceId, DistributedLockMetrics.LockTypeTransaction, DistributedLockMetrics.StatusAcquired, elapsedMs, MySqlDistributedLockProvider.ProviderTag);
                    return Result<IDistributedLockHandle>.Success(
                        new MySqlTransactionLockHandle(resourceId, connection, transaction, lockResource, logger, options?.CommandTimeoutSeconds ?? 30));
                }

                if (chunkElapsed < TimeSpan.FromSeconds(chunkSeconds * 0.5))
                {
                    var elapsedMs = Stopwatch.GetElapsedTime(startTimestamp).TotalMilliseconds;
                    DistributedLockMetrics.RecordAcquisition(resourceId, DistributedLockMetrics.LockTypeTransaction, DistributedLockMetrics.StatusTimeout, MySqlDistributedLockProvider.ProviderTag);
                    DistributedLockMetrics.RecordWaitDuration(resourceId, DistributedLockMetrics.LockTypeTransaction, DistributedLockMetrics.StatusTimeout, elapsedMs, MySqlDistributedLockProvider.ProviderTag);
                    return DistributedLockErrors.Timeout;
                }
            }
        }
        catch (MySqlException ex) when (MySqlDistributedLockProvider.IsDeadlockException(ex))
        {
            logger.LogWarning(ex, "Blocking MySQL transaction lock request for resource '{ResourceId}' aborted as deadlock victim ({ErrorCode}).", resourceId, ex.Number);
            DistributedLockMetrics.RecordAcquisition(resourceId, DistributedLockMetrics.LockTypeTransaction, DistributedLockMetrics.StatusDeadlockVictim, MySqlDistributedLockProvider.ProviderTag);
            return DistributedLockErrors.DeadlockVictim;
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            DistributedLockMetrics.RecordAcquisition(resourceId, DistributedLockMetrics.LockTypeTransaction, DistributedLockMetrics.StatusCanceled, MySqlDistributedLockProvider.ProviderTag);
            return DistributedLockErrors.Canceled;
        }
    }

    /// <summary>
    /// Attempts to acquire an exclusive MySQL lock associated with the specified <see cref="DbTransaction"/> immediately.
    /// </summary>
    /// <param name="transaction">The active database transaction to bind the lock to.</param>
    /// <param name="resourceId">The unique identifier of the resource to lock.</param>
    /// <param name="logger">The logger used for recording diagnostic and lifecycle events.</param>
    /// <param name="cancellationToken">A token that can be used to cancel the asynchronous operation.</param>
    /// <returns>A result containing an <see cref="IDistributedLockHandle"/> if acquired; otherwise, an acquisition failure.</returns>
    /// <exception cref="ArgumentNullException"><paramref name="transaction"/>, <paramref name="resourceId"/>, or <paramref name="logger"/> is <see langword="null"/>.</exception>
    /// <exception cref="ArgumentException"><paramref name="resourceId"/> is empty or contains only white space.</exception>
    /// <exception cref="ArgumentOutOfRangeException"><paramref name="resourceId"/> exceeds <see cref="DistributedLockExtensions.MaxResourceIdByteLength"/> UTF-8 bytes.</exception>
    /// <exception cref="InvalidOperationException"><paramref name="transaction"/> has a <see langword="null"/> connection.</exception>
    public static Task<Result<IDistributedLockHandle>> TryAcquireInTransactionAsync(
        this DbTransaction transaction,
        string resourceId,
        ILogger logger,
        CancellationToken cancellationToken = default)
        => TryAcquireInTransactionAsync((IDbTransaction)transaction, resourceId, logger, options: null, cancellationToken);

    /// <summary>
    /// Attempts to acquire an exclusive MySQL lock associated with the specified <see cref="DbTransaction"/> immediately using explicit <see cref="MySqlLockOptions"/>.
    /// </summary>
    /// <param name="transaction">The active database transaction to bind the lock to.</param>
    /// <param name="resourceId">The unique identifier of the resource to lock.</param>
    /// <param name="logger">The logger used for recording diagnostic and lifecycle events.</param>
    /// <param name="options">Optional lock options controlling database scoping and timeouts.</param>
    /// <param name="cancellationToken">A token that can be used to cancel the asynchronous operation.</param>
    /// <returns>A result containing an <see cref="IDistributedLockHandle"/> if acquired; otherwise, an acquisition failure.</returns>
    /// <exception cref="ArgumentNullException"><paramref name="transaction"/>, <paramref name="resourceId"/>, or <paramref name="logger"/> is <see langword="null"/>.</exception>
    /// <exception cref="ArgumentException"><paramref name="resourceId"/> is empty or contains only white space.</exception>
    /// <exception cref="ArgumentOutOfRangeException"><paramref name="resourceId"/> exceeds <see cref="DistributedLockExtensions.MaxResourceIdByteLength"/> UTF-8 bytes.</exception>
    /// <exception cref="InvalidOperationException"><paramref name="transaction"/> has a <see langword="null"/> connection.</exception>
    public static Task<Result<IDistributedLockHandle>> TryAcquireInTransactionAsync(
        this DbTransaction transaction,
        string resourceId,
        ILogger logger,
        MySqlLockOptions? options,
        CancellationToken cancellationToken = default)
        => TryAcquireInTransactionAsync((IDbTransaction)transaction, resourceId, logger, options, cancellationToken);

    /// <summary>
    /// Acquires an exclusive MySQL lock associated with the specified <see cref="DbTransaction"/>, blocking until granted or canceled.
    /// </summary>
    /// <param name="transaction">The active database transaction to bind the lock to.</param>
    /// <param name="resourceId">The unique identifier of the resource to lock.</param>
    /// <param name="logger">The logger used for recording diagnostic and lifecycle events.</param>
    /// <param name="cancellationToken">A token that can be used to cancel the asynchronous operation.</param>
    /// <returns>A result containing an <see cref="IDistributedLockHandle"/> if acquired; otherwise, an acquisition failure.</returns>
    /// <exception cref="ArgumentNullException"><paramref name="transaction"/>, <paramref name="resourceId"/>, or <paramref name="logger"/> is <see langword="null"/>.</exception>
    /// <exception cref="ArgumentException"><paramref name="resourceId"/> is empty or contains only white space.</exception>
    /// <exception cref="ArgumentOutOfRangeException"><paramref name="resourceId"/> exceeds <see cref="DistributedLockExtensions.MaxResourceIdByteLength"/> UTF-8 bytes.</exception>
    /// <exception cref="InvalidOperationException"><paramref name="transaction"/> has a <see langword="null"/> connection.</exception>
    public static Task<Result<IDistributedLockHandle>> AcquireInTransactionAsync(
        this DbTransaction transaction,
        string resourceId,
        ILogger logger,
        CancellationToken cancellationToken = default)
        => AcquireInTransactionAsync((IDbTransaction)transaction, resourceId, logger, options: null, cancellationToken);

    /// <summary>
    /// Acquires an exclusive MySQL lock associated with the specified <see cref="DbTransaction"/> using explicit <see cref="MySqlLockOptions"/>, blocking until granted or canceled.
    /// </summary>
    /// <param name="transaction">The active database transaction to bind the lock to.</param>
    /// <param name="resourceId">The unique identifier of the resource to lock.</param>
    /// <param name="logger">The logger used for recording diagnostic and lifecycle events.</param>
    /// <param name="options">Optional lock options controlling database scoping and chunk timeouts.</param>
    /// <param name="cancellationToken">A token that can be used to cancel the asynchronous operation.</param>
    /// <returns>A result containing an <see cref="IDistributedLockHandle"/> if acquired; otherwise, an acquisition failure.</returns>
    /// <exception cref="ArgumentNullException"><paramref name="transaction"/>, <paramref name="resourceId"/>, or <paramref name="logger"/> is <see langword="null"/>.</exception>
    /// <exception cref="ArgumentException"><paramref name="resourceId"/> is empty or contains only white space.</exception>
    /// <exception cref="ArgumentOutOfRangeException"><paramref name="resourceId"/> exceeds <see cref="DistributedLockExtensions.MaxResourceIdByteLength"/> UTF-8 bytes.</exception>
    /// <exception cref="InvalidOperationException"><paramref name="transaction"/> has a <see langword="null"/> connection.</exception>
    public static Task<Result<IDistributedLockHandle>> AcquireInTransactionAsync(
        this DbTransaction transaction,
        string resourceId,
        ILogger logger,
        MySqlLockOptions? options,
        CancellationToken cancellationToken = default)
        => AcquireInTransactionAsync((IDbTransaction)transaction, resourceId, logger, options, cancellationToken);

    private static async Task<bool> ExecuteTransactionGetLockChunkAsync(
        IDbConnection connection,
        IDbTransaction transaction,
        string lockResource,
        int timeoutSeconds,
        MySqlLockOptions? options,
        CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();

        var baseTimeout = options?.CommandTimeoutSeconds ?? 30;
        var cmdTimeout = timeoutSeconds <= 0
            ? baseTimeout
            : Math.Max(baseTimeout, timeoutSeconds + 15);

        if (connection is DbConnection dbConn && transaction is DbTransaction dbTx)
        {
            await using var cmd = dbConn.CreateCommand();
            cmd.Transaction = dbTx;
            cmd.CommandTimeout = cmdTimeout;
            if (timeoutSeconds == 0)
            {
                cmd.CommandText = "SELECT GET_LOCK(@Resource, 0);";
            }
            else
            {
                cmd.CommandText = "SELECT GET_LOCK(@Resource, @Timeout);";
                var pTimeout = cmd.CreateParameter();
                pTimeout.ParameterName = "@Timeout";
                pTimeout.Value = timeoutSeconds;
                cmd.Parameters.Add(pTimeout);
            }

            var pRes = cmd.CreateParameter();
            pRes.ParameterName = "@Resource";
            pRes.Value = lockResource;
            cmd.Parameters.Add(pRes);

            var res = await cmd.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false);
            return MySqlDistributedLockProvider.InterpretGetLockScalar(res, lockResource);
        }

        using var syncCmd = connection.CreateCommand();
        syncCmd.Transaction = transaction;
        syncCmd.CommandTimeout = cmdTimeout;
        if (timeoutSeconds == 0)
        {
            syncCmd.CommandText = "SELECT GET_LOCK(@Resource, 0);";
        }
        else
        {
            syncCmd.CommandText = "SELECT GET_LOCK(@Resource, @Timeout);";
            var sTimeout = syncCmd.CreateParameter();
            sTimeout.ParameterName = "@Timeout";
            sTimeout.Value = timeoutSeconds;
            syncCmd.Parameters.Add(sTimeout);
        }

        var sp = syncCmd.CreateParameter();
        sp.ParameterName = "@Resource";
        sp.Value = lockResource;
        syncCmd.Parameters.Add(sp);

        var sres = syncCmd.ExecuteScalar();
        return MySqlDistributedLockProvider.InterpretGetLockScalar(sres, lockResource);
    }

    private sealed class MySqlTransactionLockHandle : IDistributedLockHandle
    {
        private readonly IDbConnection _connection;
        private readonly IDbTransaction? _transaction;
        private readonly string _lockResource;
        private readonly ILogger _logger;
        private readonly int _commandTimeoutSeconds;
        private readonly long _startTimestamp = Stopwatch.GetTimestamp();
        private int _isDisposed;

        public MySqlTransactionLockHandle(
            string resourceId,
            IDbConnection connection,
            IDbTransaction? transaction,
            string lockResource,
            ILogger logger,
            int commandTimeoutSeconds)
        {
            ResourceId = resourceId;
            LockId = DistributedLockExtensions.ComputeDeterministicLockId(resourceId);
            _connection = connection;
            _transaction = transaction;
            _lockResource = lockResource;
            _logger = logger;
            _commandTimeoutSeconds = commandTimeoutSeconds;
        }

        public string ResourceId { get; }
        public long LockId { get; }
        public CancellationToken HandleLostToken => CancellationToken.None;

        public async ValueTask DisposeAsync()
        {
            if (Interlocked.Exchange(ref _isDisposed, 1) != 0)
            {
                return;
            }

            var evictPool = false;
            try
            {
                if (_connection.State == ConnectionState.Open)
                {
                    object? scalar;
                    // CRITICAL (ELDL-003): Only bind cmd.Transaction when the transaction is still active
                    // (_transaction.Connection is not null). After CommitAsync() or RollbackAsync(),
                    // MySqlTransaction.Connection becomes null and MySqlConnector rejects commands bound to it!
                    var activeTransaction = _transaction?.Connection is not null ? _transaction : null;

                    if (_connection is DbConnection dbConn && (activeTransaction is null || activeTransaction is DbTransaction))
                    {
                        await using var cmd = dbConn.CreateCommand();
                        if (activeTransaction is DbTransaction dbTx)
                        {
                            cmd.Transaction = dbTx;
                        }

                        cmd.CommandText = "SELECT RELEASE_LOCK(@Resource);";
                        cmd.CommandTimeout = _commandTimeoutSeconds;
                        var p = cmd.CreateParameter();
                        p.ParameterName = "@Resource";
                        p.Value = _lockResource;
                        cmd.Parameters.Add(p);
                        scalar = await cmd.ExecuteScalarAsync().ConfigureAwait(false);
                    }
                    else
                    {
                        using var cmd = _connection.CreateCommand();
                        if (activeTransaction is not null)
                        {
                            cmd.Transaction = activeTransaction;
                        }

                        cmd.CommandText = "SELECT RELEASE_LOCK(@Resource);";
                        cmd.CommandTimeout = _commandTimeoutSeconds;
                        var p = cmd.CreateParameter();
                        p.ParameterName = "@Resource";
                        p.Value = _lockResource;
                        cmd.Parameters.Add(p);
                        scalar = cmd.ExecuteScalar();
                    }

                    if (scalar is not null && !Convert.IsDBNull(scalar) && Convert.ToInt32(scalar, CultureInfo.InvariantCulture) != 1)
                    {
                        _logger.LogWarning(
                            "MySQL transaction RELEASE_LOCK returned {ReleaseResult} for resource '{ResourceId}'.",
                            scalar, ResourceId);
                    }
                }
            }
            catch (Exception ex)
            {
                evictPool = true;
                _logger.LogWarning(ex, "Error releasing MySQL lock for resource '{ResourceId}'. Evicting pooled connection.", ResourceId);
            }
            finally
            {
                DistributedLockMetrics.RecordHoldDuration(ResourceId, DistributedLockMetrics.LockTypeTransaction, Stopwatch.GetElapsedTime(_startTimestamp).TotalMilliseconds, MySqlDistributedLockProvider.ProviderTag);

                if (evictPool && _connection is MySqlConnection mySqlConnection)
                {
                    await MySqlConnection.ClearPoolAsync(mySqlConnection).ConfigureAwait(false);
                }
            }
        }
    }
}
