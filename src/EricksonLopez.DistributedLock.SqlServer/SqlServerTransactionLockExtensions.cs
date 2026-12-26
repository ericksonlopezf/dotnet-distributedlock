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
using Microsoft.Data.SqlClient;
using Microsoft.Extensions.Logging;

namespace EricksonLopez.DistributedLock.SqlServer;

/// <summary>
/// Provides extension methods for acquiring transaction-bound SQL Server application locks within active database transactions.
/// </summary>
public static class SqlServerTransactionLockExtensions
{
    /// <summary>
    /// Attempts to acquire an exclusive transaction-scoped lock bound to an active <see cref="IDbTransaction"/>.
    /// </summary>
    /// <param name="transaction">The active database transaction to which the lock will be bound.</param>
    /// <param name="resourceId">The unique identifier of the resource to lock.</param>
    /// <param name="logger">The logger used to record diagnostic and telemetry information.</param>
    /// <param name="cancellationToken">A token that can be used to cancel the asynchronous operation.</param>
    /// <returns>
    /// A task representing the asynchronous operation. The task result contains a successful <see cref="Result{T}"/>
    /// with an <see cref="IDistributedLockHandle"/> if acquired; otherwise, an error result.
    /// </returns>
    /// <exception cref="ArgumentNullException"><paramref name="transaction"/>, <paramref name="resourceId"/>, or <paramref name="logger"/> is <see langword="null"/>.</exception>
    /// <exception cref="ArgumentException"><paramref name="resourceId"/> is empty or contains only white space.</exception>
    /// <exception cref="ArgumentOutOfRangeException"><paramref name="resourceId"/> exceeds <see cref="DistributedLockExtensions.MaxResourceIdByteLength"/> UTF-8 bytes.</exception>
    /// <exception cref="InvalidOperationException"><paramref name="transaction"/> has a <see langword="null"/> connection or SQL Server <c>sp_getapplock</c> returned an unexpected error code.</exception>
    public static Task<Result<IDistributedLockHandle>> TryAcquireInTransactionAsync(
        this IDbTransaction transaction,
        string resourceId,
        ILogger logger,
        CancellationToken cancellationToken = default)
        => TryAcquireInTransactionAsync(transaction, resourceId, logger, options: null, cancellationToken);

    /// <summary>
    /// Attempts to acquire an exclusive transaction-scoped lock bound to an active <see cref="IDbTransaction"/> using explicit <see cref="SqlServerLockOptions"/>.
    /// </summary>
    /// <param name="transaction">The active database transaction to which the lock will be bound.</param>
    /// <param name="resourceId">The unique identifier of the resource to lock.</param>
    /// <param name="logger">The logger used to record diagnostic and telemetry information.</param>
    /// <param name="options">Optional SQL Server lock options controlling case normalization and command timeout.</param>
    /// <param name="cancellationToken">A token that can be used to cancel the asynchronous operation.</param>
    /// <returns>A result containing the transaction-bound lock handle if acquired; otherwise, an error result.</returns>
    /// <exception cref="ArgumentNullException"><paramref name="transaction"/>, <paramref name="resourceId"/>, or <paramref name="logger"/> is <see langword="null"/>.</exception>
    /// <exception cref="ArgumentException"><paramref name="resourceId"/> is empty or contains only white space.</exception>
    /// <exception cref="ArgumentOutOfRangeException"><paramref name="resourceId"/> exceeds <see cref="DistributedLockExtensions.MaxResourceIdByteLength"/> UTF-8 bytes, or <paramref name="options"/> contains invalid settings.</exception>
    /// <exception cref="InvalidOperationException"><paramref name="transaction"/> has a <see langword="null"/> connection or SQL Server <c>sp_getapplock</c> returned an unexpected error code.</exception>
    public static Task<Result<IDistributedLockHandle>> TryAcquireInTransactionAsync(
        this IDbTransaction transaction,
        string resourceId,
        ILogger logger,
        SqlServerLockOptions? options,
        CancellationToken cancellationToken = default)
        => ExecuteTransactionAcquireAsync(transaction, resourceId, logger, options, isBlocking: false, cancellationToken);

    /// <summary>
    /// Acquires an exclusive transaction-scoped lock bound to an active <see cref="IDbTransaction"/>, waiting until the lock is granted.
    /// </summary>
    /// <param name="transaction">The active database transaction to which the lock will be bound.</param>
    /// <param name="resourceId">The unique identifier of the resource to lock.</param>
    /// <param name="logger">The logger used to record diagnostic and telemetry information.</param>
    /// <param name="cancellationToken">A token that can be used to cancel the asynchronous operation.</param>
    /// <returns>A result containing the transaction-bound lock handle if acquired; otherwise, an error result.</returns>
    /// <exception cref="ArgumentNullException"><paramref name="transaction"/>, <paramref name="resourceId"/>, or <paramref name="logger"/> is <see langword="null"/>.</exception>
    /// <exception cref="ArgumentException"><paramref name="resourceId"/> is empty or contains only white space.</exception>
    /// <exception cref="ArgumentOutOfRangeException"><paramref name="resourceId"/> exceeds <see cref="DistributedLockExtensions.MaxResourceIdByteLength"/> UTF-8 bytes.</exception>
    /// <exception cref="InvalidOperationException"><paramref name="transaction"/> has a <see langword="null"/> connection or SQL Server <c>sp_getapplock</c> returned an unexpected error code.</exception>
    public static Task<Result<IDistributedLockHandle>> AcquireInTransactionAsync(
        this IDbTransaction transaction,
        string resourceId,
        ILogger logger,
        CancellationToken cancellationToken = default)
        => AcquireInTransactionAsync(transaction, resourceId, logger, options: null, cancellationToken);

    /// <summary>
    /// Acquires an exclusive transaction-scoped lock bound to an active <see cref="IDbTransaction"/> using explicit <see cref="SqlServerLockOptions"/>, waiting until granted.
    /// </summary>
    /// <param name="transaction">The active database transaction to which the lock will be bound.</param>
    /// <param name="resourceId">The unique identifier of the resource to lock.</param>
    /// <param name="logger">The logger used to record diagnostic and telemetry information.</param>
    /// <param name="options">Optional SQL Server lock options controlling case normalization and command timeout.</param>
    /// <param name="cancellationToken">A token that can be used to cancel the asynchronous operation.</param>
    /// <returns>A result containing the transaction-bound lock handle if acquired; otherwise, an error result.</returns>
    /// <exception cref="ArgumentNullException"><paramref name="transaction"/>, <paramref name="resourceId"/>, or <paramref name="logger"/> is <see langword="null"/>.</exception>
    /// <exception cref="ArgumentException"><paramref name="resourceId"/> is empty or contains only white space.</exception>
    /// <exception cref="ArgumentOutOfRangeException"><paramref name="resourceId"/> exceeds <see cref="DistributedLockExtensions.MaxResourceIdByteLength"/> UTF-8 bytes, or <paramref name="options"/> contains invalid settings.</exception>
    /// <exception cref="InvalidOperationException"><paramref name="transaction"/> has a <see langword="null"/> connection or SQL Server <c>sp_getapplock</c> returned an unexpected error code.</exception>
    public static Task<Result<IDistributedLockHandle>> AcquireInTransactionAsync(
        this IDbTransaction transaction,
        string resourceId,
        ILogger logger,
        SqlServerLockOptions? options,
        CancellationToken cancellationToken = default)
        => ExecuteTransactionAcquireAsync(transaction, resourceId, logger, options, isBlocking: true, cancellationToken);

    /// <summary>
    /// Attempts to acquire an exclusive transaction-scoped lock bound to an active <see cref="DbTransaction"/>.
    /// </summary>
    /// <param name="transaction">The active database transaction to which the lock will be bound.</param>
    /// <param name="resourceId">The unique identifier of the resource to lock.</param>
    /// <param name="logger">The logger used to record diagnostic and telemetry information.</param>
    /// <param name="cancellationToken">A token that can be used to cancel the asynchronous operation.</param>
    /// <returns>A result containing the transaction-bound lock handle if acquired; otherwise, an error result.</returns>
    public static Task<Result<IDistributedLockHandle>> TryAcquireInTransactionAsync(
        this DbTransaction transaction,
        string resourceId,
        ILogger logger,
        CancellationToken cancellationToken = default)
        => TryAcquireInTransactionAsync((IDbTransaction)transaction, resourceId, logger, options: null, cancellationToken);

    /// <summary>
    /// Attempts to acquire an exclusive transaction-scoped lock bound to an active <see cref="DbTransaction"/> using explicit <see cref="SqlServerLockOptions"/>.
    /// </summary>
    /// <param name="transaction">The active database transaction to which the lock will be bound.</param>
    /// <param name="resourceId">The unique identifier of the resource to lock.</param>
    /// <param name="logger">The logger used to record diagnostic and telemetry information.</param>
    /// <param name="options">Optional SQL Server lock options controlling case normalization and command timeout.</param>
    /// <param name="cancellationToken">A token that can be used to cancel the asynchronous operation.</param>
    /// <returns>A result containing the transaction-bound lock handle if acquired; otherwise, an error result.</returns>
    public static Task<Result<IDistributedLockHandle>> TryAcquireInTransactionAsync(
        this DbTransaction transaction,
        string resourceId,
        ILogger logger,
        SqlServerLockOptions? options,
        CancellationToken cancellationToken = default)
        => TryAcquireInTransactionAsync((IDbTransaction)transaction, resourceId, logger, options, cancellationToken);

    /// <summary>
    /// Acquires an exclusive transaction-scoped lock bound to an active <see cref="DbTransaction"/>, waiting until the lock is granted.
    /// </summary>
    /// <param name="transaction">The active database transaction to which the lock will be bound.</param>
    /// <param name="resourceId">The unique identifier of the resource to lock.</param>
    /// <param name="logger">The logger used to record diagnostic and telemetry information.</param>
    /// <param name="cancellationToken">A token that can be used to cancel the asynchronous operation.</param>
    /// <returns>A result containing the transaction-bound lock handle if acquired; otherwise, an error result.</returns>
    public static Task<Result<IDistributedLockHandle>> AcquireInTransactionAsync(
        this DbTransaction transaction,
        string resourceId,
        ILogger logger,
        CancellationToken cancellationToken = default)
        => AcquireInTransactionAsync((IDbTransaction)transaction, resourceId, logger, options: null, cancellationToken);

    /// <summary>
    /// Acquires an exclusive transaction-scoped lock bound to an active <see cref="DbTransaction"/> using explicit <see cref="SqlServerLockOptions"/>, waiting until granted.
    /// </summary>
    /// <param name="transaction">The active database transaction to which the lock will be bound.</param>
    /// <param name="resourceId">The unique identifier of the resource to lock.</param>
    /// <param name="logger">The logger used to record diagnostic and telemetry information.</param>
    /// <param name="options">Optional SQL Server lock options controlling case normalization and command timeout.</param>
    /// <param name="cancellationToken">A token that can be used to cancel the asynchronous operation.</param>
    /// <returns>A result containing the transaction-bound lock handle if acquired; otherwise, an error result.</returns>
    public static Task<Result<IDistributedLockHandle>> AcquireInTransactionAsync(
        this DbTransaction transaction,
        string resourceId,
        ILogger logger,
        SqlServerLockOptions? options,
        CancellationToken cancellationToken = default)
        => AcquireInTransactionAsync((IDbTransaction)transaction, resourceId, logger, options, cancellationToken);

    private static async Task<Result<IDistributedLockHandle>> ExecuteTransactionAcquireAsync(
        IDbTransaction transaction,
        string resourceId,
        ILogger logger,
        SqlServerLockOptions? options,
        bool isBlocking,
        CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(transaction);
        DistributedLockExtensions.ValidateResourceId(resourceId);
        ArgumentNullException.ThrowIfNull(logger);
        options?.Validate();

        var connection = transaction.Connection ?? throw new InvalidOperationException("Transaction connection cannot be null.");

        if (cancellationToken.IsCancellationRequested)
        {
            DistributedLockMetrics.RecordAcquisition(resourceId, DistributedLockMetrics.LockTypeTransaction, DistributedLockMetrics.StatusCanceled, SqlServerDistributedLockProvider.ProviderTag);
            return DistributedLockErrors.Canceled;
        }

        var normalizeCase = options?.NormalizeCase ?? false;
        var lockResource = SqlServerDistributedLockProvider.NormalizeResourceKey(resourceId, normalizeCase);
        var startTimestamp = Stopwatch.GetTimestamp();

        var sql = isBlocking
            ? """
                DECLARE @res INT;
                EXEC @res = sys.sp_getapplock 
                    @Resource = @Resource, 
                    @LockMode = 'Exclusive', 
                    @LockOwner = 'Transaction', 
                    @LockTimeout = -1;
                SELECT @res;
                """
            : """
                DECLARE @res INT;
                EXEC @res = sys.sp_getapplock 
                    @Resource = @Resource, 
                    @LockMode = 'Exclusive', 
                    @LockOwner = 'Transaction', 
                    @LockTimeout = 0;
                SELECT @res;
                """;

        try
        {
            int code;
            if (connection is DbConnection dbConn && transaction is DbTransaction dbTran)
            {
                await using var cmd = dbConn.CreateCommand();
                cmd.Transaction = dbTran;
                cmd.CommandText = sql;
                if (isBlocking)
                {
                    cmd.CommandTimeout = 0;
                }
                else if (options is not null)
                {
                    cmd.CommandTimeout = options.CommandTimeoutSeconds;
                }

                var pRes = cmd.CreateParameter();
                pRes.ParameterName = "@Resource";
                pRes.Value = lockResource;
                cmd.Parameters.Add(pRes);

                var result = await cmd.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false);
                code = result is int i ? i : Convert.ToInt32(result, CultureInfo.InvariantCulture);
            }
            else
            {
                using var syncCmd = connection.CreateCommand();
                syncCmd.Transaction = transaction;
                syncCmd.CommandText = sql;
                if (isBlocking)
                {
                    syncCmd.CommandTimeout = 0;
                }
                else if (options is not null)
                {
                    syncCmd.CommandTimeout = options.CommandTimeoutSeconds;
                }

                var p = syncCmd.CreateParameter();
                p.ParameterName = "@Resource";
                p.Value = lockResource;
                syncCmd.Parameters.Add(p);

                var syncRes = syncCmd.ExecuteScalar();
                code = syncRes is int sc ? sc : Convert.ToInt32(syncRes, CultureInfo.InvariantCulture);
            }

            var elapsedMs = Stopwatch.GetElapsedTime(startTimestamp).TotalMilliseconds;
            if (code >= 0)
            {
                logger.LogInformation("Acquired SQL Server transaction-scoped lock for resource '{ResourceId}'.", resourceId);
                DistributedLockMetrics.RecordAcquisition(resourceId, DistributedLockMetrics.LockTypeTransaction, DistributedLockMetrics.StatusAcquired, SqlServerDistributedLockProvider.ProviderTag);
                DistributedLockMetrics.RecordWaitDuration(resourceId, DistributedLockMetrics.LockTypeTransaction, DistributedLockMetrics.StatusAcquired, elapsedMs, SqlServerDistributedLockProvider.ProviderTag);
                return Result<IDistributedLockHandle>.Success(SqlServerDistributedLockProvider.CreateTransactionLockHandle(resourceId));
            }

            var error = SqlServerDistributedLockProvider.MapFailureReturnCode(code, resourceId, isNonBlocking: !isBlocking, out var metricStatus);
            DistributedLockMetrics.RecordAcquisition(resourceId, DistributedLockMetrics.LockTypeTransaction, metricStatus, SqlServerDistributedLockProvider.ProviderTag);
            DistributedLockMetrics.RecordWaitDuration(resourceId, DistributedLockMetrics.LockTypeTransaction, metricStatus, elapsedMs, SqlServerDistributedLockProvider.ProviderTag);
            return error;
        }
        catch (SqlException ex) when (ex.Number == 1205)
        {
            logger.LogWarning(ex, "Transaction lock for resource '{ResourceId}' failed as a deadlock victim (error 1205).", resourceId);
            DistributedLockMetrics.RecordAcquisition(resourceId, DistributedLockMetrics.LockTypeTransaction, DistributedLockMetrics.StatusDeadlockVictim, SqlServerDistributedLockProvider.ProviderTag);
            return DistributedLockErrors.DeadlockVictim;
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            DistributedLockMetrics.RecordAcquisition(resourceId, DistributedLockMetrics.LockTypeTransaction, DistributedLockMetrics.StatusCanceled, SqlServerDistributedLockProvider.ProviderTag);
            return DistributedLockErrors.Canceled;
        }
    }
}
