// Copyright © Erickson Lopez. MIT License.
using System;
using System.Data;
using System.Data.Common;
using System.Diagnostics;
using System.Globalization;
using System.Security.Cryptography;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using EricksonLopez.DistributedLock.Abstractions;
using EricksonLopez.Result;
using Microsoft.Data.SqlClient;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;

namespace EricksonLopez.DistributedLock.SqlServer;

/// <summary>
/// Provides distributed locking capabilities backed by Microsoft SQL Server application locks.
/// </summary>
/// <remarks>
/// <para>
/// Consistency Boundary and Failure Model: Uses <c>sp_getapplock</c> / <c>sp_releaseapplock</c> scoped to the connected
/// SQL Server database (<c>@DbPrincipal = 'public'</c>). Contention, timeout (<c>-1</c>), cancellation (<c>-2</c>), deadlock
/// (<c>-3</c> or SQL error <c>1205</c>), and connection drops surface via <see cref="DistributedLockErrors"/>. SQL Server
/// application locks do not emit monotonic fencing tokens (<see cref="IDistributedLockHandle.FencingToken"/> is <see langword="null"/>).
/// </para>
/// <para>
/// Database Collation Sensitivity: Resource key comparisons in SQL Server are collation-sensitive.
/// On case-insensitive databases (such as <c>SQL_Latin1_General_CP1_CI_AS</c>), resource keys differing only
/// by casing resolve to the same underlying application lock resource. Enable <see cref="SqlServerLockOptions.NormalizeCase"/>
/// when using keys longer than 255 characters on case-insensitive databases to maintain consistent case-folding across SHA-256 hashing.
/// </para>
/// <para>
/// Lease and Session Semantics: Transaction-owner locks (<c>@LockOwner = 'Transaction'</c>) release on commit/rollback;
/// session-owner locks remain held until explicit release or connection close, monitored by optional keepalive probes (<c>SELECT 1</c>).
/// </para>
/// </remarks>
public sealed class SqlServerDistributedLockProvider : IDistributedLockProvider
{
    internal const string ProviderTag = "sqlserver";

    private readonly IDbTransaction? _transaction;
    private readonly IDbConnection? _connection;
    private readonly Func<DbConnection>? _connectionFactory;
    private readonly ILogger<SqlServerDistributedLockProvider> _logger;
    private readonly SqlServerLockOptions _options;

    /// <summary>
    /// Initializes a new instance of the <see cref="SqlServerDistributedLockProvider"/> class using an active database transaction.
    /// Locks acquired through this constructor use <c>@LockOwner = 'Transaction'</c> and release automatically upon commit or rollback.
    /// </summary>
    /// <param name="transaction">The active database transaction used for acquiring transaction-scoped application locks.</param>
    /// <param name="logger">The logger used to record diagnostic and telemetry information.</param>
    /// <param name="options">The configuration options for this provider, or <see langword="null"/> to use default options.</param>
    /// <exception cref="ArgumentNullException"><paramref name="transaction"/> or <paramref name="logger"/> is <see langword="null"/>.</exception>
    /// <exception cref="ArgumentException">The connection associated with <paramref name="transaction"/> is <see langword="null"/>.</exception>
    /// <exception cref="ArgumentOutOfRangeException"><paramref name="options"/> contains invalid settings.</exception>
    public SqlServerDistributedLockProvider(
        IDbTransaction transaction,
        ILogger<SqlServerDistributedLockProvider> logger,
        SqlServerLockOptions? options = null)
    {
        _transaction = transaction ?? throw new ArgumentNullException(nameof(transaction));
        _connection = transaction.Connection ?? throw new ArgumentException("The transaction connection cannot be null.", nameof(transaction));
        _logger = logger ?? throw new ArgumentNullException(nameof(logger));
        _options = options ?? new SqlServerLockOptions();
        _options.Validate();
    }

    /// <summary>
    /// Initializes a new instance of the <see cref="SqlServerDistributedLockProvider"/> class using an existing ambient database connection.
    /// Locks acquired through this constructor use <c>@LockOwner = 'Session'</c> and release explicitly when the returned handle is disposed,
    /// leaving the caller-owned connection open.
    /// </summary>
    /// <param name="connection">The open database connection used for acquiring session-scoped application locks.</param>
    /// <param name="logger">The logger used to record diagnostic and telemetry information.</param>
    /// <param name="options">The configuration options for this provider, or <see langword="null"/> to use default options.</param>
    /// <exception cref="ArgumentNullException"><paramref name="connection"/> or <paramref name="logger"/> is <see langword="null"/>.</exception>
    /// <exception cref="ArgumentOutOfRangeException"><paramref name="options"/> contains invalid settings.</exception>
    public SqlServerDistributedLockProvider(
        IDbConnection connection,
        ILogger<SqlServerDistributedLockProvider> logger,
        SqlServerLockOptions? options = null)
    {
        _connection = connection ?? throw new ArgumentNullException(nameof(connection));
        _logger = logger ?? throw new ArgumentNullException(nameof(logger));
        _options = options ?? new SqlServerLockOptions();
        _options.Validate();
    }

    /// <summary>
    /// Initializes a new instance of the <see cref="SqlServerDistributedLockProvider"/> class using a connection factory delegate.
    /// </summary>
    /// <param name="connectionFactory">The factory delegate that creates new database connections.</param>
    /// <param name="logger">The logger used to record diagnostic and telemetry information.</param>
    /// <param name="options">The configuration options for this provider, or <see langword="null"/> to use default options.</param>
    /// <exception cref="ArgumentNullException"><paramref name="connectionFactory"/> or <paramref name="logger"/> is <see langword="null"/>.</exception>
    /// <exception cref="ArgumentOutOfRangeException"><paramref name="options"/> contains invalid settings.</exception>
    public SqlServerDistributedLockProvider(
        Func<DbConnection> connectionFactory,
        ILogger<SqlServerDistributedLockProvider> logger,
        SqlServerLockOptions? options = null)
    {
        _connectionFactory = connectionFactory ?? throw new ArgumentNullException(nameof(connectionFactory));
        _logger = logger ?? throw new ArgumentNullException(nameof(logger));
        _options = options ?? new SqlServerLockOptions();
        _options.Validate();
    }

    /// <summary>
    /// Initializes a new instance of the <see cref="SqlServerDistributedLockProvider"/> class configured via <see cref="IOptions{TOptions}"/>.
    /// </summary>
    /// <param name="connectionFactory">The factory delegate that creates new database connections.</param>
    /// <param name="logger">The logger used to record diagnostic and telemetry information.</param>
    /// <param name="options">The options accessor containing provider configuration options.</param>
    /// <exception cref="ArgumentNullException"><paramref name="connectionFactory"/> or <paramref name="logger"/> is <see langword="null"/>.</exception>
    /// <exception cref="ArgumentOutOfRangeException"><paramref name="options"/> contains invalid settings.</exception>
    public SqlServerDistributedLockProvider(
        Func<DbConnection> connectionFactory,
        ILogger<SqlServerDistributedLockProvider> logger,
        IOptions<SqlServerLockOptions> options)
        : this(connectionFactory, logger, options?.Value)
    {
    }

    /// <inheritdoc />
    public async Task<Result<IAsyncDisposable>> TryAcquireAsync(
        string resourceId,
        CancellationToken cancellationToken = default)
    {
        var handleResult = await TryAcquireHandleAsync(resourceId, cancellationToken).ConfigureAwait(false);
        return handleResult.IsSuccess
            ? Result<IAsyncDisposable>.Success(handleResult.Value)
            : Result<IAsyncDisposable>.Failure(handleResult.Error);
    }

    /// <inheritdoc />
    public async Task<Result<IAsyncDisposable>> TryAcquireAsync(
        string resourceId,
        TimeSpan timeout,
        CancellationToken cancellationToken = default)
    {
        var handleResult = await TryAcquireHandleAsync(resourceId, timeout, cancellationToken).ConfigureAwait(false);
        return handleResult.IsSuccess
            ? Result<IAsyncDisposable>.Success(handleResult.Value)
            : Result<IAsyncDisposable>.Failure(handleResult.Error);
    }

    /// <inheritdoc />
    public async Task<Result<IAsyncDisposable>> AcquireAsync(
        string resourceId,
        CancellationToken cancellationToken = default)
    {
        var handleResult = await AcquireHandleAsync(resourceId, cancellationToken).ConfigureAwait(false);
        return handleResult.IsSuccess
            ? Result<IAsyncDisposable>.Success(handleResult.Value)
            : Result<IAsyncDisposable>.Failure(handleResult.Error);
    }

    /// <summary>
    /// Acquires a distributed lock for the specified resource, blocking until granted or timeout expires.
    /// </summary>
    /// <param name="resourceId">The unique identifier of the resource to lock.</param>
    /// <param name="timeout">The maximum duration to wait for the lock.</param>
    /// <param name="cancellationToken">A token to cancel the asynchronous operation.</param>
    /// <returns>A result containing an <see cref="IAsyncDisposable"/> lock handle if acquired; otherwise, the acquisition error.</returns>
    public async Task<Result<IAsyncDisposable>> AcquireAsync(
        string resourceId,
        TimeSpan timeout,
        CancellationToken cancellationToken = default)
    {
        var handleResult = await AcquireHandleAsync(resourceId, timeout, cancellationToken).ConfigureAwait(false);
        return handleResult.IsSuccess
            ? Result<IAsyncDisposable>.Success(handleResult.Value)
            : Result<IAsyncDisposable>.Failure(handleResult.Error);
    }

    /// <inheritdoc />
    public Task<Result<IDistributedLockHandle>> TryAcquireHandleAsync(
        string resourceId,
        CancellationToken cancellationToken = default)
    {
        DistributedLockExtensions.ValidateResourceId(resourceId);
        return ExecuteAcquireCoreAsync(resourceId, TimeSpan.Zero, isNonBlocking: true, cancellationToken);
    }

    /// <inheritdoc />
    public Task<Result<IDistributedLockHandle>> TryAcquireHandleAsync(
        string resourceId,
        TimeSpan timeout,
        CancellationToken cancellationToken = default)
    {
        DistributedLockExtensions.ValidateResourceId(resourceId);
        DistributedLockExtensions.ValidateTimeout(timeout);
        return ExecuteAcquireCoreAsync(resourceId, timeout, isNonBlocking: false, cancellationToken);
    }

    /// <inheritdoc />
    public Task<Result<IDistributedLockHandle>> AcquireHandleAsync(
        string resourceId,
        CancellationToken cancellationToken = default)
    {
        DistributedLockExtensions.ValidateResourceId(resourceId);
        return ExecuteAcquireCoreAsync(resourceId, Timeout.InfiniteTimeSpan, isNonBlocking: false, cancellationToken);
    }

    /// <inheritdoc cref="IDistributedLockProvider.AcquireHandleAsync(string, TimeSpan, CancellationToken)" />
    public Task<Result<IDistributedLockHandle>> AcquireHandleAsync(
        string resourceId,
        TimeSpan timeout,
        CancellationToken cancellationToken = default)
        => TryAcquireHandleAsync(resourceId, timeout, cancellationToken);

    private string GetScopeTag()
    {
        if (_connectionFactory is not null)
        {
            return DistributedLockMetrics.LockTypeSession;
        }

        return _transaction is not null ? DistributedLockMetrics.LockTypeTransaction : DistributedLockMetrics.LockTypeAmbient;
    }

    private async Task<Result<IDistributedLockHandle>> ExecuteAcquireCoreAsync(
        string resourceId,
        TimeSpan timeout,
        bool isNonBlocking,
        CancellationToken cancellationToken)
    {
        var scopeTag = GetScopeTag();
        if (cancellationToken.IsCancellationRequested)
        {
            DistributedLockMetrics.RecordAcquisition(resourceId, scopeTag, DistributedLockMetrics.StatusCanceled, ProviderTag);
            return DistributedLockErrors.Canceled;
        }

        var lockResource = NormalizeResourceKey(resourceId, _options.NormalizeCase);
        var stopwatch = Stopwatch.StartNew();

        if (_connectionFactory is not null)
        {
            var connection = _connectionFactory();
            var ownershipTransferred = false;
            try
            {
                if (connection.State != ConnectionState.Open)
                {
                    await connection.OpenAsync(cancellationToken).ConfigureAwait(false);
                }

                var returnCode = await ExecuteChunkedGetAppLockAsync(connection, transaction: null, lockResource, "Session", timeout, isNonBlocking, stopwatch, cancellationToken).ConfigureAwait(false);
                var elapsedMs = stopwatch.Elapsed.TotalMilliseconds;

                if (returnCode >= 0)
                {
                    ownershipTransferred = true;
                    _logger.LogInformation("Successfully acquired SQL Server session lock for resource '{ResourceId}'.", resourceId);
                    DistributedLockMetrics.RecordAcquisition(resourceId, DistributedLockMetrics.LockTypeSession, DistributedLockMetrics.StatusAcquired, ProviderTag);
                    DistributedLockMetrics.RecordWaitDuration(resourceId, DistributedLockMetrics.LockTypeSession, DistributedLockMetrics.StatusAcquired, elapsedMs, ProviderTag);
                    return Result<IDistributedLockHandle>.Success(
                        new SqlServerDistributedLockHandle(connection, lockResource, resourceId, "Session", _logger, _options.KeepaliveCadence, _options.CommandTimeoutSeconds));
                }

                var error = MapFailureReturnCode(returnCode, resourceId, isNonBlocking, out var metricStatus);
                DistributedLockMetrics.RecordAcquisition(resourceId, DistributedLockMetrics.LockTypeSession, metricStatus, ProviderTag);
                DistributedLockMetrics.RecordWaitDuration(resourceId, DistributedLockMetrics.LockTypeSession, metricStatus, elapsedMs, ProviderTag);
                return error;
            }
            catch (SqlException ex) when (ex.Number == 1205)
            {
                _logger.LogWarning(ex, "SQL Server session lock request for resource '{ResourceId}' failed as a deadlock victim (error 1205).", resourceId);
                DistributedLockMetrics.RecordAcquisition(resourceId, DistributedLockMetrics.LockTypeSession, DistributedLockMetrics.StatusDeadlockVictim, ProviderTag);
                return DistributedLockErrors.DeadlockVictim;
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
            {
                DistributedLockMetrics.RecordAcquisition(resourceId, DistributedLockMetrics.LockTypeSession, DistributedLockMetrics.StatusCanceled, ProviderTag);
                return DistributedLockErrors.Canceled;
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "Unexpected error acquiring SQL Server session lock for resource '{ResourceId}'.", resourceId);
                DistributedLockMetrics.RecordAcquisition(resourceId, DistributedLockMetrics.LockTypeSession, DistributedLockMetrics.StatusError, ProviderTag);
                throw;
            }
            finally
            {
                if (!ownershipTransferred)
                {
                    await connection.DisposeAsync().ConfigureAwait(false);
                }
            }
        }

        if (_transaction is not null && _transaction.Connection is null)
        {
            throw new InvalidOperationException("The active database transaction has already been committed, rolled back, or disposed.");
        }

        var ambientOwner = _transaction is not null ? "Transaction" : "Session";
        try
        {
            var returnCode = await ExecuteChunkedGetAppLockAsync(_connection!, _transaction, lockResource, ambientOwner, timeout, isNonBlocking, stopwatch, cancellationToken).ConfigureAwait(false);
            var elapsedMs = stopwatch.Elapsed.TotalMilliseconds;

            if (returnCode >= 0)
            {
                _logger.LogInformation("Successfully acquired SQL Server {Scope} lock for resource '{ResourceId}'.", scopeTag, resourceId);
                DistributedLockMetrics.RecordAcquisition(resourceId, scopeTag, DistributedLockMetrics.StatusAcquired, ProviderTag);
                DistributedLockMetrics.RecordWaitDuration(resourceId, scopeTag, DistributedLockMetrics.StatusAcquired, elapsedMs, ProviderTag);

                IDistributedLockHandle handle = _transaction is not null
                    ? new SqlServerTransactionLockHandle(resourceId)
                    : new SqlServerAmbientSessionLockHandle(_connection!, lockResource, resourceId, _options.CommandTimeoutSeconds, _logger);

                return Result<IDistributedLockHandle>.Success(handle);
            }

            var error = MapFailureReturnCode(returnCode, resourceId, isNonBlocking, out var metricStatus);
            DistributedLockMetrics.RecordAcquisition(resourceId, scopeTag, metricStatus, ProviderTag);
            DistributedLockMetrics.RecordWaitDuration(resourceId, scopeTag, metricStatus, elapsedMs, ProviderTag);
            return error;
        }
        catch (SqlException ex) when (ex.Number == 1205)
        {
            _logger.LogWarning(ex, "SQL Server {Scope} lock request for resource '{ResourceId}' failed as a deadlock victim (error 1205).", scopeTag, resourceId);
            DistributedLockMetrics.RecordAcquisition(resourceId, scopeTag, DistributedLockMetrics.StatusDeadlockVictim, ProviderTag);
            return DistributedLockErrors.DeadlockVictim;
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            DistributedLockMetrics.RecordAcquisition(resourceId, scopeTag, DistributedLockMetrics.StatusCanceled, ProviderTag);
            return DistributedLockErrors.Canceled;
        }
        catch (Exception ex)
        {
            _logger.LogError(ex, "Unexpected error acquiring SQL Server {Scope} lock for resource '{ResourceId}'.", scopeTag, resourceId);
            DistributedLockMetrics.RecordAcquisition(resourceId, scopeTag, DistributedLockMetrics.StatusError, ProviderTag);
            throw;
        }
    }

    internal static Error MapFailureReturnCode(int returnCode, string resourceId, bool isNonBlocking, out string metricStatus)
    {
        switch (returnCode)
        {
            case -1:
                if (isNonBlocking)
                {
                    metricStatus = DistributedLockMetrics.StatusAlreadyHeld;
                    return DistributedLockErrors.LockAlreadyHeld;
                }

                metricStatus = DistributedLockMetrics.StatusTimeout;
                return DistributedLockErrors.Timeout;

            case -2:
                metricStatus = DistributedLockMetrics.StatusCanceled;
                return DistributedLockErrors.Canceled;

            case -3:
                metricStatus = DistributedLockMetrics.StatusDeadlockVictim;
                return DistributedLockErrors.DeadlockVictim;

            default:
                throw new InvalidOperationException(
                    $"SQL Server sp_getapplock returned error code {returnCode} (parameter validation or transaction context error) for resource '{resourceId}'.");
        }
    }

    private async Task<int> ExecuteChunkedGetAppLockAsync(
        IDbConnection connection,
        IDbTransaction? transaction,
        string lockResource,
        string lockOwner,
        TimeSpan timeout,
        bool isNonBlocking,
        Stopwatch stopwatch,
        CancellationToken cancellationToken)
    {
        if (isNonBlocking || timeout == TimeSpan.Zero)
        {
            return await ExecuteGetAppLockAsync(connection, transaction, lockResource, lockOwner, 0, cancellationToken).ConfigureAwait(false);
        }

        if (timeout == Timeout.InfiniteTimeSpan)
        {
            return await ExecuteGetAppLockAsync(connection, transaction, lockResource, lockOwner, -1, cancellationToken).ConfigureAwait(false);
        }

        while (true)
        {
            var remaining = timeout - stopwatch.Elapsed;
            if (remaining <= TimeSpan.Zero)
            {
                return -1;
            }

            var chunkMs = remaining.TotalMilliseconds > int.MaxValue
                ? int.MaxValue
                : Math.Max(1, (int)Math.Ceiling(remaining.TotalMilliseconds));

            var chunkStart = Stopwatch.GetTimestamp();
            var code = await ExecuteGetAppLockAsync(connection, transaction, lockResource, lockOwner, chunkMs, cancellationToken).ConfigureAwait(false);
            var chunkElapsed = Stopwatch.GetElapsedTime(chunkStart);
            if (code != -1 || stopwatch.Elapsed >= timeout || chunkElapsed < TimeSpan.FromMilliseconds(chunkMs * 0.5))
            {
                return code;
            }
        }
    }

    private async Task<int> ExecuteGetAppLockAsync(
        IDbConnection connection,
        IDbTransaction? transaction,
        string lockResource,
        string lockOwner,
        int timeoutMs,
        CancellationToken cancellationToken)
    {
        const string sql = """
            DECLARE @res INT;
            EXEC @res = sys.sp_getapplock 
                @Resource = @Resource, 
                @LockMode = 'Exclusive', 
                @LockOwner = @LockOwner, 
                @LockTimeout = @LockTimeout;
            SELECT @res;
            """;

        var cmdTimeout = timeoutMs < 0
            ? 0
            : Math.Max(_options.CommandTimeoutSeconds, (int)Math.Min(int.MaxValue - 15, Math.Ceiling(timeoutMs / 1000.0)) + 15);

        if (connection is DbConnection dbConnection && (transaction is null || transaction is DbTransaction))
        {
            await using var command = dbConnection.CreateCommand();
            if (transaction is DbTransaction dbTransaction)
            {
                command.Transaction = dbTransaction;
            }

            command.CommandText = sql;
            command.CommandTimeout = cmdTimeout;

            AddGetAppLockParameters(command, lockResource, lockOwner, timeoutMs);

            var result = await command.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false);
            return result is int code ? code : Convert.ToInt32(result, CultureInfo.InvariantCulture);
        }

        using var syncCommand = connection.CreateCommand();
        if (transaction is not null)
        {
            syncCommand.Transaction = transaction;
        }

        syncCommand.CommandText = sql;
        syncCommand.CommandTimeout = cmdTimeout;

        AddGetAppLockParameters(syncCommand, lockResource, lockOwner, timeoutMs);

        var syncResult = syncCommand.ExecuteScalar();
        return syncResult is int syncCode ? syncCode : Convert.ToInt32(syncResult, CultureInfo.InvariantCulture);
    }

    private static void AddGetAppLockParameters(IDbCommand command, string lockResource, string lockOwner, int timeoutMs)
    {
        var pResource = command.CreateParameter();
        pResource.ParameterName = "@Resource";
        pResource.Value = lockResource;
        command.Parameters.Add(pResource);

        var pOwner = command.CreateParameter();
        pOwner.ParameterName = "@LockOwner";
        pOwner.Value = lockOwner;
        command.Parameters.Add(pOwner);

        var pTimeout = command.CreateParameter();
        pTimeout.ParameterName = "@LockTimeout";
        pTimeout.Value = timeoutMs;
        command.Parameters.Add(pTimeout);
    }

    internal static string NormalizeResourceKey(string resourceId, bool normalizeCase)
    {
        if (normalizeCase)
        {
            resourceId = resourceId.ToUpperInvariant();
        }

        if (resourceId.Length <= 255)
        {
            return resourceId;
        }

        var utf8Bytes = Encoding.UTF8.GetBytes(resourceId);
        Span<byte> hash = stackalloc byte[32];
        SHA256.HashData(utf8Bytes, hash);
        return Convert.ToHexString(hash);
    }

    internal static IDistributedLockHandle CreateTransactionLockHandle(string resourceId)
        => new SqlServerTransactionLockHandle(resourceId);

    private sealed class SqlServerTransactionLockHandle : IDistributedLockHandle
    {
        private readonly long _startTimestamp = Stopwatch.GetTimestamp();
        private int _disposed;

        public SqlServerTransactionLockHandle(string resourceId)
        {
            ResourceId = resourceId;
            LockId = DistributedLockExtensions.ComputeDeterministicLockId(resourceId);
        }

        public string ResourceId { get; }
        public long LockId { get; }
        public CancellationToken HandleLostToken => CancellationToken.None;

        public ValueTask DisposeAsync()
        {
            if (Interlocked.Exchange(ref _disposed, 1) == 0)
            {
                DistributedLockMetrics.RecordHoldDuration(ResourceId, DistributedLockMetrics.LockTypeTransaction, Stopwatch.GetElapsedTime(_startTimestamp).TotalMilliseconds, ProviderTag);
            }

            return ValueTask.CompletedTask;
        }
    }

    private sealed class SqlServerAmbientSessionLockHandle : IDistributedLockHandle
    {
        private readonly IDbConnection _connection;
        private readonly string _lockResource;
        private readonly int _commandTimeoutSeconds;
        private readonly ILogger _logger;
        private readonly long _startTimestamp = Stopwatch.GetTimestamp();
        private int _disposed;

        public SqlServerAmbientSessionLockHandle(
            IDbConnection connection,
            string lockResource,
            string resourceId,
            int commandTimeoutSeconds,
            ILogger logger)
        {
            _connection = connection;
            _lockResource = lockResource;
            ResourceId = resourceId;
            LockId = DistributedLockExtensions.ComputeDeterministicLockId(resourceId);
            _commandTimeoutSeconds = commandTimeoutSeconds;
            _logger = logger;
        }

        public string ResourceId { get; }
        public long LockId { get; }
        public CancellationToken HandleLostToken => CancellationToken.None;

        public async ValueTask DisposeAsync()
        {
            if (Interlocked.Exchange(ref _disposed, 1) != 0)
            {
                return;
            }

            const string releaseSql = "EXEC @Result = sys.sp_releaseapplock @Resource = @Resource, @LockOwner = 'Session';";

            try
            {
                if (_connection.State == ConnectionState.Open)
                {
                    if (_connection is DbConnection dbConn)
                    {
                        await using var cmd = dbConn.CreateCommand();
                        cmd.CommandText = releaseSql;
                        cmd.CommandTimeout = _commandTimeoutSeconds;
                        var pOut = cmd.CreateParameter();
                        pOut.ParameterName = "@Result";
                        pOut.DbType = DbType.Int32;
                        pOut.Direction = ParameterDirection.Output;
                        cmd.Parameters.Add(pOut);
                        var pRes = cmd.CreateParameter();
                        pRes.ParameterName = "@Resource";
                        pRes.Value = _lockResource;
                        cmd.Parameters.Add(pRes);
                        await cmd.ExecuteNonQueryAsync().ConfigureAwait(false);
                    }
                    else
                    {
                        using var syncCmd = _connection.CreateCommand();
                        syncCmd.CommandText = releaseSql;
                        syncCmd.CommandTimeout = _commandTimeoutSeconds;
                        var pOut = syncCmd.CreateParameter();
                        pOut.ParameterName = "@Result";
                        pOut.DbType = DbType.Int32;
                        pOut.Direction = ParameterDirection.Output;
                        syncCmd.Parameters.Add(pOut);
                        var pRes = syncCmd.CreateParameter();
                        pRes.ParameterName = "@Resource";
                        pRes.Value = _lockResource;
                        syncCmd.Parameters.Add(pRes);
                        syncCmd.ExecuteNonQuery();
                    }
                }
            }
            catch (Exception ex)
            {
                _logger.LogWarning(ex, "Error releasing ambient SQL Server session lock for resource '{ResourceId}'.", ResourceId);
            }
            finally
            {
                DistributedLockMetrics.RecordHoldDuration(ResourceId, DistributedLockMetrics.LockTypeAmbient, Stopwatch.GetElapsedTime(_startTimestamp).TotalMilliseconds, ProviderTag);
            }
        }
    }
}
