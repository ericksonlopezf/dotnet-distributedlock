// Copyright © Erickson Lopez. MIT License.
using System;
using System.Buffers;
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
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using Oracle.ManagedDataAccess.Client;

namespace EricksonLopez.DistributedLock.Oracle;

/// <summary>
/// Provides distributed locks backed by Oracle Database's <c>DBMS_LOCK</c> package.
/// </summary>
/// <remarks>
/// <para>
/// Consistency Boundary and Failure Model: Locks are serialized inside Oracle Database <c>DBMS_LOCK</c> on the
/// connected database/RAC lock manager. Contention, timeout (status <c>1</c>), deadlock (status <c>2</c> or <c>ORA-00060</c>),
/// cancellation, and connection drops surface via <see cref="DistributedLockErrors"/>. Monotonic fencing tokens are not emitted
/// (<see cref="IDistributedLockHandle.FencingToken"/> is <see langword="null"/>).
/// </para>
/// <para>
/// Uses <c>DBMS_LOCK.ALLOCATE_UNIQUE_AUTONOMOUS</c> so lock handle allocation runs inside an isolated autonomous
/// transaction and never executes an implicit <c>COMMIT</c> on active user transactions.
/// </para>
/// <para>
/// Catalog Retention Notice: Oracle stores allocated lock descriptors in <c>SYS.DBMS_LOCK_ALLOCATED</c>
/// (default expiration 10 days). Prefer bounded or low-cardinality resource names on high-throughput Oracle systems
/// to prevent <c>SYSTEM</c> tablespace growth.
/// </para>
/// <para>
/// Lease and Session Semantics: Transaction-scoped locks set <c>release_on_commit =&gt; TRUE</c>; session locks
/// remain held until <c>DBMS_LOCK.RELEASE</c> or session close, with optional keepalive probes (<c>SELECT 1 FROM DUAL</c>)
/// canceling <see cref="IDistributedLockHandle.HandleLostToken"/> on session failure.
/// </para>
/// </remarks>
public sealed class OracleDistributedLockProvider : IDistributedLockProvider
{
    internal const string ProviderTag = "oracle";
    internal const int MaxWaitSeconds = 32767;

    private readonly IDbTransaction? _transaction;
    private readonly IDbConnection? _connection;
    private readonly Func<DbConnection>? _connectionFactory;
    private readonly ILogger<OracleDistributedLockProvider> _logger;
    private readonly OracleLockOptions _options;

    /// <summary>
    /// Initializes a new instance of the <see cref="OracleDistributedLockProvider"/> class using an active database transaction.
    /// Locks acquired through this constructor specify <c>release_on_commit =&gt; TRUE</c> and release automatically on commit or rollback.
    /// </summary>
    /// <param name="transaction">The active database transaction used for transaction-scoped locks.</param>
    /// <param name="logger">The logger used for recording diagnostic and lifecycle events.</param>
    /// <param name="options">The configuration options for lock acquisition and keepalive.</param>
    /// <exception cref="ArgumentNullException"><paramref name="transaction"/> or <paramref name="logger"/> is <see langword="null"/>.</exception>
    /// <exception cref="ArgumentException">The connection associated with <paramref name="transaction"/> is <see langword="null"/>.</exception>
    /// <exception cref="ArgumentOutOfRangeException"><paramref name="options"/> contains invalid settings.</exception>
    public OracleDistributedLockProvider(
        IDbTransaction transaction,
        ILogger<OracleDistributedLockProvider> logger,
        OracleLockOptions? options = null)
    {
        _transaction = transaction ?? throw new ArgumentNullException(nameof(transaction));
        _connection = transaction.Connection ?? throw new ArgumentException("The transaction connection cannot be null.", nameof(transaction));
        _logger = logger ?? throw new ArgumentNullException(nameof(logger));
        _options = options ?? new OracleLockOptions();
        _options.Validate();
    }

    /// <summary>
    /// Initializes a new instance of the <see cref="OracleDistributedLockProvider"/> class using an existing ambient database connection.
    /// Locks acquired through this constructor specify <c>release_on_commit =&gt; FALSE</c> and release explicitly via <c>DBMS_LOCK.RELEASE</c>
    /// when the returned handle is disposed, leaving the caller-owned connection open.
    /// </summary>
    /// <param name="connection">The database connection used for ambient session locks.</param>
    /// <param name="logger">The logger used for recording diagnostic and lifecycle events.</param>
    /// <param name="options">The configuration options for lock acquisition and keepalive.</param>
    /// <exception cref="ArgumentNullException"><paramref name="connection"/> or <paramref name="logger"/> is <see langword="null"/>.</exception>
    /// <exception cref="ArgumentOutOfRangeException"><paramref name="options"/> contains invalid settings.</exception>
    public OracleDistributedLockProvider(
        IDbConnection connection,
        ILogger<OracleDistributedLockProvider> logger,
        OracleLockOptions? options = null)
    {
        _connection = connection ?? throw new ArgumentNullException(nameof(connection));
        _logger = logger ?? throw new ArgumentNullException(nameof(logger));
        _options = options ?? new OracleLockOptions();
        _options.Validate();
    }

    /// <summary>
    /// Initializes a new instance of the <see cref="OracleDistributedLockProvider"/> class using a connection factory for dedicated sessions.
    /// </summary>
    /// <param name="connectionFactory">The delegate producing dedicated database connections per lock handle.</param>
    /// <param name="logger">The logger used for recording diagnostic and lifecycle events.</param>
    /// <param name="options">The configuration options for lock acquisition and keepalive.</param>
    /// <exception cref="ArgumentNullException"><paramref name="connectionFactory"/> or <paramref name="logger"/> is <see langword="null"/>.</exception>
    /// <exception cref="ArgumentOutOfRangeException"><paramref name="options"/> contains invalid settings.</exception>
    public OracleDistributedLockProvider(
        Func<DbConnection> connectionFactory,
        ILogger<OracleDistributedLockProvider> logger,
        OracleLockOptions? options = null)
    {
        _connectionFactory = connectionFactory ?? throw new ArgumentNullException(nameof(connectionFactory));
        _logger = logger ?? throw new ArgumentNullException(nameof(logger));
        _options = options ?? new OracleLockOptions();
        _options.Validate();
    }

    /// <summary>
    /// Initializes a new instance of the <see cref="OracleDistributedLockProvider"/> class configured via options snapshot.
    /// </summary>
    /// <param name="connectionFactory">The delegate producing dedicated database connections per lock handle.</param>
    /// <param name="logger">The logger used for recording diagnostic and lifecycle events.</param>
    /// <param name="options">The configuration options accessor.</param>
    /// <exception cref="ArgumentNullException"><paramref name="connectionFactory"/> or <paramref name="logger"/> is <see langword="null"/>.</exception>
    /// <exception cref="ArgumentOutOfRangeException"><paramref name="options"/> contains invalid settings.</exception>
    public OracleDistributedLockProvider(
        Func<DbConnection> connectionFactory,
        ILogger<OracleDistributedLockProvider> logger,
        IOptions<OracleLockOptions> options)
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
    /// <returns>A result containing an <see cref="IAsyncDisposable"/> handle if acquired; otherwise, the acquisition error.</returns>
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

        var lockName = NormalizeLockName(resourceId);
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

                var (status, lockHandle) = await ExecuteChunkedRequestAsync(connection, lockName, timeout, isNonBlocking, releaseOnCommit: false, stopwatch, cancellationToken).ConfigureAwait(false);
                var elapsedMs = stopwatch.Elapsed.TotalMilliseconds;

                if (IsAcquiredStatus(status))
                {
                    ownershipTransferred = true;
                    _logger.LogInformation("Successfully acquired Oracle session lock for resource '{ResourceId}'.", resourceId);
                    DistributedLockMetrics.RecordAcquisition(resourceId, DistributedLockMetrics.LockTypeSession, DistributedLockMetrics.StatusAcquired, ProviderTag);
                    DistributedLockMetrics.RecordWaitDuration(resourceId, DistributedLockMetrics.LockTypeSession, DistributedLockMetrics.StatusAcquired, elapsedMs, ProviderTag);
                    return Result<IDistributedLockHandle>.Success(
                        new OracleDistributedLockHandle(connection, lockHandle!, resourceId, _logger, _options.KeepaliveCadence, _options.CommandTimeoutSeconds));
                }

                var error = MapFailureStatus(status, resourceId, isNonBlocking, out var metricStatus);
                DistributedLockMetrics.RecordAcquisition(resourceId, DistributedLockMetrics.LockTypeSession, metricStatus, ProviderTag);
                DistributedLockMetrics.RecordWaitDuration(resourceId, DistributedLockMetrics.LockTypeSession, metricStatus, elapsedMs, ProviderTag);
                return error;
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
            {
                DistributedLockMetrics.RecordAcquisition(resourceId, DistributedLockMetrics.LockTypeSession, DistributedLockMetrics.StatusCanceled, ProviderTag);
                return DistributedLockErrors.Canceled;
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "Unexpected error acquiring Oracle lock for resource '{ResourceId}'.", resourceId);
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

        var releaseOnCommit = _transaction is not null;
        try
        {
            var (status, lockHandle) = await ExecuteChunkedRequestAsync(_connection!, lockName, timeout, isNonBlocking, releaseOnCommit, stopwatch, cancellationToken).ConfigureAwait(false);
            var elapsedMs = stopwatch.Elapsed.TotalMilliseconds;

            if (IsAcquiredStatus(status))
            {
                _logger.LogInformation("Successfully acquired Oracle {Scope} lock for resource '{ResourceId}'.", scopeTag, resourceId);
                DistributedLockMetrics.RecordAcquisition(resourceId, scopeTag, DistributedLockMetrics.StatusAcquired, ProviderTag);
                DistributedLockMetrics.RecordWaitDuration(resourceId, scopeTag, DistributedLockMetrics.StatusAcquired, elapsedMs, ProviderTag);

                IDistributedLockHandle handle = _transaction is not null
                    ? new OracleTransactionLockHandle(resourceId)
                    : new OracleAmbientSessionLockHandle(_connection!, lockHandle!, resourceId, _options.CommandTimeoutSeconds, _logger);

                return Result<IDistributedLockHandle>.Success(handle);
            }

            var error = MapFailureStatus(status, resourceId, isNonBlocking, out var metricStatus);
            DistributedLockMetrics.RecordAcquisition(resourceId, scopeTag, metricStatus, ProviderTag);
            DistributedLockMetrics.RecordWaitDuration(resourceId, scopeTag, metricStatus, elapsedMs, ProviderTag);
            return error;
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            DistributedLockMetrics.RecordAcquisition(resourceId, scopeTag, DistributedLockMetrics.StatusCanceled, ProviderTag);
            return DistributedLockErrors.Canceled;
        }
        catch (Exception ex)
        {
            _logger.LogError(ex, "Unexpected error acquiring Oracle {Scope} lock for resource '{ResourceId}'.", scopeTag, resourceId);
            DistributedLockMetrics.RecordAcquisition(resourceId, scopeTag, DistributedLockMetrics.StatusError, ProviderTag);
            throw;
        }
    }

    internal static bool IsAcquiredStatus(int status) => status is 0 or 4;

    internal static Error MapFailureStatus(int status, string resourceId, bool isNonBlocking, out string metricStatus)
    {
        switch (status)
        {
            case 1:
                if (isNonBlocking)
                {
                    metricStatus = DistributedLockMetrics.StatusAlreadyHeld;
                    return DistributedLockErrors.LockAlreadyHeld;
                }

                metricStatus = DistributedLockMetrics.StatusTimeout;
                return DistributedLockErrors.Timeout;

            case 2:
                metricStatus = DistributedLockMetrics.StatusDeadlockVictim;
                return DistributedLockErrors.DeadlockVictim;

            case 3:
                throw new InvalidOperationException(
                    $"Oracle DBMS_LOCK.REQUEST returned status 3 (parameter error) for resource '{resourceId}'.");

            case 5:
                throw new InvalidOperationException(
                    $"Oracle DBMS_LOCK.REQUEST returned status 5 (illegal lock handle) for resource '{resourceId}'.");

            default:
                throw new InvalidOperationException(
                    $"Oracle DBMS_LOCK.REQUEST returned unexpected status code {status} for resource '{resourceId}'.");
        }
    }

    private async Task<(int Status, string? LockHandle)> ExecuteChunkedRequestAsync(
        IDbConnection connection,
        string lockName,
        TimeSpan timeout,
        bool isNonBlocking,
        bool releaseOnCommit,
        Stopwatch stopwatch,
        CancellationToken cancellationToken)
    {
        if (isNonBlocking || timeout == TimeSpan.Zero)
        {
            return await ExecuteRequestLockAsync(connection, lockName, 0, releaseOnCommit, cancellationToken).ConfigureAwait(false);
        }

        var isInfinite = timeout == Timeout.InfiniteTimeSpan;
        while (true)
        {
            int chunkSeconds;
            if (isInfinite)
            {
                chunkSeconds = MaxWaitSeconds;
            }
            else
            {
                var remaining = timeout - stopwatch.Elapsed;
                if (remaining <= TimeSpan.Zero)
                {
                    return (1, null);
                }

                chunkSeconds = Math.Max(1, (int)Math.Ceiling(Math.Min(remaining.TotalSeconds, MaxWaitSeconds)));
            }

            var chunkStart = Stopwatch.GetTimestamp();
            var res = await ExecuteRequestLockAsync(connection, lockName, chunkSeconds, releaseOnCommit, cancellationToken).ConfigureAwait(false);
            var chunkElapsed = Stopwatch.GetElapsedTime(chunkStart);
            if (res.Status != 1 || chunkElapsed < TimeSpan.FromSeconds(chunkSeconds * 0.5))
            {
                return res;
            }
        }
    }

    private async Task<(int Status, string LockHandle)> ExecuteRequestLockAsync(
        IDbConnection connection,
        string lockName,
        int timeoutSeconds,
        bool releaseOnCommit,
        CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();

        var releaseOnCommitLiteral = releaseOnCommit ? "TRUE" : "FALSE";
        var sql = $"""
            DECLARE
                v_handle VARCHAR2(128);
                v_res INTEGER;
            BEGIN
                DBMS_LOCK.ALLOCATE_UNIQUE_AUTONOMOUS(:LockName, v_handle);
                :OutHandle := v_handle;
                v_res := DBMS_LOCK.REQUEST(v_handle, 6, :Timeout, {releaseOnCommitLiteral});
                :OutStatus := v_res;
            END;
            """;

        var cmdTimeout = timeoutSeconds < 0 || timeoutSeconds >= int.MaxValue - 15
            ? 0
            : Math.Max(_options.CommandTimeoutSeconds, timeoutSeconds + 15);

        if (connection is DbConnection dbConnection && (_transaction is null || _transaction is DbTransaction))
        {
            await using var cmd = dbConnection.CreateCommand();
            if (_transaction is DbTransaction dbTran)
            {
                cmd.Transaction = dbTran;
            }

            cmd.CommandText = sql;
            cmd.CommandTimeout = cmdTimeout;
            if (cmd is OracleCommand oracleCmd)
            {
                oracleCmd.BindByName = true;
            }

            BindRequestParameters(cmd, lockName, timeoutSeconds, out var pOutHandle, out var pOutStatus);
            await cmd.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);

            var status = pOutStatus.Value is int s ? s : Convert.ToInt32(pOutStatus.Value, CultureInfo.InvariantCulture);
            var handle = pOutHandle.Value?.ToString() ?? string.Empty;
            return (status, handle);
        }

        using var syncCmd = connection.CreateCommand();
        if (_transaction is not null)
        {
            syncCmd.Transaction = _transaction;
        }

        syncCmd.CommandText = sql;
        syncCmd.CommandTimeout = cmdTimeout;
        if (syncCmd is OracleCommand syncOracleCmd)
        {
            syncOracleCmd.BindByName = true;
        }

        BindRequestParameters(syncCmd, lockName, timeoutSeconds, out var syncPOutHandle, out var syncPOutStatus);
        syncCmd.ExecuteNonQuery();

        var syncStatus = syncPOutStatus.Value is int ss ? ss : Convert.ToInt32(syncPOutStatus.Value, CultureInfo.InvariantCulture);
        var syncHandle = syncPOutHandle.Value?.ToString() ?? string.Empty;
        return (syncStatus, syncHandle);
    }

    private static void BindRequestParameters(
        IDbCommand cmd,
        string lockName,
        int timeoutSeconds,
        out IDbDataParameter pOutHandle,
        out IDbDataParameter pOutStatus)
    {
        var pName = cmd.CreateParameter();
        pName.ParameterName = "LockName";
        pName.DbType = DbType.String;
        pName.Value = lockName;
        cmd.Parameters.Add(pName);

        pOutHandle = cmd.CreateParameter();
        pOutHandle.ParameterName = "OutHandle";
        pOutHandle.Direction = ParameterDirection.Output;
        pOutHandle.DbType = DbType.String;
        pOutHandle.Size = 128;
        cmd.Parameters.Add(pOutHandle);

        var pTimeout = cmd.CreateParameter();
        pTimeout.ParameterName = "Timeout";
        pTimeout.DbType = DbType.Int32;
        pTimeout.Value = timeoutSeconds;
        cmd.Parameters.Add(pTimeout);

        pOutStatus = cmd.CreateParameter();
        pOutStatus.ParameterName = "OutStatus";
        pOutStatus.Direction = ParameterDirection.Output;
        pOutStatus.DbType = DbType.Int32;
        cmd.Parameters.Add(pOutStatus);
    }

    internal static string NormalizeLockName(string resourceId)
    {
        // Oracle DBMS_LOCK lockname is VARCHAR2(128 BYTE) and reserves the 'ORA$' prefix for internal Oracle locks (ORA-20000).
        if (!resourceId.StartsWith("ORA$", StringComparison.OrdinalIgnoreCase)
            && Encoding.UTF8.GetByteCount(resourceId) <= 128)
        {
            return resourceId;
        }

        var bytes = Encoding.UTF8.GetBytes(resourceId);
        Span<byte> hash = stackalloc byte[32];
        SHA256.HashData(bytes, hash);
        return Convert.ToHexString(hash);
    }

    internal static IDistributedLockHandle CreateTransactionLockHandle(string resourceId)
        => new OracleTransactionLockHandle(resourceId);

    private sealed class OracleTransactionLockHandle : IDistributedLockHandle
    {
        private readonly long _startTimestamp = Stopwatch.GetTimestamp();
        private int _disposed;

        public OracleTransactionLockHandle(string resourceId)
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

    private sealed class OracleAmbientSessionLockHandle : IDistributedLockHandle
    {
        private readonly IDbConnection _connection;
        private readonly string _lockHandle;
        private readonly int _commandTimeoutSeconds;
        private readonly ILogger _logger;
        private readonly long _startTimestamp = Stopwatch.GetTimestamp();
        private int _disposed;

        public OracleAmbientSessionLockHandle(
            IDbConnection connection,
            string lockHandle,
            string resourceId,
            int commandTimeoutSeconds,
            ILogger logger)
        {
            _connection = connection;
            _lockHandle = lockHandle;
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

            const string releaseSql = """
                BEGIN
                    :Result := DBMS_LOCK.RELEASE(:LockHandle);
                END;
                """;

            try
            {
                if (_connection.State == ConnectionState.Open && !string.IsNullOrEmpty(_lockHandle))
                {
                    if (_connection is DbConnection dbConn)
                    {
                        await using var cmd = dbConn.CreateCommand();
                        cmd.CommandText = releaseSql;
                        cmd.CommandTimeout = _commandTimeoutSeconds;

                        var pHandle = cmd.CreateParameter();
                        pHandle.ParameterName = "LockHandle";
                        pHandle.Value = _lockHandle;
                        cmd.Parameters.Add(pHandle);

                        var pRes = cmd.CreateParameter();
                        pRes.ParameterName = "Result";
                        pRes.DbType = DbType.Int32;
                        pRes.Direction = ParameterDirection.Output;
                        cmd.Parameters.Add(pRes);

                        await cmd.ExecuteNonQueryAsync().ConfigureAwait(false);
                    }
                    else
                    {
                        using var syncCmd = _connection.CreateCommand();
                        syncCmd.CommandText = releaseSql;
                        syncCmd.CommandTimeout = _commandTimeoutSeconds;

                        var pHandle = syncCmd.CreateParameter();
                        pHandle.ParameterName = "LockHandle";
                        pHandle.Value = _lockHandle;
                        syncCmd.Parameters.Add(pHandle);

                        var pRes = syncCmd.CreateParameter();
                        pRes.ParameterName = "Result";
                        pRes.DbType = DbType.Int32;
                        pRes.Direction = ParameterDirection.Output;
                        syncCmd.Parameters.Add(pRes);

                        syncCmd.ExecuteNonQuery();
                    }
                }
            }
            catch (Exception ex)
            {
                _logger.LogWarning(ex, "Error releasing ambient Oracle session lock for resource '{ResourceId}'.", ResourceId);
            }
            finally
            {
                DistributedLockMetrics.RecordHoldDuration(ResourceId, DistributedLockMetrics.LockTypeAmbient, Stopwatch.GetElapsedTime(_startTimestamp).TotalMilliseconds, ProviderTag);
            }
        }
    }
}
